// Copyright 2021-Present Datadog, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::io::{self, Write};

use tantivy::schema::Field;
use zstd::bulk::Compressor;

use super::{
    BLOCKS_PER_CHUNK, CHECKSUM_BYTES, CHUNK_DIRECTORY_LEN, NUM_HASHES, VERSION, WORD_BITS,
    footer_len, header, raw_plane_len, trigram_hash,
};

/// Streams compressed trigram planes for consecutive groups of dictionary blocks.
pub struct SubstringBlockBuilder<W> {
    output: W,
    compressor: Compressor<'static>,
    chunk_offsets: Vec<u64>,
    populations: [u32; NUM_HASHES],
    planes: Vec<u64>,
    words_per_plane: usize,
    block_count: usize,
    block: usize,
    saw_term: bool,
    hashes_in_block: [u64; NUM_HASHES / WORD_BITS],
}

impl<W: Write> SubstringBlockBuilder<W> {
    /// Creates a writer for a nonempty field dictionary.
    pub fn new(block_count: usize, output: W) -> io::Result<Option<Self>> {
        if block_count == 0 {
            return Ok(None);
        }
        u32::try_from(block_count)
            .map_err(|_| io::Error::other("substring block count cannot be represented"))?;
        let words_per_plane = block_count.min(BLOCKS_PER_CHUNK).div_ceil(WORD_BITS);
        let mut planes = Vec::new();
        planes
            .try_reserve_exact(NUM_HASHES * words_per_plane)
            .map_err(io::Error::other)?;
        planes.resize(NUM_HASHES * words_per_plane, 0);
        Ok(Some(Self {
            output,
            compressor: Compressor::new(1)?,
            chunk_offsets: vec![0],
            populations: [0; NUM_HASHES],
            planes,
            words_per_plane,
            block_count,
            block: 0,
            saw_term: false,
            hashes_in_block: [0; NUM_HASHES / WORD_BITS],
        }))
    }

    /// Adds a term in physical block order.
    pub fn add_term(&mut self, block: u32, term: &[u8]) -> io::Result<()> {
        let block = block as usize;
        if block != self.block {
            if !self.saw_term || block != self.block + 1 || block >= self.block_count {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "substring block IDs are not contiguous",
                ));
            }
            self.finish_block()?;
            self.block = block;
        }
        self.saw_term = true;
        for trigram in term.windows(3) {
            let hash = trigram_hash(trigram);
            self.hashes_in_block[hash / WORD_BITS] |= 1 << (hash % WORD_BITS);
        }
        Ok(())
    }

    fn finish_block(&mut self) -> io::Result<()> {
        let block_in_chunk = self.block % BLOCKS_PER_CHUNK;
        let word = block_in_chunk / WORD_BITS;
        let bit = 1 << (block_in_chunk % WORD_BITS);
        for (word_idx, hashes) in self.hashes_in_block.iter_mut().enumerate() {
            while *hashes != 0 {
                let hash = word_idx * WORD_BITS + hashes.trailing_zeros() as usize;
                self.planes[hash * self.words_per_plane + word] |= bit;
                self.populations[hash] += 1;
                *hashes &= *hashes - 1;
            }
        }
        let last_block = self.block + 1 == self.block_count;
        if block_in_chunk + 1 == BLOCKS_PER_CHUNK || last_block {
            self.write_chunk(block_in_chunk + 1)?;
            if !last_block {
                self.planes.fill(0);
            }
        }
        Ok(())
    }

    fn write_chunk(&mut self, blocks: usize) -> io::Result<()> {
        let mut directory = Vec::with_capacity(CHUNK_DIRECTORY_LEN);
        directory.extend_from_slice(&0u32.to_le_bytes());
        let mut offset = 0u32;
        let raw_len = raw_plane_len(blocks);
        let mut bytes = Vec::with_capacity(raw_len);
        let mut compressed = Vec::with_capacity(zstd::zstd_safe::compress_bound(raw_len));
        let used_words = blocks.div_ceil(WORD_BITS);
        for plane in self.planes.chunks_exact(self.words_per_plane) {
            let plane = &plane[..used_words];
            if plane.iter().all(|&word| word == 0) {
                directory.extend_from_slice(&offset.to_le_bytes());
                continue;
            }
            bytes.clear();
            for word in plane {
                bytes.extend_from_slice(&word.to_le_bytes());
            }
            self.compressor
                .compress_to_buffer(&bytes, &mut compressed)?;
            let payload = if compressed.len() < bytes.len() {
                &compressed
            } else {
                &bytes
            };
            self.output.write_all(payload)?;
            self.output
                .write_all(&crc32fast::hash(&bytes).to_le_bytes())?;
            offset += (payload.len() + CHECKSUM_BYTES) as u32;
            directory.extend_from_slice(&offset.to_le_bytes());
        }
        let checksum = crc32fast::hash(&directory);
        directory.extend_from_slice(&checksum.to_le_bytes());
        self.output.write_all(&directory)?;
        let chunk_start = self.chunk_offsets.last().copied().unwrap();
        self.chunk_offsets
            .push(chunk_start + u64::from(offset) + directory.len() as u64);
        Ok(())
    }

    /// Finishes the index after verifying that every dictionary block was visited.
    pub fn finish(mut self, field: Field, term_count: u64) -> io::Result<()> {
        if !self.saw_term || self.block + 1 != self.block_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "substring index did not receive every dictionary block",
            ));
        }
        self.finish_block()?;
        let mut footer = Vec::with_capacity(footer_len(self.chunk_offsets.len() - 1));
        footer.extend_from_slice(&header(VERSION, field, self.block_count as u32, term_count));
        for offset in self.chunk_offsets {
            footer.extend_from_slice(&offset.to_le_bytes());
        }
        for population in self.populations {
            footer.extend_from_slice(&population.to_le_bytes());
        }
        let checksum = crc32fast::hash(&footer);
        footer.extend_from_slice(&checksum.to_le_bytes());
        self.output.write_all(&footer)
    }
}
