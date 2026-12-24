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

//! Optional block candidates for unscored literal substring searches.

use std::io::{self, Write};
use std::ops::Range;
use std::path::PathBuf;

use futures::future::try_join_all;
use tantivy::directory::FileSlice;
use tantivy::index::SegmentId;
use tantivy::schema::Field;
use tantivy_common::HasLen;
use zstd::bulk::Compressor;

const MAGIC: &[u8; 4] = b"QWSI";
const VERSION: u32 = 1;
const HEADER_LEN: usize = 24;
const NUM_HASHES: usize = 4096;
const WORD_BITS: usize = u64::BITS as usize;
const WORD_BYTES: usize = size_of::<u64>();
const CHECKSUM_BYTES: usize = size_of::<u32>();
const TRAILER_LEN: usize = HEADER_LEN + (NUM_HASHES + 1) * size_of::<u32>() + CHECKSUM_BYTES;
// Bound the scratch matrix to 512 MiB per field.
const MAX_BLOCKS: usize = 1 << 20;
// A query needing more ranges takes the regular matcher path.
const MAX_QUERY_PLANES: usize = 16;

/// Relative path for a field's substring index, scoped to an immutable segment.
pub fn component_path(segment_id: SegmentId, field: Field) -> PathBuf {
    PathBuf::from(format!(
        "{}.substring-blocks-{}.v1",
        segment_id.uuid_string(),
        field.field_id()
    ))
}

fn trigram_hash(trigram: &[u8]) -> usize {
    let input = u32::from_le_bytes([trigram[0], trigram[1], trigram[2], 0]);
    ((input.wrapping_mul(0x9e37_79b1) >> 19) as usize) % NUM_HASHES
}

#[derive(Clone, Copy)]
struct Layout {
    block_count: usize,
    words: usize,
}

impl Layout {
    fn new(block_count: usize) -> Option<Self> {
        if !(1..=MAX_BLOCKS).contains(&block_count) {
            return None;
        }
        Some(Self {
            block_count,
            words: block_count.div_ceil(WORD_BITS),
        })
    }

    fn header(self, field: Field, term_count: u64) -> [u8; HEADER_LEN] {
        let mut header = [0; HEADER_LEN];
        header[..4].copy_from_slice(MAGIC);
        header[4..8].copy_from_slice(&VERSION.to_le_bytes());
        header[8..12].copy_from_slice(&field.field_id().to_le_bytes());
        header[12..16].copy_from_slice(&(self.block_count as u32).to_le_bytes());
        header[16..24].copy_from_slice(&term_count.to_le_bytes());
        header
    }

    fn raw_plane_len(self) -> usize {
        self.words * WORD_BYTES
    }
}

/// Collects trigram memberships for the physical blocks of a field's term dictionary.
///
/// The on-disk matrix stores one bit per block for each hash. A query fetches
/// just the hash planes of its mandatory trigrams.
pub struct SubstringBlockBuilder {
    layout: Layout,
    planes: Vec<u64>,
    block: usize,
    saw_term: bool,
    hashes_in_block: [u64; NUM_HASHES / WORD_BITS],
}

impl SubstringBlockBuilder {
    /// Returns `None` if the dictionary is empty, exceeds the size limit or cannot allocate its
    /// scratch matrix.
    pub fn new(block_count: usize) -> Option<Self> {
        let layout = Layout::new(block_count)?;
        let mut planes = Vec::new();
        planes.try_reserve_exact(NUM_HASHES * layout.words).ok()?;
        planes.resize(NUM_HASHES * layout.words, 0);
        Some(Self {
            layout,
            planes,
            block: 0,
            saw_term: false,
            hashes_in_block: [0; NUM_HASHES / WORD_BITS],
        })
    }

    /// Adds a term in physical block order.
    pub fn add_term(&mut self, block: u32, term: &[u8]) -> io::Result<()> {
        let block = block as usize;
        if block != self.block {
            if !self.saw_term || block != self.block + 1 || block >= self.layout.block_count {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "substring block IDs are not contiguous",
                ));
            }
            self.finish_block();
            self.block = block;
        }
        self.saw_term = true;
        for trigram in term.windows(3) {
            let hash = trigram_hash(trigram);
            self.hashes_in_block[hash / WORD_BITS] |= 1 << (hash % WORD_BITS);
        }
        Ok(())
    }

    fn finish_block(&mut self) {
        let word = self.block / WORD_BITS;
        let bit = 1 << (self.block % WORD_BITS);
        for (word_idx, hashes) in self.hashes_in_block.iter_mut().enumerate() {
            while *hashes != 0 {
                let hash = word_idx * WORD_BITS + hashes.trailing_zeros() as usize;
                self.planes[hash * self.layout.words + word] |= bit;
                *hashes &= *hashes - 1;
            }
        }
    }

    /// Writes the index, verifying membership data was supplied for every block.
    pub fn write(
        mut self,
        field: Field,
        term_count: u64,
        mut output: impl Write,
    ) -> io::Result<()> {
        if !self.saw_term || self.block + 1 != self.layout.block_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "substring index did not receive every dictionary block",
            ));
        }
        self.finish_block();
        let mut trailer = Vec::with_capacity(TRAILER_LEN);
        trailer.extend_from_slice(&self.layout.header(field, term_count));
        trailer.extend_from_slice(&0u32.to_le_bytes());
        let mut offset = 0u32;
        let mut bytes = Vec::with_capacity(self.layout.raw_plane_len());
        let mut compressor = Compressor::new(1)?;
        for plane in self.planes.chunks_exact(self.layout.words) {
            bytes.clear();
            for word in plane {
                bytes.extend_from_slice(&word.to_le_bytes());
            }
            let compressed = compressor.compress(&bytes)?;
            let payload = if compressed.len() < bytes.len() {
                &compressed
            } else {
                &bytes
            };
            output.write_all(payload)?;
            output.write_all(&crc32fast::hash(&bytes).to_le_bytes())?;
            offset += (payload.len() + CHECKSUM_BYTES) as u32;
            trailer.extend_from_slice(&offset.to_le_bytes());
        }
        let checksum = crc32fast::hash(&trailer);
        trailer.extend_from_slice(&checksum.to_le_bytes());
        output.write_all(&trailer)?;
        Ok(())
    }
}

fn query_hashes(needle: &[u8]) -> Option<Vec<usize>> {
    if needle.len() < 3 {
        return None;
    }
    let mut hashes = Vec::new();
    for trigram in needle.windows(3) {
        let hash = trigram_hash(trigram);
        if !hashes.contains(&hash) {
            if hashes.len() == MAX_QUERY_PLANES {
                return None;
            }
            hashes.push(hash);
        }
    }
    Some(hashes)
}

fn checked_payload(bytes: &[u8]) -> Option<(&[u8], u32)> {
    let (payload, checksum) = bytes.split_last_chunk::<CHECKSUM_BYTES>()?;
    Some((payload, u32::from_le_bytes(*checksum)))
}

fn plane_range(trailer: &[u8], hash: usize, max_offset: usize) -> Option<Range<usize>> {
    let offset = HEADER_LEN + hash * size_of::<u32>();
    let start = u32::from_le_bytes(trailer[offset..offset + 4].try_into().ok()?) as usize;
    let end = u32::from_le_bytes(trailer[offset + 4..offset + 8].try_into().ok()?) as usize;
    (start < end && end <= max_offset).then_some(start..end)
}

async fn read_plane(file: &FileSlice, range: Range<usize>, raw_len: usize) -> io::Result<Vec<u8>> {
    let invalid_data = || io::Error::new(io::ErrorKind::InvalidData, "invalid substring plane");
    if range.len() <= CHECKSUM_BYTES || range.len() > raw_len + CHECKSUM_BYTES {
        return Err(invalid_data());
    }
    let bytes = file.read_bytes_slice_async(range).await?;
    let (payload, checksum) = checked_payload(bytes.as_slice()).ok_or_else(invalid_data)?;
    let plane = if payload.len() == raw_len {
        payload.to_vec()
    } else {
        zstd::bulk::decompress(payload, raw_len)?
    };
    if plane.len() != raw_len || crc32fast::hash(&plane) != checksum {
        return Err(invalid_data());
    }
    Ok(plane)
}

/// Reads and intersects the mandatory trigram planes.
///
/// The returned physical block IDs still require full term verification. Missing,
/// malformed and unsupported sidecars fall back to the ordinary dictionary scan.
pub async fn candidate_blocks(
    file: &FileSlice,
    field: Field,
    block_count: usize,
    term_count: u64,
    needle: &[u8],
) -> Option<Vec<u32>> {
    let hashes = query_hashes(needle)?;
    let layout = Layout::new(block_count)?;
    let plane_bytes = file.len().checked_sub(TRAILER_LEN)?;
    if plane_bytes > NUM_HASHES * (layout.raw_plane_len() + CHECKSUM_BYTES) {
        return None;
    }
    let trailer = file
        .read_bytes_slice_async(plane_bytes..file.len())
        .await
        .ok()?;
    let (trailer, checksum) = checked_payload(trailer.as_slice())?;
    if trailer.len() != TRAILER_LEN - CHECKSUM_BYTES
        || trailer[..HEADER_LEN] != layout.header(field, term_count)
        || crc32fast::hash(trailer) != checksum
    {
        return None;
    }
    let ranges = hashes
        .into_iter()
        .map(|hash| plane_range(trailer, hash, plane_bytes))
        .collect::<Option<Vec<_>>>()?;
    let planes = try_join_all(
        ranges
            .into_iter()
            .map(|range| read_plane(file, range, layout.raw_plane_len())),
    )
    .await
    .ok()?;
    let mut blocks = Vec::new();
    for offset in 0..layout.words {
        let range = offset * WORD_BYTES..(offset + 1) * WORD_BYTES;
        let mut mask = planes.iter().fold(u64::MAX, |mask, bytes| {
            let word =
                u64::from_le_bytes(bytes[range.clone()].try_into().expect("fixed word length"));
            mask & word
        });
        while mask != 0 {
            let block = offset * WORD_BITS + mask.trailing_zeros() as usize;
            if block >= layout.block_count {
                return None;
            }
            blocks.push(block as u32);
            mask &= mask - 1;
        }
    }
    Some(blocks)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn selects_all_matching_blocks_and_tolerates_false_positives() {
        let field = Field::from_field_id(3);
        let mut builder = SubstringBlockBuilder::new(70).unwrap();
        for block in 0..70 {
            let term = match block {
                0 => "a xerox",
                7 => "xer erox",
                64 => "a xerox . 雪だるま",
                _ => "unrelated",
            };
            builder.add_term(block, term.as_bytes()).unwrap();
        }
        let mut bytes = Vec::new();
        builder.write(field, 70, &mut bytes).unwrap();
        let file = FileSlice::from(bytes);
        assert_eq!(
            candidate_blocks(&file, field, 70, 70, b"xerox").await,
            Some(vec![0, 7, 64])
        );
        assert_eq!(
            candidate_blocks(&file, field, 70, 70, "雪だるま".as_bytes()).await,
            Some(vec![64])
        );
        assert_eq!(
            candidate_blocks(&file, field, 70, 70, b"zephyr").await,
            Some(vec![])
        );
        assert_eq!(candidate_blocks(&file, field, 70, 70, b"ox").await, None);
        assert_eq!(candidate_blocks(&file, field, 70, 69, b"xerox").await, None);
    }

    #[tokio::test]
    async fn round_trips_independent_compressed_planes() {
        const BLOCK_COUNT: usize = 4096;
        let field = Field::from_field_id(3);
        let mut builder = SubstringBlockBuilder::new(BLOCK_COUNT).unwrap();
        let mut expected = Vec::new();
        for block in 0..BLOCK_COUNT as u32 {
            let term: &[u8] = if block % 31 == 0 {
                expected.push(block);
                b"xerox"
            } else {
                b"unrelated"
            };
            builder.add_term(block, term).unwrap();
        }
        let mut bytes = Vec::new();
        builder
            .write(field, BLOCK_COUNT as u64, &mut bytes)
            .unwrap();
        let start = bytes.len() - TRAILER_LEN;
        let layout = Layout::new(BLOCK_COUNT).unwrap();
        let range = plane_range(&bytes[start..], trigram_hash(b"xer"), start).unwrap();
        assert!(range.len() < layout.raw_plane_len() + CHECKSUM_BYTES);
        let file = FileSlice::from(bytes);
        assert_eq!(
            candidate_blocks(&file, field, BLOCK_COUNT, BLOCK_COUNT as u64, b"xerox").await,
            Some(expected)
        );
    }

    #[tokio::test]
    async fn falls_back_when_a_selected_plane_is_corrupt() {
        let field = Field::from_field_id(3);
        let mut builder = SubstringBlockBuilder::new(1).unwrap();
        builder.add_term(0, b"xerox").unwrap();
        let mut bytes = Vec::new();
        builder.write(field, 1, &mut bytes).unwrap();
        let start = bytes.len() - TRAILER_LEN;
        let range = plane_range(&bytes[start..], trigram_hash(b"xer"), start).unwrap();
        bytes[range.start] ^= 1;

        let file = FileSlice::from(bytes);
        assert_eq!(candidate_blocks(&file, field, 1, 1, b"xerox").await, None);
    }
}
