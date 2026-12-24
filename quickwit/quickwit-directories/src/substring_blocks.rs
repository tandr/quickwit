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
//!
//! Version 2 stores fixed-size groups of dictionary blocks. Each group has
//! independently compressed trigram planes followed by a table of plane offsets.
//! The file ends with the chunk offsets, total plane populations and a checksum.

use std::io;
use std::ops::Range;
use std::path::PathBuf;

use futures::StreamExt;
use futures::future::{BoxFuture, join_all, try_join_all};
use tantivy::directory::{FileHandle, FileSlice, OwnedBytes};
use tantivy::index::SegmentId;
use tantivy::schema::Field;
use tantivy_common::HasLen;

mod writer;

pub use writer::SubstringBlockBuilder;

const MAGIC: &[u8; 4] = b"QWSI";
const VERSION: u32 = 2;
const HEADER_LEN: usize = 24;
const NUM_HASHES: usize = 4096;
const WORD_BITS: usize = u64::BITS as usize;
const WORD_BYTES: usize = size_of::<u64>();
const CHECKSUM_BYTES: usize = size_of::<u32>();
const OFFSET_BYTES: usize = size_of::<u32>();
const CHUNK_DIRECTORY_LEN: usize = (NUM_HASHES + 1) * OFFSET_BYTES + CHECKSUM_BYTES;
// 32 MiB of uncompressed matrix per writer, regardless of split size.
const BLOCKS_PER_CHUNK: usize = 1 << 16;
const CHUNKS_IN_FLIGHT: usize = 4;
// A disjoint subset of mandatory trigrams is sufficient for safe pruning.
const QUERY_PLANES: usize = 16;
const V1_TRAILER_LEN: usize = HEADER_LEN + CHUNK_DIRECTORY_LEN;
// Version 1 requires reading complete planes. Its writer never exceeded this limit.
const V1_BLOCK_LIMIT: usize = 1 << 20;

/// Relative path for a field's substring index, scoped to an immutable segment.
/// The footer records the format version so upgraded readers can use older files.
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

fn header(version: u32, field: Field, block_count: u32, term_count: u64) -> [u8; HEADER_LEN] {
    let mut header = [0; HEADER_LEN];
    header[..4].copy_from_slice(MAGIC);
    header[4..8].copy_from_slice(&version.to_le_bytes());
    header[8..12].copy_from_slice(&field.field_id().to_le_bytes());
    header[12..16].copy_from_slice(&block_count.to_le_bytes());
    header[16..24].copy_from_slice(&term_count.to_le_bytes());
    header
}

fn raw_plane_len(block_count: usize) -> usize {
    block_count.div_ceil(WORD_BITS) * WORD_BYTES
}

fn footer_len(chunk_count: usize) -> usize {
    HEADER_LEN + (chunk_count + 1) * size_of::<u64>() + NUM_HASHES * OFFSET_BYTES + CHECKSUM_BYTES
}

fn query_hashes(needle: &[u8]) -> Vec<usize> {
    let mut seen = [false; NUM_HASHES];
    let mut hashes = Vec::new();
    for trigram in needle.windows(3) {
        let hash = trigram_hash(trigram);
        if !seen[hash] {
            seen[hash] = true;
            hashes.push(hash);
        }
    }
    hashes
}

fn checked_payload(bytes: &[u8]) -> Option<(&[u8], u32)> {
    let (payload, checksum) = bytes.split_last_chunk::<CHECKSUM_BYTES>()?;
    Some((payload, u32::from_le_bytes(*checksum)))
}

fn read_u32(bytes: &[u8], index: usize) -> u32 {
    let start = index * OFFSET_BYTES;
    u32::from_le_bytes(bytes[start..start + OFFSET_BYTES].try_into().unwrap())
}

fn plane_ranges(
    directory: &[u8],
    hashes: &[usize],
    data: Range<usize>,
    raw_len: usize,
    implicit_zeros: bool,
) -> Option<Vec<Range<usize>>> {
    if directory.len() != (NUM_HASHES + 1) * OFFSET_BYTES
        || read_u32(directory, 0) != 0
        || read_u32(directory, NUM_HASHES) as usize != data.len()
    {
        return None;
    }
    hashes
        .iter()
        .map(|&hash| {
            let start = read_u32(directory, hash) as usize;
            let end = read_u32(directory, hash + 1) as usize;
            ((start < end || (implicit_zeros && start == end))
                && end <= data.len()
                && end - start <= raw_len + CHECKSUM_BYTES)
                .then(|| data.start + start..data.start + end)
        })
        .collect()
}

async fn read_range(file: &FileSlice, range: Range<usize>) -> io::Result<OwnedBytes> {
    let expected_len = range.len();
    // Speculative bytes should never occupy the ordinary warmup cache or its reservation.
    let mut stream = file.stream_ranges(Box::new(std::iter::once(range)));
    let bytes = stream
        .next()
        .await
        .transpose()?
        .ok_or(io::ErrorKind::UnexpectedEof)?;
    if bytes.len() != expected_len {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    Ok(bytes)
}

async fn read_plane(file: &FileSlice, range: Range<usize>, raw_len: usize) -> io::Result<Vec<u8>> {
    let invalid_data = || io::Error::new(io::ErrorKind::InvalidData, "invalid substring plane");
    let bytes = read_range(file, range).await?;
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

async fn read_planes(
    file: &FileSlice,
    directory: &[u8],
    hashes: &[usize],
    data: Range<usize>,
    block_count: usize,
    implicit_zeros: bool,
) -> Option<Vec<Vec<u8>>> {
    let raw_len = raw_plane_len(block_count);
    let ranges = plane_ranges(directory, hashes, data, raw_len, implicit_zeros)?;
    // Empty ranges in the checksummed chunk directory represent all-zero planes.
    if ranges.iter().any(Range::is_empty) {
        return Some(vec![vec![0; raw_len]]);
    }
    try_join_all(
        ranges
            .into_iter()
            .map(|range| read_plane(file, range, raw_len)),
    )
    .await
    .ok()
}

fn append_candidates(
    output: &mut Vec<u32>,
    planes: &[Vec<u8>],
    first_block: usize,
    block_count: usize,
) -> Option<()> {
    for offset in 0..block_count.div_ceil(WORD_BITS) {
        let range = offset * WORD_BYTES..(offset + 1) * WORD_BYTES;
        let mut mask = planes.iter().fold(u64::MAX, |mask, bytes| {
            let word = u64::from_le_bytes(bytes[range.clone()].try_into().unwrap());
            mask & word
        });
        output.try_reserve(mask.count_ones() as usize).ok()?;
        while mask != 0 {
            let block = offset * WORD_BITS + mask.trailing_zeros() as usize;
            if block >= block_count {
                return None;
            }
            output.push((first_block + block) as u32);
            mask &= mask - 1;
        }
    }
    Some(())
}

async fn read_chunk(
    file: &FileSlice,
    chunk: Range<usize>,
    hashes: &[usize],
    block_count: usize,
) -> Option<Vec<Vec<u8>>> {
    let offset = chunk.end.checked_sub(CHUNK_DIRECTORY_LEN)?;
    if offset < chunk.start
        || offset - chunk.start > NUM_HASHES * (raw_plane_len(block_count) + CHECKSUM_BYTES)
    {
        return None;
    }
    let directory = read_range(file, offset..chunk.end).await.ok()?;
    let (payload, checksum) = checked_payload(directory.as_slice())?;
    if crc32fast::hash(payload) != checksum {
        return None;
    }
    read_planes(
        file,
        payload,
        hashes,
        chunk.start..offset,
        block_count,
        true,
    )
    .await
}

fn chunk_offsets(raw: &[u8], end: usize) -> Option<Vec<usize>> {
    let offsets = raw
        .chunks_exact(size_of::<u64>())
        .map(|bytes| usize::try_from(u64::from_le_bytes(bytes.try_into().unwrap())).ok())
        .collect::<Option<Vec<_>>>()?;
    if offsets.first() != Some(&0)
        || offsets.last() != Some(&end)
        || offsets.windows(2).any(|pair| pair[0] >= pair[1])
    {
        return None;
    }
    Some(offsets)
}

async fn read_chunked_candidates(
    file: &FileSlice,
    payload: &[u8],
    data_len: usize,
    block_count: usize,
    mut hashes: Vec<usize>,
) -> Option<Vec<u32>> {
    let (offsets, populations) = payload[HEADER_LEN..]
        .split_at((block_count.div_ceil(BLOCKS_PER_CHUNK) + 1) * size_of::<u64>());
    let offsets = chunk_offsets(offsets, data_len)?;
    hashes.sort_unstable_by_key(|&hash| (read_u32(populations, hash), hash));
    hashes.truncate(QUERY_PLANES);

    let mut candidates = Vec::new();
    let chunk_count = offsets.len() - 1;
    for start in (0..chunk_count).step_by(CHUNKS_IN_FLIGHT) {
        let end = (start + CHUNKS_IN_FLIGHT).min(chunk_count);
        let mut reads = Vec::with_capacity(end - start);
        let mut geometry = Vec::with_capacity(end - start);
        for id in start..end {
            let first_block = id * BLOCKS_PER_CHUNK;
            let count = (block_count - first_block).min(BLOCKS_PER_CHUNK);
            let range = offsets[id]..offsets[id + 1];
            let read: BoxFuture<'_, _> = Box::pin(read_chunk(file, range, &hashes, count));
            reads.push(read);
            geometry.push((first_block, count));
        }
        for ((first_block, count), planes) in geometry.into_iter().zip(join_all(reads).await) {
            append_candidates(&mut candidates, &planes?, first_block, count)?;
        }
    }
    Some(candidates)
}

fn validated_footer<'a>(
    tail: &'a [u8],
    len: usize,
    required_header: &[u8; HEADER_LEN],
) -> Option<&'a [u8]> {
    let (payload, checksum) = checked_payload(tail.get(tail.len().checked_sub(len)?..)?)?;
    (payload.starts_with(required_header) && crc32fast::hash(payload) == checksum)
        .then_some(payload)
}

/// Intersects a subset of mandatory trigram planes. Candidate blocks still require
/// full term verification. Missing, malformed and unsupported sidecars fall back
/// to the ordinary dictionary scan.
pub async fn candidate_blocks(
    file: &FileSlice,
    field: Field,
    block_count: usize,
    term_count: u64,
    needle: &[u8],
) -> Option<Vec<u32>> {
    let total = u32::try_from(block_count).ok()?;
    if total == 0 || needle.len() < 3 {
        return None;
    }
    let footer_len = footer_len(block_count.div_ceil(BLOCKS_PER_CHUNK));
    let tail_start = file.len().saturating_sub(footer_len.max(V1_TRAILER_LEN));
    let tail = read_range(file, tail_start..file.len()).await.ok()?;
    let mut hashes = query_hashes(needle);
    if let Some(footer) = validated_footer(
        &tail,
        footer_len,
        &header(VERSION, field, total, term_count),
    ) {
        return read_chunked_candidates(file, footer, file.len() - footer_len, block_count, hashes)
            .await;
    }
    if block_count > V1_BLOCK_LIMIT {
        return None;
    }
    let legacy = validated_footer(&tail, V1_TRAILER_LEN, &header(1, field, total, term_count))?;
    hashes.truncate(QUERY_PLANES);
    let planes = read_planes(
        file,
        &legacy[HEADER_LEN..],
        &hashes,
        0..file.len() - V1_TRAILER_LEN,
        block_count,
        false,
    )
    .await?;
    let mut candidates = Vec::new();
    append_candidates(&mut candidates, &planes, 0, block_count)?;
    Some(candidates)
}

#[cfg(test)]
mod tests;
