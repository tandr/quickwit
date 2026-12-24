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

//! Range-readable, checksummed exact-term Bloom filters for one immutable segment.

mod writer;

use std::collections::HashMap;
use std::io;
use std::ops::Range;
use std::path::PathBuf;

use futures::StreamExt;
use tantivy::HasLen;
use tantivy::directory::{FileHandle, FileSlice, OwnedBytes};
use tantivy::index::SegmentId;
use tantivy::schema::Field;
use xxhash_rust::xxh3::{xxh3_64, xxh3_64_with_seed};

pub use self::writer::TermBloomWriter;

const MAGIC: &[u8; 8] = b"QWTERM02";
const HEADER_BYTES: usize = 60;
const RECORD_BYTES: usize = 24;
const INLINE_METADATA_BYTES: usize = 4096;
const BUCKET_BYTES: usize = 32;
const BUCKETS_PER_PAGE: usize = 128;
const SALTS: [u32; 8] = [
    0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d, 0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31,
];

/// Optional split-bundle entry for the immutable dictionary of this segment.
pub fn term_bloom_path(segment: SegmentId) -> PathBuf {
    PathBuf::from(format!("{}.exact_term_bloom.v2", segment.uuid_string()))
}

fn format_error() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid term Bloom geometry")
}

fn read_u64(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(bytes.try_into().expect("8-byte encoded number"))
}

fn metadata_end(fields: usize) -> Option<usize> {
    fields.checked_mul(RECORD_BYTES)?.checked_add(HEADER_BYTES)
}

fn filter_len(buckets: usize) -> Option<usize> {
    let checksums = buckets.div_ceil(BUCKETS_PER_PAGE).checked_mul(8)?;
    buckets.checked_mul(BUCKET_BYTES)?.checked_add(checksums)
}

fn bucket_index(buckets: usize, hash: u64) -> usize {
    ((u128::from(hash) * buckets as u128) >> 64) as usize
}

fn page_range(buckets: usize, page: usize, offset: usize) -> Range<usize> {
    // The field record has already established that the entire filter fits in the file.
    let first_bucket = page * BUCKETS_PER_PAGE;
    let count = (buckets - first_bucket).min(BUCKETS_PER_PAGE);
    let start = offset + first_bucket * BUCKET_BYTES + page * 8;
    start..start + count * BUCKET_BYTES + 8
}

fn field_seed(segment_seed: u64, field: Field) -> u64 {
    xxh3_64_with_seed(&field.field_id().to_le_bytes(), segment_seed)
}

fn page_checksum(seed: u64, page: usize, bytes: &[u8]) -> u64 {
    let page_seed = xxh3_64_with_seed(&(page as u64).to_le_bytes(), seed);
    xxh3_64_with_seed(bytes, page_seed)
}

fn bit(hash: u64, salt: u32) -> u32 {
    1 << (salt.wrapping_mul(hash as u32) >> 27)
}

async fn read_range(file: &FileSlice, range: Range<usize>) -> Option<OwnedBytes> {
    let expected = range.len();
    // Optional probes must leave the ordinary warmup's cache and reservation available.
    let mut stream = file.stream_ranges(Box::new(std::iter::once(range)));
    let bytes = stream.next().await?.ok()?;
    (bytes.len() == expected).then_some(bytes)
}

#[derive(Clone, Copy)]
struct FieldFilter {
    offset: usize,
    buckets: usize,
}

/// A segment-bound reader. The field table uses fixed-size records addressed by field ID.
pub struct TermBloomReader {
    file: FileSlice,
    metadata_prefix: OwnedBytes,
    metadata_end: usize,
    segment_seed: u64,
    remote_records: HashMap<Field, Option<FieldFilter>>,
    last_page: Option<((Field, usize), OwnedBytes)>,
}

impl TermBloomReader {
    /// Reads a bounded prefix. Records beyond it are fetched individually.
    pub async fn open(file: FileSlice, segment: SegmentId, fields: usize) -> Option<Self> {
        let metadata_end = metadata_end(fields)?;
        if metadata_end > file.len() {
            return None;
        }
        // Round down to complete records so any additional read is a single record.
        let inline_fields = (INLINE_METADATA_BYTES - HEADER_BYTES) / RECORD_BYTES;
        let prefix_end = metadata_end.min(self::metadata_end(inline_fields)?);
        let metadata_prefix = read_range(&file, 0..prefix_end).await?;
        let header = &metadata_prefix[..HEADER_BYTES];
        let segment_id = segment.uuid_string();
        let num_fields = u32::from_le_bytes(header[40..44].try_into().ok()?) as usize;
        if &header[..8] != MAGIC
            || &header[8..40] != segment_id.as_bytes()
            || fields != num_fields
            || read_u64(&header[44..52]) != file.len() as u64
            || xxh3_64(&header[..52]) != read_u64(&header[52..])
        {
            return None;
        }
        Some(Self {
            file,
            metadata_prefix,
            metadata_end,
            segment_seed: xxh3_64(segment_id.as_bytes()),
            remote_records: HashMap::new(),
            last_page: None,
        })
    }

    async fn field_filter(&mut self, field: Field) -> Option<FieldFilter> {
        let start = metadata_end(field.field_id() as usize)?;
        let end = start.checked_add(RECORD_BYTES)?;
        if end > self.metadata_end {
            return None;
        }
        if let Some(record) = self.metadata_prefix.get(start..end) {
            return self.decode_record(field, record);
        }
        if let Some(cached) = self.remote_records.get(&field) {
            return *cached;
        }
        let decoded = match read_range(&self.file, start..end).await {
            Some(bytes) => self.decode_record(field, &bytes),
            None => None,
        };
        self.remote_records.insert(field, decoded);
        decoded
    }

    fn decode_record(&self, field: Field, record: &[u8]) -> Option<FieldFilter> {
        let offset = usize::try_from(read_u64(&record[..8])).ok()?;
        let buckets = usize::try_from(read_u64(&record[8..16])).ok()?;
        if offset < self.metadata_end
            || offset.checked_add(filter_len(buckets)?)? > self.file.len()
            || xxh3_64_with_seed(&record[..16], field_seed(self.segment_seed, field))
                != read_u64(&record[16..])
        {
            return None;
        }
        Some(FieldFilter { offset, buckets })
    }

    /// Returns true only when a validated filter proves that the exact term is absent.
    pub async fn proves_absence(&mut self, field: Field, term: &[u8]) -> bool {
        let Some(filter) = self.field_filter(field).await else {
            return false;
        };
        if filter.buckets == 0 {
            return true;
        }
        let hash = xxh3_64(term);
        let bucket = bucket_index(filter.buckets, hash);
        let page = bucket / BUCKETS_PER_PAGE;
        let page_key = (field, page);
        if self.last_page.as_ref().map(|(key, _)| *key) != Some(page_key) {
            let range = page_range(filter.buckets, page, filter.offset);
            let Some(bytes) = read_range(&self.file, range).await else {
                return false;
            };
            let (data, checksum) = bytes.split_at(bytes.len() - 8);
            let seed = field_seed(self.segment_seed, field);
            if page_checksum(seed, page, data).to_le_bytes() != checksum {
                return false;
            }
            self.last_page = Some((page_key, bytes));
        }
        let (_, data) = self.last_page.as_ref().expect("validated Bloom page");
        let start = (bucket % BUCKETS_PER_PAGE) * BUCKET_BYTES;
        data[start..start + BUCKET_BYTES]
            .chunks_exact(4)
            .zip(SALTS)
            .any(|(word, salt)| {
                u32::from_le_bytes(word.try_into().expect("4-byte Bloom lane")) & bit(hash, salt)
                    == 0
            })
    }
}
