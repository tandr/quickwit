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

//! Checksummed exact-term Bloom filters in optional split entries.

use std::io::{self, Write};
use std::ops::Range;

use futures::StreamExt;
use tantivy::HasLen;
use tantivy::directory::{FileHandle, FileSlice, OwnedBytes};
use tantivy::index::SegmentId;
use tantivy::schema::Field;
use xxhash_rust::xxh3::{xxh3_64, xxh3_64_with_seed};

/// Optional split-bundle entry containing versioned exact-term Bloom filters.
pub const TERM_BLOOM_FILE: &str = "exact_term_bloom.v1";
const MAGIC: &[u8; 8] = b"QWTERM01";
const HEADER_BYTES: usize = 4096;
const HEADER_DATA_END: usize = HEADER_BYTES - 8;
const FIELD_RECORDS_START: usize = 44;
const MAX_FIELDS: usize = (HEADER_DATA_END - FIELD_RECORDS_START) / 8;
const BITS_PER_TERM: usize = 12;
const BUCKET_BYTES: usize = 32;
const BUCKETS_PER_PAGE: usize = 128;
const MAX_BUCKETS: usize = (256 << 20) / BUCKET_BYTES;
const SALTS: [u32; 8] = [
    0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d, 0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31,
];

/// Geometry of one field's filter.
#[derive(Clone, Copy, Debug)]
pub struct TermBloomField {
    field: Field,
    buckets: usize,
}

impl TermBloomField {
    /// Plan a filter for a nonempty field within the per-field build memory limit.
    pub fn new(field: Field, terms: usize) -> Option<Self> {
        let buckets = terms.checked_mul(BITS_PER_TERM)?.div_ceil(BUCKET_BYTES * 8);
        (1..=MAX_BUCKETS)
            .contains(&buckets)
            .then_some(Self { field, buckets })
    }

    /// Field in the segment schema.
    pub fn field(self) -> Field {
        self.field
    }

    /// Number of stored bytes including page checksums.
    pub fn encoded_len(self) -> usize {
        self.buckets * BUCKET_BYTES + self.buckets.div_ceil(BUCKETS_PER_PAGE) * 8
    }

    fn bucket(self, hash: u64) -> usize {
        (((hash >> 32) * self.buckets as u64) >> 32) as usize
    }

    fn page(self, bucket: usize, start: usize) -> (usize, Range<usize>) {
        let page = bucket / BUCKETS_PER_PAGE;
        let buckets_in_page = (self.buckets - page * BUCKETS_PER_PAGE).min(BUCKETS_PER_PAGE);
        let page_start = start + page * (BUCKETS_PER_PAGE * BUCKET_BYTES + 8);
        (
            page,
            page_start..page_start + buckets_in_page * BUCKET_BYTES + 8,
        )
    }

    fn page_checksum(self, page: usize, bytes: &[u8]) -> u64 {
        let seed = (u64::from(self.field.field_id()) << 32) | page as u64;
        xxh3_64_with_seed(bytes, seed)
    }
}

fn bit(hash: u64, salt: u32) -> u32 {
    1 << (salt.wrapping_mul(hash as u32) >> 27)
}

/// Writes the fixed-size header ahead of the filters, in field-id order.
pub fn write_term_bloom_header(
    out: &mut impl Write,
    segment: SegmentId,
    fields: &[TermBloomField],
) -> io::Result<()> {
    if fields.is_empty()
        || fields.len() > MAX_FIELDS
        || !fields
            .windows(2)
            .all(|pair| pair[0].field.field_id() < pair[1].field.field_id())
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid term Bloom fields",
        ));
    }
    let mut header = [0; HEADER_BYTES];
    header[..8].copy_from_slice(MAGIC);
    header[8..40].copy_from_slice(segment.uuid_string().as_bytes());
    header[40..44].copy_from_slice(&(fields.len() as u32).to_le_bytes());
    for (field, slot) in fields
        .iter()
        .zip(header[FIELD_RECORDS_START..HEADER_DATA_END].chunks_exact_mut(8))
    {
        slot[..4].copy_from_slice(&field.field.field_id().to_le_bytes());
        slot[4..].copy_from_slice(&(field.buckets as u32).to_le_bytes());
    }
    let checksum = xxh3_64(&header[..HEADER_DATA_END]);
    header[HEADER_DATA_END..].copy_from_slice(&checksum.to_le_bytes());
    out.write_all(&header)
}

/// In-memory filter builder for one field.
pub struct TermBloomBuilder {
    field: TermBloomField,
    buckets: Vec<[u32; 8]>,
}

impl TermBloomBuilder {
    /// Allocate the field's filters. Allocation failure leaves the caller able to omit the file.
    pub fn new(field: TermBloomField) -> io::Result<Self> {
        let mut buckets = Vec::new();
        buckets
            .try_reserve_exact(field.buckets)
            .map_err(io::Error::other)?;
        buckets.resize(field.buckets, [0; 8]);
        Ok(Self { field, buckets })
    }

    /// Adds the exact bytes issued by the field's term dictionary.
    pub fn insert(&mut self, term: &[u8]) {
        let hash = xxh3_64(term);
        let bucket = &mut self.buckets[self.field.bucket(hash)];
        for (lane, salt) in bucket.iter_mut().zip(SALTS) {
            *lane |= bit(hash, salt);
        }
    }

    /// Writes this field's checksummed pages.
    pub fn write(self, out: &mut impl Write) -> io::Result<()> {
        let mut bytes = [0; BUCKETS_PER_PAGE * BUCKET_BYTES];
        for (page, buckets) in self.buckets.chunks(BUCKETS_PER_PAGE).enumerate() {
            for (bucket, output) in buckets.iter().zip(bytes.chunks_exact_mut(BUCKET_BYTES)) {
                for (word, word_bytes) in bucket.iter().zip(output.chunks_exact_mut(4)) {
                    word_bytes.copy_from_slice(&word.to_le_bytes());
                }
            }
            let data = &bytes[..buckets.len() * BUCKET_BYTES];
            out.write_all(data)?;
            out.write_all(&self.field.page_checksum(page, data).to_le_bytes())?;
        }
        Ok(())
    }
}

fn read_u32(bytes: &[u8]) -> u32 {
    u32::from_le_bytes(bytes.try_into().expect("4-byte encoded number"))
}

async fn read_range(file: &FileSlice, range: Range<usize>) -> Option<OwnedBytes> {
    let expected = range.len();
    // Optional probes must not occupy the ordinary warmup's ephemeral cache or reservation.
    let mut stream = file.stream_ranges(Box::new(std::iter::once(range)));
    let bytes = stream.next().await?.ok()?;
    (bytes.len() == expected).then_some(bytes)
}

struct FieldRange {
    geometry: TermBloomField,
    offset: usize,
}

/// A segment-bound reader for optional exact-term Bloom filters.
pub struct TermBloomReader {
    file: FileSlice,
    fields: Vec<FieldRange>,
}

impl TermBloomReader {
    /// Reads one bounded header; unknown, damaged or stale files return no reader.
    pub async fn open(file: FileSlice, segment: SegmentId) -> Option<Self> {
        if file.len() < HEADER_BYTES {
            return None;
        }
        let header = read_range(&file, 0..HEADER_BYTES).await?;
        let (header, checksum) = header.split_at(HEADER_DATA_END);
        if &header[..8] != MAGIC
            || &header[8..40] != segment.uuid_string().as_bytes()
            || xxh3_64(header).to_le_bytes() != checksum
        {
            return None;
        }
        let num_fields = read_u32(&header[40..44]) as usize;
        if !(1..=MAX_FIELDS).contains(&num_fields) {
            return None;
        }
        let mut fields: Vec<FieldRange> = Vec::with_capacity(num_fields);
        let mut offset = HEADER_BYTES;
        for record in header[FIELD_RECORDS_START..]
            .chunks_exact(8)
            .take(num_fields)
        {
            let field_id = read_u32(&record[..4]);
            let buckets = read_u32(&record[4..]) as usize;
            if !(1..=MAX_BUCKETS).contains(&buckets)
                || fields
                    .last()
                    .is_some_and(|last| last.geometry.field.field_id() >= field_id)
            {
                return None;
            }
            let geometry = TermBloomField {
                field: Field::from_field_id(field_id),
                buckets,
            };
            fields.push(FieldRange { geometry, offset });
            offset = offset.checked_add(geometry.encoded_len())?;
        }
        (offset == file.len()).then_some(Self { file, fields })
    }

    /// Returns true only when a validated filter proves that the exact term is absent.
    pub async fn proves_absence(&self, field: Field, term: &[u8]) -> bool {
        let Some(field_range) = self
            .fields
            .iter()
            .find(|entry| entry.geometry.field == field)
        else {
            return false;
        };
        let geometry = field_range.geometry;
        let hash = xxh3_64(term);
        let bucket = geometry.bucket(hash);
        let (page, range) = geometry.page(bucket, field_range.offset);
        let Some(bytes) = read_range(&self.file, range).await else {
            return false;
        };
        let (data, checksum) = bytes.split_at(bytes.len() - 8);
        if geometry.page_checksum(page, data).to_le_bytes() != checksum {
            return false;
        }
        let start = (bucket % BUCKETS_PER_PAGE) * BUCKET_BYTES;
        data[start..start + BUCKET_BYTES]
            .chunks_exact(4)
            .zip(SALTS)
            .any(|(word, salt)| read_u32(word) & bit(hash, salt) == 0)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    fn sample_file(segment: SegmentId, field: Field) -> Vec<u8> {
        let geometry = TermBloomField::new(field, 20_000).unwrap();
        let mut bytes = Vec::new();
        write_term_bloom_header(&mut bytes, segment, &[geometry]).unwrap();
        let mut bloom = TermBloomBuilder::new(geometry).unwrap();
        for i in 0..20_000 {
            bloom.insert(format!("indexed-{i}").as_bytes());
        }
        bloom.write(&mut bytes).unwrap();
        bytes
    }

    #[tokio::test]
    async fn test_term_bloom_membership_and_fallback() {
        let segment = SegmentId::generate_random();
        let field = Field::from_field_id(1);
        let data = sample_file(segment, field);
        let absent = b"term-never-indexed";
        let reader = TermBloomReader::open(
            FileSlice::new(Arc::new(OwnedBytes::new(data.clone()))),
            segment,
        )
        .await
        .unwrap();
        for i in 0..20_000 {
            assert!(
                !reader
                    .proves_absence(field, format!("indexed-{i}").as_bytes())
                    .await
            );
        }
        assert!(reader.proves_absence(field, absent).await);
        assert!(!reader.proves_absence(Field::from_field_id(2), absent).await);
        assert!(
            TermBloomReader::open(
                FileSlice::new(Arc::new(OwnedBytes::new(data.clone()))),
                SegmentId::generate_random()
            )
            .await
            .is_none()
        );

        let geometry = TermBloomField::new(field, 20_000).unwrap();
        let mut damaged = data;
        let (_, page) = geometry.page(geometry.bucket(xxh3_64(absent)), HEADER_BYTES);
        damaged[page.start] ^= 1;
        let reader =
            TermBloomReader::open(FileSlice::new(Arc::new(OwnedBytes::new(damaged))), segment)
                .await
                .unwrap();
        assert!(!reader.proves_absence(field, absent).await);
    }
}
