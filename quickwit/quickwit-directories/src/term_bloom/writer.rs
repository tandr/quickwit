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

use std::fs::File;
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::Path;

use tantivy::index::SegmentId;
use tantivy::schema::Field;
use tantivy::termdict::TermDictionary;
use xxhash_rust::xxh3::{xxh3_64, xxh3_64_with_seed};

use super::{
    BUCKET_BYTES, BUCKETS_PER_PAGE, HEADER_BYTES, MAGIC, RECORD_BYTES, SALTS, bit, bucket_index,
    field_seed, filter_len, format_error, metadata_end, page_checksum,
};

const BITS_PER_TERM: u128 = 12;
const PARTITION_PAGES: usize = (16 << 20) / (BUCKETS_PER_PAGE * BUCKET_BYTES);
const SPILL_FANOUT: usize = 16;

/// Streams filters into a seekable sidecar. Unused field records stay zero.
pub struct TermBloomWriter<W> {
    output: W,
    segment: SegmentId,
    num_fields: u32,
    offset: usize,
    partition_pages: usize,
}

impl<W: Write + Seek> TermBloomWriter<W> {
    /// Starts a sidecar on an empty output, reserving the field table on disk.
    pub fn new(mut output: W, segment: SegmentId, fields: usize) -> io::Result<Self> {
        let num_fields = u32::try_from(fields).map_err(|_| format_error())?;
        let offset = metadata_end(fields).ok_or_else(format_error)?;
        output.seek(SeekFrom::Start((offset - 1) as u64))?;
        output.write_all(&[0])?;
        Ok(Self {
            output,
            segment,
            num_fields,
            offset,
            partition_pages: PARTITION_PAGES,
        })
    }

    /// Builds one field from its complete term dictionary, including terms in deleted documents.
    pub fn write_dictionary(
        &mut self,
        field: Field,
        dictionary: &TermDictionary,
        scratch: &Path,
    ) -> io::Result<()> {
        let mut stream = dictionary.stream()?;
        let hashes = std::iter::from_fn(|| stream.advance().then(|| Ok(xxh3_64(stream.key()))));
        self.write_field(field, dictionary.num_terms(), hashes, scratch)
    }

    /// Builds one field from its complete stream of dictionary hashes.
    /// The declared term count must match the stream, including for an empty dictionary.
    fn write_field(
        &mut self,
        field: Field,
        terms: usize,
        hashes: impl Iterator<Item = io::Result<u64>>,
        scratch: &Path,
    ) -> io::Result<()> {
        if field.field_id() >= self.num_fields {
            return Err(format_error());
        }
        let buckets = bucket_count(terms)?;
        let end = self
            .offset
            .checked_add(filter_len(buckets).ok_or_else(format_error)?)
            .ok_or_else(format_error)?;
        let seed = field_seed(xxh3_64(self.segment.uuid_string().as_bytes()), field);
        self.output.seek(SeekFrom::Start(self.offset as u64))?;
        let mut actual_terms = 0;
        let mut hashes = hashes.inspect(|_| actual_terms += 1);
        let pages = buckets.div_ceil(BUCKETS_PER_PAGE);
        build_partition(
            &mut self.output,
            scratch,
            self.partition_pages,
            seed,
            buckets,
            0..pages,
            &mut hashes,
        )?;
        if actual_terms != terms {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "incomplete term Bloom input",
            ));
        }
        let mut record = [0; RECORD_BYTES];
        record[..8].copy_from_slice(&(self.offset as u64).to_le_bytes());
        record[8..16].copy_from_slice(&(buckets as u64).to_le_bytes());
        let checksum = xxh3_64_with_seed(&record[..16], seed);
        record[16..].copy_from_slice(&checksum.to_le_bytes());
        let record_offset = metadata_end(field.field_id() as usize).ok_or_else(format_error)?;
        self.output.seek(SeekFrom::Start(record_offset as u64))?;
        self.output.write_all(&record)?;
        self.offset = end;
        Ok(())
    }

    /// Finalizes the header only after all field records and checksummed pages exist.
    pub fn finish(mut self) -> io::Result<W> {
        let mut header = [0; HEADER_BYTES];
        header[..8].copy_from_slice(MAGIC);
        header[8..40].copy_from_slice(self.segment.uuid_string().as_bytes());
        header[40..44].copy_from_slice(&self.num_fields.to_le_bytes());
        header[44..52].copy_from_slice(&(self.offset as u64).to_le_bytes());
        let checksum = xxh3_64(&header[..52]);
        header[52..].copy_from_slice(&checksum.to_le_bytes());
        self.output.seek(SeekFrom::Start(0))?;
        self.output.write_all(&header)?;
        self.output.flush()?;
        Ok(self.output)
    }
}

fn bucket_count(terms: usize) -> io::Result<usize> {
    let buckets = (terms as u128 * BITS_PER_TERM).div_ceil((BUCKET_BYTES * 8) as u128);
    usize::try_from(buckets).map_err(|_| format_error())
}

fn build_partition(
    output: &mut impl Write,
    scratch: &Path,
    partition_pages: usize,
    seed: u64,
    buckets: usize,
    pages: Range<usize>,
    hashes: &mut dyn Iterator<Item = io::Result<u64>>,
) -> io::Result<()> {
    if pages.len() <= partition_pages {
        return write_partition(output, seed, buckets, pages, hashes);
    }

    // Spill only hashes. Process one contiguous child at a time, keeping at most one
    // partition of Bloom bits plus small I/O buffers resident.
    let pages_per_child = pages.len().div_ceil(SPILL_FANOUT);
    let mut children: Vec<Option<BufWriter<File>>> = (0..pages.len().div_ceil(pages_per_child))
        .map(|_| None)
        .collect();
    for hash in hashes {
        let hash = hash?;
        let page = bucket_index(buckets, hash) / BUCKETS_PER_PAGE;
        let child = &mut children[(page - pages.start) / pages_per_child];
        if child.is_none() {
            *child = Some(BufWriter::new(tempfile::tempfile_in(scratch)?));
        }
        child
            .as_mut()
            .expect("initialized spill")
            .write_all(&hash.to_le_bytes())?;
    }
    for (idx, child) in children.into_iter().enumerate() {
        let start = pages.start + idx * pages_per_child;
        let range = start..(start + pages_per_child).min(pages.end);
        if let Some(child) = child {
            let mut file = child.into_inner()?;
            file.rewind()?;
            let mut reader = BufReader::new(file);
            build_partition(
                output,
                scratch,
                partition_pages,
                seed,
                buckets,
                range,
                &mut std::iter::from_fn(|| next_hash(&mut reader)),
            )?;
        } else {
            write_partition(output, seed, buckets, range, std::iter::empty())?;
        }
    }
    Ok(())
}

fn next_hash(reader: &mut BufReader<File>) -> Option<io::Result<u64>> {
    use std::io::BufRead;

    match reader.fill_buf() {
        Ok([]) => return None,
        Ok(_) => (),
        Err(error) => return Some(Err(error)),
    }
    let mut hash = [0; 8];
    Some(
        reader
            .read_exact(&mut hash)
            .map(|()| u64::from_le_bytes(hash)),
    )
}

fn write_partition(
    output: &mut impl Write,
    seed: u64,
    buckets: usize,
    pages: Range<usize>,
    hashes: impl Iterator<Item = io::Result<u64>>,
) -> io::Result<()> {
    let first_bucket = pages.start * BUCKETS_PER_PAGE;
    let last_bucket = (pages.end * BUCKETS_PER_PAGE).min(buckets);
    let num_buckets = last_bucket - first_bucket;
    let mut bits = Vec::new();
    bits.try_reserve_exact(num_buckets)
        .map_err(io::Error::other)?;
    bits.resize(num_buckets, [0u32; 8]);
    for hash in hashes {
        let hash = hash?;
        let bucket = bits
            .get_mut(bucket_index(buckets, hash) - first_bucket)
            .ok_or_else(format_error)?;
        for (lane, salt) in bucket.iter_mut().zip(SALTS) {
            *lane |= bit(hash, salt);
        }
    }
    let mut bytes = [0; BUCKETS_PER_PAGE * BUCKET_BYTES];
    for (page, page_buckets) in pages.zip(bits.chunks(BUCKETS_PER_PAGE)) {
        for (bucket, output) in page_buckets
            .iter()
            .zip(bytes.chunks_exact_mut(BUCKET_BYTES))
        {
            for (word, word_bytes) in bucket.iter().zip(output.chunks_exact_mut(4)) {
                word_bytes.copy_from_slice(&word.to_le_bytes());
            }
        }
        let data = &bytes[..page_buckets.len() * BUCKET_BYTES];
        output.write_all(data)?;
        output.write_all(&page_checksum(seed, page, data).to_le_bytes())?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use tantivy::directory::{FileSlice, OwnedBytes};

    use super::*;
    use crate::term_bloom::TermBloomReader;

    #[tokio::test]
    async fn test_term_bloom_spilled_pages_are_identical_and_checked() -> io::Result<()> {
        let scratch = tempfile::tempdir()?;
        let segment = SegmentId::generate_random();
        let field = Field::from_field_id(499);
        let empty_field = Field::from_field_id(17);
        let missing_field = Field::from_field_id(23);
        let terms = 65_536usize;
        let build = |partition_pages| -> io::Result<Vec<u8>> {
            let mut writer = TermBloomWriter::new(Cursor::new(Vec::new()), segment, 500)?;
            writer.partition_pages = partition_pages;
            let hashes = (0..terms).map(|term| Ok(xxh3_64(&term.to_le_bytes())));
            writer.write_field(field, terms, hashes, scratch.path())?;
            writer.write_field(empty_field, 0, std::iter::empty(), scratch.path())?;
            Ok(writer.finish()?.into_inner())
        };
        let in_memory = build(PARTITION_PAGES)?;
        // Force recursive spill on this small fixture, including a partial last page.
        let mut spilled = build(1)?;
        assert_eq!(in_memory, spilled);
        assert_eq!(scratch.path().read_dir()?.count(), 0);

        let open = |bytes| {
            TermBloomReader::open(
                FileSlice::new(std::sync::Arc::new(OwnedBytes::new(bytes))),
                segment,
                500,
            )
        };
        let mut reader = open(spilled.clone()).await.unwrap();
        for term in 0..terms {
            assert!(!reader.proves_absence(field, &term.to_le_bytes()).await);
        }
        assert!(reader.proves_absence(empty_field, b"absent").await);
        assert!(!reader.proves_absence(missing_field, b"absent").await);

        // Corrupt the late field record, which the reader fetches by field ID.
        spilled[metadata_end(field.field_id() as usize).unwrap()] ^= 1;
        let mut reader = open(spilled).await.unwrap();
        assert!(!reader.proves_absence(field, b"absent").await);
        let mut broken_page = in_memory.clone();
        let mut reader = open(in_memory.clone()).await.unwrap();
        assert!(reader.proves_absence(field, b"absent").await);
        let page = bucket_index(bucket_count(terms)?, xxh3_64(b"absent")) / BUCKETS_PER_PAGE;
        let page_start = metadata_end(500).unwrap() + page * (BUCKETS_PER_PAGE * BUCKET_BYTES + 8);
        broken_page[page_start] ^= 1;
        let mut reader = open(broken_page).await.unwrap();
        assert!(!reader.proves_absence(field, b"absent").await);
        assert!(
            open(in_memory[..in_memory.len() - 1].to_vec())
                .await
                .is_none()
        );
        let mut stale = in_memory;
        stale[8] ^= 1;
        assert!(open(stale).await.is_none());
        Ok(())
    }

    #[test]
    fn test_term_bloom_large_geometry_requires_no_whole_filter_allocation() -> io::Result<()> {
        let buckets = bucket_count(1 << 29)?;
        assert!(filter_len(buckets).unwrap() > 512 << 20);
        if usize::BITS >= 64 {
            let buckets = bucket_count(usize::try_from(1u64 << 40).unwrap())?;
            assert!(buckets as u64 > u64::from(u32::MAX));
            assert_eq!(bucket_index(buckets, u64::MAX), buckets - 1);
        }
        Ok(())
    }
}
