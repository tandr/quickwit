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

//! Range-readable suffix-to-block indexes for bundled term dictionaries.
//!
//! A fixed header locates the page table, which is searched by reversed suffix. The table
//! rows are checked independently so lookups need only fetch the rows they use. Long
//! block lists continue across data pages, each with its own checksum.
//! The header contains the magic, version, block count, directory offset, term count,
//! page count and CRC. A table row contains a padded first key, its data page's offset,
//! length and CRC, followed by a CRC that binds the row to its table position.

mod writer;

use std::collections::BTreeMap;
use std::io;
use std::ops::Range;
use std::path::PathBuf;

use futures::StreamExt;
use tantivy::SegmentReader;
use tantivy::directory::{FileHandle, FileSlice, OwnedBytes};
use tantivy::schema::Field;
use tantivy_common::{HasLen, VInt};

pub use self::writer::write_index;

const MAGIC: &[u8; 4] = b"QWSF";
const VERSION: u32 = 2;
const HEADER_LEN: usize = 40;
const ENDING_KEY_BYTES: usize = 16;
const PAGE_INDEX_BYTES: usize = 37;
const PAGE_BYTES: usize = 64 * 1024;
const TABLE_ROWS_PER_READ: usize = 128;
const PAGES_PER_READ: usize = 16;
const BLOCK_WORDS_PER_CHUNK: usize = 16;
const BLOCKS_PER_CHUNK: u32 = (64 * BLOCK_WORDS_PER_CHUNK) as u32;

/// A reversed ending of at most four Unicode scalar values, in UTF-8 byte order.
#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
pub struct EndingKey {
    bytes: [u8; ENDING_KEY_BYTES],
    len: u8,
}

impl EndingKey {
    /// Returns the reversed ending of a nonempty string.
    pub fn new(text: &str) -> Option<Self> {
        let mut bytes = [0; ENDING_KEY_BYTES];
        let mut len = 0;
        for scalar in text.chars().rev().take(4) {
            len += scalar.encode_utf8(&mut bytes[len..]).len();
        }
        (len != 0).then_some(Self {
            bytes,
            len: len as u8,
        })
    }

    /// Opens a reversed ending encoded as UTF-8.
    pub fn from_reversed(key: &[u8]) -> io::Result<Self> {
        if key.len() > ENDING_KEY_BYTES {
            return Err(invalid());
        }
        let text = std::str::from_utf8(key).map_err(|_| invalid())?;
        if text.is_empty() || text.chars().take(5).count() > 4 {
            return Err(invalid());
        }
        let mut bytes = [0; ENDING_KEY_BYTES];
        bytes[..key.len()].copy_from_slice(key);
        Ok(Self {
            bytes,
            len: key.len() as u8,
        })
    }

    /// The reversed ending bytes.
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes[..self.len as usize]
    }
}

/// Filename bound to the segment and the field ID in its schema.
pub fn file_path(segment: &SegmentReader, field: Field) -> PathBuf {
    PathBuf::from(format!(
        "{}.suffix-blocks-{}.v{VERSION}",
        segment.segment_id().uuid_string(),
        field.field_id()
    ))
}

struct Header {
    block_count: u32,
    directory_offset: usize,
    term_count: u64,
    page_count: usize,
}

struct PageIndex {
    first: EndingKey,
    range: Range<usize>,
    crc: u32,
}

/// Reads candidate blocks for one literal suffix. Invalid and incompatible files return errors.
pub async fn candidate_blocks(
    file: &FileSlice,
    suffix: &str,
    term_count: usize,
    block_count: usize,
) -> io::Result<Option<Vec<u32>>> {
    let Some(needle) = EndingKey::new(suffix) else {
        return Ok(None);
    };
    if file.len() < HEADER_LEN {
        return Err(invalid());
    }
    let header_bytes = read_range(file, 0..HEADER_LEN).await?;
    let header = Header::parse(&header_bytes, file.len())?;
    if header.term_count != term_count as u64 || header.block_count as usize != block_count {
        return Err(invalid());
    }
    let mut table = PageTable {
        file,
        header,
        loaded: None,
    };
    let pages = table.select_pages(needle.as_bytes()).await?;
    Ok(Some(read_blocks(&mut table, pages, needle).await?))
}

async fn read_blocks(
    table: &mut PageTable<'_>,
    pages: Range<usize>,
    needle: EndingKey,
) -> io::Result<Vec<u32>> {
    let mut blocks = BlockSet::default();
    let mut previous_key = None;
    let mut previous_end = None;
    let mut page_id = pages.start;
    while page_id < pages.end {
        let next = pages.end.min(page_id + PAGES_PER_READ);
        let range_start = table.get(page_id).await?.range.start;
        let range_end = table.get(next - 1).await?.range.end;
        let max_read_bytes = PAGES_PER_READ * PAGE_BYTES;
        if previous_end.is_some_and(|end| end != range_start)
            || range_end <= range_start
            || range_end - range_start > max_read_bytes
        {
            return Err(invalid());
        }
        let data = read_range(table.file, range_start..range_end).await?;
        let mut offset = range_start;
        while page_id < next {
            let page = table.get(page_id).await?;
            if page.range.start != offset || page.range.end > range_end {
                return Err(invalid());
            }
            let bytes = &data[page.range.start - range_start..page.range.end - range_start];
            select_page(
                bytes,
                &page,
                needle,
                table.header.block_count,
                &mut previous_key,
                &mut blocks,
            )?;
            offset = page.range.end;
            page_id += 1;
        }
        previous_end = Some(range_end);
        if page_id < pages.end {
            tokio::task::yield_now().await;
        }
    }
    blocks.into_sorted_vec()
}

impl Header {
    fn parse(bytes: &[u8], file_len: usize) -> io::Result<Self> {
        if bytes.len() != HEADER_LEN
            || &bytes[..4] != MAGIC
            || read_u32(bytes, 4) != VERSION
            || crc32fast::hash(&bytes[..36]) != read_u32(bytes, 36)
        {
            return Err(invalid());
        }
        let directory_offset = usize::try_from(read_u64(bytes, 12)).map_err(|_| invalid())?;
        if !(HEADER_LEN..=file_len).contains(&directory_offset) {
            return Err(invalid());
        }
        let directory_len = file_len - directory_offset;
        let data_len = directory_offset - HEADER_LEN;
        let term_count = read_u64(bytes, 20);
        let page_count = usize::try_from(read_u64(bytes, 28)).map_err(|_| invalid())?;
        if page_count.checked_mul(PAGE_INDEX_BYTES) != Some(directory_len)
            || !(data_len.div_ceil(PAGE_BYTES)..=data_len).contains(&page_count)
            || (page_count == 0 && term_count > 1)
        {
            return Err(invalid());
        }
        Ok(Self {
            block_count: read_u32(bytes, 8),
            directory_offset,
            term_count,
            page_count,
        })
    }
}

impl PageIndex {
    fn parse(row: &[u8], number: usize, header: &Header) -> io::Result<Self> {
        let len = row[0] as usize;
        if len > ENDING_KEY_BYTES || checked_crc(&row[..33], number as u64) != read_u32(row, 33) {
            return Err(invalid());
        }
        let first = EndingKey::from_reversed(&row[1..1 + len])?;
        let offset = usize::try_from(read_u64(row, 17)).map_err(|_| invalid())?;
        let length = read_u32(row, 25) as usize;
        let end = offset.checked_add(length).ok_or_else(invalid)?;
        if offset < HEADER_LEN
            || length == 0
            || length > PAGE_BYTES
            || end > header.directory_offset
            || (number == 0 && offset != HEADER_LEN)
            || (number + 1 == header.page_count && end != header.directory_offset)
        {
            return Err(invalid());
        }
        Ok(Self {
            first,
            range: offset..end,
            crc: read_u32(row, 29),
        })
    }
}

struct PageTable<'a> {
    file: &'a FileSlice,
    header: Header,
    loaded: Option<(Range<usize>, OwnedBytes)>,
}

impl PageTable<'_> {
    async fn select_pages(&mut self, needle: &[u8]) -> io::Result<Range<usize>> {
        // The predecessor may end in the matching prefix. Use a strict lower bound so
        // continuations of a single oversized key are all included.
        let start = self
            .partition_point(|first| first < needle)
            .await?
            .saturating_sub(1);
        let end = self
            .partition_point(|first| first < needle || first.starts_with(needle))
            .await?;
        Ok(start..end)
    }

    async fn get(&mut self, number: usize) -> io::Result<PageIndex> {
        if number >= self.header.page_count {
            return Err(invalid());
        }
        if !self
            .loaded
            .as_ref()
            .is_some_and(|(rows, _)| rows.contains(&number))
        {
            let start = number / TABLE_ROWS_PER_READ * TABLE_ROWS_PER_READ;
            let end = (start + TABLE_ROWS_PER_READ).min(self.header.page_count);
            let offset = self.header.directory_offset;
            let bytes = read_range(
                self.file,
                offset + start * PAGE_INDEX_BYTES..offset + end * PAGE_INDEX_BYTES,
            )
            .await?;
            self.loaded = Some((start..end, bytes));
        }
        let (rows, bytes) = self.loaded.as_ref().unwrap();
        let row_offset = (number - rows.start) * PAGE_INDEX_BYTES;
        PageIndex::parse(
            &bytes[row_offset..row_offset + PAGE_INDEX_BYTES],
            number,
            &self.header,
        )
    }

    async fn partition_point(&mut self, before: impl Fn(&[u8]) -> bool) -> io::Result<usize> {
        let (mut low, mut high) = (0, self.header.page_count);
        while low < high {
            let middle = low + (high - low) / 2;
            if before(self.get(middle).await?.first.as_bytes()) {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        Ok(low)
    }
}

async fn read_range(file: &FileSlice, range: Range<usize>) -> io::Result<OwnedBytes> {
    let expected = range.len();
    // Stream bounded ranges without retaining all pages in the split's warmup cache.
    let mut stream = file.stream_ranges(Box::new(std::iter::once(range)));
    let bytes = stream.next().await.ok_or_else(invalid)??;
    if bytes.len() != expected {
        return Err(invalid());
    }
    Ok(bytes)
}

fn select_page(
    mut bytes: &[u8],
    page: &PageIndex,
    needle: EndingKey,
    block_count: u32,
    previous_key: &mut Option<EndingKey>,
    blocks: &mut BlockSet,
) -> io::Result<()> {
    if crc32fast::hash(bytes) != page.crc {
        return Err(invalid());
    }
    let mut previous = None;
    while let Some((&len, remaining)) = bytes.split_first() {
        let len = len as usize;
        let key_bytes = remaining.get(..len).ok_or_else(invalid)?;
        let key = EndingKey::from_reversed(key_bytes)?;
        let remaining = &remaining[len..];
        if previous.is_some_and(|prior| prior >= key)
            || (previous.is_none()
                && (key != page.first || previous_key.is_some_and(|prior| prior > key)))
        {
            return Err(invalid());
        }
        let list_len =
            u32::from_le_bytes(remaining.get(..4).ok_or_else(invalid)?.try_into().unwrap())
                as usize;
        if list_len == 0 || list_len > remaining.len() - 4 {
            return Err(invalid());
        }
        if key_bytes.starts_with(needle.as_bytes()) {
            append_blocks(&remaining[4..4 + list_len], block_count, blocks)?;
        }
        previous = Some(key);
        bytes = &remaining[4 + list_len..];
    }
    *previous_key = previous;
    Ok(())
}

fn append_blocks(mut bytes: &[u8], block_count: u32, blocks: &mut BlockSet) -> io::Result<()> {
    let mut previous: Option<u32> = None;
    while !bytes.is_empty() {
        // Tantivy VInt uses the high bit as the stop marker. Limit its decoder to
        // the five bytes needed for a u32 before handing it untrusted data.
        if !bytes.iter().take(5).any(|byte| byte & 0x80 != 0) {
            return Err(invalid());
        }
        let delta = u32::try_from(VInt::deserialize_u64(&mut bytes)?).map_err(|_| invalid())?;
        let block = match previous {
            None => delta,
            Some(last) if delta > 0 => last.checked_add(delta).ok_or_else(invalid)?,
            _ => return Err(invalid()),
        };
        if block >= block_count {
            return Err(invalid());
        }
        blocks.insert(block);
        previous = Some(block);
    }
    Ok(())
}

#[derive(Default)]
struct BlockSet {
    chunks: BTreeMap<u32, [u64; BLOCK_WORDS_PER_CHUNK]>,
    len: usize,
}

impl BlockSet {
    fn insert(&mut self, block: u32) {
        let chunk = self.chunks.entry(block / BLOCKS_PER_CHUNK).or_default();
        let relative = block % BLOCKS_PER_CHUNK;
        let word = &mut chunk[(relative / 64) as usize];
        let bit = 1 << (relative % 64);
        self.len += usize::from(*word & bit == 0);
        *word |= bit;
    }

    fn into_sorted_vec(self) -> io::Result<Vec<u32>> {
        let mut blocks = Vec::new();
        blocks
            .try_reserve_exact(self.len)
            .map_err(io::Error::other)?;
        for (index, chunk) in self.chunks {
            for (offset, mut word) in chunk.into_iter().enumerate() {
                let base = index * BLOCKS_PER_CHUNK + offset as u32 * 64;
                while word != 0 {
                    blocks.push(base + word.trailing_zeros());
                    word &= word - 1;
                }
            }
        }
        Ok(blocks)
    }
}

fn read_u32(bytes: &[u8], start: usize) -> u32 {
    u32::from_le_bytes(bytes[start..start + 4].try_into().unwrap())
}

fn read_u64(bytes: &[u8], start: usize) -> u64 {
    u64::from_le_bytes(bytes[start..start + 8].try_into().unwrap())
}

fn checked_crc(bytes: &[u8], row: u64) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&row.to_le_bytes());
    hasher.update(bytes);
    hasher.finalize()
}

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid suffix block index")
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::*;

    #[tokio::test]
    async fn test_suffix_block_index_round_trip() -> io::Result<()> {
        let mut pairs: Vec<_> = (0..70_000)
            .map(|id| (EndingKey::new(".com").unwrap(), id))
            .collect();
        for (term, id) in [
            ("com", 1),
            (".com", 1),
            ("xcom", 70_000),
            ("xé", 18),
            ("año🙂", 19),
        ] {
            pairs.push((EndingKey::new(term).unwrap(), id));
        }
        pairs.sort_unstable();
        let mut bytes = Cursor::new(Vec::new());
        write_index(&mut bytes, 70_005, 70_001, pairs.into_iter().map(Ok))?;
        let bytes = bytes.into_inner();
        let file = FileSlice::from(bytes.clone());
        assert_eq!(
            candidate_blocks(&file, "com", 70_005, 70_001).await?,
            Some((0..70_001).collect())
        );
        assert_eq!(
            candidate_blocks(&file, "host.com", 70_005, 70_001).await?,
            Some((0..70_000).collect())
        );
        assert_eq!(
            candidate_blocks(&file, "xcom", 70_005, 70_001).await?,
            Some(vec![70_000])
        );
        assert_eq!(
            candidate_blocks(&file, "é", 70_005, 70_001).await?,
            Some(vec![18])
        );
        assert_eq!(
            candidate_blocks(&file, "año🙂", 70_005, 70_001).await?,
            Some(vec![19])
        );
        assert_eq!(
            candidate_blocks(&file, "missing", 70_005, 70_001).await?,
            Some(vec![])
        );
        assert!(
            candidate_blocks(&file, "com", 70_005, 70_000)
                .await
                .is_err()
        );
        let mut damaged = bytes;
        damaged[HEADER_LEN + 10] ^= 1;
        assert!(
            candidate_blocks(&FileSlice::from(damaged.clone()), ".com", 70_005, 70_001)
                .await
                .is_err()
        );
        damaged.truncate(damaged.len() - PAGE_INDEX_BYTES);
        assert!(
            candidate_blocks(&FileSlice::from(damaged), ".com", 70_005, 70_001)
                .await
                .is_err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_suffix_block_index_reads_large_prefix_and_deduplicates() -> io::Result<()> {
        let mut keys: Vec<_> = (0..160)
            .map(|value| EndingKey::new(&format!("{value:03}x")).unwrap())
            .collect();
        keys.sort_unstable();
        let block_count = 54_000;
        let term_count = keys.len() * block_count as usize;
        let entries = keys
            .into_iter()
            .flat_map(|key| (0..block_count).map(move |block| Ok((key, block))));
        let mut output = Cursor::new(Vec::new());
        write_index(&mut output, term_count, block_count, entries)?;
        let file = FileSlice::from(output.into_inner());
        assert!(file.len() > 8 * 1024 * 1024);
        assert_eq!(
            candidate_blocks(&file, "x", term_count, block_count as usize).await?,
            Some((0..block_count).collect())
        );
        Ok(())
    }

    #[test]
    #[cfg(target_pointer_width = "64")]
    fn test_suffix_block_index_accepts_large_offsets_and_tables() -> io::Result<()> {
        let directory_offset = 5usize << 30;
        let page_count: usize = 100_000;
        let mut header = [0; HEADER_LEN];
        header[..4].copy_from_slice(MAGIC);
        header[4..8].copy_from_slice(&VERSION.to_le_bytes());
        header[8..12].copy_from_slice(&1u32.to_le_bytes());
        header[12..20].copy_from_slice(&(directory_offset as u64).to_le_bytes());
        header[20..28].copy_from_slice(&100_000_000u64.to_le_bytes());
        header[28..36].copy_from_slice(&(page_count as u64).to_le_bytes());
        let checksum = crc32fast::hash(&header[..36]);
        header[36..].copy_from_slice(&checksum.to_le_bytes());
        let header = Header::parse(&header, directory_offset + page_count * PAGE_INDEX_BYTES)?;
        assert_eq!(header.directory_offset, directory_offset);
        assert_eq!(header.page_count, page_count);

        let mut row = [0; PAGE_INDEX_BYTES];
        row[0] = 1;
        row[1] = b'x';
        row[17..25].copy_from_slice(&((directory_offset - PAGE_BYTES) as u64).to_le_bytes());
        row[25..29].copy_from_slice(&(PAGE_BYTES as u32).to_le_bytes());
        let checksum = checked_crc(&row[..33], (page_count - 1) as u64);
        row[33..].copy_from_slice(&checksum.to_le_bytes());
        let page = PageIndex::parse(&row, page_count - 1, &header)?;
        assert_eq!(page.range, directory_offset - PAGE_BYTES..directory_offset);
        assert!(PageIndex::parse(&row, page_count - 2, &header).is_err());
        Ok(())
    }
}
