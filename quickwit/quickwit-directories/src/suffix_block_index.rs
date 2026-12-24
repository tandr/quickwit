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
//! A fixed header locates the page table. Its first keys and offsets identify contiguous
//! ranges of pages ordered by reversed suffix. The table and each page have separate checksums.

mod writer;

use std::io;
use std::ops::Range;
use std::path::PathBuf;

use tantivy::SegmentReader;
use tantivy::directory::FileSlice;
use tantivy::schema::Field;
use tantivy_common::{HasLen, VInt};

pub use self::writer::write_index;

const MAGIC: &[u8; 4] = b"QWSF";
const VERSION: u32 = 1;
const HEADER_LEN: usize = 28;
const KEY_BYTES: usize = 16;
const PAGE_INDEX_BYTES: usize = 1 + KEY_BYTES + 8;
const MAX_TABLE_BYTES: usize = 1024 * 1024;
const MAX_FILE_BYTES: usize = 512 * 1024 * 1024;
const MAX_QUERY_BYTES: usize = 8 * 1024 * 1024;
const MAX_QUERY_BLOCKS: usize = 2 * 1024 * 1024;

/// A reversed ending of at most four Unicode scalar values, in UTF-8 byte order.
#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
pub struct EndingKey {
    bytes: [u8; KEY_BYTES],
    len: u8,
}

impl EndingKey {
    /// Returns the reversed ending of a nonempty string.
    pub fn new(text: &str) -> Option<Self> {
        let mut bytes = [0; KEY_BYTES];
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
        let text = std::str::from_utf8(key).map_err(|_| invalid())?;
        if text.is_empty() || text.chars().take(5).count() > 4 {
            return Err(invalid());
        }
        let mut bytes = [0; KEY_BYTES];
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
        "{}.suffix-blocks-{}.v1",
        segment.segment_id().uuid_string(),
        field.field_id()
    ))
}

struct Header {
    block_count: u32,
    directory_offset: usize,
    term_count: u64,
    directory_crc: u32,
}

struct PageIndex {
    first: EndingKey,
    offset: usize,
    crc: u32,
}

/// Reads candidate blocks for one literal suffix. Over-budget selections allow the caller
/// to use ordinary dictionary traversal. Invalid and incompatible files return errors.
pub async fn candidate_blocks(
    file: &FileSlice,
    suffix: &str,
    term_count: usize,
    block_count: usize,
) -> io::Result<Option<Vec<u32>>> {
    let Some(needle) = EndingKey::new(suffix) else {
        return Ok(None);
    };
    if file.len() < HEADER_LEN || file.len() > MAX_FILE_BYTES {
        return Err(invalid());
    }
    let header_bytes = file.read_bytes_slice_async(0..HEADER_LEN).await?;
    let header = Header::parse(&header_bytes, file.len())?;
    if header.term_count != term_count as u64 || header.block_count as usize != block_count {
        return Err(invalid());
    }
    let table = file
        .read_bytes_slice_async(header.directory_offset..file.len())
        .await?;
    if table.len() != file.len() - header.directory_offset {
        return Err(invalid());
    }
    let pages = parse_table(&table, &header)?;
    let selection = page_selection(&pages, needle.as_bytes());
    if selection.is_empty() {
        return Ok(Some(Vec::new()));
    }
    let page_end = |id: usize| {
        pages
            .get(id)
            .map_or(header.directory_offset, |page| page.offset)
    };
    let read_start = pages[selection.start].offset;
    let read_end = page_end(selection.end);
    if read_end - read_start > MAX_QUERY_BYTES {
        return Ok(None);
    }
    let data = file.read_bytes_slice_async(read_start..read_end).await?;
    if data.len() != read_end - read_start {
        return Err(invalid());
    }
    let mut blocks = Vec::new();
    for id in selection {
        let page = &pages[id];
        let bytes = &data[page.offset - read_start..page_end(id + 1) - read_start];
        if !select_page(bytes, page, needle, header.block_count, &mut blocks)? {
            return Ok(None);
        }
    }
    blocks.sort_unstable();
    blocks.dedup();
    Ok(Some(blocks))
}

impl Header {
    fn parse(bytes: &[u8], file_len: usize) -> io::Result<Self> {
        if bytes.len() != HEADER_LEN || &bytes[..4] != MAGIC || read_u32(bytes, 4) != VERSION {
            return Err(invalid());
        }
        let directory_offset = read_u32(bytes, 12) as usize;
        if !(HEADER_LEN..=file_len).contains(&directory_offset)
            || file_len - directory_offset > MAX_TABLE_BYTES
        {
            return Err(invalid());
        }
        Ok(Self {
            block_count: read_u32(bytes, 8),
            directory_offset,
            term_count: u64::from_le_bytes(bytes[16..24].try_into().unwrap()),
            directory_crc: read_u32(bytes, 24),
        })
    }
}

fn parse_table(bytes: &[u8], header: &Header) -> io::Result<Vec<PageIndex>> {
    if bytes.len() % PAGE_INDEX_BYTES != 0 || crc32fast::hash(bytes) != header.directory_crc {
        return Err(invalid());
    }
    let mut pages: Vec<PageIndex> = Vec::with_capacity(bytes.len() / PAGE_INDEX_BYTES);
    for row in bytes.chunks_exact(PAGE_INDEX_BYTES) {
        let len = row[0] as usize;
        if len > KEY_BYTES {
            return Err(invalid());
        }
        let first = EndingKey::from_reversed(&row[1..1 + len])?;
        let offset = read_u32(row, 1 + KEY_BYTES) as usize;
        if offset >= header.directory_offset
            || pages
                .last()
                .is_some_and(|page| page.first >= first || page.offset >= offset)
            || (pages.is_empty() && offset != HEADER_LEN)
        {
            return Err(invalid());
        }
        pages.push(PageIndex {
            first,
            offset,
            crc: read_u32(row, 5 + KEY_BYTES),
        });
    }
    if pages.is_empty() && (header.directory_offset != HEADER_LEN || header.term_count > 1) {
        return Err(invalid());
    }
    Ok(pages)
}

fn page_selection(pages: &[PageIndex], needle: &[u8]) -> Range<usize> {
    let start = pages
        .partition_point(|page| page.first.as_bytes() <= needle)
        .saturating_sub(1);
    let end = pages.partition_point(|page| {
        let key = page.first.as_bytes();
        key < needle || key.starts_with(needle)
    });
    start..end
}

fn select_page(
    mut bytes: &[u8],
    page: &PageIndex,
    needle: EndingKey,
    block_count: u32,
    blocks: &mut Vec<u32>,
) -> io::Result<bool> {
    if crc32fast::hash(bytes) != page.crc {
        return Err(invalid());
    }
    let mut previous = None;
    while let Some((&len, remaining)) = bytes.split_first() {
        let len = len as usize;
        let key_bytes = remaining.get(..len).ok_or_else(invalid)?;
        let key = EndingKey::from_reversed(key_bytes)?;
        let remaining = &remaining[len..];
        if previous.is_some_and(|prior| prior >= key) || (previous.is_none() && key != page.first) {
            return Err(invalid());
        }
        let list_len =
            u32::from_le_bytes(remaining.get(..4).ok_or_else(invalid)?.try_into().unwrap())
                as usize;
        if list_len == 0 || list_len > remaining.len() - 4 {
            return Err(invalid());
        }
        if key_bytes.starts_with(needle.as_bytes())
            && !append_blocks(&remaining[4..4 + list_len], block_count, blocks)?
        {
            return Ok(false);
        }
        previous = Some(key);
        bytes = &remaining[4 + list_len..];
    }
    Ok(true)
}

fn append_blocks(mut bytes: &[u8], block_count: u32, blocks: &mut Vec<u32>) -> io::Result<bool> {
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
        if blocks.len() == MAX_QUERY_BLOCKS {
            return Ok(false);
        }
        blocks.push(block);
        previous = Some(block);
    }
    Ok(true)
}

fn read_u32(bytes: &[u8], start: usize) -> u32 {
    u32::from_le_bytes(bytes[start..start + 4].try_into().unwrap())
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
            candidate_blocks(&FileSlice::from(damaged), ".com", 70_005, 70_001)
                .await
                .is_err()
        );
        Ok(())
    }
}
