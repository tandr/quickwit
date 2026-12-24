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

use std::io::{self, Seek, Write};

use tantivy_common::serialize_vint_u32;
use tempfile::{SpooledTempFile, spooled_tempfile};

use super::{
    ENDING_KEY_BYTES, EndingKey, HEADER_LEN, MAGIC, PAGE_BYTES, PAGE_INDEX_BYTES, VERSION,
    checked_crc, invalid,
};

const ENTRY_HEADER_BYTES: usize = 5;
const PAGE_TABLE_BUFFER_BYTES: usize = 64 * 1024;

/// Writes a new suffix block index with the supplied dictionary counts.
/// Entries must arrive in ascending key/block order. Repeated entries are ignored.
pub fn write_index(
    mut output: impl Write + Seek,
    term_count: usize,
    block_count: u32,
    entries: impl IntoIterator<Item = io::Result<(EndingKey, u32)>>,
) -> io::Result<()> {
    output.write_all(&[0; HEADER_LEN])?;
    let mut writer = PageWriter {
        output,
        offset: HEADER_LEN,
        first: None,
        page: Vec::with_capacity(PAGE_BYTES),
        directory: spooled_tempfile(PAGE_TABLE_BUFFER_BYTES),
        page_count: 0,
    };
    let mut previous: Option<(EndingKey, u32)> = None;
    let mut list = Vec::new();
    for pair in entries {
        let (key, id) = pair?;
        if id >= block_count || previous.is_some_and(|prior| prior > (key, id)) {
            return Err(invalid());
        }
        let delta = match previous {
            Some((prior, last)) if prior == key => {
                if last == id {
                    continue;
                }
                id - last
            }
            Some((prior, _)) => {
                writer.push(prior, &list)?;
                list.clear();
                id
            }
            None => id,
        };
        let mut encoded = [0; 8];
        let bytes = serialize_vint_u32(delta, &mut encoded);
        if ENTRY_HEADER_BYTES + key.as_bytes().len() + list.len() + bytes.len() > PAGE_BYTES {
            // Continue a long block list in the next page, with a new absolute first ID.
            writer.push(key, &list)?;
            writer.flush_page()?;
            list.clear();
            list.extend_from_slice(serialize_vint_u32(id, &mut encoded));
        } else {
            list.extend_from_slice(bytes);
        }
        previous = Some((key, id));
    }
    if let Some((key, _)) = previous {
        writer.push(key, &list)?;
    }
    writer.finish(term_count, block_count)
}

struct PageWriter<W> {
    output: W,
    offset: usize,
    first: Option<EndingKey>,
    page: Vec<u8>,
    directory: SpooledTempFile,
    page_count: usize,
}

impl<W: Write + Seek> PageWriter<W> {
    fn push(&mut self, key: EndingKey, list: &[u8]) -> io::Result<()> {
        if !self.page.is_empty()
            && self.page.len() + ENTRY_HEADER_BYTES + key.as_bytes().len() + list.len() > PAGE_BYTES
        {
            self.flush_page()?;
        }
        self.first.get_or_insert(key);
        self.page.push(key.len);
        self.page.extend_from_slice(key.as_bytes());
        self.page
            .extend_from_slice(&(list.len() as u32).to_le_bytes());
        self.page.extend_from_slice(list);
        Ok(())
    }

    fn flush_page(&mut self) -> io::Result<()> {
        let Some(key) = self.first.take() else {
            return Ok(());
        };
        let mut row = [0; PAGE_INDEX_BYTES];
        row[0] = key.len;
        row[1..=ENDING_KEY_BYTES].copy_from_slice(&key.bytes);
        row[17..25].copy_from_slice(&(self.offset as u64).to_le_bytes());
        row[25..29].copy_from_slice(&(self.page.len() as u32).to_le_bytes());
        row[29..33].copy_from_slice(&crc32fast::hash(&self.page).to_le_bytes());
        let row_crc = checked_crc(&row[..33], self.page_count as u64);
        row[33..37].copy_from_slice(&row_crc.to_le_bytes());
        self.directory.write_all(&row)?;
        self.output.write_all(&self.page)?;
        self.offset = self
            .offset
            .checked_add(self.page.len())
            .ok_or_else(invalid)?;
        self.page_count = self.page_count.checked_add(1).ok_or_else(invalid)?;
        self.page.clear();
        Ok(())
    }

    fn finish(mut self, term_count: usize, block_count: u32) -> io::Result<()> {
        self.flush_page()?;
        self.directory.rewind()?;
        io::copy(&mut self.directory, &mut self.output)?;
        self.output.rewind()?;
        let mut header = [0; HEADER_LEN];
        header[..4].copy_from_slice(MAGIC);
        header[4..8].copy_from_slice(&VERSION.to_le_bytes());
        header[8..12].copy_from_slice(&block_count.to_le_bytes());
        header[12..20].copy_from_slice(&(self.offset as u64).to_le_bytes());
        header[20..28].copy_from_slice(&(term_count as u64).to_le_bytes());
        header[28..36].copy_from_slice(&(self.page_count as u64).to_le_bytes());
        let header_crc = crc32fast::hash(&header[..36]);
        header[36..].copy_from_slice(&header_crc.to_le_bytes());
        self.output.write_all(&header)?;
        self.output.flush()
    }
}
