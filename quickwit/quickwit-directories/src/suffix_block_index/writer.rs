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

use tantivy_common::VInt;

use super::{
    EndingKey, HEADER_LEN, MAGIC, MAX_FILE_BYTES, MAX_TABLE_BYTES, PAGE_INDEX_BYTES, VERSION,
    invalid,
};

const TARGET_PAGE_BYTES: usize = 64 * 1024;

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
        page: Vec::with_capacity(TARGET_PAGE_BYTES),
        directory: Vec::new(),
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
        VInt(u64::from(delta)).serialize_into_vec(&mut list);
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
    directory: Vec<u8>,
}

impl<W: Write + Seek> PageWriter<W> {
    fn push(&mut self, key: EndingKey, list: &[u8]) -> io::Result<()> {
        if !self.page.is_empty()
            && self.page.len() + 5 + key.as_bytes().len() + list.len() > TARGET_PAGE_BYTES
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
        if self.directory.len() + PAGE_INDEX_BYTES > MAX_TABLE_BYTES
            || self.offset + self.page.len() > MAX_FILE_BYTES
        {
            return Err(io::Error::other("suffix block index exceeds size limit"));
        }
        self.directory.push(key.len);
        self.directory.extend_from_slice(&key.bytes);
        self.directory
            .extend_from_slice(&(self.offset as u32).to_le_bytes());
        self.directory
            .extend_from_slice(&crc32fast::hash(&self.page).to_le_bytes());
        self.output.write_all(&self.page)?;
        self.offset += self.page.len();
        self.page.clear();
        Ok(())
    }

    fn finish(mut self, term_count: usize, block_count: u32) -> io::Result<()> {
        self.flush_page()?;
        if self.offset + self.directory.len() > MAX_FILE_BYTES {
            return Err(io::Error::other("suffix block index exceeds size limit"));
        }
        self.output.write_all(&self.directory)?;
        self.output.rewind()?;
        self.output.write_all(MAGIC)?;
        self.output.write_all(&VERSION.to_le_bytes())?;
        self.output.write_all(&block_count.to_le_bytes())?;
        self.output.write_all(&(self.offset as u32).to_le_bytes())?;
        self.output.write_all(&(term_count as u64).to_le_bytes())?;
        self.output
            .write_all(&crc32fast::hash(&self.directory).to_le_bytes())?;
        self.output.flush()
    }
}
