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

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Read, Seek, Write};
use std::path::{Path, PathBuf};

use quickwit_directories::suffix_block_index::{EndingKey, file_path, write_index};
use tantivy::SegmentReader;
use tantivy::schema::Field;
use tempfile::{NamedTempFile, tempfile_in};

use super::term_blocks::for_each_term_block;

const PAIRS_PER_RUN: usize = 1_000_000;
const MAX_TERMS: usize = 64 * PAIRS_PER_RUN;
type Pair = (EndingKey, u32);

pub(super) fn write_suffix_blocks(
    segment: &SegmentReader,
    field: Field,
    scratch_dir: &Path,
) -> anyhow::Result<Option<PathBuf>> {
    let inverted = segment.inverted_index(field)?;
    let dictionary = inverted.terms();
    let term_count = dictionary.num_terms();
    if term_count == 0 || term_count > MAX_TERMS {
        return Ok(None);
    }
    let block_count = u32::try_from(dictionary.num_blocks())?;
    let mut pairs = Vec::with_capacity(term_count.min(PAIRS_PER_RUN));
    let mut runs = Vec::new();
    for_each_term_block(segment, field, |block_id, term| {
        if let Some(key) = EndingKey::new(std::str::from_utf8(term)?) {
            pairs.push((key, block_id));
        }
        if pairs.len() == PAIRS_PER_RUN {
            runs.push(spill_run(scratch_dir, &mut pairs)?);
        }
        Ok(())
    })?;
    // A JSON dictionary may contain indexed values but no nonempty strings.
    if pairs.is_empty() && runs.is_empty() {
        return Ok(None);
    }

    let mut output = NamedTempFile::new_in(scratch_dir)?;
    let writer = BufWriter::new(output.as_file_mut());
    if runs.is_empty() {
        pairs.sort_unstable();
        pairs.dedup();
        write_index(writer, term_count, block_count, pairs.into_iter().map(Ok))?;
    } else {
        if !pairs.is_empty() {
            runs.push(spill_run(scratch_dir, &mut pairs)?);
        }
        write_index(writer, term_count, block_count, MergedRuns::open(runs)?)?;
    }
    let path = file_path(segment, field);
    output.persist(scratch_dir.join(&path))?;
    Ok(Some(path))
}

fn spill_run(scratch_dir: &Path, pairs: &mut Vec<Pair>) -> io::Result<BufReader<File>> {
    pairs.sort_unstable();
    pairs.dedup();
    let mut scratch_file = tempfile_in(scratch_dir)?;
    {
        let mut writer = BufWriter::new(&mut scratch_file);
        for (key, id) in pairs.drain(..) {
            let bytes = key.as_bytes();
            writer.write_all(&[bytes.len() as u8])?;
            writer.write_all(bytes)?;
            writer.write_all(&id.to_le_bytes())?;
        }
        writer.flush()?;
    }
    scratch_file.rewind()?;
    Ok(BufReader::new(scratch_file))
}

fn read_pair(reader: &mut impl Read) -> io::Result<Option<Pair>> {
    let mut len = [0];
    if reader.read(&mut len)? == 0 {
        return Ok(None);
    }
    let mut key = [0; 16];
    let data = key
        .get_mut(..len[0] as usize)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid ending key size"))?;
    reader.read_exact(data)?;
    let mut block = [0; 4];
    reader.read_exact(&mut block)?;
    Ok(Some((
        EndingKey::from_reversed(data)?,
        u32::from_le_bytes(block),
    )))
}

struct MergedRuns {
    runs: Vec<BufReader<File>>,
    heads: BinaryHeap<Reverse<(Pair, usize)>>,
}

impl MergedRuns {
    fn open(mut runs: Vec<BufReader<File>>) -> io::Result<Self> {
        let mut heads = BinaryHeap::new();
        for (run_id, run) in runs.iter_mut().enumerate() {
            if let Some(pair) = read_pair(run)? {
                heads.push(Reverse((pair, run_id)));
            }
        }
        Ok(Self { runs, heads })
    }
}

impl Iterator for MergedRuns {
    type Item = io::Result<Pair>;

    fn next(&mut self) -> Option<Self::Item> {
        let Reverse((pair, run_id)) = self.heads.pop()?;
        match read_pair(&mut self.runs[run_id]) {
            Ok(Some(next_pair)) => self.heads.push(Reverse((next_pair, run_id))),
            Ok(None) => (),
            Err(error) => return Some(Err(error)),
        }
        Some(Ok(pair))
    }
}
