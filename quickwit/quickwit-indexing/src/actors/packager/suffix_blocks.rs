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
use std::collections::{BinaryHeap, VecDeque};
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};

use quickwit_directories::suffix_block_index::{EndingKey, file_path, write_index};
use tantivy::SegmentReader;
use tantivy::schema::Field;
use tempfile::{NamedTempFile, TempPath};

use super::term_blocks::for_each_term_block;

const PAIRS_PER_RUN: usize = 1_000_000;
const MERGE_FAN_IN: usize = 64;
type Pair = (EndingKey, u32);

pub(super) fn write_suffix_blocks(
    segment: &SegmentReader,
    field: Field,
    scratch_dir: &Path,
) -> anyhow::Result<Option<PathBuf>> {
    let inverted = segment.inverted_index(field)?;
    let dictionary = inverted.terms();
    let term_count = dictionary.num_terms();
    if term_count == 0 {
        return Ok(None);
    }
    let block_count = u32::try_from(dictionary.num_blocks())?;
    let mut pairs = Vec::with_capacity(term_count.min(PAIRS_PER_RUN));
    let mut runs = VecDeque::new();
    for_each_term_block(segment, field, |block_id, term| {
        if let Some(key) = EndingKey::new(std::str::from_utf8(term)?) {
            pairs.push((key, block_id));
        }
        if pairs.len() == PAIRS_PER_RUN {
            runs.push_back(spill_run(scratch_dir, &mut pairs)?);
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
            runs.push_back(spill_run(scratch_dir, &mut pairs)?);
        }
        reduce_runs(scratch_dir, &mut runs, MERGE_FAN_IN)?;
        write_index(writer, term_count, block_count, MergedRuns::open(&runs)?)?;
    }
    let path = file_path(segment, field);
    output.persist(scratch_dir.join(&path))?;
    Ok(Some(path))
}

fn spill_run(scratch_dir: &Path, pairs: &mut Vec<Pair>) -> io::Result<TempPath> {
    pairs.sort_unstable();
    write_run(scratch_dir, pairs.drain(..).map(Ok))
}

fn write_run(
    scratch_dir: &Path,
    pairs: impl IntoIterator<Item = io::Result<Pair>>,
) -> io::Result<TempPath> {
    let mut scratch_file = NamedTempFile::new_in(scratch_dir)?;
    {
        let mut writer = BufWriter::new(scratch_file.as_file_mut());
        let mut previous = None;
        for pair in pairs {
            let (key, id) = pair?;
            if previous == Some((key, id)) {
                continue;
            }
            let bytes = key.as_bytes();
            writer.write_all(&[bytes.len() as u8])?;
            writer.write_all(bytes)?;
            writer.write_all(&id.to_le_bytes())?;
            previous = Some((key, id));
        }
        writer.flush()?;
    }
    Ok(scratch_file.into_temp_path())
}

fn reduce_runs(scratch_dir: &Path, runs: &mut VecDeque<TempPath>, fan_in: usize) -> io::Result<()> {
    assert!(fan_in >= 2);
    while runs.len() > fan_in {
        // Merge only as many inputs as needed. Push the result behind smaller runs so it
        // is not read again while another full group can be merged.
        let count = fan_in.min(runs.len() - fan_in + 1);
        let inputs: Vec<_> = runs.drain(..count).collect();
        let merged = write_run(scratch_dir, MergedRuns::open(&inputs)?)?;
        runs.push_back(merged);
    }
    Ok(())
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
    fn open<'a>(paths: impl IntoIterator<Item = &'a TempPath>) -> io::Result<Self> {
        let mut runs = Vec::new();
        let mut heads = BinaryHeap::new();
        for path in paths {
            let mut reader = BufReader::new(File::open(path)?);
            if let Some(pair) = read_pair(&mut reader)? {
                heads.push(Reverse((pair, runs.len())));
                runs.push(reader);
            }
        }
        Ok(Self { runs, heads })
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::*;

    #[test]
    fn test_suffix_block_index_spills_beyond_merge_fan_in() -> io::Result<()> {
        let scratch = tempfile::tempdir()?;
        let keys = ["com", "xcccom", "𐍈ébc", "bbébc"].map(|term| EndingKey::new(term).unwrap());
        let mut pairs: Vec<_> = (0..83)
            .rev()
            .map(|i| (keys[i % 4], ((i / 4) % 9) as u32))
            .collect();
        let term_count = pairs.len();
        let mut runs = VecDeque::new();
        for chunk in pairs.chunks(2) {
            runs.push_back(spill_run(scratch.path(), &mut chunk.to_vec())?);
        }
        let fan_in = 3;
        assert!(runs.len() > fan_in * fan_in);
        reduce_runs(scratch.path(), &mut runs, fan_in)?;
        assert!(runs.len() <= fan_in);
        assert_eq!(scratch.path().read_dir()?.count(), runs.len());

        let mut actual = Cursor::new(Vec::new());
        write_index(&mut actual, term_count, 9, MergedRuns::open(&runs)?)?;
        drop(runs);
        assert_eq!(scratch.path().read_dir()?.count(), 0);

        pairs.sort_unstable();
        let mut expected = Cursor::new(Vec::new());
        write_index(&mut expected, term_count, 9, pairs.into_iter().map(Ok))?;
        assert_eq!(actual.into_inner(), expected.into_inner());
        Ok(())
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
