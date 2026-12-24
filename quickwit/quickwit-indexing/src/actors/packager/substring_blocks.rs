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

use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

use quickwit_directories::substring_blocks::{SubstringBlockBuilder, component_path};
use tantivy::SegmentReader;
use tantivy::schema::Field;
use tempfile::NamedTempFile;

use super::term_blocks::for_each_term_block;

pub(super) fn write_substring_blocks(
    segment: &SegmentReader,
    field: Field,
    scratch_dir: &Path,
) -> anyhow::Result<Option<PathBuf>> {
    let inverted = segment.inverted_index(field)?;
    let dictionary = inverted.terms();
    let mut output = NamedTempFile::new_in(scratch_dir)?;
    let mut writer = BufWriter::new(output.as_file_mut());
    let Some(mut builder) = SubstringBlockBuilder::new(dictionary.num_blocks(), &mut writer)?
    else {
        return Ok(None);
    };
    for_each_term_block(segment, field, |block, term| {
        builder.add_term(block, term)?;
        Ok(())
    })?;
    builder.finish(field, dictionary.num_terms() as u64)?;
    writer.flush()?;
    drop(writer);
    let path = component_path(segment.segment_id(), field);
    output.persist(scratch_dir.join(&path))?;
    Ok(Some(path))
}
