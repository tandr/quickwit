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

use std::collections::BTreeSet;
use std::io::BufWriter;
use std::path::{Path, PathBuf};

use quickwit_directories::term_bloom::{TermBloomWriter, term_bloom_path};
use tantivy::SegmentReader;
use tantivy::schema::FieldType;

/// Write one optional helper for the packaged segment's own schema and dictionaries.
pub(super) fn write_term_blooms(
    reader: &SegmentReader,
    fields: &BTreeSet<String>,
    scratch_dir: &Path,
) -> anyhow::Result<Option<PathBuf>> {
    let schema = reader.schema();
    let fields = fields.iter().filter_map(|name| {
        let field = schema.get_field(name).ok()?;
        let entry = schema.get_field_entry(field);
        (entry.is_indexed()
            && matches!(
                entry.field_type(),
                FieldType::Str(_) | FieldType::JsonObject(_)
            ))
        .then_some(field)
    });
    let mut fields = fields.peekable();
    if fields.peek().is_none() {
        return Ok(None);
    }
    let path = term_bloom_path(reader.segment_id());
    let mut temp_file = tempfile::NamedTempFile::new_in(scratch_dir)?;
    let mut writer = TermBloomWriter::new(
        BufWriter::new(temp_file.as_file_mut()),
        reader.segment_id(),
        schema.num_fields(),
    )?;
    for field in fields {
        let dictionary = reader.inverted_index(field)?;
        writer.write_dictionary(field, dictionary.terms(), scratch_dir)?;
    }
    writer.finish()?;
    temp_file.persist(scratch_dir.join(&path))?;
    Ok(Some(path))
}
