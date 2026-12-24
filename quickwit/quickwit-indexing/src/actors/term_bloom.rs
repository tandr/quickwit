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
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

use anyhow::ensure;
use quickwit_directories::term_bloom::{
    TERM_BLOOM_FILE, TermBloomBuilder, TermBloomField, write_term_bloom_header,
};
use tantivy::SegmentReader;
use tantivy::schema::FieldType;

const MAX_FILTER_DATA_BYTES: usize = 512 << 20;

/// Write one optional helper for the packaged segment's own schema and dictionary.
pub(super) fn write_term_blooms(
    reader: &SegmentReader,
    fields: &BTreeSet<String>,
    scratch_dir: &Path,
) -> anyhow::Result<Option<PathBuf>> {
    if fields.is_empty() || reader.has_deletes() {
        return Ok(None);
    }
    let schema = reader.schema();
    let mut filters = Vec::new();
    let mut bytes = 0;
    for name in fields {
        let Ok(field) = schema.get_field(name) else {
            continue;
        };
        let entry = schema.get_field_entry(field);
        if !entry.is_indexed() || !matches!(entry.field_type(), FieldType::Str(_)) {
            continue;
        }
        let dictionary = reader.inverted_index(field)?;
        let Some(geometry) = TermBloomField::new(field, dictionary.terms().num_terms()) else {
            continue;
        };
        let next_bytes = bytes + geometry.encoded_len();
        if next_bytes > MAX_FILTER_DATA_BYTES {
            continue;
        }
        bytes = next_bytes;
        filters.push((geometry, dictionary));
    }
    if filters.is_empty() {
        return Ok(None);
    }
    filters.sort_unstable_by_key(|(geometry, _)| geometry.field().field_id());
    let path = PathBuf::from(TERM_BLOOM_FILE);
    let mut output = BufWriter::new(File::create(scratch_dir.join(&path))?);
    let fields: Vec<_> = filters.iter().map(|(geometry, _)| *geometry).collect();
    write_term_bloom_header(&mut output, reader.segment_id(), &fields)?;
    for (geometry, dictionary) in filters {
        let mut filter = TermBloomBuilder::new(geometry)?;
        let mut stream = dictionary.terms().stream()?;
        let mut terms = 0;
        while stream.advance() {
            filter.insert(stream.key());
            terms += 1;
        }
        ensure!(
            terms == dictionary.terms().num_terms(),
            "incomplete term Bloom input"
        );
        filter.write(&mut output)?;
    }
    output.flush()?;
    Ok(Some(path))
}
