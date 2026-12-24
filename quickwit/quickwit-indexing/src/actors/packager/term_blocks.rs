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

use anyhow::{Context, ensure};
use tantivy::directory::CompositeFile;
use tantivy::index::SegmentComponent;
use tantivy::schema::{Field, FieldType, Type};
use tantivy::{HasLen, SegmentReader};
use tantivy_sstable::Dictionary;

pub(super) fn for_each_term_block(
    segment: &SegmentReader,
    field: Field,
    mut visit: impl FnMut(u32, &[u8]) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let inverted = segment.inverted_index(field)?;
    let terms = inverted.terms();
    let is_json = matches!(
        segment.schema().get_field_entry(field).field_type(),
        FieldType::JsonObject(_)
    );
    if terms.num_terms() == 0 {
        return Ok(());
    }
    let mut stream = terms.stream()?;
    let composite = CompositeFile::open(&segment.open_read(SegmentComponent::Terms)?)?;
    let file = composite
        .open_read(field)
        .context("missing term dictionary")?;
    // Tantivy appends the dictionary type tag after the SSTable.
    const DICTIONARY_TYPE_BYTES: usize = 4;
    ensure!(
        file.len() >= 20 + DICTIONARY_TYPE_BYTES,
        "short term dictionary"
    );
    let table = Dictionary::<tantivy_sstable::VoidSSTable>::open(
        file.slice_to(file.len() - DICTIONARY_TYPE_BYTES),
    )?;
    let index = table.sstable_index;
    let block_count = u32::try_from(index.num_blocks())?;
    ensure!(
        block_count as usize == terms.num_blocks()
            && index
                .indexed_block(0)
                .is_some_and(|block| block.first_ordinal == 0),
        "term dictionary block index mismatch"
    );
    let mut block_id = 0;
    let mut boundary = index.indexed_block(1).map(|block| block.first_ordinal);
    let mut ordinal = 0;
    while stream.advance() {
        ensure!(stream.term_ord() == ordinal, "non-contiguous term ordinals");
        if boundary == Some(ordinal) {
            block_id += 1;
            boundary = index
                .indexed_block(block_id as usize + 1)
                .map(|block| block.first_ordinal);
        }
        ensure!(
            boundary.is_none_or(|end| ordinal < end),
            "invalid block boundary"
        );
        let key = stream.key();
        if is_json {
            // Term dictionary keys are [encoded path][NUL][value type][value bytes].
            // Send nonstrings as empty payloads so every physical block is visited.
            let path_end = key
                .iter()
                .position(|&byte| byte == 0)
                .context("missing JSON path end")?;
            let (&type_code, value) = key[path_end + 1..]
                .split_first()
                .context("missing JSON value type")?;
            let value_type = Type::from_code(type_code).context("invalid JSON value type")?;
            visit(block_id, if value_type == Type::Str { value } else { &[] })?;
        } else {
            visit(block_id, key)?;
        }
        ordinal += 1;
    }
    ensure!(
        ordinal == terms.num_terms() as u64 && block_id + 1 == block_count && boundary.is_none(),
        "incomplete term dictionary traversal"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use quickwit_directories::{substring_blocks, suffix_block_index};
    use quickwit_doc_mapper::{DYNAMIC_FIELD_NAME, DocMapper};
    use tantivy::directory::MmapDirectory;
    use tantivy::{Directory, Index};

    use super::*;
    use crate::actors::packager::{
        substring_blocks::write_substring_blocks, suffix_blocks::write_suffix_blocks,
    };

    #[tokio::test]
    async fn test_json_wildcard_block_writers() -> anyhow::Result<()> {
        let mapper: DocMapper = serde_json::from_value(serde_json::json!({
            "dynamic_mapping": {"suffix_block_index": true, "substring_block_index": true},
            "field_mappings": [
                {"name": "meta", "type": "array<json>", "expand_dots": false,
                 "suffix_block_index": true, "substring_block_index": true},
                {"name": "numbers", "type": "json",
                 "suffix_block_index": true, "substring_block_index": true}
            ]
        }))?;
        let mut index = Index::create_in_ram(mapper.schema());
        index.set_tokenizers(mapper.tokenizer_manager().tantivy_manager().clone());
        let mut writer = index.writer_with_num_threads(1, 15_000_000)?;
        for number in 0..4096 {
            let doc = serde_json::json!({
                "custom": {"a": number, "path-missing": [false, number, "한猫"]},
                "meta": [{"a": number}, {"path.missing": [number, "한猫"]}],
                "numbers": {"only": number}
            });
            let (_, document) = mapper.doc_from_json_obj(doc.as_object().unwrap().clone(), 0)?;
            writer.add_document(document)?;
        }
        writer.commit()?;
        let searcher = index.reader()?.searcher();
        let segment = searcher.segment_reader(0);
        let scratch = tempfile::tempdir()?;
        let directory = MmapDirectory::open(scratch.path())?;
        for name in [DYNAMIC_FIELD_NAME, "meta", "numbers"] {
            let field = searcher.schema().get_field(name)?;
            let inverted = segment.inverted_index(field)?;
            let terms = inverted.terms();
            assert!(terms.num_blocks() > 1);
            let mut observed = Vec::new();
            let mut terms_visited = 0;
            for_each_term_block(segment, field, |block, value| {
                terms_visited += 1;
                if !value.is_empty() {
                    assert_eq!(value, "한猫".as_bytes());
                    observed.push(block);
                }
                Ok(())
            })?;
            assert_eq!(terms_visited, terms.num_terms());
            if name == "numbers" {
                assert!(observed.is_empty());
            } else {
                assert_eq!(observed.len(), 1);
                assert!(observed[0] > 0);
            }
            let suffix = write_suffix_blocks(segment, field, scratch.path())?;
            if name == "numbers" {
                assert!(suffix.is_none());
            } else {
                let suffix_file = directory.open_read(&suffix.unwrap())?;
                for (value, expected) in [("猫", observed.clone()), ("missing", vec![])] {
                    let found = suffix_block_index::candidate_blocks(
                        &suffix_file,
                        value,
                        terms.num_terms(),
                        terms.num_blocks(),
                    )
                    .await?;
                    assert_eq!(found, Some(expected));
                }
            }
            let substring = write_substring_blocks(segment, field, scratch.path())?.unwrap();
            let substring_file = directory.open_read(&substring)?;
            for (value, expected) in [("한猫", observed), ("missing", vec![])] {
                let found = substring_blocks::candidate_blocks(
                    &substring_file,
                    field,
                    terms.num_blocks(),
                    terms.num_terms() as u64,
                    value.as_bytes(),
                )
                .await;
                assert_eq!(found, Some(expected));
            }
        }
        Ok(())
    }
}
