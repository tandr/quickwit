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
use tantivy::schema::Field;
use tantivy::{HasLen, SegmentReader};
use tantivy_sstable::Dictionary;

pub(super) fn for_each_term_block(
    segment: &SegmentReader,
    field: Field,
    mut visit: impl FnMut(u32, &[u8]) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let inverted = segment.inverted_index(field)?;
    let terms = inverted.terms();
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
        visit(block_id, stream.key())?;
        ordinal += 1;
    }
    ensure!(
        ordinal == terms.num_terms() as u64 && block_id + 1 == block_count && boundary.is_none(),
        "incomplete term dictionary traversal"
    );
    Ok(())
}
