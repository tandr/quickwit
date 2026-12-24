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

use quickwit_directories::suffix_block_index;
use tantivy::directory::error::OpenReadError;
use tantivy::schema::Field;
use tantivy::termdict::TermDictionary;
use tantivy::{Directory, SegmentReader};

// The wildcard warmup calls this when it has a normalized literal suffix.
#[allow(dead_code)]
pub(crate) async fn candidate_blocks(
    directory: &dyn Directory,
    segment: &SegmentReader,
    field: Field,
    suffix: &str,
    dictionary: &TermDictionary,
) -> Option<(usize, Vec<u32>)> {
    let path = suffix_block_index::file_path(segment, field);
    let file = match directory.open_read(&path) {
        Ok(file) => file,
        Err(OpenReadError::FileDoesNotExist(_)) => return None,
        Err(error) => {
            tracing::warn!(?path, %error, "unable to open suffix block index");
            return None;
        }
    };
    let block_count = dictionary.num_blocks();
    match suffix_block_index::candidate_blocks(&file, suffix, dictionary.num_terms(), block_count)
        .await
    {
        Ok(blocks) => blocks.map(|selected| {
            tracing::debug!(
                segment_id = %segment.segment_id(),
                field = field.field_id(),
                selected_blocks = selected.len(),
                total_blocks = block_count,
                "suffix block selection"
            );
            (block_count, selected)
        }),
        Err(error) => {
            tracing::warn!(?path, %error, "unable to use suffix block index");
            None
        }
    }
}
