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

use std::path::Path;
use std::sync::Arc;

use quickwit_storage::ByteRangeCache;
use tantivy::Directory;
use tantivy::directory::RamDirectory;

use super::*;
use crate::CachingDirectory;

#[tokio::test]
async fn selects_all_matching_blocks_and_tolerates_false_positives() {
    let field = Field::from_field_id(3);
    let mut bytes = Vec::new();
    let mut builder = SubstringBlockBuilder::new(70, &mut bytes).unwrap().unwrap();
    for block in 0..70 {
        let term = match block {
            0 => "a xerox",
            7 => "xer erox",
            64 => "a xerox . 雪だるま",
            _ => "unrelated",
        };
        builder.add_term(block, term.as_bytes()).unwrap();
    }
    builder.finish(field, 70).unwrap();
    let ram = RamDirectory::create();
    let path = Path::new("substring");
    ram.atomic_write(path, &bytes).unwrap();
    let cache = ByteRangeCache::with_infinite_capacity();
    let directory = CachingDirectory::new(Arc::new(ram), cache.clone());
    let file = directory.open_read(path).unwrap();
    assert_eq!(
        candidate_blocks(&file, field, 70, 70, b"xerox").await,
        Some(vec![0, 7, 64])
    );
    assert_eq!(
        candidate_blocks(&file, field, 70, 70, "雪だるま".as_bytes()).await,
        Some(vec![64])
    );
    assert_eq!(
        candidate_blocks(&file, field, 70, 70, b"zephyr").await,
        Some(vec![])
    );
    assert_eq!(candidate_blocks(&file, field, 70, 70, b"ox").await, None);
    assert_eq!(candidate_blocks(&file, field, 70, 69, b"xerox").await, None);
    assert_eq!(cache.get_num_bytes(), 0);
}

#[tokio::test]
async fn selects_long_literals_across_the_former_block_limit() {
    let count = V1_BLOCK_LIMIT + 1;
    let field = Field::from_field_id(3);
    let needle = b"abcdefghijklmnopqrstuvwxyz0123456789";
    assert!(query_hashes(needle).len() > QUERY_PLANES);
    let expected = [0, BLOCKS_PER_CHUNK - 1, BLOCKS_PER_CHUNK, count - 1];
    let mut bytes = Vec::new();
    let mut builder = SubstringBlockBuilder::new(count, &mut bytes)
        .unwrap()
        .unwrap();
    for block in 0..count {
        let term = if expected.contains(&block) {
            needle.as_slice()
        } else {
            b""
        };
        builder.add_term(block as u32, term).unwrap();
    }
    builder.finish(field, count as u64).unwrap();
    let file = FileSlice::from(bytes);
    let selected =
        tokio::spawn(
            async move { candidate_blocks(&file, field, count, count as u64, needle).await },
        )
        .await
        .unwrap();
    assert_eq!(
        selected,
        Some(expected.into_iter().map(|id| id as u32).collect())
    );
}

#[tokio::test]
async fn falls_back_when_a_selected_plane_is_corrupt() {
    let field = Field::from_field_id(3);
    let mut bytes = Vec::new();
    let mut builder = SubstringBlockBuilder::new(1, &mut bytes).unwrap().unwrap();
    builder.add_term(0, b"xerox").unwrap();
    builder.finish(field, 1).unwrap();
    let directory_start = bytes.len() - footer_len(1) - CHUNK_DIRECTORY_LEN;
    let start = read_u32(&bytes[directory_start..], trigram_hash(b"xer")) as usize;
    bytes[start] ^= 1;
    let file = FileSlice::from(bytes);
    assert_eq!(candidate_blocks(&file, field, 1, 1, b"xerox").await, None);
}

#[tokio::test]
async fn reads_version_one_with_long_literals() {
    let field = Field::from_field_id(3);
    let needle = b"abcdefghijklmnopqrstuvwxyz0123456789";
    let marked = query_hashes(needle);
    let mut bytes = Vec::new();
    let mut trailer = header(1, field, 1, 1).to_vec();
    trailer.extend_from_slice(&0u32.to_le_bytes());
    for hash in 0..NUM_HASHES {
        let plane = u64::from(marked.contains(&hash)).to_le_bytes();
        bytes.extend_from_slice(&plane);
        bytes.extend_from_slice(&crc32fast::hash(&plane).to_le_bytes());
        trailer.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    }
    let checksum = crc32fast::hash(&trailer);
    trailer.extend_from_slice(&checksum.to_le_bytes());
    bytes.extend_from_slice(&trailer);
    let file = FileSlice::from(bytes);
    assert_eq!(
        candidate_blocks(&file, field, 1, 1, needle).await,
        Some(vec![0])
    );
}
