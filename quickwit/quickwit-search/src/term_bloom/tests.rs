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

use std::io::Cursor;

use quickwit_directories::term_bloom::TermBloomWriter;
use quickwit_doc_mapper::DocMapper;
use quickwit_query::BooleanOperand;
use quickwit_query::query_ast::UserInputQuery;
use tantivy::directory::RamDirectory;
use tantivy::merge_policy::NoMergePolicy;
use tantivy::{Index, TantivyDocument};

use super::*;

fn mapper(defaults: &[&str]) -> DocMapper {
    serde_json::from_value(serde_json::json!({
        "mode": "dynamic",
        "default_search_fields": defaults,
        "field_mappings": [
            {"name": "body", "type": "array<text>", "record": "position"},
            {"name": "sender", "type": "text"},
            {"name": "attributes", "type": "json"},
        ],
        "term_bloom_fields": ["body", "sender", "attributes", "_dynamic"],
    }))
    .unwrap()
}

fn build_query(mapper: &DocMapper, text: &str) -> anyhow::Result<(Box<dyn Query>, HashSet<Term>)> {
    let ast = UserInputQuery {
        user_text: text.to_string(),
        default_fields: None,
        default_operator: BooleanOperand::And,
        lenient: false,
    }
    .parse_user_query(mapper.default_search_fields())?;
    let (query, warmup) = mapper.query(mapper.schema(), ast, true)?;
    Ok((query, warmup.required_terms))
}

fn segment_bloom(segment: &SegmentReader, fields: &BTreeSet<String>) -> anyhow::Result<Vec<u8>> {
    let schema = segment.schema();
    let scratch = tempfile::tempdir()?;
    let mut writer = TermBloomWriter::new(
        Cursor::new(Vec::new()),
        segment.segment_id(),
        schema.num_fields(),
    )?;
    for name in fields {
        let field = schema.get_field(name)?;
        let reader = segment.inverted_index(field)?;
        writer.write_dictionary(field, reader.terms(), scratch.path())?;
    }
    Ok(writer.finish()?.into_inner())
}

#[tokio::test]
async fn test_term_bloom_routes_queries_across_segments_including_deletes() -> anyhow::Result<()> {
    let mapper = mapper(&["body", "sender"]);
    let schema = mapper.schema();
    let body = schema.get_field("body")?;
    let index = Index::create_in_ram(schema);
    let mut writer = index.writer_with_num_threads::<TantivyDocument>(1, 20_000_000)?;
    writer.set_merge_policy(Box::new(NoMergePolicy));
    for json in [
        r#"{"body":["existing"],"sender":"somebody","attributes":{"name":"alpha"},"custom":{"left":"beta","right":"gamma","numeric":42}}"#,
        r#"{"body":["deleted"],"sender":"somebody"}"#,
    ] {
        writer.add_document(mapper.doc_from_json_str(json)?.1)?;
    }
    writer.commit()?;

    let index_reader = index.reader()?;
    let searcher = index_reader.searcher();
    let directory = RamDirectory::create();
    let fields = mapper.term_bloom_fields();
    let body_only = BTreeSet::from(["body".to_string()]);
    let downloads = Arc::new(DownloadCounters::default());
    let segment_id = searcher.segment_reader(0).segment_id();
    let path = term_bloom_path(segment_id);
    directory.atomic_write(&path, &segment_bloom(searcher.segment_reader(0), fields)?)?;

    let route = |searcher: Searcher, text: &str, fields: &BTreeSet<String>| {
        let built = build_query(&mapper, text);
        let fields = fields.clone();
        let directory = directory.clone();
        let downloads = downloads.clone();
        async move {
            let (query, required) = built?;
            Ok::<_, anyhow::Error>(
                proves_no_matches(
                    &directory,
                    &searcher,
                    query.as_ref(),
                    &required,
                    &fields,
                    &downloads,
                )
                .await,
            )
        }
    };
    for text in [
        "body:MiSsInG",
        "missing",
        "attributes.name:missing",
        "custom.left:gamma",
        "custom.middle:beta",
    ] {
        assert!(route(searcher.clone(), text, fields).await?, "{text}");
    }
    assert!(route(searcher.clone(), "body:missing", &body_only).await?);
    for text in [
        "body:existing",
        "somebody",
        "body:exists*",
        "body:\"one two\"",
        "attributes.name:alpha",
        "custom.left:beta",
        "custom.numeric:42",
    ] {
        assert!(!route(searcher.clone(), text, fields).await?, "{text}");
    }
    assert!(!route(searcher.clone(), "missing", &body_only).await?);
    assert!(!route(searcher, "custom.left:missing", &body_only).await?);

    writer.delete_term(Term::from_field_text(body, "deleted"));
    writer.commit()?;
    index_reader.reload()?;
    let searcher = index_reader.searcher();
    assert!(searcher.segment_reader(0).has_deletes());
    assert!(route(searcher.clone(), "missing", fields).await?);
    // The pre-delete filter still covers the immutable dictionary and may decline to prune.
    assert!(!route(searcher, "body:deleted", fields).await?);

    writer.add_document(
        mapper
            .doc_from_json_str(r#"{"body":"other","sender":"special"}"#)?
            .1,
    )?;
    writer.commit()?;
    index_reader.reload()?;
    let searcher = index_reader.searcher();
    assert_eq!(searcher.segment_readers().len(), 2);
    assert!(!route(searcher.clone(), "missing", fields).await?);
    let other = searcher
        .segment_readers()
        .iter()
        .find(|segment| segment.segment_id() != segment_id)
        .unwrap();
    directory.atomic_write(
        &term_bloom_path(other.segment_id()),
        &segment_bloom(other, fields)?,
    )?;
    assert!(route(searcher.clone(), "missing", fields).await?);
    assert!(!route(searcher.clone(), "body:other", fields).await?);
    assert!(
        route(searcher, "body:existing AND sender:special", fields).await?,
        "each segment can prove absence of a different mandatory term"
    );
    Ok(())
}

#[tokio::test]
async fn test_term_bloom_probes_all_alternatives_past_old_limit() -> anyhow::Result<()> {
    let mapper = mapper(&["body"]);
    let field = mapper.schema().get_field("body")?;
    let index = Index::create_in_ram(mapper.schema());
    let mut writer = index.writer_with_num_threads::<TantivyDocument>(1, 20_000_000)?;
    writer.add_document(mapper.doc_from_json_str(r#"{"body":"present"}"#)?.1)?;
    writer.commit()?;
    let searcher = index.reader()?.searcher();
    let segment = searcher.segment_reader(0);
    let fields = mapper.term_bloom_fields();
    let directory = RamDirectory::create();
    directory.atomic_write(
        &term_bloom_path(segment.segment_id()),
        &segment_bloom(segment, fields)?,
    )?;
    let downloads = Arc::new(DownloadCounters::default());
    let clauses = (0..12).map(|idx| {
        let term = Term::from_field_text(field, &format!("absent{idx}"));
        (
            Occur::Should,
            Box::new(TermQuery::new(
                term,
                tantivy::schema::IndexRecordOption::Basic,
            )) as Box<dyn Query>,
        )
    });
    let run = |clauses: Vec<_>| {
        let query = BooleanQuery::new(clauses);
        let searcher = &searcher;
        let directory = &directory;
        let downloads = &downloads;
        async move {
            proves_no_matches(
                directory,
                searcher,
                &query,
                &HashSet::new(),
                fields,
                downloads,
            )
            .await
        }
    };
    assert!(run(clauses.clone().collect()).await);
    let present = TermQuery::new(
        Term::from_field_text(field, "present"),
        tantivy::schema::IndexRecordOption::Basic,
    );
    assert!(
        !run(clauses
            .chain([(Occur::Should, Box::new(present) as Box<dyn Query>)])
            .collect())
        .await
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn test_term_bloom_stalled_response_body_falls_back() -> anyhow::Result<()> {
    use quickwit_directories::StorageDirectory;
    use quickwit_storage::{CountingStorage, MockStorage};
    use tantivy::directory::{FileSlice, OwnedBytes};
    use tokio::io::AsyncWriteExt;
    use tokio::time::Instant;

    let mapper = mapper(&["body"]);
    let schema = mapper.schema();
    let field = schema.get_field("body")?;
    let index = Index::create_in_ram(schema.clone());
    let mut writer = index.writer_with_num_threads::<TantivyDocument>(1, 20_000_000)?;
    writer.add_document(mapper.doc_from_json_str(r#"{"body":"present"}"#)?.1)?;
    writer.commit()?;
    let searcher = index.reader()?.searcher();
    let segment = searcher.segment_reader(0);
    let segment_id = segment.segment_id();
    let fields = schema.num_fields();
    let data = segment_bloom(segment, &BTreeSet::from(["body".to_string()]))?;
    // This fixture has one bucket and one checksum at the end of the file.
    let header_len = data.len() - 40;

    let probe = |file, downloads: Arc<DownloadCounters>| async move {
        optional_probe(&downloads, async {
            let Some(mut reader) = TermBloomReader::open(file, segment_id, fields).await else {
                return false;
            };
            reader.proves_absence(field, b"nonexistent").await
        })
        .await
    };
    let valid = FileSlice::new(Arc::new(OwnedBytes::new(data.clone())));
    assert!(probe(valid, Arc::default()).await);

    let (mut header_writer, header_reader) = tokio::io::duplex(header_len);
    let header = data[..header_len].to_vec();
    let send_header = tokio::spawn(async move {
        tokio::time::sleep(PROBE_TIMEOUT * 3 / 5).await;
        header_writer.write_all(&header).await
    });
    let (mut body_writer, body_reader) = tokio::io::duplex(64);
    body_writer
        .write_all(&data[header_len..header_len + 1])
        .await?;

    let mut storage = MockStorage::new();
    storage
        .expect_get_slice_stream()
        .withf(move |_, range| *range == (0..header_len))
        .once()
        .return_once(move |_, _| Ok(Box::new(header_reader)));
    let file_len = data.len();
    storage
        .expect_get_slice_stream()
        .withf(move |_, range| *range == (header_len..file_len))
        .once()
        .return_once(move |_, _| Ok(Box::new(body_reader)));
    let (storage, downloads) = CountingStorage::instrument_storage(Arc::new(storage));
    let directory = StorageDirectory::new(storage);
    let file = FileSlice::new_with_num_bytes(
        directory.get_file_handle(&term_bloom_path(segment_id))?,
        file_len,
    );

    let start = Instant::now();
    assert!(
        !tokio::time::timeout(PROBE_TIMEOUT * 2, probe(file, downloads.clone()))
            .await
            .expect("stalled Bloom body must fall back before the outer deadline")
    );
    assert_eq!(start.elapsed(), PROBE_TIMEOUT);
    send_header.await??;
    assert_eq!(downloads.snapshot().1, 2);
    assert_eq!(
        body_writer
            .write_all(b"cancelled")
            .await
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::BrokenPipe
    );
    Ok(())
}
