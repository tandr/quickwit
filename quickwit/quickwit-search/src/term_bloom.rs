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

use std::collections::{BTreeSet, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use quickwit_directories::term_bloom::{TERM_BLOOM_FILE, TermBloomReader};
use quickwit_storage::DownloadCounters;
use tantivy::directory::FileSlice;
use tantivy::index::SegmentId;
use tantivy::query::{BooleanQuery, Occur, Query, TermQuery};
use tantivy::schema::{Field, FieldType, Schema, Type};
use tantivy::{Directory, Searcher, Term};

const MAX_PROBES: usize = 8;
const PROBE_TIMEOUT: Duration = Duration::from_millis(100);

type TextTerm<'a> = (Field, &'a [u8]);

enum AbsenceProof<'a> {
    AnyRequired(Vec<TextTerm<'a>>),
    AllAlternatives(Vec<TextTerm<'a>>),
}

fn configured_text_term<'a>(
    term: &'a Term,
    schema: &Schema,
    fields: &BTreeSet<String>,
) -> Option<TextTerm<'a>> {
    let field = term.field();
    if field.field_id() as usize >= schema.num_fields() {
        return None;
    }
    let entry = schema.get_field_entry(field);
    if !fields.contains(entry.name())
        || !entry.is_indexed()
        || !matches!(entry.field_type(), FieldType::Str(_))
    {
        return None;
    }
    (term.typ() == Type::Str).then(|| (field, term.serialized_value_bytes()))
}

fn absence_proof<'a>(
    query: &'a dyn Query,
    required_terms: &'a HashSet<Term>,
    schema: &Schema,
    fields: &BTreeSet<String>,
) -> Option<AbsenceProof<'a>> {
    let required: Vec<_> = required_terms
        .iter()
        .filter_map(|term| configured_text_term(term, schema, fields))
        .take(MAX_PROBES)
        .collect();
    if !required.is_empty() {
        return Some(AbsenceProof::AnyRequired(required));
    }
    let disjunction = query.downcast_ref::<BooleanQuery>()?;
    if disjunction.get_minimum_number_should_match() != 1
        || !(2..=MAX_PROBES).contains(&disjunction.clauses().len())
    {
        return None;
    }
    disjunction
        .clauses()
        .iter()
        .map(|(occur, query)| {
            if *occur != Occur::Should {
                return None;
            }
            let term = query.downcast_ref::<TermQuery>()?.term();
            configured_text_term(term, schema, fields)
        })
        .collect::<Option<Vec<_>>>()
        .map(AbsenceProof::AllAlternatives)
}

pub(crate) async fn proves_no_matches(
    directory: &dyn Directory,
    searcher: &Searcher,
    query: &dyn Query,
    required_terms: &HashSet<Term>,
    fields: &BTreeSet<String>,
    downloads: &Arc<DownloadCounters>,
) -> bool {
    let [segment] = searcher.segment_readers() else {
        return false;
    };
    if fields.is_empty() || segment.has_deletes() {
        return false;
    }
    let Some(proof) = absence_proof(query, required_terms, searcher.schema(), fields) else {
        return false;
    };
    let Ok(file) = directory.open_read(Path::new(TERM_BLOOM_FILE)) else {
        return false;
    };
    probe(file, segment.segment_id(), proof, downloads).await
}

async fn probe(
    file: FileSlice,
    segment: SegmentId,
    proof: AbsenceProof<'_>,
    downloads: &Arc<DownloadCounters>,
) -> bool {
    // Storage retries bound stream opening, so apply one deadline to the header and all bodies.
    let attempt = downloads.with_optional_read_budget((MAX_PROBES + 1) as u64, async {
        let Some(reader) = TermBloomReader::open(file, segment).await else {
            return false;
        };
        match proof {
            AbsenceProof::AnyRequired(terms) => {
                for (field, term) in terms {
                    if reader.proves_absence(field, term).await {
                        return true;
                    }
                }
                false
            }
            AbsenceProof::AllAlternatives(terms) => {
                for (field, term) in terms {
                    if !reader.proves_absence(field, term).await {
                        return false;
                    }
                }
                true
            }
        }
    });
    tokio::time::timeout(PROBE_TIMEOUT, attempt)
        .await
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use quickwit_doc_mapper::DocMapper;
    use quickwit_query::BooleanOperand;
    use quickwit_query::query_ast::UserInputQuery;

    use super::*;

    fn mapper(defaults: &[&str]) -> DocMapper {
        serde_json::from_value(serde_json::json!({
            "default_search_fields": defaults,
            "field_mappings": [
                {"name": "body", "type": "array<text>", "record": "position"},
                {"name": "sender", "type": "text"},
                {"name": "attributes", "type": "json"},
            ],
            "term_bloom_fields": ["body", "sender"],
        }))
        .unwrap()
    }

    fn check_plan(
        mapper: &DocMapper,
        text: &str,
        fields: &[&str],
        check: impl FnOnce(Option<AbsenceProof<'_>>),
    ) {
        let default_fields = mapper.default_search_fields();
        let ast = UserInputQuery {
            user_text: text.to_string(),
            default_fields: None,
            default_operator: BooleanOperand::And,
            lenient: false,
        }
        .parse_user_query(default_fields)
        .unwrap();
        let schema = mapper.schema();
        let (query, warmup) = mapper.query(schema.clone(), ast, true).unwrap();
        let fields = fields.iter().map(|field| (*field).to_string()).collect();
        check(absence_proof(
            query.as_ref(),
            &warmup.required_terms,
            &schema,
            &fields,
        ));
    }

    #[test]
    fn test_term_bloom_qualifies_scoped_and_default_exact_terms() {
        let two = mapper(&["body", "sender"]);
        check_plan(&two, "body:MiXeD", &["body"], |proof| {
            let Some(AbsenceProof::AnyRequired(terms)) = proof else {
                panic!("scoped term must produce a required-term proof");
            };
            assert_eq!(terms[0].1, b"mixed");
        });
        check_plan(&mapper(&["body"]), "MiXeD", &["body"], |proof| {
            assert!(
                matches!(proof, Some(AbsenceProof::AnyRequired(terms)) if terms[0].1 == b"mixed")
            );
        });
        check_plan(&two, "MiXeD", &["body"], |proof| assert!(proof.is_none()));
        check_plan(&two, "MiXeD", &["body", "sender"], |proof| {
            assert!(matches!(proof, Some(AbsenceProof::AllAlternatives(terms))
                if terms.len() == 2 && terms.iter().all(|term| term.1 == b"mixed")));
        });
        check_plan(
            &mapper(&["body", "attributes"]),
            "MiXeD",
            &["body", "sender"],
            |proof| {
                assert!(proof.is_none());
            },
        );
    }

    #[test]
    fn test_term_bloom_omits_unproven_alternatives() {
        let two = mapper(&["body", "sender"]);
        for text in [
            "body:foo*",
            "body:\"one two\"",
            "body:foo OR attributes:bar",
        ] {
            check_plan(&two, text, &["body", "sender"], |proof| {
                assert!(proof.is_none())
            });
        }
        check_plan(
            &two,
            "body:found AND sender:unknown",
            &["body", "sender"],
            |proof| {
                assert!(
                    matches!(proof, Some(AbsenceProof::AnyRequired(terms)) if terms.len() == 2)
                );
            },
        );
    }
    #[tokio::test(start_paused = true)]
    async fn test_term_bloom_stalled_response_body_falls_back() -> anyhow::Result<()> {
        use quickwit_directories::StorageDirectory;
        use quickwit_directories::term_bloom::{
            TermBloomBuilder, TermBloomField, write_term_bloom_header,
        };
        use quickwit_storage::{CountingStorage, MockStorage};
        use tantivy::directory::OwnedBytes;
        use tokio::io::AsyncWriteExt;
        use tokio::time::Instant;

        let segment = SegmentId::generate_random();
        let field = Field::from_field_id(1);
        let geometry = TermBloomField::new(field, 1).unwrap();
        let mut data = Vec::new();
        write_term_bloom_header(&mut data, segment, &[geometry])?;
        let header_len = data.len();
        let mut builder = TermBloomBuilder::new(geometry)?;
        builder.insert(b"present");
        builder.write(&mut data)?;

        let required = || AbsenceProof::AnyRequired(vec![(field, b"nonexistent")]);
        let valid = FileSlice::new(Arc::new(OwnedBytes::new(data.clone())));
        assert!(probe(valid, segment, required(), &Arc::default()).await);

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
            directory.get_file_handle(Path::new(TERM_BLOOM_FILE))?,
            file_len,
        );

        let start = Instant::now();
        assert!(
            !tokio::time::timeout(
                PROBE_TIMEOUT * 2,
                probe(file, segment, required(), &downloads)
            )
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

    #[tokio::test]
    async fn test_term_bloom_routes_only_fully_covered_single_segment_queries() -> anyhow::Result<()>
    {
        use quickwit_directories::term_bloom::{
            TermBloomBuilder, TermBloomField, write_term_bloom_header,
        };
        use tantivy::directory::RamDirectory;
        use tantivy::merge_policy::NoMergePolicy;
        use tantivy::{Index, TantivyDocument, doc};

        let mapper = mapper(&["body", "sender"]);
        let schema = mapper.schema();
        let body = schema.get_field("body")?;
        let sender = schema.get_field("sender")?;
        let index = Index::create_in_ram(schema.clone());
        let mut writer = index.writer::<TantivyDocument>(20_000_000)?;
        writer.set_merge_policy(Box::new(NoMergePolicy));
        writer.add_document(doc!(body => "existing", sender => "somebody"))?;
        writer.add_document(doc!(body => "other", sender => "somebody"))?;
        writer.commit()?;
        let index_reader = index.reader()?;
        let searcher = index_reader.searcher();
        let [segment] = searcher.segment_readers() else {
            panic!("expected one segment")
        };

        let directory = RamDirectory::create();
        let mut bytes = Vec::new();
        let body_geometry = TermBloomField::new(body, 2).unwrap();
        let sender_geometry = TermBloomField::new(sender, 1).unwrap();
        write_term_bloom_header(
            &mut bytes,
            segment.segment_id(),
            &[body_geometry, sender_geometry],
        )?;
        let mut body_filter = TermBloomBuilder::new(body_geometry)?;
        body_filter.insert(b"existing");
        body_filter.insert(b"other");
        body_filter.write(&mut bytes)?;
        let mut sender_filter = TermBloomBuilder::new(sender_geometry)?;
        sender_filter.insert(b"somebody");
        sender_filter.write(&mut bytes)?;
        directory.atomic_write(Path::new(TERM_BLOOM_FILE), &bytes)?;

        let downloads = Arc::new(DownloadCounters::default());
        let fields = mapper.term_bloom_fields();
        let raw_only = BTreeSet::from(["body".to_string()]);
        let build = |text: &str| -> anyhow::Result<_> {
            let ast = UserInputQuery {
                user_text: text.to_string(),
                default_fields: None,
                default_operator: BooleanOperand::And,
                lenient: false,
            }
            .parse_user_query(mapper.default_search_fields())?;
            Ok(mapper.query(schema.clone(), ast, true)?)
        };
        let (query, warmup) = build("body:nonexistent")?;
        assert!(
            proves_no_matches(
                &directory,
                &searcher,
                query.as_ref(),
                &warmup.required_terms,
                &raw_only,
                &downloads
            )
            .await
        );
        let (query, warmup) = build("nonexistent")?;
        assert!(
            proves_no_matches(
                &directory,
                &searcher,
                query.as_ref(),
                &warmup.required_terms,
                fields,
                &downloads
            )
            .await
        );
        assert!(
            !proves_no_matches(
                &directory,
                &searcher,
                query.as_ref(),
                &warmup.required_terms,
                &raw_only,
                &downloads
            )
            .await
        );
        let (present, present_warmup) = build("somebody")?;
        assert!(
            !proves_no_matches(
                &directory,
                &searcher,
                present.as_ref(),
                &present_warmup.required_terms,
                fields,
                &downloads
            )
            .await
        );

        writer.delete_term(Term::from_field_text(body, "other"));
        writer.commit()?;
        index_reader.reload()?;
        let searcher = index_reader.searcher();
        assert!(searcher.segment_readers()[0].has_deletes());
        assert!(
            !proves_no_matches(
                &directory,
                &searcher,
                query.as_ref(),
                &warmup.required_terms,
                fields,
                &downloads
            )
            .await
        );

        writer.add_document(doc!(body => "nonexistent"))?;
        writer.commit()?;
        index_reader.reload()?;
        let searcher = index_reader.searcher();
        assert_eq!(searcher.segment_readers().len(), 2);
        assert!(
            !proves_no_matches(
                &directory,
                &searcher,
                query.as_ref(),
                &warmup.required_terms,
                fields,
                &downloads
            )
            .await
        );
        Ok(())
    }
}
