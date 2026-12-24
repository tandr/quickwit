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
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use quickwit_directories::term_bloom::{TermBloomReader, term_bloom_path};
use quickwit_storage::DownloadCounters;
use tantivy::query::{BooleanQuery, Occur, Query, TermQuery};
use tantivy::schema::{Field, FieldType, Schema, Type};
use tantivy::{Directory, Searcher, SegmentReader, Term};

const PROBE_TIMEOUT: Duration = Duration::from_millis(100);

enum AbsenceProof<'a> {
    AnyRequired(&'a HashSet<Term>),
    AllAlternatives(&'a [(Occur, Box<dyn Query>)]),
}

fn configured_text_term<'a>(
    term: &'a Term,
    schema: &Schema,
    fields: &BTreeSet<String>,
) -> Option<(Field, &'a [u8])> {
    let field = term.field();
    if field.field_id() as usize >= schema.num_fields() {
        return None;
    }
    let entry = schema.get_field_entry(field);
    if !entry.is_indexed() || !fields.contains(entry.name()) {
        return None;
    }
    let supported = match (entry.field_type(), term.typ()) {
        (FieldType::Str(_), Type::Str) => true,
        (FieldType::JsonObject(_), Type::Json) => term.value().json_path_type() == Some(Type::Str),
        _ => false,
    };
    // JSON dictionary keys and query terms include the encoded path and the inner type.
    supported.then(|| (field, term.serialized_value_bytes()))
}

fn absence_proof<'a>(
    query: &'a dyn Query,
    required_terms: &'a HashSet<Term>,
) -> Option<AbsenceProof<'a>> {
    if !required_terms.is_empty() {
        return Some(AbsenceProof::AnyRequired(required_terms));
    }
    let disjunction = query.downcast_ref::<BooleanQuery>()?;
    (disjunction.get_minimum_number_should_match() == 1 && disjunction.clauses().len() >= 2)
        .then_some(AbsenceProof::AllAlternatives(disjunction.clauses()))
}

pub(crate) async fn proves_no_matches(
    directory: &dyn Directory,
    searcher: &Searcher,
    query: &dyn Query,
    required_terms: &HashSet<Term>,
    fields: &BTreeSet<String>,
    downloads: &Arc<DownloadCounters>,
) -> bool {
    if fields.is_empty() || searcher.segment_readers().is_empty() {
        return false;
    }
    let Some(proof) = absence_proof(query, required_terms) else {
        return false;
    };
    optional_probe(downloads, async {
        for segment in searcher.segment_readers() {
            if !proves_segment_empty(directory, segment, &proof, fields).await {
                return false;
            }
        }
        true
    })
    .await
}

async fn proves_segment_empty(
    directory: &dyn Directory,
    segment: &SegmentReader,
    proof: &AbsenceProof<'_>,
    fields: &BTreeSet<String>,
) -> bool {
    let schema = segment.schema();
    let mut reader = None;
    match proof {
        AbsenceProof::AnyRequired(terms) => {
            for term in *terms {
                // A cached read can be immediately ready. Allow the timer to run even
                // when all the reads for a large set of predicates are cached.
                tokio::task::consume_budget().await;
                let Some((field, bytes)) = configured_text_term(term, schema, fields) else {
                    continue;
                };
                let Some(reader) = open_once(directory, segment, &mut reader).await else {
                    return false;
                };
                if reader.proves_absence(field, bytes).await {
                    return true;
                }
            }
            false
        }
        AbsenceProof::AllAlternatives(clauses) => {
            for (occur, query) in *clauses {
                tokio::task::consume_budget().await;
                if *occur != Occur::Should {
                    return false;
                }
                let Some((field, bytes)) = query
                    .downcast_ref::<TermQuery>()
                    .and_then(|query| configured_text_term(query.term(), schema, fields))
                else {
                    return false;
                };
                let Some(reader) = open_once(directory, segment, &mut reader).await else {
                    return false;
                };
                if !reader.proves_absence(field, bytes).await {
                    return false;
                }
            }
            true
        }
    }
}

async fn open_once<'a>(
    directory: &dyn Directory,
    segment: &SegmentReader,
    reader: &'a mut Option<TermBloomReader>,
) -> Option<&'a mut TermBloomReader> {
    if reader.is_none() {
        let segment_id = segment.segment_id();
        let file = directory.open_read(&term_bloom_path(segment_id)).ok()?;
        *reader = TermBloomReader::open(file, segment_id, segment.schema().num_fields()).await;
    }
    reader.as_mut()
}

async fn optional_probe(
    downloads: &Arc<DownloadCounters>,
    attempt: impl Future<Output = bool>,
) -> bool {
    // Storage retries bound stream opening. One deadline covers all segments and bodies,
    // and cancellation drops the in-flight read before ordinary search resumes.
    tokio::time::timeout(PROBE_TIMEOUT, downloads.with_optional_reads(attempt))
        .await
        .unwrap_or(false)
}

#[cfg(test)]
mod tests;
