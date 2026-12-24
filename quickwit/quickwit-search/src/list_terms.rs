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

use std::collections::{HashMap, HashSet};
use std::ops::Bound;
use std::sync::Arc;

use anyhow::Context;
use bytesize::ByteSize;
use futures::future::try_join_all;
use itertools::{Either, Itertools};
use quickwit_common::pretty::PrettySample;
use quickwit_config::build_doc_mapper;
use quickwit_directories::MemoryReserver;
use quickwit_metastore::{ListSplitsRequestExt, MetastoreServiceStreamSplitsExt, SplitMetadata};
use quickwit_metrics::HistogramTimer;
use quickwit_proto::metastore::{ListSplitsRequest, MetastoreService, MetastoreServiceClient};
use quickwit_proto::search::{
    LeafListTermsRequest, LeafListTermsResponse, ListTermsRequest, ListTermsResponse,
    SplitIdAndFooterOffsets, SplitSearchError,
};
use quickwit_proto::types::IndexUid;
use quickwit_storage::{ByteRangeCache, FileByteRangeCache, Storage};
use tantivy::fastfield::AliveBitSet;
use tantivy::index::SegmentComponent;
use tantivy::postings::TermInfo;
use tantivy::schema::{Field, FieldType, IndexRecordOption};
use tantivy::termdict::{TermDictionary, TermStreamer};
use tantivy::{InvertedIndexReader, ReloadPolicy, SegmentReader, Term};
use tracing::{debug, error, info, instrument};

use crate::cost::compute_split_query_cost;
use crate::leaf::open_index_with_caches;
use crate::metrics::{LEAF_LIST_TERMS_SPLITS_TOTAL, LEAF_SEARCH_SPLIT_DURATION_SECS};
use crate::search_job_placer::group_jobs_by_index_id;
use crate::search_permit_provider::{SearchPermit, compute_initial_memory_allocation};
use crate::split_warmup_memory::SplitWarmupMemory;
use crate::{ClusterClient, SearchError, SearchJob, SearcherContext, resolve_index_patterns};

/// Performs a distributed list terms.
/// 1. Sends leaf requests over gRPC to multiple leaf nodes.
/// 2. Merges the search results.
/// 3. Builds the response and returns.
/// this is much simpler than `root_search` as it doesn't need to get actual docs.
#[instrument(skip(list_terms_request, cluster_client, metastore))]
pub async fn root_list_terms(
    list_terms_request: &ListTermsRequest,
    metastore: &MetastoreServiceClient,
    cluster_client: &ClusterClient,
) -> crate::Result<ListTermsResponse> {
    let start_instant = tokio::time::Instant::now();
    let indexes_metadata =
        resolve_index_patterns(&list_terms_request.index_id_patterns, metastore).await?;
    // The request contains a wildcard, but couldn't find any index.
    if indexes_metadata.is_empty() {
        return Ok(ListTermsResponse {
            num_hits: 0,
            terms: Vec::new(),
            elapsed_time_micros: 0,
            errors: Vec::new(),
        });
    }

    for index_metadata in indexes_metadata.iter() {
        let index_config = &index_metadata.index_config;
        let doc_mapper = build_doc_mapper(&index_config.doc_mapping, &index_config.search_settings)
            .map_err(|err| {
                SearchError::Internal(format!("failed to build doc mapper. cause: {err}"))
            })?;
        let schema = doc_mapper.schema();
        let field = schema.get_field(&list_terms_request.field).map_err(|_| {
            SearchError::InvalidQuery(format!(
                "failed to list terms in `{}`, field doesn't exist",
                list_terms_request.field
            ))
        })?;
        let field_entry = schema.get_field_entry(field);
        if !field_entry.is_indexed() {
            return Err(SearchError::InvalidQuery(
                "trying to list terms on field which isn't indexed".to_string(),
            ));
        }
    }
    let index_uids: Vec<IndexUid> = indexes_metadata
        .iter()
        .map(|index_metadata| index_metadata.index_uid.clone())
        .collect();

    let Some(mut query) = quickwit_metastore::ListSplitsQuery::try_from_index_uids(index_uids)
    else {
        return Ok(ListTermsResponse::default());
    };
    query = query.with_split_state(quickwit_metastore::SplitState::Published);

    if let Some(start_ts) = list_terms_request.start_timestamp {
        query = query.with_time_range_start_gte(start_ts);
    }

    if let Some(end_ts) = list_terms_request.end_timestamp {
        query = query.with_time_range_end_lt(end_ts);
    }
    let index_uid_to_index_uri: HashMap<IndexUid, String> = indexes_metadata
        .iter()
        .map(|index_metadata| {
            (
                index_metadata.index_uid.clone(),
                index_metadata.index_uri().to_string(),
            )
        })
        .collect();
    let list_splits_request = ListSplitsRequest::try_from_list_splits_query(&query)?;
    let split_metadatas: Vec<SplitMetadata> = metastore
        .list_splits(list_splits_request)
        .await?
        .collect_splits_metadata()
        .await?;

    // query_complexity_factor is 1.0 here (no effect) because list_terms doesn't execute the query.
    let jobs: Vec<SearchJob> = split_metadatas
        .iter()
        .map(|split_metadata| SearchJob::new(split_metadata, 1.0))
        .collect();
    let assigned_leaf_search_jobs = cluster_client
        .search_job_placer
        .assign_jobs(jobs, &HashSet::default())
        .await?;
    let mut leaf_request_tasks = Vec::new();
    // For each node, forward to a node with an affinity for that index id.
    for (client, client_jobs) in assigned_leaf_search_jobs {
        let leaf_requests =
            jobs_to_leaf_requests(list_terms_request, &index_uid_to_index_uri, client_jobs)?;
        for leaf_request in leaf_requests {
            leaf_request_tasks.push(cluster_client.leaf_list_terms(leaf_request, client.clone()));
        }
    }
    let leaf_search_responses: Vec<LeafListTermsResponse> =
        try_join_all(leaf_request_tasks).await?;

    let failed_splits: Vec<_> = leaf_search_responses
        .iter()
        .flat_map(|leaf_search_response| &leaf_search_response.failed_splits)
        .collect();

    if !failed_splits.is_empty() {
        error!(num_failed_splits = failed_splits.len(), failed_splits = ?PrettySample::new(&failed_splits, 5), "leaf search response contains failed splits");
        let errors: String = failed_splits
            .iter()
            .map(|splits| splits.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        return Err(SearchError::Internal(errors));
    }

    // Merging is a cpu-bound task, but probably fast enough to not require
    // spawning it on a blocking thread.
    let merged_iter = leaf_search_responses
        .into_iter()
        .map(|leaf_search_response| leaf_search_response.terms)
        .kmerge()
        .dedup();
    let leaf_list_terms_response: Vec<Vec<u8>> = if let Some(limit) = list_terms_request.max_hits {
        merged_iter.take(limit as usize).collect()
    } else {
        merged_iter.collect()
    };

    debug!(
        leaf_list_terms_response_count = leaf_list_terms_response.len(),
        "Merged leaf search response."
    );

    let elapsed = start_instant.elapsed();

    Ok(ListTermsResponse {
        num_hits: leaf_list_terms_response.len() as u64,
        terms: leaf_list_terms_response,
        elapsed_time_micros: elapsed.as_micros() as u64,
        errors: Vec::new(),
    })
}

/// Builds a list of [`LeafListTermsRequest`], one per index, from a list of [`SearchJob`].
pub fn jobs_to_leaf_requests(
    request: &ListTermsRequest,
    index_uid_to_uri: &HashMap<IndexUid, String>,
    jobs: Vec<SearchJob>,
) -> crate::Result<Vec<LeafListTermsRequest>> {
    let search_request_for_leaf = request.clone();
    let mut leaf_search_requests = Vec::new();
    group_jobs_by_index_id(jobs, |job_group| {
        let index_uid = &job_group[0].index_uid;
        let index_uri = index_uid_to_uri.get(index_uid).ok_or_else(|| {
            SearchError::Internal(format!(
                "received list fields job for an unknown index {index_uid}. it should never happen"
            ))
        })?;

        let leaf_search_request = LeafListTermsRequest {
            list_terms_request: Some(search_request_for_leaf.clone()),
            index_uri: index_uri.to_string(),
            split_offsets: job_group.into_iter().map(|job| job.offsets).collect(),
        };
        leaf_search_requests.push(leaf_search_request);
        Ok(())
    })?;
    Ok(leaf_search_requests)
}

/// Apply a leaf list terms on a single split.
#[instrument(skip_all, fields(split_id = split.split_id))]
#[allow(deprecated)]
async fn leaf_list_terms_single_split(
    searcher_context: &SearcherContext,
    search_request: &ListTermsRequest,
    storage: Arc<dyn Storage>,
    split: SplitIdAndFooterOffsets,
    search_permit: &SearchPermit,
) -> crate::Result<LeafListTermsResponse> {
    let cache = ByteRangeCache::with_infinite_capacity();
    let memory = search_permit.warmup_memory();
    let (index, hot_directory) = open_index_with_caches(
        searcher_context,
        storage,
        &split,
        None,
        Some(cache.clone()),
        Some(memory.clone()),
    )
    .await?;
    // Listing terms cannot download more than the index, so we do not need to reserve more.
    search_permit.shrink_memory_allocation(ByteSize(hot_directory.num_bytes_without_doc_store()));
    let split_schema = index.schema();
    let reader = index
        .reader_builder()
        .reload_policy(ReloadPolicy::Manual)
        .try_into()?;
    let searcher = reader.searcher();

    let field = split_schema
        .get_field(&search_request.field)
        .with_context(|| {
            format!(
                "couldn't get field named {:?} from schema to list terms",
                search_request.field
            )
        })?;

    let mut segment_results = Vec::new();
    for segment in searcher.segment_readers() {
        segment_results
            .push(list_segment_terms(segment, field, search_request, &cache, &memory).await?);
    }

    let merged_iter = segment_results.into_iter().kmerge().dedup();
    let merged_results: Vec<Vec<u8>> = if let Some(limit) = search_request.max_hits {
        merged_iter.take(limit as usize).collect()
    } else {
        merged_iter.collect()
    };

    Ok(LeafListTermsResponse {
        num_hits: merged_results.len() as u64,
        terms: merged_results,
        num_attempted_splits: 1,
        failed_splits: Vec::new(),
    })
}

const TERM_PAGE_SIZE: u64 = 512;
const POSTINGS_BATCH_BYTES: u64 = 1024 * 1024;

async fn list_segment_terms(
    segment: &SegmentReader,
    field: Field,
    request: &ListTermsRequest,
    cache: &ByteRangeCache,
    memory: &SplitWarmupMemory,
) -> crate::Result<Vec<Vec<u8>>> {
    let field_type = segment.schema().get_field_entry(field).field_type();
    let inverted_index = segment.inverted_index(field)?;
    let dict = inverted_index.terms();
    let limit = request
        .max_hits
        .unwrap_or(u64::MAX)
        .min(dict.num_terms() as u64);
    if limit == 0 {
        return Ok(Vec::new());
    }
    let mut terms = Vec::new();
    let end = request.end_key.as_deref();
    let mut start = request
        .start_key
        .as_deref()
        .map_or(Bound::Unbounded, Bound::Included);
    let Some(alive) = segment.alive_bitset() else {
        let mut stream = term_stream(dict, start, end, limit).await?;
        while (terms.len() as u64) < limit && stream.advance() {
            terms.push(term_to_data(field, field_type, stream.key()));
        }
        return Ok(terms);
    };
    let path = segment
        .index()
        .searchable_segment_metas()?
        .into_iter()
        .find(|meta| meta.id() == segment.segment_id())
        .context("missing segment metadata for postings")?
        .relative_path(SegmentComponent::Postings);
    let filter = LiveTermFilter {
        index: &inverted_index,
        alive,
        deleted: segment.num_deleted_docs(),
        postings_cache: cache.get_file_cache(&path),
        memory,
    };
    let mut page_size = limit.min(TERM_PAGE_SIZE);
    let mut page = Vec::new();
    let mut last_key = Vec::new();
    while (terms.len() as u64) < limit {
        let mut stream = term_stream(dict, start, end, page_size).await?;
        // The SSTable limit is a read hint. Bound candidate metadata even on unlimited requests.
        page.clear();
        while (page.len() as u64) < page_size && stream.advance() {
            page.push((
                term_from_data(field, field_type, stream.key()),
                stream.value().clone(),
            ));
        }
        filter.append_live_terms(&page, &mut terms, limit).await?;
        if (page.len() as u64) < page_size {
            break;
        }
        last_key.clear();
        last_key.extend_from_slice(stream.key());
        start = Bound::Excluded(&last_key);
        page_size = (2 * page_size).min(TERM_PAGE_SIZE);
    }
    Ok(terms)
}

async fn term_stream<'a>(
    dict: &'a TermDictionary,
    start: Bound<&[u8]>,
    end: Option<&[u8]>,
    limit: u64,
) -> crate::Result<TermStreamer<'a>> {
    let range = dict.range().limit(limit);
    let mut range = match start {
        Bound::Included(key) => range.ge(key),
        Bound::Excluded(key) => range.gt(key),
        Bound::Unbounded => range,
    };
    if let Some(key) = end {
        range = range.lt(key);
    }
    range
        .into_stream_async()
        .await
        .map_err(|error| SearchError::from(error).with_context("failed to load sstable range"))
}

struct LiveTermFilter<'a> {
    index: &'a InvertedIndexReader,
    alive: &'a AliveBitSet,
    deleted: u32,
    postings_cache: FileByteRangeCache,
    memory: &'a SplitWarmupMemory,
}

impl LiveTermFilter<'_> {
    #[allow(deprecated)]
    async fn append_live_terms(
        &self,
        mut pending: &[(Term, TermInfo)],
        terms: &mut Vec<Vec<u8>>,
        limit: u64,
    ) -> crate::Result<()> {
        while let Some((term, info)) = pending.first() {
            if terms.len() as u64 == limit {
                break;
            }
            if info.doc_freq > self.deleted {
                terms.push(term.serialized_term());
                pending = &pending[1..];
                continue;
            }
            // Coalesce adjacent candidates only. A single posting list is indivisible.
            let budget = self.memory.remaining_capacity().min(POSTINGS_BATCH_BYTES);
            let count = pending
                .iter()
                .take_while(|(_, next)| {
                    next.doc_freq <= self.deleted
                        && (next.postings_range.end - info.postings_range.start) as u64 <= budget
                })
                .count()
                .max(1);
            let (batch, rest) = pending.split_at(count);
            let bounds = (Bound::Included(term), Bound::Included(&batch[count - 1].0));
            self.index.warm_postings_range(bounds, None, false).await?;
            for (candidate, info) in batch {
                if terms.len() as u64 == limit {
                    break;
                }
                if has_live_posting(self.index, info, self.alive)? {
                    terms.push(candidate.serialized_term());
                }
            }
            // This private split cache reads a single field. No postings survive this batch.
            self.memory.release_memory(self.postings_cache.clear());
            pending = rest;
        }
        Ok(())
    }
}

fn has_live_posting(
    index: &InvertedIndexReader,
    info: &TermInfo,
    alive: &AliveBitSet,
) -> crate::Result<bool> {
    let mut postings = index.read_block_postings_from_terminfo(info, IndexRecordOption::Basic)?;
    while !postings.docs().is_empty() {
        if postings.docs().iter().any(|&doc| alive.is_alive(doc)) {
            return Ok(true);
        }
        postings.advance();
    }
    Ok(false)
}

fn term_from_data(field: Field, field_type: &FieldType, data: &[u8]) -> Term {
    let mut term = Term::from_field_bool(field, false);
    term.clear_with_type(field_type.value_type());
    term.append_bytes(data);
    term
}

#[allow(deprecated)]
fn term_to_data(field: Field, field_type: &FieldType, field_value: &[u8]) -> Vec<u8> {
    let mut term = Term::from_field_bool(field, false);
    term.clear_with_type(field_type.value_type());
    term.append_bytes(field_value);
    term.serialized_term().to_vec()
}

/// `leaf` step of list terms.
#[instrument(skip_all)]
pub async fn leaf_list_terms(
    searcher_context: Arc<SearcherContext>,
    request: &ListTermsRequest,
    index_storage: Arc<dyn Storage>,
    splits: &[SplitIdAndFooterOffsets],
) -> Result<LeafListTermsResponse, SearchError> {
    info!(split_offsets = ?PrettySample::new(splits, 5));
    let split_metadatas = splits
        .iter()
        .map(|split| {
            let memory_allocation = compute_initial_memory_allocation(
                split,
                searcher_context
                    .searcher_config
                    .warmup_single_split_initial_allocation,
            )
            // A split search can never reserve more than the per-split limit, which is also lower
            // or equal to the total budget (a reservation above it could never acquire a permit).
            .min(
                searcher_context
                    .searcher_config
                    .effective_warmup_single_split_max_allocation(),
            );
            // query_complexity_factor is 1.0 here (no effect) because list_terms doesn't execute
            // the query.
            let job_cost = compute_split_query_cost(split.num_docs, 1.0);
            crate::search_permit_provider::SplitSearchTaskMetadata {
                memory_allocation,
                job_cost,
            }
        })
        .collect();
    let task_metadata = crate::search_permit_provider::LeafSearchTaskMetadata {
        priority: 0,
        splits: split_metadatas,
    };
    // We have added offloading leaf search to lambdas, but not for list_terms yet.
    // TODO (Add it)
    // https://github.com/quickwit-oss/quickwit/issues/6150
    let permits = searcher_context
        .search_permit_provider
        .get_permits(task_metadata)
        .await;
    let leaf_search_single_split_futures: Vec<_> = splits
        .iter()
        .zip(permits.into_iter())
        .map(|(split, search_permit_recv)| {
            let index_storage_clone = index_storage.clone();
            let searcher_context_clone = searcher_context.clone();
            async move {
                let leaf_split_search_permit = search_permit_recv.await;
                // TODO dedicated counter and timer?
                LEAF_LIST_TERMS_SPLITS_TOTAL.inc();
                let timer = HistogramTimer::new(&LEAF_SEARCH_SPLIT_DURATION_SECS);
                let leaf_search_single_split_res = leaf_list_terms_single_split(
                    &searcher_context_clone,
                    request,
                    index_storage_clone,
                    split.clone(),
                    &leaf_split_search_permit,
                )
                .await;
                timer.observe_duration();
                // Explicitly drop the permit for readability.
                // This should always happen after the ephemeral search cache is dropped. The
                // split's `CachingDirectory` holds the other reference to the warmup memory,
                // together with the ephemeral search cache, so the warmup memory is freed here.
                std::mem::drop(leaf_split_search_permit);

                leaf_search_single_split_res.map_err(|err| SplitSearchError {
                    split_id: split.split_id.clone(),
                    error: err.to_string(),
                    retryable_error: err.is_retryable_on_another_searcher(),
                })
            }
        })
        .collect();

    let split_search_results = futures::future::join_all(leaf_search_single_split_futures).await;

    let (split_search_responses, failed_splits): (
        Vec<LeafListTermsResponse>,
        Vec<SplitSearchError>,
    ) = split_search_results
        .into_iter()
        .partition_map(|split_search_res| match split_search_res {
            Ok(split_search_resp) => Either::Left(split_search_resp),
            Err(err) => Either::Right(err),
        });

    let merged_iter = split_search_responses
        .into_iter()
        .map(|leaf_search_response| leaf_search_response.terms)
        .kmerge()
        .dedup();
    let terms: Vec<Vec<u8>> = if let Some(limit) = request.max_hits {
        merged_iter.take(limit as usize).collect()
    } else {
        merged_iter.collect()
    };

    let merged_search_response = LeafListTermsResponse {
        num_hits: terms.len() as u64,
        terms,
        num_attempted_splits: splits.len() as u64,
        failed_splits,
    };

    Ok(merged_search_response)
}

#[cfg(test)]
mod tests {
    use quickwit_directories::{
        CachingDirectory, DebugProxyDirectory, HotDirectory, write_hotcache,
    };
    use quickwit_storage::OwnedBytes;
    use tantivy::directory::RamDirectory;
    use tantivy::indexer::NoMergePolicy;
    use tantivy::schema::{Schema, TEXT};
    use tantivy::{Index, doc};

    use super::*;
    use crate::warmup_memory::GlobalWarmupMemory;

    #[tokio::test]
    async fn test_masked_list_terms_bounds_postings_memory() -> anyhow::Result<()> {
        let mut schema = Schema::builder();
        let field = schema.add_text_field("body", TEXT);
        let directory = RamDirectory::create();
        let index = Index::create(directory.clone(), schema.build(), Default::default())?;
        let mut writer = index.writer_with_num_threads(1, 15_000_000)?;
        writer.set_merge_policy(Box::new(NoMergePolicy));
        let removed = (0..1200).map(|i| format!("term{i:04}")).join(" ");
        writer.add_document(doc!(field => format!("{removed} shared")))?;
        writer.add_document(doc!(field => "shared survivor"))?;
        writer.commit()?;
        writer.delete_term(Term::from_field_text(field, "term0000"));
        writer.commit()?;
        writer.wait_merging_threads()?;

        let mut hotcache = Vec::new();
        write_hotcache(directory.clone(), &mut hotcache)?;
        let reads = DebugProxyDirectory::wrap(directory);
        let cache = ByteRangeCache::with_infinite_capacity();
        let global = GlobalWarmupMemory::with_limits_and_free_callback(
            ByteSize::mb(1),
            ByteSize::mb(1),
            || {},
        );
        let memory = Arc::new(SplitWarmupMemory::new(global.try_allocate(0).unwrap()));
        let caching = CachingDirectory::new(Arc::new(reads.clone()), cache.clone())
            .with_memory_reserver(memory.clone());
        let index = Index::open(HotDirectory::open(caching, OwnedBytes::new(hotcache))?)?;
        let searcher = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()?
            .searcher();
        let segment = searcher.segment_reader(0);
        let field_type = segment.schema().get_field_entry(field).field_type();
        let inverted_index = segment.inverted_index(field)?;
        let mut stream = inverted_index.terms().range().into_stream_async().await?;
        let mut candidate_bytes = 0;
        while stream.advance() {
            if stream.value().doc_freq == 1 {
                candidate_bytes += stream.value().postings_range.len();
            }
        }
        drop(stream);
        let dict_bytes = cache.get_num_bytes();
        assert!(dict_bytes > 0);
        assert!(candidate_bytes > 64);
        // Leave room for 64 bytes of postings beyond the dictionary, across all pages.
        let _other_reads = memory
            .reserve_memory(memory.remaining_capacity() - 64)
            .await?;
        reads.drain_read_operations().for_each(drop);
        let request = ListTermsRequest {
            field: "body".to_string(),
            ..Default::default()
        };
        let terms = list_segment_terms(segment, field, &request, &cache, &memory).await?;
        assert_eq!(
            terms,
            [
                term_to_data(field, field_type, b"shared"),
                term_to_data(field, field_type, b"survivor")
            ]
        );
        let sizes: Vec<_> = reads
            .drain_read_operations()
            .filter(|op| op.path.extension().unwrap() == "idx")
            .map(|op| op.num_bytes)
            .collect();
        assert!(sizes.iter().all(|&size| size <= 64));
        assert_eq!(sizes.iter().sum::<usize>(), candidate_bytes);
        assert_eq!(cache.get_num_bytes(), dict_bytes);
        assert_eq!(memory.remaining_capacity(), 64);
        let _last_bytes = memory.reserve_memory(64).await?;
        let shared_only = ListTermsRequest {
            end_key: Some(b"survivor".to_vec()),
            ..request.clone()
        };
        let terms = list_segment_terms(segment, field, &shared_only, &cache, &memory).await?;
        assert_eq!(terms, [term_to_data(field, field_type, b"shared")]);
        assert_eq!(reads.drain_read_operations().count(), 0);
        let error = list_segment_terms(segment, field, &request, &cache, &memory)
            .await
            .unwrap_err();
        assert!(matches!(error, SearchError::OutOfWarmupMemory(_)));
        assert_eq!(reads.drain_read_operations().count(), 0);
        Ok(())
    }
}
