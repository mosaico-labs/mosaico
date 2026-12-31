use std::collections::HashMap;

use futures::TryStreamExt;
use futures::stream::StreamExt;
use mosaicod_config::default;
use mosaicod_core::types::{SequenceTopicGroupSet, authorization::LocatorFilters};
use mosaicod_core::{error::PublicResult as Result, types};
use mosaicod_db as db;
use mosaicod_db::{ChunkToScan, sequences_group_from_topics};
use mosaicod_query as query;
use mosaicod_query::{OntologyPredicateGroup, TimeseriesEngineRef};

use super::Error;

/// Facade used to perform queries in the system, it will handle the dependencies
/// between different components (mainly `query` and `db` modules).
///
/// All complex query logics needs to be implemented inside this facade.
pub struct Query {}

/// Maximum number of topic ids sent to the database in a single query.
const BATCH_SIZE: usize = 4096;
/// Predicates on the same ontology tag, split as in
/// [`OntologyPredicateGroup::split_by_aggregator`].
struct TagGroup {
    tag: String,
    aggregated: OntologyPredicateGroup<query::Value>,
    plain: OntologyPredicateGroup<query::Value>,
}

/// Runs [`db::topic_ids_from_aggregated_filters`] on batches of `on_topic_ids`, with at most
/// `max_concurrent` queries at a time.
async fn aggregated_candidates(
    database: &db::Database,
    predicate_group: OntologyPredicateGroup<query::Value>,
    on_topic_ids: Vec<i32>,
    max_concurrent: usize,
) -> Result<Vec<i32>> {
    let on_topic_chunks = futures::stream::iter(on_topic_ids).chunks(BATCH_SIZE);
    let matched = on_topic_chunks
        .map(move |batch| {
            let predicates = predicate_group.clone();
            async move {
                let mut cx = database.connection();
                db::topic_ids_from_aggregated_filters(&mut cx, predicates, batch).await
            }
        })
        .buffer_unordered(max_concurrent)
        .try_concat()
        .await?;
    Ok(matched)
}

/// Runs [`db::chunks_from_filters`] on batches of `on_topic_ids` and returns the
/// chunks that may match.
async fn chunks_candidates(
    database: &db::Database,
    predicate_group: OntologyPredicateGroup<query::Value>,
    on_topic_ids: Vec<i32>,
    max_concurrent: usize,
) -> Result<Vec<ChunkToScan>> {
    let on_topic_chunks = futures::stream::iter(on_topic_ids).chunks(BATCH_SIZE);

    let chunks_to_scan = on_topic_chunks
        .map(move |batch| {
            let predicates = predicate_group.clone();
            async move {
                let mut cx = database.connection();
                db::chunks_from_filters(&mut cx, predicates, batch).await
            }
        })
        .buffer_unordered(max_concurrent)
        .try_concat()
        .await?;
    Ok(chunks_to_scan)
}

/// Returns the ids of the topics with at least one chunk matching `predicate_group`.
///
/// A topic with a chunk marked as `surely_matches` is returned without reading its data, the
/// others go through [`scan_topic`], at most `max_concurrent` at a time.
async fn filtered_chunk_candidates(
    ts_gw: TimeseriesEngineRef,
    predicate_group: OntologyPredicateGroup<query::Value>,
    on_chunks: Vec<ChunkToScan>,
    max_concurrent: usize,
) -> Result<Vec<i32>> {
    let (matches, candidates): (HashMap<_, _>, HashMap<_, _>) = on_chunks
        .into_iter()
        .fold(HashMap::new(), |mut acc, chunk_to_scan| {
            acc.entry(chunk_to_scan.topic_id)
                .or_insert_with(Vec::new)
                .push(chunk_to_scan);
            acc
        })
        .into_iter()
        .partition(|(_, chunks)| chunks.iter().any(|chunk| chunk.surely_matches));

    let scan_result = futures::stream::iter(candidates)
        .map(move |(_, chunks_to_scan)| {
            let ts_engine = ts_gw.clone();
            let pred = predicate_group.clone();
            async move { scan_topic(chunks_to_scan, ts_engine, pred).await }
        })
        .buffer_unordered(max_concurrent)
        .try_filter_map(|r| async move { Ok(r) })
        .try_collect::<Vec<_>>()
        .await?;

    Ok(matches.into_keys().chain(scan_result).collect())
}

/// Groups the topics by sequence. Returns the ids of the sequences and the groups.
async fn sequence_topic_group_candidates(
    database: &db::Database,
    on_topic_ids: Vec<i32>,
    max_concurrent: usize,
) -> std::result::Result<(Vec<i32>, Vec<types::SequenceTopicGroup>), Error> {
    let on_topic_chunks = futures::stream::iter(on_topic_ids).chunks(BATCH_SIZE);

    let records = on_topic_chunks
        .map(move |batch| async move {
            let mut cx = database.connection();
            db::topic_find_by_ids(&mut cx, batch).await
        })
        .buffer_unordered(max_concurrent)
        .try_concat()
        .await?;

    sequences_group_from_topics(&mut database.connection(), records.into_iter())
        .await
        .map_err(Error::from)
}

/// Reads the chunks of a topic one by one and stops at the first with a row matching
/// `predicates`. Returns the topic id, or `None` if no chunk matches.
async fn scan_topic(
    chunks: Vec<ChunkToScan>,
    ts_engine: TimeseriesEngineRef,
    predicates: OntologyPredicateGroup<query::Value>,
) -> std::result::Result<Option<i32>, Error> {
    for chunk in chunks {
        let serialization_format = chunk.serialization_format().ok_or_else(|| {
            Error::MissingDbData(format!(
                "missing serialization_format in topic `{id}`",
                id = chunk.topic_id
            ))
        })?;

        let qr = ts_engine
            .read(chunk.data_file(), serialization_format, None)
            .await?
            .filter(predicates.clone())?;

        if qr.has_rows().await? {
            return Ok(Some(chunk.topic_id));
        }
    }
    Ok(None)
}

impl Query {
    /// Perform a query in the system, among the topics whose locators pass `locator_filters`.
    ///
    /// # Errors
    ///
    /// Returns a bad request error if a condition is invalid, for example one comparing a
    /// sequence or topic field with an array value, and an internal error if the database or the
    /// query engine fails.
    pub async fn query(
        filter: query::Filter,
        locator_filters: &LocatorFilters,
        ts_gw: query::TimeseriesEngineRef,
        db: db::Database,
    ) -> Result<types::SequenceTopicGroupSet> {
        let max_concurrent = default::params().max_concurrent_chunk_queries.value.get();
        let (seq_filt, top_filt, on_filt) = filter.into_parts();

        let mut surviving_seq: Option<Vec<i32>> = None;
        let mut result: Option<types::SequenceTopicGroupSet> = None;

        if let Some(ontology_filter) = on_filt {
            let groups: Vec<TagGroup> = ontology_filter
                .into_ontology_predicate_group()
                .split_by_ontology_tag()
                .into_iter()
                .filter(|g| !g.group.is_empty())
                .map(|ont_grp| {
                    let tag = ont_grp.group[0].ontology_field().ontology_tag().to_owned();
                    let (aggregated, plain) = ont_grp.split_by_aggregator();
                    TagGroup {
                        tag,
                        aggregated,
                        plain,
                    }
                })
                .collect();

            for tag_group in groups {
                let mut cx = db.connection();

                let mut on_topic_ids = db::topic_from_query_filter(
                    &mut cx,
                    seq_filt.clone(),
                    top_filt.clone(),
                    Some(&tag_group.tag),
                    surviving_seq.as_deref(),
                    locator_filters,
                )
                .await?;

                // Aggregated predicates are resolved on the chunk stats stored in the db,
                // the resulting topics restrict the search of the plain predicates.
                if !tag_group.aggregated.group.is_empty() {
                    on_topic_ids = aggregated_candidates(
                        &db,
                        tag_group.aggregated,
                        on_topic_ids,
                        max_concurrent,
                    )
                    .await?;
                }

                if !tag_group.plain.group.is_empty() {
                    let stream_chunk_to_scan = chunks_candidates(
                        &db,
                        tag_group.plain.clone(),
                        on_topic_ids,
                        max_concurrent,
                    )
                    .await?;

                    on_topic_ids = filtered_chunk_candidates(
                        ts_gw.clone(),
                        tag_group.plain.clone(),
                        stream_chunk_to_scan,
                        max_concurrent,
                    )
                    .await?;
                }

                let (seq_ids, seq_group) =
                    sequence_topic_group_candidates(&db, on_topic_ids, max_concurrent).await?;

                if seq_ids.is_empty() {
                    return Ok(SequenceTopicGroupSet::empty());
                }
                surviving_seq = Some(seq_ids);

                result = Some(match result {
                    Some(ret) => ret.merge(seq_group.into()),
                    None => seq_group.into(),
                });
            }
        } else {
            let mut cx = db.connection();
            let on_topic_ids = db::topic_from_query_filter(
                &mut cx,
                seq_filt,
                top_filt,
                None,
                None,
                locator_filters,
            )
            .await?;

            let (_, seq_group) =
                sequence_topic_group_candidates(&db, on_topic_ids, max_concurrent).await?;

            result = Some(seq_group.into());
        }
        Ok(result.unwrap_or_default())
    }
}
