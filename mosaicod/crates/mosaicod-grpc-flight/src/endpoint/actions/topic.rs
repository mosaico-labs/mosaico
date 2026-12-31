//! Topic-related actions.

use arrow::error::ArrowError;
use datafusion::physical_plan::{EmptyRecordBatchStream, SendableRecordBatchStream};
use futures::StreamExt;
use mosaicod_core::{
    self as core,
    types::{self, MetadataBlob, TopicLocator},
};
use mosaicod_ext as ext;
use mosaicod_ext::arrow_filter::{Cluster, ClusteringError, topic_filter_clusterize};
use mosaicod_facade::{self as facade};
use mosaicod_grpc_common::{self as grpc_common, AuthContext};
use mosaicod_marshal::{self as marshal, ActionResponse, requests};
use mosaicod_query_model as query_model;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tracing::{Instrument, error, info, trace, warn};

use crate::flight::DoActionStream;

const MAX_BUFFER_CHANNEL_SIZE: usize = 128;

/// Returns the info of a batch of topics.
pub async fn info(
    ctx: &facade::Context,
    auth: &AuthContext,
    locators: Vec<String>,
) -> grpc_common::Result<ActionResponse> {
    trace!("requested info of {} topics", locators.len());

    let items = super::batch::lookup(
        locators,
        |locator: &TopicLocator| auth.decide_topic(locator),
        async |locators: Vec<TopicLocator>| facade::topic::info_batch(ctx, &locators).await,
    )
    .await?;

    Ok(ActionResponse::topic_info(items))
}

/// Returns the user metadata of a batch of topics.
pub async fn metadata(
    ctx: &facade::Context,
    auth: &AuthContext,
    locators: Vec<String>,
) -> grpc_common::Result<ActionResponse> {
    trace!("requested metadata of {} topics", locators.len());

    let items = super::batch::lookup(
        locators,
        |locator: &TopicLocator| auth.decide_topic(locator),
        async |locators: Vec<TopicLocator>| {
            facade::topic::user_metadata_batch(ctx, &locators).await
        },
    )
    .await?;

    Ok(ActionResponse::topic_metadata(items)?)
}

/// Creates the topic described by `request`, in the session it names, and returns its UUID.
///
/// # Errors
///
/// Returns an error if the caller isn't allowed to create the topic, if the locator, the
/// serialization format, the user metadata or the session UUID is malformed, or if the topic
/// can't be created in the session (see [`facade::topic::try_create`]).
pub async fn create(
    ctx: &facade::Context,
    auth: &AuthContext,
    request: requests::TopicCreate,
) -> grpc_common::Result<ActionResponse> {
    info!("requested resource {} creation", request.locator);

    let topic_locator = request.locator.parse::<types::TopicLocator>()?;
    auth.authorize_topic(&topic_locator)?;

    let serialization_format = marshal::try_format_from_i32(request.serialization_format)?;

    // Empty `user_metadata` means no metadata was provided, not malformed JSON.
    let user_mdata = if request.user_metadata.is_empty() {
        None
    } else {
        Some(marshal::JsonMetadataBlob::try_from_slice(
            &request.user_metadata,
        )?)
    };

    let received_session_uuid: types::Uuid = request
        .session_uuid
        .parse()
        .map_err(|_| core::Error::bad_uuid(request.session_uuid))?;

    let topic_uuid = facade::topic::try_create(
        ctx,
        &topic_locator,
        &received_session_uuid,
        &request.ontology_tag,
        serialization_format,
        user_mdata,
    )
    .await?;

    trace!(
        "resource `{}` created with uuid {}",
        topic_locator, topic_uuid,
    );

    Ok(ActionResponse::topic_create(topic_uuid))
}

/// Deletes a topic (it doesn't matter if it's still open or archived).
pub async fn delete(
    ctx: &facade::Context,
    auth: &AuthContext,
    locator: String,
) -> grpc_common::Result<ActionResponse> {
    warn!("requested deletion of resource `{}`", locator);

    let topic_locator = locator.parse::<types::TopicLocator>()?;
    auth.authorize_topic(&topic_locator)?;
    facade::topic::delete(ctx, &topic_locator, types::allow_data_loss()).await?;

    warn!("resource {} deleted", topic_locator);

    Ok(ActionResponse::topic_delete())
}

/// Creates a notification for a topic.
pub async fn notification_create(
    ctx: &facade::Context,
    auth: &AuthContext,
    locator: &str,
    notification_type: &str,
    msg: &str,
) -> grpc_common::Result<ActionResponse> {
    info!("notification for {}", locator);

    let topic_locator = locator.parse::<types::TopicLocator>()?;
    auth.authorize_topic(&topic_locator)?;

    let notification_type = notification_type
        .parse()
        .map_err(|_| grpc_common::Error::invalid_notification_type(notification_type))?;

    facade::topic::notify(ctx, &topic_locator, notification_type, msg).await?;

    Ok(ActionResponse::topic_notification_create())
}

/// Lists all notifications for a topic.
pub async fn notification_list(
    ctx: &facade::Context,
    auth: &AuthContext,
    locator: String,
) -> grpc_common::Result<ActionResponse> {
    info!("notification list for {}", locator);

    let topic_locator = locator.parse::<types::TopicLocator>()?;
    auth.authorize_topic(&topic_locator)?;
    let notifications = facade::topic::notification_list(ctx, &topic_locator).await?;

    Ok(ActionResponse::topic_notification_list(notifications))
}

/// Purges all notifications for a topic.
pub async fn notification_purge(
    ctx: &facade::Context,
    auth: &AuthContext,
    locator: String,
) -> grpc_common::Result<ActionResponse> {
    warn!("notification purge for {}", locator);

    let topic_locator = locator.parse::<types::TopicLocator>()?;
    auth.authorize_topic(&topic_locator)?;
    facade::topic::notification_purge(ctx, &topic_locator).await?;

    Ok(ActionResponse::topic_notification_purge())
}

/// Builds a filtered streaming query over a topic.
///
/// Reads the topic's Parquet data with the provided ontology_filter and
/// optional ts window applied as predicate pushdown, returning a lazy
/// SendableRecordBatchStream of matching record batches.
pub async fn query_by_timestamp(
    context: &facade::Context,
    locator: &types::TopicLocator,
    ts: Option<types::TimestampRange>,
    ontology_filter: query_model::OntologyFilter,
) -> grpc_common::Result<SendableRecordBatchStream> {
    let params = facade::topic::streaming_read_prepare(context, locator).await?;
    let format = params.properties.serialization_format;
    let topic_tag = &params.properties.ontology_tag;

    // Check if filter tag is registered before execute query
    for filter_tag in ontology_filter.ontology_tags() {
        if filter_tag != topic_tag {
            Err(core::Error::unsupported_ontology_type(format!(
                "wrong ontology tag {filter_tag}, topic uses {topic_tag}"
            )))?;
        }
    }

    // A topic without data has no data files to read
    let Some(optimal_batch_size) = params.optimal_batch_size else {
        return Ok(Box::pin(EmptyRecordBatchStream::new(
            ext::arrow::empty_schema_ref(),
        )));
    };

    let mut result = context
        .timeseries_querier
        .read_folder(params.data_folder_path, format, Some(optimal_batch_size))
        .await?;

    if let Some(ts_range) = ts {
        result = result.filter_by_timestamp_range(ts_range)?;
    }

    result = result.filter(ontology_filter.into_ontology_predicate_group())?;

    Ok(result.stream().await?)
}

type ClusteringResult = Result<Cluster, ClusteringError>;

pub async fn filter_clusterize(
    ctx: &facade::Context,
    auth: &AuthContext,
    params: requests::TopicClusterizeParams,
) -> grpc_common::Result<DoActionStream> {
    info!("filter clusterize for {}", params.locator);

    let topic_locator = params.locator.parse::<types::TopicLocator>()?;
    auth.authorize_topic(&topic_locator)?;

    let ontology_filter = requests::topic_clusterize_ontology(&params)?;
    let rx = spawn_cluster_stream(
        ctx,
        topic_locator,
        params.clustering_dt_ns,
        ontology_filter,
        params
            .timestamp_range
            .map(marshal::timestamp_range_from_proto),
    )
    .await?;

    let stream = rx.map(|res| match res {
        Ok(cluster) => cluster_to_flight_result(cluster, ActionResponse::topic_filter_clusterize),
        Err(e) => Err(e.to_status()),
    });

    Ok(Box::pin(stream))
}

/// Sets up the full pipeline for a single topic: validates input, opens the
/// filtered RecordBatch stream, spawns the clustering task, and returns the
/// receiver end of the cluster channel.
async fn spawn_cluster_stream(
    ctx: &facade::Context,
    topic_locator: TopicLocator,
    clustering_dt_ns: u64,
    ontology_filter: query_model::OntologyFilter,
    timestamp_range: Option<types::TimestampRange>,
) -> grpc_common::Result<ReceiverStream<ClusteringResult>> {
    if let Some(ts_range) = &timestamp_range
        && ts_range.is_empty()
    {
        Err(core::Error::bad_timestamp_range(*ts_range))?;
    }

    // Check at least one ontology filter is present
    if ontology_filter.is_empty() {
        Err(core::Error::bad_request(format!(
            "At least 1 filtering condition is required, found {}",
            ontology_filter.len()
        )))?;
    }

    // Check clustering_dt_ns
    let dt_ns = if clustering_dt_ns == 0 {
        u64::MAX
    } else {
        clustering_dt_ns
    };

    // Setup query
    let timestamp_column = core::constants::ARROW_SCHEMA_COLUMN_NAME_INDEX_TIMESTAMP.to_owned();

    // RecordBatch stream filtered by timestamp if any and ontology
    let batch_stream = query_by_timestamp(ctx, &topic_locator, timestamp_range, ontology_filter)
        .await?
        .map(|item| item.map_err(|e| ArrowError::ExternalError(Box::new(e))));

    // Channel Setup
    // Bridges the background clustering task with the gRPC response stream.
    // The channel carries ['Result<Cluster, ClusteringError>`]: the task pushes
    // successful clusters and streaming-time errors, in the order they occur.
    // The downstream `map` converts each variant into the corresponding Flight
    // payload or [`tonic::Status`], so the client sees errors interleaved with
    // data at the exact position where they happened.
    let (tx, rx) = mpsc::channel::<ClusteringResult>(MAX_BUFFER_CHANNEL_SIZE);

    spawn_clustering_task(tx.clone(), async move {
        topic_filter_clusterize(batch_stream, dt_ns, &timestamp_column, tx).await
    });

    Ok(ReceiverStream::new(rx))
}

/// Runs a clustering task in the background. The task sends its results to `out`.
///
/// If `task` panics, the client receives an error as the last item of the stream. Without this
/// error, the stream would end normally, and the client could not tell that clusters are missing.
fn spawn_clustering_task(
    out: mpsc::Sender<ClusteringResult>,
    task: impl Future<Output = Result<(), ClusteringError>> + Send + 'static,
) {
    // A spawned task doesn't inherit the span that the embedding program may have opened.
    tokio::spawn(
        async move {
            if let Err(e) = tokio::spawn(task.in_current_span()).await {
                error!("clustering task failed: {e}");
                let _ = out.send(Err(ClusteringError::Interrupted)).await;
            }
        }
        .in_current_span(),
    );
}

/// Converts a [`Cluster`] into an [`arrow_flight::Result`] payload.
///
/// `F` is a one-shot closure that selects the correct [`ActionResponse`] variant
/// for the operation being performed, either a clusterize or an intersect result.
fn cluster_to_flight_result<F>(
    cluster: Cluster,
    action_builder: F,
) -> Result<arrow_flight::Result, tonic::Status>
where
    F: FnOnce(Cluster) -> ActionResponse,
{
    let bytes = action_builder(cluster).bytes();
    Ok(arrow_flight::Result::new(bytes))
}

pub async fn filter_intersect(
    ctx: &facade::Context,
    auth: &AuthContext,
    topics: Vec<requests::TopicClusterizeParams>,
    intersect_dt_ns: u64,
) -> grpc_common::Result<DoActionStream> {
    info!("filter intersect for {} topics", topics.len());

    if topics.len() < 2 {
        Err(core::Error::bad_request(
            "at least 2 topics are required".to_string(),
        ))?;
    }

    let locators = topics
        .iter()
        .map(|t| {
            t.locator
                .parse::<TopicLocator>()
                .map_err(|_| core::Error::bad_request("invalid topic locator".to_string()))
        })
        .collect::<Result<Vec<_>, _>>()?;

    for locator in &locators {
        auth.authorize_topic(locator)?;
    }

    // All topics must belong to the same sequence.
    let first_seq = &locators[0].sequence;
    for loc in &locators[1..] {
        if loc.sequence != *first_seq {
            Err(core::Error::bad_request(format!(
                "all topics must belong to sequence {first_seq}, but {loc} belongs to {}",
                loc.sequence
            )))?;
        }
    }

    // One clustering task per topic
    let mut receivers = Vec::with_capacity(topics.len());
    for (tfc, topic_locator) in topics.into_iter().zip(locators) {
        let ontology = requests::topic_clusterize_ontology(&tfc)?;
        let rx = spawn_cluster_stream(
            ctx,
            topic_locator,
            tfc.clustering_dt_ns,
            ontology,
            tfc.timestamp_range.map(marshal::timestamp_range_from_proto),
        )
        .await?;
        receivers.push(rx);
    }

    let (out_tx, out_rx) = mpsc::channel::<ClusteringResult>(MAX_BUFFER_CHANNEL_SIZE);

    spawn_clustering_task(
        out_tx.clone(),
        intersect_cluster_streams(receivers, intersect_dt_ns, out_tx),
    );

    let stream = ReceiverStream::new(out_rx).map(|res| match res {
        Ok(cluster) => cluster_to_flight_result(cluster, ActionResponse::topic_filter_intersect),
        Err(e) => Err(e.to_status()),
    });

    Ok(Box::pin(stream))
}

/// At each step the stream with the smallest end_ns (min_end) is always
/// advanced. If all active clusters overlap within intersect_dt_ns
/// (max_start <= min_end + dt) an intersection is emitted before advancing.
///
/// Natural exhaustion of any stream stops the algorithm: with fewer streams
/// than originally requested, intersections are no longer meaningful.
/// A stream error terminates the intersection immediately: the error is
/// forwarded to the client as the last item and the function returns.
async fn intersect_cluster_streams(
    streams: Vec<ReceiverStream<ClusteringResult>>,
    intersect_dt_ns: u64,
    out: mpsc::Sender<ClusteringResult>,
) -> Result<(), ClusteringError> {
    let mut current_cluster: Vec<Cluster> = Vec::new();
    let mut active_streams: Vec<ReceiverStream<ClusteringResult>> = Vec::new();

    for mut stream in streams {
        match advance_one(&mut stream).await {
            Ok(Some(c)) => {
                current_cluster.push(c);
                active_streams.push(stream);
            }
            Ok(None) => return Ok(()), // a topic without clusters cannot intersect the others
            Err(e) => {
                out.send(Err(e))
                    .await
                    .map_err(|_| ClusteringError::ChannelClosed)?;
                return Ok(());
            }
        }
    }

    let mut cluster_id: u64 = 0;

    loop {
        if current_cluster.is_empty() {
            break;
        }

        let mut max_start = i64::MIN;
        let mut min_end = i64::MAX;
        let mut idx = 0;

        for (i, c) in current_cluster.iter().enumerate() {
            let end = c.timestamp_range.end.map_or(i64::MAX, i64::from);
            if min_end > end {
                min_end = end;
                idx = i;
            }

            let start = c.timestamp_range.start.map_or(i64::MIN, i64::from);
            if max_start < start {
                max_start = start;
            }
        }

        let start_le_end_plus_dt = match min_end.checked_add_unsigned(intersect_dt_ns) {
            Some(sum) => max_start <= sum,
            None => true,
        };

        if start_le_end_plus_dt {
            let (start_ns, end_ns) = if max_start <= min_end {
                (max_start, min_end)
            } else {
                // Split intersect_dt_ns symmetrically but round the second half
                // up (ceiling) so that lo + hi == intersect_dt_ns exactly.
                // Without this, odd values truncate both halves to the same
                // floor and produce start_ns > end_ns when gap == intersect_dt_ns.
                let lo = intersect_dt_ns / 2;
                let hi = intersect_dt_ns - lo;
                (
                    max_start.saturating_sub_unsigned(lo),
                    min_end.saturating_add_unsigned(hi),
                )
            };
            out.send(Ok(Cluster {
                id: cluster_id,
                timestamp_range: types::TimestampRange::between(start_ns.into(), end_ns.into()),
            }))
            .await
            .map_err(|_| ClusteringError::ChannelClosed)?;
            cluster_id += 1;
        }

        match advance_one(&mut active_streams[idx]).await {
            Ok(Some(c)) => current_cluster[idx] = c,
            Ok(None) => break, // empty stream
            Err(e) => {
                out.send(Err(e))
                    .await
                    .map_err(|_| ClusteringError::ChannelClosed)?;
                return Ok(());
            }
        }
    }

    Ok(())
}

/// Reads the next item from stream. Returns Some(cluster) on success,
/// None on natural exhaustion, Err(e) on a stream error.
#[inline]
async fn advance_one(
    stream: &mut ReceiverStream<ClusteringResult>,
) -> Result<Option<Cluster>, ClusteringError> {
    match stream.next().await {
        Some(Ok(c)) => Ok(Some(c)),
        Some(Err(e)) => Err(e),
        None => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cluster(id: u64) -> Cluster {
        Cluster {
            id,
            timestamp_range: types::TimestampRange::between(10.into(), 20.into()),
        }
    }

    #[tokio::test]
    async fn panic_in_clustering_task_ends_stream_with_error() {
        let (tx, mut rx) = mpsc::channel::<ClusteringResult>(MAX_BUFFER_CHANNEL_SIZE);

        spawn_clustering_task(tx.clone(), async move {
            tx.send(Ok(cluster(0))).await.unwrap();
            panic!("intentional panic after the first cluster");
        });

        assert_eq!(rx.recv().await.unwrap().unwrap(), cluster(0));
        assert!(matches!(
            rx.recv().await,
            Some(Err(ClusteringError::Interrupted))
        ));
        assert!(rx.recv().await.is_none());
    }

    #[tokio::test]
    async fn completed_clustering_task_ends_stream_without_error() {
        let (tx, mut rx) = mpsc::channel::<ClusteringResult>(MAX_BUFFER_CHANNEL_SIZE);

        spawn_clustering_task(tx.clone(), async move {
            tx.send(Ok(cluster(0))).await.unwrap();
            Ok(())
        });

        assert_eq!(rx.recv().await.unwrap().unwrap(), cluster(0));
        assert!(rx.recv().await.is_none());
    }
}
