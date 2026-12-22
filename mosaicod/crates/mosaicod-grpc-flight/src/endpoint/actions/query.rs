//! Query-related actions.

use mosaicod_core::types::SequenceTopicGroup;
use mosaicod_facade as facade;
use mosaicod_grpc_common::{self as grpc_common, telemetry};
use mosaicod_marshal::{self as marshal, ActionResponse};
use serde_json::json;
use tracing::{info, trace};

/// Executes a query and returns matching groups.
pub async fn execute(
    ctx: &facade::Context,
    query: marshal::requests::QueryFilter,
) -> grpc_common::Result<ActionResponse> {
    info!("performing a query");

    let started = std::time::Instant::now();
    // The query arrives as protobuf, which has no JSON form: record its debug rendering.
    let raw_query = telemetry::enabled().then(|| format!("{query:?}"));

    let filter = marshal::query_filter_from_proto(query)?;

    trace!("query filter: {:?}", filter);

    let groups =
        facade::Query::query(filter, ctx.timeseries_querier.clone(), ctx.db.clone()).await?;

    trace!("groups found: {:?}", groups);

    if let Some(raw_query) = raw_query {
        let groups: Vec<SequenceTopicGroup> = groups.into();
        telemetry::emit(
            "query",
            json!({
                "query": raw_query,
                "duration_ms": started.elapsed().as_secs_f64() * 1e3,
                "result_sequences": groups.len(),
                "result_topics": groups.iter().map(|g| g.topics.len()).sum::<usize>(),
            }),
        );
        return Ok(ActionResponse::query(groups.into()));
    }

    Ok(ActionResponse::query(groups))
}
