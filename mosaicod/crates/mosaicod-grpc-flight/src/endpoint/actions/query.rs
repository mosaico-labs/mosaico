//! Query-related actions.

use mosaicod_core::types::authorization::{FilterScope, LocatorFilters};
use mosaicod_facade as facade;
use mosaicod_grpc_common::{self as grpc_common, AuthContext};
use mosaicod_marshal::{self as marshal, ActionResponse};
use mosaicod_query as query;
use tracing::{info, trace};

/// Executes a query and returns matching groups, among the resources the caller may see.
pub async fn execute(
    ctx: &facade::Context,
    auth: &AuthContext,
    query: marshal::requests::QueryFilter,
) -> grpc_common::Result<ActionResponse> {
    info!("performing a query");

    let filter = marshal::query_filter_from_proto(query)?;

    trace!("query filter: {:?}", filter);

    let locator_filters = locator_filters(auth, &filter);

    let groups = facade::Query::query(
        filter,
        &locator_filters,
        ctx.timeseries_querier.clone(),
        ctx.db.clone(),
    )
    .await?;

    trace!("groups found: {:?}", groups);

    Ok(ActionResponse::query(groups))
}

/// Returns the locator filters of `filter`: the filter of every scope its conditions use, and
/// the one of the topics returned.
fn locator_filters(auth: &AuthContext, filter: &query::Filter) -> LocatorFilters {
    // The topics are always returned. Their filter also covers the conditions on their name,
    // creation time, ontology tag and serialization format.
    let mut scopes = vec![FilterScope::Topic];

    if let Some(sequence) = &filter.sequence {
        if sequence.name.is_some() || sequence.created_at.is_some() {
            scopes.push(FilterScope::Sequence);
        }
        if !sequence.user_metadata.is_empty() {
            scopes.push(FilterScope::SequenceMetadata);
        }
    }

    if filter
        .topic
        .as_ref()
        .is_some_and(|topic| !topic.user_metadata.is_empty())
    {
        scopes.push(FilterScope::TopicMetadata);
    }

    if filter
        .ontology
        .as_ref()
        .is_some_and(|ontology| !ontology.is_empty())
    {
        scopes.push(FilterScope::TopicData);
    }

    scopes
        .into_iter()
        .map(|scope| (scope, auth.locator_filter(scope)))
        .collect()
}
