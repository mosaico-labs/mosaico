//! User metadata actions.

use mosaicod_facade as facade;
use mosaicod_grpc_common as grpc_common;
use mosaicod_marshal::{self as marshal, ActionResponse};
use tracing::{info, trace};

/// Returns the keys and types of the user metadata of sequences or topics.
///
/// Like `query`, it doesn't authorize the single sequences and topics, so keys and counts can
/// come from resources that the caller isn't authorized to access.
pub async fn schema(
    ctx: &facade::Context,
    request: marshal::requests::MetadataSchema,
) -> grpc_common::Result<ActionResponse> {
    info!("requesting the metadata schema");

    let (scope, filter) = marshal::requests::metadata_schema_params(request)?;

    trace!("metadata schema of {scope:?} with filter {filter:?}");

    let schema = facade::metadata::schema(&ctx.db, scope, filter).await?;

    Ok(ActionResponse::metadata_schema(schema))
}
