//! User metadata actions.

use mosaicod_facade as facade;
use mosaicod_grpc_common as grpc_common;
use mosaicod_marshal::{self as marshal, ActionResponse};
use tracing::{info, trace};

/// Returns the keys and types of the user metadata of sequences or topics.
///
/// Like `query`, it doesn't authorize single sequences and topics: keys and counts can come
/// from ones that the caller can't access.
///
/// # Errors
///
/// Returns an error if the request is invalid or the database can't be read.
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
