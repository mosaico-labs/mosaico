//! Sequence-related actions.
use mosaicod_core::types::{self, MetadataBlob};
use mosaicod_facade as facade;
use mosaicod_grpc_common as grpc_common;
use mosaicod_marshal::{self as marshal, ActionResponse};
use tracing::{info, trace, warn};

/// Creates a new sequence with the given name and metadata.
pub(crate) async fn create(
    ctx: &facade::Context,
    locator: String,
    user_metadata: &[u8],
) -> grpc_common::Result<ActionResponse> {
    info!("requested resource {} creation", locator);

    let locator = locator.parse::<types::SequenceLocator>()?;

    // Empty `user_metadata` means no metadata was provided, not malformed JSON.
    let user_mdata = if user_metadata.is_empty() {
        None
    } else {
        Some(marshal::JsonMetadataBlob::try_from_slice(user_metadata)?)
    };

    // No sequence record was found, let's write it
    let sequence_uuid = facade::sequence::try_create(ctx, &locator, user_mdata).await?;

    trace!("created resource {} with uuid {}", locator, sequence_uuid);

    Ok(ActionResponse::sequence_create())
}

/// Deletes a sequence.
pub async fn delete(ctx: &facade::Context, name: String) -> grpc_common::Result<ActionResponse> {
    warn!("requested deletion of resource {}", name);

    let locator = name.parse::<types::SequenceLocator>()?;
    facade::sequence::delete(ctx, &locator, types::allow_data_loss()).await?;

    warn!("resource {} deleted", locator);

    Ok(ActionResponse::sequence_delete())
}

/// Returns the info of a batch of sequences.
pub async fn info(
    ctx: &facade::Context,
    locators: Vec<String>,
) -> grpc_common::Result<ActionResponse> {
    trace!("requested info of {} sequences", locators.len());

    let items = super::batch::lookup(locators, async |locators: Vec<types::SequenceLocator>| {
        facade::sequence::info_batch(ctx, &locators).await
    })
    .await?;

    Ok(ActionResponse::sequence_info(items))
}

/// Returns the user metadata of a batch of sequences.
pub async fn metadata(
    ctx: &facade::Context,
    locators: Vec<String>,
) -> grpc_common::Result<ActionResponse> {
    trace!("requested metadata of {} sequences", locators.len());

    let items = super::batch::lookup(locators, async |locators: Vec<types::SequenceLocator>| {
        facade::sequence::user_metadata_batch(ctx, &locators).await
    })
    .await?;

    Ok(ActionResponse::sequence_metadata(items)?)
}

/// Creates a notification for a sequence.
pub async fn notification_create(
    ctx: &facade::Context,
    name: &str,
    notification_type: &str,
    msg: &str,
) -> grpc_common::Result<ActionResponse> {
    info!("new notification for {}", name);

    let ntype: types::NotificationType = notification_type
        .parse()
        .map_err(|_| grpc_common::Error::invalid_notification_type(notification_type))?;

    let locator = name.parse::<types::SequenceLocator>()?;
    facade::sequence::notify(ctx, &locator, ntype, msg).await?;

    Ok(ActionResponse::sequence_notification_create())
}

/// Lists all notifications for a sequence.
pub async fn notification_list(
    ctx: &facade::Context,
    name: &str,
) -> grpc_common::Result<ActionResponse> {
    info!("notification list for {}", name);

    let locator = name.parse::<types::SequenceLocator>()?;
    let notifications = facade::sequence::notification_list(ctx, locator).await?;

    Ok(ActionResponse::sequence_notification_list(notifications))
}

/// Purges all notifications for a sequence.
pub async fn notification_purge(
    ctx: &facade::Context,
    name: &str,
) -> grpc_common::Result<ActionResponse> {
    warn!("notification purge for {}", name);

    let locator = name.parse::<types::SequenceLocator>()?;
    facade::sequence::notification_purge(ctx, &locator).await?;

    Ok(ActionResponse::sequence_notification_purge())
}
