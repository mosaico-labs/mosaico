//! Session related actions.
use mosaicod_core::{self as core, types};
use mosaicod_facade as facade;
use mosaicod_grpc_common as grpc_common;
use mosaicod_hook as hook;
use mosaicod_marshal::ActionResponse;
use tracing::{info, trace, warn};

pub async fn create(
    ctx: &facade::Context,
    sequence_locator: String,
) -> grpc_common::Result<ActionResponse> {
    info!("requested resource {} creation", sequence_locator);

    let sequence_locator = sequence_locator.parse::<types::SequenceLocator>()?;
    let (session_locator, session_uuid) =
        facade::session::try_create(ctx, sequence_locator).await?;

    trace!(
        "created session {} with uuid {}",
        session_locator, session_uuid
    );

    Ok(ActionResponse::session_create(
        session_locator,
        session_uuid,
    ))
}

pub async fn finalize(
    ctx: &facade::Context,
    dispatcher: &hook::Dispatcher,
    session_uuid: String,
) -> grpc_common::Result<ActionResponse> {
    info!("finalizing session {}", session_uuid);

    let uuid: types::Uuid = session_uuid
        .parse()
        .map_err(|_| core::Error::bad_uuid(session_uuid))?;

    match facade::session::finalize(ctx, &uuid).await? {
        facade::session::FinalizeOutcome::Finalized(metadata) => {
            trace!("session `{}` finalized", uuid);
            dispatcher.emit(types::HookEvent::SessionUploaded(metadata));
            Ok(ActionResponse::session_finalize(false))
        }
        facade::session::FinalizeOutcome::Discarded => {
            warn!("session `{}` had no topics: discarded", uuid);
            Ok(ActionResponse::session_finalize(true))
        }
    }
}

pub async fn abort(
    ctx: &facade::Context,
    session: types::SessionAbortTarget,
) -> grpc_common::Result<ActionResponse> {
    warn!("aborting {}", session);

    facade::session::abort(ctx, &session, types::allow_data_loss()).await?;

    warn!("{} aborted", session);

    Ok(ActionResponse::session_abort())
}
