//! Session related actions.
use mosaicod_core::{
    self as core,
    types::{
        self,
        authorization::{AuthResource, Endpoint},
    },
};
use mosaicod_facade as facade;
use mosaicod_grpc_common::{self as grpc_common, AuthContext};
use mosaicod_hook as hook;
use mosaicod_marshal::ActionResponse;
use tracing::{info, trace, warn};

pub async fn create(
    ctx: &facade::Context,
    auth: &AuthContext,
    sequence_locator: String,
) -> grpc_common::Result<ActionResponse> {
    info!("requested resource {} creation", sequence_locator);

    let sequence_locator = sequence_locator.parse::<types::SequenceLocator>()?;
    auth.authorize_resource(
        Endpoint::SessionCreate,
        AuthResource::Sequence(&sequence_locator),
    )?;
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

/// Finalizes a session. The caller is authorized on the sequence of the session.
pub async fn finalize(
    ctx: &facade::Context,
    auth: &AuthContext,
    dispatcher: &hook::Dispatcher,
    session_uuid: String,
) -> grpc_common::Result<ActionResponse> {
    info!("finalizing session {}", session_uuid);

    let uuid: types::Uuid = session_uuid
        .parse()
        .map_err(|_| core::Error::bad_uuid(session_uuid))?;

    let sequence_locator = facade::session::sequence_of(ctx, &uuid).await?;
    auth.authorize_resource_as(
        Endpoint::SessionFinalize,
        AuthResource::Sequence(&sequence_locator),
        format!("session with UUID {uuid}"),
    )?;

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

/// Aborts a session. The caller is authorized on the sequence of the session.
pub async fn abort(
    ctx: &facade::Context,
    auth: &AuthContext,
    session: types::SessionAbortTarget,
) -> grpc_common::Result<ActionResponse> {
    warn!("aborting {}", session);

    let sequence_locator = facade::session::abort_target_sequence(ctx, &session).await?;
    auth.authorize_resource_as(
        abort_endpoint(&session),
        AuthResource::Sequence(&sequence_locator),
        &session,
    )?;

    facade::session::abort(ctx, &session, types::allow_data_loss()).await?;

    warn!("{} aborted", session);

    Ok(ActionResponse::session_abort())
}

/// Returns the endpoint of a `session_abort` of `session`.
fn abort_endpoint(session: &types::SessionAbortTarget) -> Endpoint {
    match session {
        types::SessionAbortTarget::Uuid(_) => Endpoint::SessionAbortByUuid,
        types::SessionAbortTarget::Locator(_) => Endpoint::SessionAbortByLocator,
    }
}
