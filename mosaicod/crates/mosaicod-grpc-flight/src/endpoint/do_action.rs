//! Flight DoAction endpoint implementation.
//!
//! This module implements the main dispatcher for Flight DoAction requests,
//! delegating to specialized handler functions for each action category.

use mosaicod_facade as facade;
use mosaicod_grpc_common::{self as grpc_common, AuthContext};
use mosaicod_hook as hook;
use mosaicod_marshal::{ActionRequest, requests};

use super::actions::{misc, query as query_action, sequence, session, topic};
use crate::flight::{DoActionStream, IntoStream};

pub struct DoActionContext {
    pub inner: facade::Context,
    pub dispatcher: hook::Dispatcher,
}

impl std::ops::Deref for DoActionContext {
    type Target = facade::Context;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

/// Dispatches a Flight action request to the appropriate handler.
///
/// This function serves as the main entry point for all Flight DoAction requests,
/// routing each action type to its specialized handler function. `auth` is the
/// authorization of the call to the endpoint of `action`, already checked as a whole, and
/// each handler checks the resources it acts on.
pub async fn do_action(
    ctx: &DoActionContext,
    action: ActionRequest,
    auth: &AuthContext,
) -> grpc_common::Result<DoActionStream> {
    match action {
        // Sequence
        ActionRequest::SequenceCreate(data) => {
            sequence::create(ctx, auth, data.locator, &data.user_metadata)
                .await?
                .into_stream()
        }
        ActionRequest::SequenceDelete(data) => sequence::delete(ctx, auth, data.locator)
            .await?
            .into_stream(),
        ActionRequest::SequenceInfo(data) => {
            sequence::info(ctx, auth, requests::batch_locators(data)?)
                .await?
                .into_stream()
        }
        ActionRequest::SequenceMetadata(data) => {
            sequence::metadata(ctx, auth, requests::batch_locators(data)?)
                .await?
                .into_stream()
        }
        ActionRequest::SequenceNotificationCreate(data) => sequence::notification_create(
            ctx,
            auth,
            &data.locator,
            &data.notification_type,
            &data.msg,
        )
        .await?
        .into_stream(),
        ActionRequest::SequenceNotificationList(data) => {
            sequence::notification_list(ctx, auth, &data.locator)
                .await?
                .into_stream()
        }
        ActionRequest::SequenceNotificationPurge(data) => {
            sequence::notification_purge(ctx, auth, &data.locator)
                .await?
                .into_stream()
        }

        // Session
        ActionRequest::SessionCreate(data) => session::create(ctx, auth, data.locator)
            .await?
            .into_stream(),
        ActionRequest::SessionFinalize(data) => {
            session::finalize(ctx, auth, &ctx.dispatcher, data.session_uuid)
                .await?
                .into_stream()
        }
        ActionRequest::SessionAbort(data) => {
            session::abort(ctx, auth, requests::session_abort_target(data)?)
                .await?
                .into_stream()
        }

        // Topic
        ActionRequest::TopicCreate(data) => topic::create(
            ctx,
            auth,
            data.locator,
            data.session_uuid,
            data.serialization_format,
            data.ontology_tag,
            &data.user_metadata,
        )
        .await?
        .into_stream(),
        ActionRequest::TopicDelete(data) => {
            topic::delete(ctx, auth, data.locator).await?.into_stream()
        }
        ActionRequest::TopicInfo(data) => topic::info(ctx, auth, requests::batch_locators(data)?)
            .await?
            .into_stream(),
        ActionRequest::TopicMetadata(data) => {
            topic::metadata(ctx, auth, requests::batch_locators(data)?)
                .await?
                .into_stream()
        }
        ActionRequest::TopicNotificationCreate(data) => {
            topic::notification_create(ctx, auth, &data.locator, &data.notification_type, &data.msg)
                .await?
                .into_stream()
        }
        ActionRequest::TopicNotificationList(data) => {
            topic::notification_list(ctx, auth, data.locator)
                .await?
                .into_stream()
        }
        ActionRequest::TopicNotificationPurge(data) => {
            topic::notification_purge(ctx, auth, data.locator)
                .await?
                .into_stream()
        }
        ActionRequest::TopicFilterClusterize(data) => {
            topic::filter_clusterize(ctx, auth, data).await
        }
        ActionRequest::TopicFilterIntersect(data) => {
            topic::filter_intersect(ctx, auth, data.topics, data.intersect_dt_ns).await
        }

        // Query
        ActionRequest::Query(data) => query_action::execute(ctx, requests::query_filter(*data))
            .await?
            .into_stream(),

        // Misc
        ActionRequest::Info(_) => misc::info()?.into_stream(),
    }
}
