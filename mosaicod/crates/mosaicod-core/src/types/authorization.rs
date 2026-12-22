//! Authorization of the requests: what a caller is allowed to do, on which resources.
//!
//! Every request is checked by an [`Authorizer`] in two steps: once as a whole, with
//! [`Authorizer::authorize_call`], before its content is validated, then once for each
//! sequence or topic it acts on, with [`Authorizer::authorize_resource`].

use super::{SequenceLocator, TopicLocator};

/// A server endpoint, as seen by an [`Authorizer`].
///
/// The list is not `#[non_exhaustive]`, so an [`Authorizer`] mapping every endpoint to its own
/// rules fails to compile when a new endpoint is added.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Endpoint {
    ListFlights,
    GetFlightInfo,
    GetSchema,
    DoGet,
    DoPut,
    Info,
    Query,
    SequenceCreate,
    SequenceDelete,
    SequenceInfo,
    SequenceMetadata,
    SequenceNotificationCreate,
    SequenceNotificationList,
    SequenceNotificationPurge,
    SessionCreate,
    SessionFinalize,
    /// `session_abort` of a session identified by its UUID.
    SessionAbortByUuid,
    /// `session_abort` of a session identified by its locator.
    SessionAbortByLocator,
    TopicCreate,
    TopicDelete,
    TopicInfo,
    TopicMetadata,
    TopicNotificationCreate,
    TopicNotificationList,
    TopicNotificationPurge,
    TopicFilterClusterize,
    TopicFilterIntersect,
}

impl Endpoint {
    /// Returns the name the client calls the endpoint by.
    pub fn name(self) -> &'static str {
        match self {
            Self::ListFlights => "list_flights",
            Self::GetFlightInfo => "get_flight_info",
            Self::GetSchema => "get_schema",
            Self::DoGet => "do_get",
            Self::DoPut => "do_put",
            Self::Info => "info",
            Self::Query => "query",
            Self::SequenceCreate => "sequence_create",
            Self::SequenceDelete => "sequence_delete",
            Self::SequenceInfo => "sequence_info",
            Self::SequenceMetadata => "sequence_metadata",
            Self::SequenceNotificationCreate => "sequence_notification_create",
            Self::SequenceNotificationList => "sequence_notification_list",
            Self::SequenceNotificationPurge => "sequence_notification_purge",
            Self::SessionCreate => "session_create",
            Self::SessionFinalize => "session_finalize",
            Self::SessionAbortByUuid | Self::SessionAbortByLocator => "session_abort",
            Self::TopicCreate => "topic_create",
            Self::TopicDelete => "topic_delete",
            Self::TopicInfo => "topic_info",
            Self::TopicMetadata => "topic_metadata",
            Self::TopicNotificationCreate => "topic_notification_create",
            Self::TopicNotificationList => "topic_notification_list",
            Self::TopicNotificationPurge => "topic_notification_purge",
            Self::TopicFilterClusterize => "topic_filter_clusterize",
            Self::TopicFilterIntersect => "topic_filter_intersect",
        }
    }

    /// Whether the call creates the resource it is checked on. A denial of such a call is
    /// never hidden: the caller chose the name of the new resource, so answering that it is
    /// missing would reveal nothing and only confuse them.
    pub fn creates_resource(self) -> bool {
        matches!(self, Self::SequenceCreate | Self::TopicCreate)
    }
}

/// A resource a request acts on.
///
/// The session endpoints act on the parent sequence of the session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthResource<'a> {
    Sequence(&'a SequenceLocator),
    Topic(&'a TopicLocator),
}

impl std::fmt::Display for AuthResource<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Sequence(locator) => write!(f, "{locator}"),
            Self::Topic(locator) => write!(f, "{locator}"),
        }
    }
}

/// The outcome of an authorization check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    Allow,
    Deny(Denial),
}

/// Why a request was denied, and how the denial is reported to the caller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Denial {
    /// If `true`, the caller can't see the resource: it is told the resource doesn't exist,
    /// exactly as if it were missing. If `false`, the caller is told it isn't authorized.
    /// Ignored by [`Authorizer::authorize_call`], which has no resource to hide.
    pub hide: bool,
    /// Message sent to the caller when the denial is reported as unauthorized. It must not
    /// name the resource: the resource checked can differ from the one the caller asked for,
    /// e.g. the parent sequence of a session.
    pub reason: String,
}

impl Decision {
    /// A denial reported to the caller as unauthorized, with `reason`.
    pub fn deny(reason: impl Into<String>) -> Self {
        Self::Deny(Denial {
            hide: false,
            reason: reason.into(),
        })
    }

    /// A denial reported to the caller as if the resource didn't exist.
    pub fn hide() -> Self {
        Self::Deny(Denial {
            hide: true,
            reason: String::new(),
        })
    }
}

/// Decides what the caller of a request is allowed to do.
///
/// An authorizer is built for each request by an authenticator, from the caller's credentials.
pub trait Authorizer: Send + Sync {
    /// Checks a call as a whole, before its content is validated.
    fn authorize_call(&self, endpoint: Endpoint) -> Decision;

    /// Checks one resource a call acts on. Called after [`Self::authorize_call`] allowed the
    /// call, once for each sequence or topic the call reads, writes or deletes.
    fn authorize_resource(&self, endpoint: Endpoint, resource: AuthResource<'_>) -> Decision;
}

/// Allows every call and every resource.
pub struct AllowAllAuthorizer;

impl Authorizer for AllowAllAuthorizer {
    fn authorize_call(&self, _endpoint: Endpoint) -> Decision {
        Decision::Allow
    }

    fn authorize_resource(&self, _endpoint: Endpoint, _resource: AuthResource<'_>) -> Decision {
        Decision::Allow
    }
}
