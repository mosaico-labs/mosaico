//! The authorization rules of the server, applied to the decisions of an [`Authorizer`].

use std::sync::Arc;

use mosaicod_core::{
    self as core,
    types::{
        SequenceLocator, SessionLocator, TopicLocator,
        authorization::{
            AuthResource, Authorizer, Decision, Denial, Endpoint, FilterScope, LocatorFilter,
        },
    },
};

use crate::error::Result;

/// The authorizer of an authenticated request, injected in its extensions by
/// [`AuthMiddleware`](crate::AuthMiddleware).
///
/// Private to the crate, so that only the middleware can insert it and only
/// [`auth_context`](fn@crate::auth_context) can read it.
#[derive(Clone)]
pub(crate) struct Authenticated(Arc<dyn Authorizer>);

impl Authenticated {
    pub(crate) fn new(authorizer: Arc<dyn Authorizer>) -> Self {
        Self(authorizer)
    }

    pub(crate) fn for_endpoint(&self, endpoint: Endpoint) -> AuthContext {
        AuthContext {
            authorizer: self.0.clone(),
            endpoint,
        }
    }
}

/// The authorization of one call to one endpoint, given to the code that serves it.
///
/// Built by [`auth_context`](fn@crate::auth_context) for the endpoint called.
#[derive(Clone)]
pub struct AuthContext {
    authorizer: Arc<dyn Authorizer>,
    endpoint: Endpoint,
}

impl AuthContext {
    /// Checks the call as a whole with [`Authorizer::authorize_call`].
    ///
    /// # Errors
    ///
    /// Returns an unauthorized error if the call is denied: with the message of a
    /// [`Denial::Unauthorized`], or a generic one for a [`Denial::HideResource`], since a call
    /// has no resource to hide.
    pub fn authorize_call(&self) -> Result<()> {
        match self.authorizer.authorize_call(self.endpoint) {
            Decision::Allow => Ok(()),
            Decision::Deny(Denial::Unauthorized(reason)) => Err(core::Error::unauthorized(reason))?,
            Decision::Deny(Denial::HideResource) => Err(core::Error::unauthorized(format!(
                "not allowed to call the `{}` endpoint",
                self.endpoint.name()
            )))?,
        }
    }

    /// Checks a sequence the call acts on with [`Authorizer::authorize_resource`].
    ///
    /// # Errors
    ///
    /// Returns an unauthorized error for a [`Denial::Unauthorized`], and a not found error for
    /// the sequence for a [`Denial::HideResource`].
    pub fn authorize_sequence(&self, sequence: &SequenceLocator) -> Result<()> {
        self.authorize(AuthResource::Sequence(sequence), sequence)
    }

    /// Checks a topic the call acts on with [`Authorizer::authorize_resource`].
    ///
    /// # Errors
    ///
    /// Returns an unauthorized error for a [`Denial::Unauthorized`], and a not found error for
    /// the topic for a [`Denial::HideResource`].
    pub fn authorize_topic(&self, topic: &TopicLocator) -> Result<()> {
        self.authorize(AuthResource::Topic(topic), topic)
    }

    /// Checks a call on a session, authorized on the session's parent sequence.
    ///
    /// `reported` is the session as the caller named it, e.g. "session with UUID …" for a
    /// session given by UUID.
    ///
    /// # Errors
    ///
    /// Returns an unauthorized error for a [`Denial::Unauthorized`]. For a
    /// [`Denial::HideResource`], returns a not found error for `reported`, the same answer as for
    /// a session that doesn't exist, so the caller learns nothing about the parent sequence.
    pub fn authorize_session(
        &self,
        session: &SessionLocator,
        reported: impl std::fmt::Display,
    ) -> Result<()> {
        self.authorize(AuthResource::Sequence(&session.sequence), reported)
    }

    /// Returns the [`Decision`] of [`Authorizer::authorize_resource`] on a sequence, for the
    /// endpoints that report a denied sequence without failing the call: batch items.
    pub fn decide_sequence(&self, sequence: &SequenceLocator) -> Decision {
        self.authorizer
            .authorize_resource(self.endpoint, AuthResource::Sequence(sequence))
    }

    /// Returns the [`Decision`] of [`Authorizer::authorize_resource`] on a topic, for the
    /// endpoints that report a denied topic without failing the call: batch items and
    /// filtered lists.
    pub fn decide_topic(&self, topic: &TopicLocator) -> Decision {
        self.authorizer
            .authorize_resource(self.endpoint, AuthResource::Topic(topic))
    }

    /// Returns the [`LocatorFilter`] of [`Authorizer::locator_filter`] for `scope`, for the
    /// endpoints that return lists.
    pub fn locator_filter(&self, scope: FilterScope) -> LocatorFilter {
        self.authorizer.locator_filter(self.endpoint, scope)
    }

    /// Checks `resource`, reporting a [`Denial::HideResource`] as `reported` not found.
    fn authorize(
        &self,
        resource: AuthResource<'_>,
        reported: impl std::fmt::Display,
    ) -> Result<()> {
        match self.authorizer.authorize_resource(self.endpoint, resource) {
            Decision::Allow => Ok(()),
            Decision::Deny(Denial::Unauthorized(reason)) => Err(core::Error::unauthorized(reason))?,
            Decision::Deny(Denial::HideResource) => {
                Err(core::Error::not_found(reported.to_string()))?
            }
        }
    }
}
