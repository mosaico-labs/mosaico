//! The authorization rules of the server, applied to the decisions of an [`Authorizer`].

use std::sync::Arc;

use mosaicod_core::{
    self as core,
    types::{
        SequenceLocator, SessionLocator, TopicLocator,
        authorization::{AuthResource, Authorizer, Decision, Endpoint},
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
    /// Returns an unauthorized error if the call is denied.
    pub fn authorize_call(&self) -> Result<()> {
        match self.authorizer.authorize_call(self.endpoint) {
            Decision::Allow => Ok(()),
            Decision::Deny(denial) => Err(core::Error::unauthorized(denial.reason))?,
        }
    }

    /// Checks a sequence the call acts on with [`Authorizer::authorize_resource`].
    ///
    /// Returns a not found error for the sequence if the denial hides it, an unauthorized
    /// error otherwise.
    pub fn authorize_sequence(&self, sequence: &SequenceLocator) -> Result<()> {
        self.authorize(AuthResource::Sequence(sequence), sequence)
    }

    /// Checks a topic the call acts on with [`Authorizer::authorize_resource`].
    ///
    /// Returns a not found error for the topic if the denial hides it, an unauthorized error
    /// otherwise.
    pub fn authorize_topic(&self, topic: &TopicLocator) -> Result<()> {
        self.authorize(AuthResource::Topic(topic), topic)
    }

    /// Checks a call on a session, authorized on the session's parent sequence.
    ///
    /// A hidden denial reports `reported` as not found, the same answer as for a session that
    /// doesn't exist, so the caller learns nothing about the parent sequence. `reported` is the
    /// session as the caller named it, e.g. "session with UUID …" for a session given by UUID.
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

    /// Checks `resource`, reporting a hidden denial as `reported` not found.
    fn authorize(
        &self,
        resource: AuthResource<'_>,
        reported: impl std::fmt::Display,
    ) -> Result<()> {
        match self.authorizer.authorize_resource(self.endpoint, resource) {
            Decision::Allow => Ok(()),
            Decision::Deny(denial) if denial.hide_resource => {
                Err(core::Error::not_found(reported.to_string()))?
            }
            Decision::Deny(denial) => Err(core::Error::unauthorized(denial.reason))?,
        }
    }
}
