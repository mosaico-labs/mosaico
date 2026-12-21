//! The authorization rules of the server, applied to the decisions of an [`Authorizer`].

use std::sync::Arc;

use mosaicod_core::{
    self as core,
    types::authorization::{AuthResource, Authorizer, Decision, Endpoint},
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

    /// Checks one resource of the call with [`Authorizer::authorize_resource`].
    ///
    /// Returns a not found error for the resource if the denial hides it, an unauthorized
    /// error otherwise. A denial of an endpoint that creates the resource
    /// ([`Endpoint::creates_resource`]) is always unauthorized.
    pub fn authorize_resource(&self, resource: AuthResource<'_>) -> Result<()> {
        self.authorize_resource_as(resource, resource)
    }

    /// Checks `resource` for a target that has no permissions of its own and is checked
    /// through the resource that holds it, such as a session through its sequence.
    ///
    /// If the denial hides the resource, the error reports `requested` as not found, the same
    /// answer the caller gets for a session that doesn't exist, so the error reveals nothing
    /// about the sequence. Otherwise, it behaves as [`Self::authorize_resource`].
    pub fn authorize_resource_as(
        &self,
        resource: AuthResource<'_>,
        requested: impl std::fmt::Display,
    ) -> Result<()> {
        match self.authorizer.authorize_resource(self.endpoint, resource) {
            Decision::Allow => Ok(()),
            Decision::Deny(denial) if denial.hide && !self.endpoint.creates_resource() => {
                Err(core::Error::not_found(requested.to_string()))?
            }
            Decision::Deny(denial) => Err(core::Error::unauthorized(denial.reason))?,
        }
    }

    /// Returns the [`Decision`] of [`Authorizer::authorize_resource`], for the endpoints that
    /// report a denied resource without failing the call: batch items and filtered lists.
    pub fn decide_resource(&self, resource: AuthResource<'_>) -> Decision {
        self.authorizer.authorize_resource(self.endpoint, resource)
    }
}
