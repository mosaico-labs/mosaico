//! The authorization rules of the server, applied to the decisions of an [`Authorizer`].

use std::sync::Arc;

use mosaicod_core::{
    self as core,
    types::authorization::{AuthResource, Authorizer, Decision, Endpoint},
};

use crate::error::Result;

/// The authorization data of a request, injected by [`AuthMiddleware`](crate::AuthMiddleware).
#[derive(Clone)]
pub struct AuthContext {
    authorizer: Arc<dyn Authorizer>,
}

impl AuthContext {
    pub(crate) fn new(authorizer: Arc<dyn Authorizer>) -> Self {
        Self { authorizer }
    }

    /// Checks the call as a whole with [`Authorizer::authorize_call`].
    ///
    /// Returns an unauthorized error if the call is denied.
    pub fn authorize_call(&self, endpoint: Endpoint) -> Result<()> {
        match self.authorizer.authorize_call(endpoint) {
            Decision::Allow => Ok(()),
            Decision::Deny(denial) => Err(core::Error::unauthorized(denial.reason))?,
        }
    }

    /// Checks one resource of the call with [`Authorizer::authorize_resource`].
    ///
    /// Returns a not found error for the resource if the denial hides it, an unauthorized
    /// error otherwise. A denial of an endpoint that creates the resource
    /// ([`Endpoint::creates_resource`]) is always unauthorized.
    pub fn authorize_resource(&self, endpoint: Endpoint, resource: AuthResource<'_>) -> Result<()> {
        self.authorize_resource_as(endpoint, resource, resource)
    }

    /// Like [`Self::authorize_resource`], but a hidden denial reports `requested` as not found
    /// instead of `resource`. Used by the endpoints whose target isn't the resource checked,
    /// e.g. the session of a `session_abort`, checked on its parent sequence: the answer must be
    /// the same as for a session that doesn't exist.
    pub fn authorize_resource_as(
        &self,
        endpoint: Endpoint,
        resource: AuthResource<'_>,
        requested: impl std::fmt::Display,
    ) -> Result<()> {
        match self.authorizer.authorize_resource(endpoint, resource) {
            Decision::Allow => Ok(()),
            Decision::Deny(denial) if denial.hide && !endpoint.creates_resource() => {
                Err(core::Error::not_found(requested.to_string()))?
            }
            Decision::Deny(denial) => Err(core::Error::unauthorized(denial.reason))?,
        }
    }

    /// Returns the [`Decision`] of [`Authorizer::authorize_resource`], for the endpoints that
    /// report a denied resource without failing the call: batch items and filtered lists.
    pub fn decide_resource(&self, endpoint: Endpoint, resource: AuthResource<'_>) -> Decision {
        self.authorizer.authorize_resource(endpoint, resource)
    }
}
