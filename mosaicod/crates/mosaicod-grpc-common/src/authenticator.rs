//! Authentication of the requests: who the caller is, and which [`Authorizer`] checks them.

use std::{pin::Pin, sync::Arc};

use mosaicod_core::types::authorization::{AllowAllAuthorizer, Authorizer};
use mosaicod_facade as facade;

use crate::error::Result;

/// A boxed future, as returned by [`Authenticator::authenticate`].
pub type BoxFuture<'a, T> = Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

/// Authenticates the caller of a request and builds its [`Authorizer`].
pub trait Authenticator: Send + Sync {
    /// Authenticates the caller from the headers of the request.
    ///
    /// Returns the authorizer of the caller, or the error sent back to the caller if the
    /// request can't be authenticated.
    fn authenticate<'a>(
        &'a self,
        headers: &'a http::HeaderMap,
    ) -> BoxFuture<'a, Result<Arc<dyn Authorizer>>>;
}

/// Builds the [`Authenticator`] of the server, given the context of the server.
pub type AuthenticatorFactory =
    Arc<dyn Fn(facade::Context) -> Arc<dyn Authenticator> + Send + Sync>;

/// Authenticates nobody: every request is allowed to do everything.
pub struct PassthroughAuthenticator;

impl PassthroughAuthenticator {
    /// Returns the factory of the authenticator.
    pub fn factory() -> AuthenticatorFactory {
        Arc::new(|_| Arc::new(Self))
    }
}

impl Authenticator for PassthroughAuthenticator {
    fn authenticate<'a>(
        &'a self,
        _headers: &'a http::HeaderMap,
    ) -> BoxFuture<'a, Result<Arc<dyn Authorizer>>> {
        Box::pin(async { Ok(Arc::new(AllowAllAuthorizer) as _) })
    }
}
