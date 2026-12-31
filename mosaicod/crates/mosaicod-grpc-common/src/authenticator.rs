//! Authentication of the requests: who the caller is, and which [`Authorizer`] checks them.

use std::{pin::Pin, sync::Arc};

use mosaicod_core::types::authorization::{AllowAllAuthorizer, Authorizer};
use mosaicod_db as db;

use crate::error::Result;

/// A boxed future, as returned by [`Authenticator::authenticate`].
pub type BoxFuture<'a, T> = Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

/// Authenticates the caller of a request and builds its [`Authorizer`].
pub trait Authenticator: Send + Sync {
    /// Authenticates the caller from the headers of the request, and returns its authorizer.
    ///
    /// # Errors
    ///
    /// Returns the error sent back to the caller if the request can't be authenticated: an
    /// unauthenticated error when its credentials are missing or not valid. A caller that is
    /// authenticated but not allowed to do something is denied by its [`Authorizer`], not here.
    fn authenticate<'a>(
        &'a self,
        headers: &'a http::HeaderMap,
    ) -> BoxFuture<'a, Result<Arc<dyn Authorizer>>>;
}

/// Builds the [`Authenticator`] of the server, given the database of the server.
///
/// The server calls it once it is connected to the database, so an authenticator can use the
/// database without building its own connection.
pub type AuthenticatorFactory = Arc<dyn Fn(db::Database) -> Arc<dyn Authenticator> + Send + Sync>;

/// Performs no authentication and allows every request.
pub struct PassthroughAuthenticator;

impl PassthroughAuthenticator {
    /// Returns the factory of the authenticator.
    #[must_use]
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
