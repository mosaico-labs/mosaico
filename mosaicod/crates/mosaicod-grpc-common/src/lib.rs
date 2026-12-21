//! Shared primitives for all mosaicod gRPC services.
//!
//! Provides the building blocks that every service crate depends on:
//! - [`AuthLayer`] — Tower layer that authenticates every request (except on the gRPC health
//!   checking methods) with an [`Authenticator`], e.g. the API keys with
//!   [`ApiKeyAuthenticator`], and injects the caller's authorizer into the request
//!   extensions.
//! - [`AuthContext`] — the authorization checks of a call to one endpoint, returned by
//!   [`auth_context`](fn@auth_context), applying the server's rules to the decisions of the
//!   caller's [`Authorizer`](mosaicod_core::types::authorization::Authorizer).
//! - [`Error`] / [`Result`] — server-level error type with mapping to
//!   [`tonic::Status`] codes via [`PublicErrorGrpcExt`].
//! - [`ShutdownNotifier`] — thin wrapper around a [`CancellationToken`](tokio_util::sync::CancellationToken)
//!   used to coordinate graceful shutdown across tasks.
//!
mod api_key;
pub use api_key::*;

mod auth_context;
pub use auth_context::*;

mod authenticator;
pub use authenticator::*;

mod middleware;
pub use middleware::*;

mod error;
pub use error::*;

mod shutdown;
pub use shutdown::*;
