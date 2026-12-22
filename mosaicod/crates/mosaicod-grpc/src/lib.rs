//! Entry point for the mosaicod gRPC server.
//!
//! This crate wires together the Arrow Flight service ([`mosaicod_grpc_flight`])
//! and the event broker service (`mosaicod-grpc-broker`) into a single runnable
//! server process. It owns the [`Server`] struct that binds both services to their
//! configured addresses and coordinates graceful shutdown through a shared
//! [`ShutdownNotifier`](mosaicod_grpc_common::ShutdownNotifier). Alongside them it serves the
//! gRPC health checking protocol (see [`health`]).
pub mod health;

mod server;
pub use mosaicod_grpc_common::{ApiKeyAuthenticator, Authenticator, AuthenticatorFactory};
pub use server::*;
