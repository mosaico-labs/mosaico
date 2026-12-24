//! API keys: the tokens clients authenticate with, their permissions, the
//! [`PermissionsAuthorizer`] that applies those permissions to every call, the [`registry`]
//! that stores the keys and authenticates the tokens, and the [`ApiKeyAuthenticator`] that
//! authenticates the requests of the server with them.
pub mod registry;

mod authenticator;
pub use authenticator::ApiKeyAuthenticator;

mod authorizer;
pub use authorizer::PermissionsAuthorizer;

mod error;
pub use error::ApiKeyError;

mod permission;
pub use permission::{Permission, Permissions};

mod token;
pub use token::*;

mod api_key;
pub use api_key::ApiKey;
