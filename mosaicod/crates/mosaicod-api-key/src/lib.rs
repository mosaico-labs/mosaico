//! API keys: the tokens clients authenticate with, their permissions, the
//! [`PermissionsAuthorizer`] that applies those permissions to every call, and the
//! [`registry`] that stores the keys and authenticates the tokens.
pub mod registry;

mod api_key;
pub use api_key::*;
