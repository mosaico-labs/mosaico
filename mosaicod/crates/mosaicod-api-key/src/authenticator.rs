//! Authentication with the API keys.

use std::sync::Arc;

use mosaicod_core::{self as core, error::BoxPublicError, types::authorization::Authorizer};
use mosaicod_db as db;
use mosaicod_grpc_common::{Authenticator, AuthenticatorFactory, BoxFuture, Result};
use tracing::warn;

use crate::{
    self as api_key, PermissionsAuthorizer,
    registry::{self, TokenError},
};

/// The header carrying the API key.
const MOSAICO_API_KEY_TOKEN: &str = "mosaico-api-key-token";

/// Authenticates the caller with the API key sent in the `mosaico-api-key-token` header.
/// The caller is then authorized by the permissions of the key.
///
/// A missing, malformed, unknown or expired key is rejected with an unauthenticated error.
pub struct ApiKeyAuthenticator {
    db: db::Database,
}

impl ApiKeyAuthenticator {
    /// Returns the factory of the authenticator.
    pub fn factory() -> AuthenticatorFactory {
        Arc::new(|db| Arc::new(Self { db }))
    }
}

impl Authenticator for ApiKeyAuthenticator {
    fn authenticate<'a>(
        &'a self,
        headers: &'a http::HeaderMap,
    ) -> BoxFuture<'a, Result<Arc<dyn Authorizer>>> {
        Box::pin(async move {
            let token = headers
                .get(MOSAICO_API_KEY_TOKEN)
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default();

            if token.is_empty() {
                Err(core::Error::unauthenticated(
                    "missing API key in request header".to_owned(),
                ))?
            }

            // Rejects malformed tokens before any DB request.
            let token: api_key::Token = token.parse().map_err(|e: api_key::ApiKeyError| {
                core::Error::unauthenticated(format!("malformed API key: {e}"))
            })?;

            // Both rejections get the same error, so a client cannot probe which
            // fingerprints are registered.
            let api_key_does_not_exist = || -> BoxPublicError {
                core::Error::unauthenticated("API key does not exist.".to_owned()).into()
            };
            let api_key = registry::authenticate(&self.db, &token)
                .await
                .map_err(|e| match e {
                    TokenError::UnknownFingerprint => api_key_does_not_exist(),
                    TokenError::PayloadMismatch => {
                        // Legitimate clients practically never get here: typos fail
                        // parsing and revoked keys are unknown fingerprints. The
                        // fingerprint is public, so logging it is safe.
                        warn!(
                            fingerprint = token.fingerprint(),
                            "API key rejected: payload does not match the key registered under this fingerprint"
                        );
                        api_key_does_not_exist()
                    }
                    TokenError::Other(e) => e,
                })?;

            if api_key.is_expired() {
                Err(core::Error::unauthenticated(
                    "API key is expired.".to_owned(),
                ))?;
            }

            Ok(Arc::new(PermissionsAuthorizer(api_key.permission)) as _)
        })
    }
}
