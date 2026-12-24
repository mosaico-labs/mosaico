//! The errors of the API keys.

use mosaicod_core::{Error, error::PublicError};

/// Why an API-key operation failed: a malformed token, invalid permissions, or a missing key.
#[derive(thiserror::Error, Debug, PartialEq)]
pub enum ApiKeyError {
    #[error("the token is incomplete")]
    IncompleteToken,

    #[error("bad header")]
    BadTokenHeader,

    #[error("bad payload")]
    BadTokenPayload,

    #[error("bad fingerprint")]
    BadTokenFingerprint,

    #[error("bad length")]
    BadTokenLength,

    #[error("fingerprint mismatch")]
    TokenFingerprintMismatch,

    #[error("invalid string to permission cast")]
    InvalidStringToPermissionCast,

    #[error("invalid integer to permission cast")]
    InvalidIntToPermissionCast,

    #[error("missing permissions")]
    MissingPermissions,

    #[error("missing API key in request header")]
    MissingApiKey,
}

impl PublicError for ApiKeyError {
    fn error(&self) -> Error {
        match self {
            Self::MissingPermissions | Self::MissingApiKey => Error::unauthorized(self.to_string()),
            _ => Error::bad_request(self.to_string()),
        }
    }
}
