use thiserror::Error;

/// Error returned when parsing an unknown [`DbTlsMode`].
#[derive(Debug, Error, PartialEq, Eq)]
#[error(
    "unknown database TLS mode (expected one of: disable, allow, prefer, require, verify-ca, verify-full)"
)]
pub struct DbTlsModeError;

/// How TLS is negotiated when connecting to the database.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum DbTlsMode {
    /// Use the database driver's configured mode.
    #[default]
    DriverDefault,
    /// Connect without TLS.
    Disable,
    /// Connect without TLS. The current driver does not retry with TLS.
    Allow,
    /// Try a TLS connection first, falling back to a non-TLS connection if unavailable.
    Prefer,
    /// Require encryption without verifying the server certificate.
    Require,
    /// Require TLS and verify that the server certificate is signed by a trusted CA.
    VerifyCa,
    /// Require TLS, verify the server certificate against a trusted CA, and verify the hostname.
    VerifyFull,
}

impl std::str::FromStr for DbTlsMode {
    type Err = DbTlsModeError;

    /// Parses a mode, ignoring ASCII case.
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.to_ascii_lowercase().as_str() {
            "disable" => Ok(Self::Disable),
            "allow" => Ok(Self::Allow),
            "prefer" => Ok(Self::Prefer),
            "require" => Ok(Self::Require),
            "verify-ca" => Ok(Self::VerifyCa),
            "verify-full" => Ok(Self::VerifyFull),
            _ => Err(DbTlsModeError),
        }
    }
}
