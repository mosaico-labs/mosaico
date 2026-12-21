use mosaicod_core::types;
use naphta::U15;

/// To inspect inner fields this type needs to be converted in a [`types::ApiKey`].
pub struct ApiKeyRecord {
    /// Unique identifier of the authorization policy used as primary key.
    ///
    /// This identifier is the fingerprint part of the API key.
    pub(crate) fingerprint: Vec<u8>,

    /// SHA-256 hash of the payload part of the API key.
    pub(crate) payload_hash: Vec<u8>,

    /// Permissions are stored as 2 bytes (for future usages, and since some modern database
    /// system have no support for 1 byte words).
    pub(crate) permissions: U15,

    /// Authorization policy description.
    pub description: String,

    /// UNIX timestamp in milliseconds since the creation.
    pub(crate) creation_unix_timestamp: i64,

    /// UNIX timestamp in milliseconds of the expiration date.
    pub(crate) expiration_unix_timestamp: Option<i64>,
}

impl TryFrom<ApiKeyRecord> for types::ApiKey {
    type Error = types::auth::ApiKeyError;

    fn try_from(value: ApiKeyRecord) -> Result<Self, Self::Error> {
        let payload_hash: types::auth::PayloadHash = value
            .payload_hash
            .try_into()
            .map_err(|_| types::auth::ApiKeyError::BadTokenPayload)?;

        let fingerprint: types::auth::TokenFingerprint = value
            .fingerprint
            .try_into()
            .map_err(|_| types::auth::ApiKeyError::BadTokenFingerprint)?;

        Ok(Self {
            key: types::auth::StoredToken::from_bytes(payload_hash, fingerprint),
            permission: u8::try_from(value.permissions.get())
                .map_err(|_| types::auth::ApiKeyError::InvalidIntToPermissionCast)?
                .try_into()?,
            description: value.description,
            created_at: value.creation_unix_timestamp.into(),
            expires_at: value.expiration_unix_timestamp.map(Into::into),
        })
    }
}

impl From<types::ApiKey> for ApiKeyRecord {
    fn from(value: types::ApiKey) -> Self {
        Self {
            fingerprint: value.fingerprint().as_bytes().into(),
            payload_hash: value.key.payload_hash().to_vec(),
            permissions: value.permission.bits().into(),
            description: value.description,
            creation_unix_timestamp: value.created_at.into(),
            expiration_unix_timestamp: value.expires_at.map(|v| v.into()),
        }
    }
}
