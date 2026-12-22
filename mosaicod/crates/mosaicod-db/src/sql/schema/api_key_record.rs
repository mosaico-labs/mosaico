use mosaicod_core::types;

/// A row of `api_key_t`: a stored API key, as the database keeps it.
pub struct ApiKeyRecord {
    /// Unique identifier of the authorization policy used as primary key.
    ///
    /// This identifier is the fingerprint part of the API key.
    pub(crate) fingerprint: Vec<u8>,

    /// SHA-256 hash of the payload part of the API key.
    pub(crate) payload_hash: Vec<u8>,

    /// Permissions are stored as 2 bytes (for future usages, and since some modern database
    /// system have no support for 1 byte words).
    pub(crate) permissions: i16,

    /// Authorization policy description.
    pub description: String,

    /// UNIX timestamp in milliseconds since the creation.
    pub(crate) creation_unix_timestamp: i64,

    /// UNIX timestamp in milliseconds of the expiration date.
    pub(crate) expiration_unix_timestamp: Option<i64>,
}

impl ApiKeyRecord {
    /// The fingerprint of the key's token, as stored.
    pub fn fingerprint(&self) -> &[u8] {
        &self.fingerprint
    }

    /// The SHA-256 hash of the payload of the key's token.
    pub fn payload_hash(&self) -> &[u8] {
        &self.payload_hash
    }

    /// The permission bits of the key, as stored.
    pub fn permissions(&self) -> i16 {
        self.permissions
    }

    pub fn creation_timestamp(&self) -> types::Timestamp {
        types::Timestamp::from(self.creation_unix_timestamp)
    }

    pub fn expiration_timestamp(&self) -> Option<types::Timestamp> {
        self.expiration_unix_timestamp.map(Into::into)
    }
}
