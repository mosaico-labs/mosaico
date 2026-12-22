use std::str::FromStr;

use crc32fast::Hasher;
use mosaicod_core::{
    self as core, Error,
    error::PublicError,
    types::{
        self, Timestamp,
        authorization::{AuthResource, Authorizer, Decision, Denial, Endpoint},
    },
};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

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

pub type TokenPayload = [u8; Token::PAYLOAD_LENGTH];
pub type TokenFingerprint = [u8; Token::FINGERPRINT_LENGTH];
/// SHA-256 hash of a [`TokenPayload`], as raw bytes: a SHA-256 hash is 32 bytes long.
pub type PayloadHash = [u8; 32];

/// Mosaico API Key.
///
/// Equality runs in constant time (see the [`ConstantTimeEq`] impl): the payload is a
/// secret, and an early-exit comparison would leak how many leading bytes matched.
#[derive(Clone, Copy)]
pub struct Token {
    payload: TokenPayload,
    fingerprint: TokenFingerprint,
}

/// Shows only the fingerprint: the payload is the secret.
impl std::fmt::Debug for Token {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Token")
            .field("fingerprint", &String::from_utf8_lossy(&self.fingerprint))
            .finish_non_exhaustive()
    }
}

impl ConstantTimeEq for Token {
    fn ct_eq(&self, other: &Self) -> subtle::Choice {
        self.payload.ct_eq(&other.payload) & self.fingerprint.ct_eq(&other.fingerprint)
    }
}

impl PartialEq for Token {
    fn eq(&self, other: &Self) -> bool {
        self.ct_eq(other).into()
    }
}

fn compute_fingerprint(payload: &TokenPayload) -> TokenFingerprint {
    let mut hasher = Hasher::new();
    hasher.update(payload);
    let hash = hasher.finalize();

    let tmp = format!("{:0length$x}", hash, length = Token::FINGERPRINT_LENGTH);
    let bytes = tmp.as_bytes();

    bytes.try_into().unwrap()
}

/// Perform all checks required to cast a payload string to
/// the [`TokenPayload`] fixed size array.
fn cast_payload(payload: &str) -> Result<TokenPayload, ApiKeyError> {
    let payload_size_ok = payload.chars().count() == Token::PAYLOAD_LENGTH;

    let payload_is_alphanumeric: bool = payload
        .chars()
        .all(|c| c.is_ascii_digit() || (c.is_ascii_alphabetic() && c.is_lowercase()));

    if !(payload_size_ok && payload_is_alphanumeric) {
        return Err(ApiKeyError::BadTokenPayload);
    }

    Ok(payload.as_bytes().try_into().unwrap())
}

/// Perform all checks required to cast fingerprint string to
/// the [`TokenFingerprint`] fixed size array.
fn cast_fingerprint(fingerprint: &str) -> Result<TokenFingerprint, ApiKeyError> {
    let fingerprint_size_ok = fingerprint.chars().count() == Token::FINGERPRINT_LENGTH;

    let fingerprint_is_alphanumeric: bool = fingerprint
        .chars()
        .all(|c| c.is_ascii_digit() || (c.is_ascii_alphabetic() && c.is_lowercase()));

    if !(fingerprint_size_ok && fingerprint_is_alphanumeric) {
        return Err(ApiKeyError::BadTokenFingerprint);
    }

    Ok(fingerprint.as_bytes().try_into().unwrap())
}

impl Token {
    /// Header included in the token.
    pub const HEADER: &str = "msco";

    /// Number of characters used to generate the token payload.
    const PAYLOAD_LENGTH: usize = 32;

    /// Number of characters used to store the fingerprint.
    ///
    /// The fingerprint is set to 8 characters since is also used as general
    /// token identifier to perform actions like: list, revoke, etc.
    const FINGERPRINT_LENGTH: usize = 8;

    /// Character used to separate header, payload and checksum in the token.
    const SEPARATOR: &str = "_";

    /// Generates a new random token.
    pub fn new() -> Self {
        // Use of `.unwrap()` since we are creating a string of known size with alphanumeric chars
        let payload: TokenPayload = core::random::alphanumeric(Token::PAYLOAD_LENGTH)
            .to_lowercase()
            .as_bytes()
            .try_into()
            .unwrap();

        Self {
            fingerprint: compute_fingerprint(&payload),
            payload,
        }
    }

    pub fn try_from_parts(payload: &str, checksum: &str) -> Result<Self, ApiKeyError> {
        let payload = cast_payload(payload)?;
        let checksum = cast_fingerprint(checksum)?;

        Ok(Self {
            payload,
            fingerprint: checksum,
        })
    }

    pub fn from_bytes(payload: TokenPayload, fingerprint: TokenFingerprint) -> Self {
        Self {
            payload,
            fingerprint,
        }
    }

    pub fn fingerprint(&self) -> &str {
        std::str::from_utf8(&self.fingerprint).unwrap()
    }

    pub fn payload(&self) -> &str {
        std::str::from_utf8(&self.payload).unwrap()
    }
}

impl FromStr for Token {
    type Err = ApiKeyError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let parts: Vec<&str> = s.split(Token::SEPARATOR).collect();

        if parts.len() != 3 {
            return Err(ApiKeyError::IncompleteToken);
        }

        let (header, payload, checksum) = (parts[0], parts[1], parts[2]);

        if header != Token::HEADER {
            return Err(ApiKeyError::BadTokenHeader);
        }

        let payload = cast_payload(payload)?;
        let checksum = cast_fingerprint(checksum)?;

        if checksum != compute_fingerprint(&payload) {
            return Err(ApiKeyError::TokenFingerprintMismatch);
        }

        Ok(Self {
            payload,
            fingerprint: checksum,
        })
    }
}

impl std::fmt::Display for Token {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{header}{separator}{payload}{separator}{checksum}",
            header = Token::HEADER,
            payload = std::str::from_utf8(&self.payload).unwrap(),
            checksum = std::str::from_utf8(&self.fingerprint).unwrap(),
            separator = Token::SEPARATOR,
        )
    }
}

impl Default for Token {
    fn default() -> Self {
        Self::new()
    }
}

/// What the server keeps of a [`Token`]: its fingerprint and a SHA-256 hash of its payload.
///
/// The payload cannot be recovered from the hash, so a stored token cannot be used to
/// authenticate. Check a token presented by a client with [`StoredToken::matches`].
#[derive(Clone, Copy, Debug)]
pub struct StoredToken {
    fingerprint: TokenFingerprint,
    payload_hash: PayloadHash,
}

impl StoredToken {
    /// Builds a stored token from the SHA-256 hash of its payload and its fingerprint.
    pub fn from_bytes(payload_hash: PayloadHash, fingerprint: TokenFingerprint) -> Self {
        Self {
            fingerprint,
            payload_hash,
        }
    }

    /// Builds the stored part of `token`.
    fn from_token(token: &Token) -> Self {
        Self::from_bytes(hash_payload(&token.payload), token.fingerprint)
    }

    /// Returns the public fingerprint that identifies the token.
    pub fn fingerprint(&self) -> &str {
        std::str::from_utf8(&self.fingerprint).unwrap()
    }

    /// Returns the SHA-256 hash of the token's payload.
    pub fn payload_hash(&self) -> &PayloadHash {
        &self.payload_hash
    }

    /// Returns `true` if `token` is the token this was made from.
    ///
    /// Runs in constant time: an early-exit comparison would leak how many leading bytes
    /// of the hash matched.
    #[must_use]
    pub fn matches(&self, token: &Token) -> bool {
        let presented_hash = hash_payload(&token.payload);
        (self.fingerprint.ct_eq(&token.fingerprint) & self.payload_hash.ct_eq(&presented_hash))
            .into()
    }
}

fn hash_payload(payload: &TokenPayload) -> PayloadHash {
    Sha256::digest(payload).into()
}

////////////////////////////////////////////////////////////////////////////////////////////////////
// PERMISSIONS
////////////////////////////////////////////////////////////////////////////////////////////////////

/// A single, independent capability that can be granted to an API Key.
///
/// Permissions are granular and non-hierarchical: they are combined explicitly
/// in a [`Permissions`] set (e.g. `read|write`) and no capability implies
/// another.
/// - **Read**: grants only read access to data
/// - **Write**: grants only write access to data
/// - **Delete**: grants only delete access to data.
#[repr(u8)]
#[derive(Copy, Clone, Debug, PartialEq)]
pub enum Permission {
    Read = 0b0000_0001,
    Write = 0b0000_0010,
    Delete = 0b0000_0100,
}

/// A set of granted [`Permission`]s, stored as an independent bitmask.
///
/// A valid set always grants at least one capability.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Permissions(u8);

impl Permissions {
    const ALL: u8 = Permission::Read as u8 | Permission::Write as u8 | Permission::Delete as u8;

    /// Returns a set granting every capability.
    pub fn all() -> Self {
        Permissions(Self::ALL)
    }

    pub fn can_read(&self) -> bool {
        (self.0 & Permission::Read as u8) != 0
    }

    pub fn can_write(&self) -> bool {
        (self.0 & Permission::Write as u8) != 0
    }

    pub fn can_delete(&self) -> bool {
        (self.0 & Permission::Delete as u8) != 0
    }

    pub fn bits(&self) -> u8 {
        self.0
    }
}

impl From<Permission> for Permissions {
    fn from(value: Permission) -> Self {
        Permissions(value as u8)
    }
}

impl std::fmt::Display for Permissions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut p = Vec::new();
        if self.can_read() {
            p.push("read");
        }
        if self.can_write() {
            p.push("write");
        }
        if self.can_delete() {
            p.push("delete");
        }
        write!(f, "{}", p.join("|"))
    }
}

impl FromStr for Permissions {
    type Err = ApiKeyError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let mut perms: u8 = 0;

        for p in value.split('|') {
            perms |= match p {
                "read" => Permission::Read as u8,
                "write" => Permission::Write as u8,
                "delete" => Permission::Delete as u8,
                _ => return Err(ApiKeyError::InvalidStringToPermissionCast),
            }
        }

        // Every valid token sets a bit, so a non-empty, all-valid input can
        // never be empty here; the guard in `TryFrom` still enforces the
        // invariant for any other construction path.
        Self::try_from(perms)
    }
}

impl TryFrom<u8> for Permissions {
    type Error = ApiKeyError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        if value & !Self::ALL != 0 {
            return Err(ApiKeyError::InvalidIntToPermissionCast);
        }
        if value == 0 {
            return Err(ApiKeyError::MissingPermissions);
        }
        Ok(Permissions(value))
    }
}

/// Represent an authorization policy.
///
/// The policy is composed of:
/// * the stored part of an API key token (see [`StoredToken`])
/// * the associated permissions (like: read, write, ..)
/// * a description to keep track of the purpose of the key
/// * an optional expire date.
#[derive(Clone)]
pub struct ApiKey {
    /// Fingerprint and payload hash of the token that authenticates the key.
    pub key: StoredToken,

    /// Permissions associated with the scope.
    pub permission: Permissions,

    /// Description to keep track of the purpose of the key.
    pub description: String,

    /// Creation timestamp.
    pub created_at: Timestamp,

    /// Expiration timestamp.
    pub expires_at: Option<Timestamp>,
}

impl ApiKey {
    /// Generates a new API key and the token that authenticates it.
    ///
    /// The key keeps only a hash of the token's payload, so the returned token is the only
    /// copy of the secret. The key is created now, and isn't stored: see the facade to
    /// create a key in the system.
    ///
    /// Permissions are granular and independent: each one grants only its own
    /// capability and can be combined explicitly.
    ///
    /// # Example
    /// ```
    /// use mosaicod_api_key::{ApiKey, Permission, Permissions};
    ///
    /// // Read-only key.
    /// let (key, token) = ApiKey::generate(Permission::Read.into(), "dummy key".to_owned(), None);
    /// assert!(key.key.matches(&token));
    ///
    /// // Combined read + write key (write does NOT imply read).
    /// let (key, _) = ApiKey::generate(
    ///     "read|write".parse::<Permissions>().unwrap(),
    ///     "dummy key".to_owned(),
    ///     None,
    /// );
    /// assert!(key.permission.can_read() && key.permission.can_write());
    /// ```
    pub fn generate(
        permission: Permissions,
        description: String,
        expires_at: Option<types::Timestamp>,
    ) -> (Self, Token) {
        let token = Token::new();
        let key = Self {
            key: StoredToken::from_token(&token),
            permission,
            created_at: Timestamp::now(),
            expires_at,
            description,
        };
        (key, token)
    }

    /// Get the fingerprint that identifies this API key.
    pub fn fingerprint(&self) -> &str {
        self.key.fingerprint()
    }

    /// Check if the API key is expired.
    pub fn is_expired(&self) -> bool {
        if let Some(ts) = self.expires_at {
            return ts <= Timestamp::now();
        }

        false
    }
}

/// The [`Authorizer`] of an API key: its permissions apply to every resource, so the whole
/// decision is taken by [`Authorizer::authorize_call`].
#[derive(Debug, Clone, Copy)]
pub struct PermissionsAuthorizer(pub Permissions);

impl Authorizer for PermissionsAuthorizer {
    fn authorize_call(&self, endpoint: Endpoint) -> Decision {
        let Some(permission) = required_permission(endpoint) else {
            return Decision::Allow;
        };

        let (granted, name) = match permission {
            Permission::Read => (self.0.can_read(), "READ"),
            Permission::Write => (self.0.can_write(), "WRITE"),
            Permission::Delete => (self.0.can_delete(), "DELETE"),
        };

        if granted {
            Decision::Allow
        } else {
            Decision::Deny(Denial::Unauthorized(format!(
                "provided API key does not have {name} permission to call the `{}` endpoint.",
                endpoint.name()
            )))
        }
    }

    fn authorize_resource(&self, _endpoint: Endpoint, _resource: AuthResource<'_>) -> Decision {
        Decision::Allow
    }
}

/// Returns the API key permission `endpoint` requires, or `None` if it requires none.
fn required_permission(endpoint: Endpoint) -> Option<Permission> {
    match endpoint {
        Endpoint::ListFlights
        | Endpoint::GetFlightInfo
        | Endpoint::GetSchema
        | Endpoint::DoGet
        | Endpoint::Query
        | Endpoint::SequenceInfo
        | Endpoint::SequenceMetadata
        | Endpoint::SequenceNotificationList
        | Endpoint::TopicInfo
        | Endpoint::TopicMetadata
        | Endpoint::TopicNotificationList
        | Endpoint::TopicFilterClusterize
        | Endpoint::TopicFilterIntersect => Some(Permission::Read),

        Endpoint::DoPut
        | Endpoint::SequenceCreate
        | Endpoint::SequenceNotificationCreate
        | Endpoint::SessionCreate
        | Endpoint::SessionFinalize
        | Endpoint::TopicCreate
        | Endpoint::TopicNotificationCreate => Some(Permission::Write),

        Endpoint::SequenceDelete
        | Endpoint::SequenceNotificationPurge
        | Endpoint::SessionAbortByUuid
        | Endpoint::SessionAbortByLocator
        | Endpoint::TopicDelete
        | Endpoint::TopicNotificationPurge => Some(Permission::Delete),

        Endpoint::Info => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_permissions() {
        let perm = Permissions(Permission::Read as u8);
        assert!(perm.can_read());
        assert!(!perm.can_write());
        assert!(!perm.can_delete());

        let perm = Permissions(Permission::Write as u8);
        assert!(!perm.can_read());
        assert!(perm.can_write());
        assert!(!perm.can_delete());

        let perm = Permissions(Permission::Delete as u8);
        assert!(!perm.can_read());
        assert!(!perm.can_write());
        assert!(perm.can_delete());

        // Check string-to-permission conversion.
        assert_eq!(
            "".parse::<Permissions>().unwrap_err(),
            ApiKeyError::InvalidStringToPermissionCast
        );
        assert_eq!(
            "read".parse::<Permissions>().unwrap(),
            Permissions(Permission::Read as u8)
        );
        assert_eq!(
            "write".parse::<Permissions>().unwrap(),
            Permissions(Permission::Write as u8)
        );
        assert_eq!(
            "delete".parse::<Permissions>().unwrap(),
            Permissions(Permission::Delete as u8)
        );
        assert_eq!(
            "wrong_string".parse::<Permissions>().unwrap_err(),
            ApiKeyError::InvalidStringToPermissionCast
        );

        // Combined permissions round-trip through Display/FromStr.
        let combined = "read|write".parse::<Permissions>().unwrap();
        assert!(combined.can_read() && combined.can_write() && !combined.can_delete());
        assert_eq!(combined.to_string(), "read|write");
        assert_eq!(Permissions::all().to_string(), "read|write|delete");

        // The empty set is rejected on every construction path.
        assert_eq!(
            Permissions::try_from(0).unwrap_err(),
            ApiKeyError::MissingPermissions
        );
        assert_eq!(
            Permissions::try_from(0b1000_0000).unwrap_err(),
            ApiKeyError::InvalidIntToPermissionCast
        );
    }

    #[test]
    fn api_key_create_and_parse() {
        let key = Token::new();
        dbg!(&key.to_string());

        let key_str = key.to_string();

        let _: Token = key_str.parse().expect("Error parsing API key");
    }

    #[test]
    fn token_eq_compares_payload() {
        let token = Token::new();
        // Without this, an `eq` that always returned false would pass the checks below.
        assert_eq!(token, Token::from_bytes(token.payload, token.fingerprint));

        // Same fingerprint, different payload.
        let other = Token::new();
        let mismatched = Token::from_bytes(other.payload, token.fingerprint);
        assert_ne!(token, mismatched);

        // Same payload, different fingerprint.
        let mismatched = Token::from_bytes(token.payload, other.fingerprint);
        assert_ne!(token, mismatched);
    }

    /// `Debug` output can end up in logs, so it must not reveal the payload.
    #[test]
    fn token_debug_hides_payload() {
        let token = Token::new();
        assert_eq!(
            format!("{token:?}"),
            format!("Token {{ fingerprint: {:?}, .. }}", token.fingerprint()),
        );
    }

    #[test]
    fn stored_token_hashes_payload() {
        let token: Token = "msco_vrfeceju4lqivysxgaseefa3tsxs0vrl_1b676530"
            .parse()
            .unwrap();
        let stored = StoredToken::from_token(&token);

        // SHA-256 of "vrfeceju4lqivysxgaseefa3tsxs0vrl".
        let expected: PayloadHash = [
            0xc9, 0x10, 0x6d, 0x6d, 0xa5, 0xae, 0x04, 0xc6, 0x57, 0xed, 0xef, 0x12, 0x5e, 0x73,
            0xa1, 0xdb, 0x5d, 0xe2, 0x25, 0x04, 0x61, 0x88, 0x4e, 0x9b, 0x29, 0x5e, 0x09, 0xed,
            0xfa, 0x51, 0xbe, 0xdc,
        ];
        assert_eq!(stored.payload_hash(), &expected);
        assert_eq!(stored.fingerprint(), token.fingerprint());
    }

    #[test]
    fn stored_token_matches_only_its_token() {
        let token = Token::try_from_parts("vrfeceju4lqivysxgaseefa3tsxs0vrl", "1b676530").unwrap();
        let stored = StoredToken::from_token(&token);
        assert!(stored.matches(&token));

        // Same fingerprint, different payload hash.
        assert!(!StoredToken::from_bytes([0; 32], token.fingerprint).matches(&token));

        // Same payload, different fingerprint.
        let other = Token::try_from_parts("vrfeceju4lqivysxgaseefa3tsxs0vrl", "00000000").unwrap();
        assert!(!stored.matches(&other));
    }

    #[test]
    fn api_key_ok() {
        let _: Token = "msco_vrfeceju4lqivysxgaseefa3tsxs0vrl_1b676530"
            .parse()
            .expect("Unable to parse APi key token");
    }

    #[test]
    fn api_key_bad() {
        // Change header with a longer string
        let res: Result<Token, ApiKeyError> =
            "mosaico_vrfeceju4lqivysxgaseefa3tsxs0vrl_1b676530".parse();
        assert!(matches!(res, Err(ApiKeyError::BadTokenHeader)));

        // Change header with a string of same length
        let res: Result<Token, ApiKeyError> =
            "xyzw_vrfeceju4lqivysxgaseefa3tsxs0vrl_1b676530".parse();
        assert!(matches!(res, Err(ApiKeyError::BadTokenHeader)));

        // Removed char in payload
        let res: Result<Token, ApiKeyError> =
            "msco_rfeceju4lqivysxgaseefa3tsxs0vrl_1b676530".parse();
        assert!(matches!(res, Err(ApiKeyError::BadTokenPayload)));

        // Added char in payload
        let res: Result<Token, ApiKeyError> =
            "msco_xvrfeceju4lqivysxgaseefa3tsxs0vrl_1b676530".parse();
        assert!(matches!(res, Err(ApiKeyError::BadTokenPayload)));

        // Add special ascii char in payload
        let res: Result<Token, ApiKeyError> =
            "msco_vrfecej!4lqivysxgaseefa3tsxs0vrl_1b676530".parse();
        dbg!(&res);
        assert!(matches!(res, Err(ApiKeyError::BadTokenPayload)));

        // Add uppercase letter in payload
        let res: Result<Token, ApiKeyError> =
            "msco_vrfecejU4lqivysxgaseefa3tsxs0vrl_1b676530".parse();
        dbg!(&res);
        assert!(matches!(res, Err(ApiKeyError::BadTokenPayload)));

        // Add special ascii char in payload
        let res: Result<Token, ApiKeyError> =
            "msco_vrfecej©4lqivysxgaseefa3tsxs0vrl_1b676530".parse();
        dbg!(&res);
        assert!(matches!(res, Err(ApiKeyError::BadTokenPayload)));

        // Added non ascii char in fingerprint
        let res: Result<Token, ApiKeyError> =
            "msco_vrfeceju4lqivysxgaseefa3tsxs0vrl_©1b676530".parse();
        dbg!(&res);
        assert!(matches!(res, Err(ApiKeyError::BadTokenFingerprint)));

        // Removed char from fingerprint
        let res: Result<Token, ApiKeyError> =
            "msco_vrfeceju4lqivysxgaseefa3tsxs0vrl_b676530".parse();
        dbg!(&res);
        assert!(matches!(res, Err(ApiKeyError::BadTokenFingerprint)));
    }

    const ALL_ENDPOINTS: [Endpoint; 27] = [
        Endpoint::ListFlights,
        Endpoint::GetFlightInfo,
        Endpoint::GetSchema,
        Endpoint::DoGet,
        Endpoint::DoPut,
        Endpoint::Info,
        Endpoint::Query,
        Endpoint::SequenceCreate,
        Endpoint::SequenceDelete,
        Endpoint::SequenceInfo,
        Endpoint::SequenceMetadata,
        Endpoint::SequenceNotificationCreate,
        Endpoint::SequenceNotificationList,
        Endpoint::SequenceNotificationPurge,
        Endpoint::SessionCreate,
        Endpoint::SessionFinalize,
        Endpoint::SessionAbortByUuid,
        Endpoint::SessionAbortByLocator,
        Endpoint::TopicCreate,
        Endpoint::TopicDelete,
        Endpoint::TopicInfo,
        Endpoint::TopicMetadata,
        Endpoint::TopicNotificationCreate,
        Endpoint::TopicNotificationList,
        Endpoint::TopicNotificationPurge,
        Endpoint::TopicFilterClusterize,
        Endpoint::TopicFilterIntersect,
    ];

    #[test]
    fn info_needs_no_permission() {
        let authorizer = PermissionsAuthorizer(Permission::Read.into());
        assert_eq!(authorizer.authorize_call(Endpoint::Info), Decision::Allow);
    }

    #[test]
    fn each_permission_allows_only_its_endpoints() {
        for permission in [Permission::Read, Permission::Write, Permission::Delete] {
            let authorizer = PermissionsAuthorizer(permission.into());
            for endpoint in ALL_ENDPOINTS {
                let expected = match required_permission(endpoint) {
                    None => true,
                    Some(verb) => verb == permission,
                };
                let allowed = authorizer.authorize_call(endpoint) == Decision::Allow;
                assert_eq!(allowed, expected, "{permission:?} on {endpoint:?}");
            }
        }
    }

    #[test]
    fn denial_names_the_permission_and_the_endpoint() {
        let authorizer = PermissionsAuthorizer(Permission::Read.into());
        let Decision::Deny(Denial::Unauthorized(reason)) =
            authorizer.authorize_call(Endpoint::SequenceCreate)
        else {
            panic!("sequence_create is allowed without the write permission");
        };
        assert_eq!(
            reason,
            "provided API key does not have WRITE permission to call the `sequence_create` endpoint."
        );
    }

    #[test]
    fn all_permissions_allow_every_endpoint() {
        let authorizer = PermissionsAuthorizer(Permissions::all());
        for endpoint in ALL_ENDPOINTS {
            assert_eq!(authorizer.authorize_call(endpoint), Decision::Allow);
        }
    }

    #[test]
    fn resources_are_always_allowed() {
        let authorizer = PermissionsAuthorizer(Permission::Read.into());
        let sequence: types::SequenceLocator = "sequence".parse().unwrap();
        let topic: types::TopicLocator = "sequence/topic".parse().unwrap();
        for endpoint in ALL_ENDPOINTS {
            assert_eq!(
                authorizer.authorize_resource(endpoint, AuthResource::Sequence(&sequence)),
                Decision::Allow
            );
            assert_eq!(
                authorizer.authorize_resource(endpoint, AuthResource::Topic(&topic)),
                Decision::Allow
            );
        }
    }
}
