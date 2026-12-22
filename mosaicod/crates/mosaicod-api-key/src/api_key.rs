//! The API keys: the permissions granted to a token, with their description and expiration.

use mosaicod_core::types::{self, Timestamp};

use crate::{Permissions, StoredToken, Token};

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
    /// copy of the secret. The key is created now, and isn't stored: keys are created with
    /// [`registry::create`](crate::registry::create), which stores them.
    pub(crate) fn generate(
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

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::Permission;

    fn key_expiring_at(expires_at: Option<Timestamp>) -> ApiKey {
        let (key, _) = ApiKey::generate(Permission::Read.into(), String::new(), expires_at);
        key
    }

    #[test]
    fn key_without_expiration_never_expires() {
        assert!(!key_expiring_at(None).is_expired());
    }

    #[test]
    fn key_expiring_in_the_past_is_expired() {
        assert!(key_expiring_at(Some(Timestamp::from(0))).is_expired());
    }

    #[test]
    fn key_expiring_in_the_future_is_not_expired() {
        let in_an_hour = Timestamp::now() + Duration::from_secs(3600);
        assert!(!key_expiring_at(Some(in_an_hour)).is_expired());
    }

    #[test]
    fn generate_builds_the_key_of_its_token() {
        let permissions: Permissions = "read|delete".parse().unwrap();
        let expires_at = Some(Timestamp::now() + Duration::from_secs(3600));

        let before = Timestamp::now();
        let (key, token) = ApiKey::generate(permissions, "some text".to_owned(), expires_at);
        let after = Timestamp::now();

        assert!(key.key.matches(&token));
        assert_eq!(key.fingerprint(), token.fingerprint());
        assert_eq!(key.permission, permissions);
        assert_eq!(key.description, "some text");
        assert_eq!(key.expires_at, expires_at);
        assert!(before <= key.created_at && key.created_at <= after);
    }

    #[test]
    fn generate_creates_a_new_token_each_time() {
        let (_, first) = ApiKey::generate(Permission::Read.into(), String::new(), None);
        let (_, second) = ApiKey::generate(Permission::Read.into(), String::new(), None);

        assert_ne!(first.payload(), second.payload());
        assert_ne!(first.fingerprint(), second.fingerprint());
    }
}
