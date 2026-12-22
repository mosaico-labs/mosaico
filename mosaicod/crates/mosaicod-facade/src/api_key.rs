//! API keys in the system: creating, finding, authenticating and deleting them.
//!
//! Unlike the other modules, the functions take the database instead of the whole
//! [`Context`](crate::Context): the API keys live only in the database, and the authenticator
//! and the `api-key` command have no other use for a context.

use mosaicod_api_key as api_key;
use mosaicod_core::{
    self as core,
    error::{BoxPublicError, PublicResult as Result},
    types,
};
use mosaicod_db as db;

/// Why [`authenticate`] rejected a token.
///
/// This is deliberately not a [`PublicError`](mosaicod_core::error::PublicError), so it
/// cannot reach a client through `?`. Callers that answer clients must map
/// [`TokenError::UnknownFingerprint`] and [`TokenError::PayloadMismatch`] to the same
/// error, or a client could probe which fingerprints are registered.
#[derive(Debug)]
pub enum TokenError {
    /// No key is registered under the token's fingerprint.
    UnknownFingerprint,
    /// A key is registered under the token's fingerprint, but its payload differs.
    PayloadMismatch,
    /// The lookup failed for another reason, e.g. the database is unreachable.
    Other(BoxPublicError),
}

/// Authenticates a token presented by a client and returns its key.
///
/// The key is looked up by the token's fingerprint, then the hash of the presented payload is
/// compared with the stored one in constant time. Expired keys are returned as well, and the
/// caller decides how to handle them.
pub async fn authenticate(
    db: &db::Database,
    token: &api_key::Token,
) -> std::result::Result<api_key::ApiKey, TokenError> {
    let mut cx = db.connection();
    let record = match db::api_key_find_by_fingerprint(&mut cx, token.fingerprint()).await {
        Ok(record) => record,
        Err(db::Error::NotFound) => return Err(TokenError::UnknownFingerprint),
        Err(e) => return Err(TokenError::Other(e.into())),
    };
    let api_key = from_record(record).map_err(TokenError::Other)?;

    if !api_key.key.matches(token) {
        return Err(TokenError::PayloadMismatch);
    }

    Ok(api_key)
}

/// Returns the key with the given fingerprint.
///
/// This performs no authentication, since the fingerprint is public. Use it only for
/// administrative lookups. Authenticate client requests with [`authenticate`].
///
/// Returns a not found error if there is no such key.
pub async fn find(db: &db::Database, fingerprint: &str) -> Result<api_key::ApiKey> {
    let mut cx = db.connection();
    let record = db::api_key_find_by_fingerprint(&mut cx, fingerprint)
        .await
        .map_err(|e| not_found_as_api_key(e, fingerprint))?;
    from_record(record)
}

/// Creates a new API key in the system.
///
/// Returns the key and its token. The system keeps only a hash of the token's payload, so the
/// returned token is the only copy of the secret.
///
/// # Errors
///
/// Returns an error if the key can't be stored.
pub async fn create(
    db: &db::Database,
    permissions: api_key::Permissions,
    description: String,
    expires_at: Option<types::Timestamp>,
) -> Result<(api_key::ApiKey, api_key::Token)> {
    let (api_key, token) = api_key::ApiKey::generate(permissions, description, expires_at);
    let mut cx = db.connection();
    db::api_key_create(
        &mut cx,
        api_key.fingerprint(),
        api_key.key.payload_hash(),
        api_key.permission.bits(),
        &api_key.description,
        api_key.created_at,
        api_key.expires_at,
    )
    .await?;
    Ok((api_key, token))
}

/// Returns every API key in the system.
pub async fn all(db: &db::Database) -> Result<Vec<api_key::ApiKey>> {
    let mut cx = db.connection();
    db::api_key_find_all(&mut cx)
        .await?
        .into_iter()
        .map(from_record)
        .collect()
}

/// Deletes the key with the given fingerprint.
///
/// Returns a not found error if there is no such key.
pub async fn delete(db: &db::Database, fingerprint: &str) -> Result<()> {
    let mut cx = db.connection();
    db::api_key_delete(&mut cx, fingerprint)
        .await
        .map_err(|e| not_found_as_api_key(e, fingerprint))?;
    Ok(())
}

/// Rebuilds the key stored in `record`.
fn from_record(record: db::ApiKeyRecord) -> Result<api_key::ApiKey> {
    let bad_data =
        |e: api_key::ApiKeyError| -> BoxPublicError { db::Error::BadData(e.to_string()).into() };
    let payload_hash: api_key::PayloadHash = record
        .payload_hash()
        .try_into()
        .map_err(|_| bad_data(api_key::ApiKeyError::BadTokenPayload))?;
    let fingerprint: api_key::TokenFingerprint = record
        .fingerprint()
        .try_into()
        .map_err(|_| bad_data(api_key::ApiKeyError::BadTokenFingerprint))?;
    let permission = u8::try_from(record.permissions())
        .map_err(|_| bad_data(api_key::ApiKeyError::InvalidIntToPermissionCast))?
        .try_into()
        .map_err(bad_data)?;

    Ok(api_key::ApiKey {
        key: api_key::StoredToken::from_bytes(payload_hash, fingerprint),
        permission,
        created_at: record.creation_timestamp(),
        expires_at: record.expiration_timestamp(),
        description: record.description,
    })
}

/// Reports a missing row as a missing API key, named by its `fingerprint`.
fn not_found_as_api_key(e: db::Error, fingerprint: &str) -> BoxPublicError {
    match e {
        db::Error::NotFound => core::Error::not_found(format!("API key {fingerprint}")).into(),
        e => e.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_db(pool: sqlx::Pool<db::DatabaseType>) -> db::Database {
        (*db::testing::Database::new(pool)).clone()
    }

    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn auth_policy_create_and_delete(pool: sqlx::Pool<db::DatabaseType>) -> sqlx::Result<()> {
        let db = test_db(pool);

        let (key, token) = create(
            &db,
            api_key::Permission::Read.into(),
            "some text".to_owned(),
            None,
        )
        .await
        .unwrap();

        {
            let mut cx = db.connection();

            let res_key = from_record(
                db::api_key_find_by_fingerprint(&mut cx, key.fingerprint())
                    .await
                    .unwrap(),
            )
            .unwrap();

            assert_eq!(res_key.permission, key.permission);
            assert!(res_key.key.matches(&token));
        }

        delete(&db, key.fingerprint()).await.unwrap();

        {
            let mut cx = db.connection();

            let res_policy = db::api_key_find_by_fingerprint(&mut cx, key.fingerprint()).await;

            assert!(res_policy.is_err());
        }

        Ok(())
    }

    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn authenticate_checks_payload(pool: sqlx::Pool<db::DatabaseType>) {
        let db = test_db(pool);

        let (_, token) = create(
            &db,
            api_key::Permission::Read.into(),
            "some text".to_owned(),
            None,
        )
        .await
        .unwrap();

        // The registered token authenticates.
        let key = authenticate(&db, &token).await.unwrap();
        assert_eq!(key.fingerprint(), token.fingerprint());

        // The registered fingerprint with a different payload does not.
        let other = api_key::Token::new();
        let mismatched = api_key::Token::from_bytes(
            other.payload().as_bytes().try_into().unwrap(),
            token.fingerprint().as_bytes().try_into().unwrap(),
        );
        assert!(matches!(
            authenticate(&db, &mismatched).await,
            Err(TokenError::PayloadMismatch)
        ));

        assert!(matches!(
            authenticate(&db, &other).await,
            Err(TokenError::UnknownFingerprint)
        ));
    }
}
