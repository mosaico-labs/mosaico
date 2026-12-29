use mosaicod_core::types;

use crate::{Error, core::AsExec, sql::schema};

/// Stores an API key: the fingerprint and the payload hash of its token, its permission
/// bits, its description, and when it was created and expires.
pub async fn api_key_create(
    exe: &mut impl AsExec,
    fingerprint: &str,
    payload_hash: &[u8],
    permissions: u8,
    description: &str,
    created_at: types::Timestamp,
    expires_at: Option<types::Timestamp>,
) -> Result<schema::ApiKeyRecord, Error> {
    let res = sqlx::query_as!(
        schema::ApiKeyRecord,
        r#"
        INSERT INTO api_key_t
            (
                fingerprint, 
                payload_hash,
                permissions,
                description,
                creation_unix_timestamp,
                expiration_unix_timestamp
            )
        VALUES
            ($1, $2, $3, $4, $5, $6)
        RETURNING
            *
        "#,
        fingerprint.as_bytes(),
        payload_hash,
        i16::from(permissions),
        description,
        created_at.as_i64(),
        expires_at.map(types::Timestamp::as_i64),
    )
    .fetch_one(exe.as_exec())
    .await?;

    Ok(res)
}

pub async fn api_key_find_by_fingerprint(
    exe: &mut impl AsExec,
    fingerprint: &str,
) -> Result<schema::ApiKeyRecord, Error> {
    let res = sqlx::query_as!(
        schema::ApiKeyRecord,
        r#"
        SELECT *
        FROM api_key_t AS api_key 
        WHERE api_key.fingerprint = $1
        "#,
        fingerprint.as_bytes()
    )
    .fetch_one(exe.as_exec())
    .await?;

    Ok(res)
}

pub async fn api_key_delete(exe: &mut impl AsExec, fingerprint: &str) -> Result<(), Error> {
    let res = sqlx::query!(
        "DELETE FROM api_key_t WHERE fingerprint=$1",
        fingerprint.as_bytes()
    )
    .execute(exe.as_exec())
    .await?;

    if res.rows_affected() == 0 {
        return Err(Error::NotFound);
    }

    Ok(())
}

pub async fn api_key_find_all(exe: &mut impl AsExec) -> Result<Vec<schema::ApiKeyRecord>, Error> {
    let keys = sqlx::query_as!(schema::ApiKeyRecord, "SELECT * FROM api_key_t")
        .fetch_all(exe.as_exec())
        .await?;

    Ok(keys)
}
