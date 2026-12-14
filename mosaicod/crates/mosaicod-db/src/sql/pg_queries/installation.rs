//! The installation ID, sent with every usage report: it tells one installation from
//! another, such as two clusters. It is stored in the database, so every mosaicod process
//! connected to the same database shares it.

use mosaicod_core::types;

use crate::{Error, core::AsExec};

/// Returns the installation ID, creating it if the underlying database has none yet.
///
/// The read is its own statement, so it sees rows committed after the insert started: when
/// two processes start at once, the one whose insert does nothing reads the other's row.
pub async fn installation_get_or_create(exe: &mut impl AsExec) -> Result<types::Uuid, Error> {
    sqlx::query!(
        r#"
            INSERT INTO installation_t (installation_uuid, creation_unix_tstamp)
            VALUES ($1, $2)
            ON CONFLICT (singleton) DO NOTHING
        "#,
        uuid::Uuid::from(types::Uuid::new()),
        types::Timestamp::now().as_i64(),
    )
    .execute(exe.as_exec())
    .await?;

    let uuid = sqlx::query_scalar!("SELECT installation_uuid FROM installation_t")
        .fetch_one(exe.as_exec())
        .await?;

    Ok(uuid.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing;

    #[sqlx::test(migrator = "testing::MIGRATOR")]
    #[cfg_attr(
        miri,
        ignore = "sqlx reads the user name with `getpwuid_r`, which Miri does not emulate"
    )]
    async fn later_calls_return_the_first_id(pool: sqlx::Pool<crate::DatabaseType>) {
        let db = testing::Database::new(pool);

        let first = installation_get_or_create(&mut db.connection())
            .await
            .unwrap();
        let last = installation_get_or_create(&mut db.connection())
            .await
            .unwrap();

        assert_eq!(last, first);
    }
}
