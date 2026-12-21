//! The installation, sent with usage reports: its ID tells one installation from another,
//! such as two clusters. It is stored in the database, so every mosaicod process connected
//! to the same database shares it.

use mosaicod_core::types;

use crate::{Error, core::AsExec, sql::schema};

/// Returns the installation, creating it if the underlying database has none yet.
///
/// The read is its own statement, so it sees rows committed after the insert started: when
/// two processes start at once, the one whose insert does nothing reads the other's row.
pub async fn installation_get_or_create(
    exe: &mut impl AsExec,
) -> Result<schema::InstallationRecord, Error> {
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

    Ok(sqlx::query_as!(
        schema::InstallationRecord,
        "SELECT installation_uuid, creation_unix_tstamp FROM installation_t"
    )
    .fetch_one(exe.as_exec())
    .await?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing;

    #[sqlx::test(migrator = "testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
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
