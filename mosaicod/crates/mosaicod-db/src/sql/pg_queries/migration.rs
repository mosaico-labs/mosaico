//! Database migrations on PostgreSQL, built only on the public migration API of sqlx: the
//! [`Migrator`] of the migrations embedded in the binary and the [`Migrate`] trait of the
//! connection.

use sqlx::migrate::{Migrate, MigrateError, Migrator};
use tracing::debug;

use crate::{Cx, Error, sql::schema};

/// The migrations embedded in the binary.
pub static MIGRATOR: Migrator = sqlx::migrate!();

/// Returns the migrations embedded in the binary, in version order.
pub fn migration_embedded() -> Vec<schema::MigrationRecord> {
    MIGRATOR
        .iter()
        .filter(|m| m.migration_type.is_up_migration())
        .map(|m| schema::MigrationRecord {
            version: m.version,
            description: m.description.to_string(),
            sql: m.sql.as_str().to_owned(),
            checksum: m.checksum.to_vec(),
        })
        .collect()
}

/// Returns the migrations applied to the database, in version order.
///
/// sqlx creates its migrations table if it doesn't exist yet.
pub async fn migration_applied(
    cx: &mut Cx<'_>,
) -> Result<Vec<schema::AppliedMigrationRecord>, Error> {
    let mut conn = cx.pool().acquire().await?;
    let table_name = MIGRATOR.table_name.as_ref();

    conn.ensure_migrations_table(table_name).await?;

    let dirty = conn.dirty_version(table_name).await?;

    Ok(conn
        .list_applied_migrations(table_name)
        .await?
        .into_iter()
        .map(|m| schema::AppliedMigrationRecord {
            version: m.version,
            checksum: m.checksum.to_vec(),
            dirty: dirty == Some(m.version),
        })
        .collect())
}

/// Applies the pending migrations in version order, and stops at the first failure: the
/// migrations applied before it stay applied.
///
/// # Failures
///
/// With the `postgres` feature, sqlx holds a session lock while migrating and doesn't release
/// it when a migration fails: the connection that took it goes back to the pool still holding
/// it, and any later migration of the same database waits forever. After a failure the
/// [`crate::Database`] must be dropped, or the process ended, so that the connection is closed
/// and the lock released.
pub async fn migration_apply(cx: &mut Cx<'_>) -> Result<(), Error> {
    debug!("applying migrations");
    MIGRATOR.run(cx.pool()).await.map_err(migrate_error)
}

fn migrate_error(err: MigrateError) -> Error {
    match err {
        MigrateError::ExecuteMigration(source, version) => Error::MigrationExecution {
            version,
            description: MIGRATOR
                .iter()
                .find(|m| m.version == version)
                .map(|m| m.description.to_string())
                .unwrap_or_default(),
            source: Box::new(source),
        },
        err => err.into(),
    }
}
