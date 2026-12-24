//! Database migrations on PostgreSQL, built only on the public migration API of sqlx: the
//! [`Migrator`] of the migrations embedded in the binary and the [`Migrate`] trait of the
//! connection.

use std::collections::HashMap;

use sqlx::PgConnection;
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

/// Applies the pending migrations in version order, and returns the versions it applied.
/// Stops at the first failure: the migrations applied before it stay applied.
///
/// The pending migrations are read while holding the migration lock, so when several
/// processes apply at the same time, each migration is returned by the one that applied it.
pub async fn migration_apply(cx: &mut Cx<'_>) -> Result<Vec<i64>, Error> {
    debug!("applying migrations");
    let mut conn = cx.pool().acquire().await?;

    conn.lock().await?;
    let applied = apply_pending(&mut conn).await;
    let unlocked = conn.unlock().await;

    let applied = applied.map_err(migrate_error)?;
    unlocked?;
    Ok(applied)
}

async fn apply_pending(conn: &mut PgConnection) -> Result<Vec<i64>, MigrateError> {
    let table_name = MIGRATOR.table_name.as_ref();

    conn.ensure_migrations_table(table_name).await?;

    if let Some(version) = conn.dirty_version(table_name).await? {
        return Err(MigrateError::Dirty(version));
    }

    let applied: HashMap<i64, Vec<u8>> = conn
        .list_applied_migrations(table_name)
        .await?
        .into_iter()
        .map(|m| (m.version, m.checksum.to_vec()))
        .collect();

    if let Some(version) = applied
        .keys()
        .find(|v| !MIGRATOR.iter().any(|m| m.version == **v))
    {
        return Err(MigrateError::VersionMissing(*version));
    }

    let mut done = Vec::new();
    for migration in MIGRATOR
        .iter()
        .filter(|m| m.migration_type.is_up_migration())
    {
        match applied.get(&migration.version) {
            Some(checksum) if *checksum != *migration.checksum => {
                return Err(MigrateError::VersionMismatch(migration.version));
            }
            Some(_) => {}
            None => {
                conn.apply(table_name, migration).await?;
                done.push(migration.version);
            }
        }
    }

    Ok(done)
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
