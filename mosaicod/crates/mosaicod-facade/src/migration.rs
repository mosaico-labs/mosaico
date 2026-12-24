//! Database migrations: how the migrations embedded in the binary compare with the ones
//! applied to the database, and applying the pending ones.
//!
//! These functions take the database instead of a [`crate::Context`]: commands check the
//! migrations right after connecting, before they build anything else.

use std::collections::BTreeMap;

use mosaicod_core::error::PublicResult as Result;
use mosaicod_core::types::{MigrationScript, MigrationState, MigrationStatus};
use mosaicod_db as db;

use crate::Error;

/// Returns every migration, embedded or applied, in version order.
pub async fn status(db: &db::Database) -> Result<Vec<MigrationStatus>> {
    let mut cx = db.connection();
    let applied = db::migration_applied(&mut cx).await?;
    Ok(compare(&db::migration_embedded(), &applied))
}

/// Returns the migrations embedded in the binary and not applied yet, in version order.
///
/// Fails if a migration is failed, modified or unknown to the binary.
pub async fn pending(db: &db::Database) -> Result<Vec<MigrationScript>> {
    let status = status(db).await?;

    in_sync(&status)?;

    let pending = versions(&status, MigrationState::Pending);

    Ok(db::migration_embedded()
        .into_iter()
        .filter(|m| pending.contains(&m.version))
        .map(|m| MigrationScript {
            version: m.version,
            description: m.description,
            sql: m.sql,
        })
        .collect())
}

/// Checks that the database schema matches the binary: no pending, unknown, modified or
/// failed migrations.
pub async fn check(db: &db::Database) -> Result<()> {
    verify(&status(db).await?)
}

/// Fails if `status`, as returned by [`status`], has pending, unknown, modified or failed
/// migrations.
pub fn verify(status: &[MigrationStatus]) -> Result<()> {
    in_sync(status)?;

    let pending = versions(status, MigrationState::Pending);
    if !pending.is_empty() {
        Err(Error::MigrationsPending(pending))?;
    }

    Ok(())
}

/// Applies the pending migrations in version order, and returns the ones this call applied:
/// none if another process applied them first. Stops at the first failure: the migrations
/// applied before it stay applied.
pub async fn apply(db: &db::Database) -> Result<Vec<MigrationScript>> {
    let pending = pending(db).await?;
    let mut cx = db.connection();
    let applied = db::migration_apply(&mut cx).await?;
    Ok(pending
        .into_iter()
        .filter(|m| applied.contains(&m.version))
        .collect())
}

/// Compares the migrations embedded in the binary with the ones applied to the database,
/// and returns one [`MigrationStatus`] for each of them, in version order.
fn compare(
    embedded: &[db::MigrationRecord],
    applied: &[db::AppliedMigrationRecord],
) -> Vec<MigrationStatus> {
    let applied: BTreeMap<i64, &db::AppliedMigrationRecord> =
        applied.iter().map(|m| (m.version, m)).collect();

    let mut status: BTreeMap<i64, MigrationStatus> = embedded
        .iter()
        .map(|migration| {
            let state = match applied.get(&migration.version) {
                None => MigrationState::Pending,
                Some(a) if a.dirty => MigrationState::Failed,
                Some(a) if a.checksum != migration.checksum => MigrationState::Modified,
                Some(_) => MigrationState::Applied,
            };

            let status = MigrationStatus {
                version: migration.version,
                description: Some(migration.description.clone()),
                state,
            };

            (migration.version, status)
        })
        .collect();

    for (version, applied) in applied {
        status.entry(version).or_insert(MigrationStatus {
            version,
            description: None,
            state: if applied.dirty {
                MigrationState::Failed
            } else {
                MigrationState::Unknown
            },
        });
    }

    status.into_values().collect()
}

/// Fails if a migration is failed, modified or unknown to the binary: in that case applying
/// the pending ones is not safe.
fn in_sync(status: &[MigrationStatus]) -> std::result::Result<(), Error> {
    let failed = versions(status, MigrationState::Failed);
    if !failed.is_empty() {
        return Err(Error::MigrationsFailed(failed));
    }

    let modified = versions(status, MigrationState::Modified);
    if !modified.is_empty() {
        return Err(Error::MigrationsModified(modified));
    }

    let unknown = versions(status, MigrationState::Unknown);
    if !unknown.is_empty() {
        return Err(Error::MigrationsUnknown(unknown));
    }

    Ok(())
}

fn versions(status: &[MigrationStatus], state: MigrationState) -> Vec<i64> {
    status
        .iter()
        .filter(|s| s.state == state)
        .map(|s| s.version)
        .collect()
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    const FUTURE_VERSION: i64 = 99991231000000;

    fn count(status: &[MigrationStatus], state: MigrationState) -> usize {
        versions(status, state).len()
    }

    fn is_error(res: Result<impl std::fmt::Debug>, expected: &str) -> bool {
        matches!(res, Err(e) if format!("{e:?}").contains(expected))
    }

    /// The migrations of the binary plus one more, as a newer binary would have them.
    async fn future_migrator() -> sqlx::migrate::Migrator {
        let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("../mosaicod-db/migrations");
        let dir =
            std::env::temp_dir().join(format!("mosaicod-migrations-{}", ulid::Ulid::generate()));
        std::fs::create_dir_all(&dir).unwrap();

        for entry in std::fs::read_dir(src).unwrap() {
            let entry = entry.unwrap();
            std::fs::copy(entry.path(), dir.join(entry.file_name())).unwrap();
        }
        std::fs::write(
            dir.join(format!("{FUTURE_VERSION}_future.sql")),
            "CREATE TABLE future_t (id INT);",
        )
        .unwrap();

        let migrator = sqlx::migrate::Migrator::new(dir.as_path()).await.unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
        migrator
    }

    #[sqlx::test(migrations = false)]
    async fn apply_on_an_empty_database(pool: sqlx::PgPool) {
        let db = db::testing::Database::new(pool);
        let total = db::migration_embedded().len();

        let status = status(&db).await.unwrap();
        assert_eq!(count(&status, MigrationState::Pending), total);
        assert!(is_error(check(&db).await, "MigrationsPending"));

        assert_eq!(apply(&db).await.unwrap().len(), total);

        let status = super::status(&db).await.unwrap();
        assert_eq!(count(&status, MigrationState::Applied), total);
        check(&db).await.unwrap();
        assert!(pending(&db).await.unwrap().is_empty());
    }

    #[sqlx::test(migrations = false)]
    async fn concurrent_apply_applies_each_migration_once(pool: sqlx::PgPool) {
        let db = db::testing::Database::new(pool);

        let (first, second) = futures::future::join(apply(&db), apply(&db)).await;

        let total = first.unwrap().len() + second.unwrap().len();
        assert_eq!(total, db::migration_embedded().len());
        check(&db).await.unwrap();
    }

    #[sqlx::test(migrations = false)]
    async fn unknown_migration_blocks_apply(pool: sqlx::PgPool) {
        future_migrator().await.run(&pool).await.unwrap();
        let db = db::testing::Database::new(pool);

        let status = status(&db).await.unwrap();
        assert_eq!(count(&status, MigrationState::Unknown), 1);
        assert!(is_error(check(&db).await, "MigrationsUnknown"));
        assert!(is_error(apply(&db).await, "MigrationsUnknown"));
    }
}
