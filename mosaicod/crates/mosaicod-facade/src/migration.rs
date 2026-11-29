//! Database migrations: how the migrations embedded in the binary compare with the ones
//! applied to the database, and applying the pending ones.

use std::collections::BTreeMap;

use mosaicod_core::error::PublicResult as Result;
use mosaicod_db as db;

use crate::{Context, Error};

/// A migration embedded in the binary.
#[derive(Debug, Clone)]
pub struct MigrationScript {
    pub version: i64,
    pub description: String,
    pub sql: String,
}

/// How a migration compares between the binary and the database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MigrationState {
    /// Applied, and identical to the one embedded in the binary.
    Applied,
    /// Embedded in the binary, not applied yet.
    Pending,
    /// Applied, but not embedded in the binary: the database is newer than the binary.
    Unknown,
    /// Applied, but different from the one embedded in the binary.
    Modified,
    /// Started but never completed.
    Failed,
}

/// The state of a single migration, see [`MigrationState`].
#[derive(Debug, Clone)]
pub struct MigrationStatus {
    pub version: i64,
    /// `None` for a migration unknown to the binary.
    pub description: Option<String>,
    pub state: MigrationState,
}

/// Returns every migration, embedded or applied, in version order.
pub async fn status(context: &Context) -> Result<Vec<MigrationStatus>> {
    let mut cx = context.db.connection();
    let applied = db::migration_applied(&mut cx).await?;
    Ok(compare(&db::migration_embedded(), &applied))
}

/// Returns the migrations embedded in the binary and not applied yet, in version order.
///
/// Fails if a migration is failed, modified or unknown to the binary.
pub async fn pending(context: &Context) -> Result<Vec<MigrationScript>> {
    let status = status(context).await?;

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
pub async fn check(context: &Context) -> Result<()> {
    let status = status(context).await?;

    in_sync(&status)?;

    let pending = versions(&status, MigrationState::Pending);
    if !pending.is_empty() {
        Err(Error::MigrationsPending(pending))?;
    }

    Ok(())
}

/// Applies the pending migrations in version order, and returns them. Stops at the first
/// failure: the migrations applied before it stay applied.
pub async fn apply(context: &Context) -> Result<Vec<MigrationScript>> {
    let pending = pending(context).await?;
    let mut cx = context.db.connection();
    db::migration_apply(&mut cx).await?;
    Ok(pending)
}

/// Compares the migrations embedded in the binary with the ones applied to the database,
/// and returns one [`MigrationStatus`] for each of them, in version order.
///
/// An embedded migration is [`MigrationState::Failed`] if it is dirty,
/// [`MigrationState::Pending`] if it is not applied, [`MigrationState::Modified`] if the
/// checksums differ, and [`MigrationState::Applied`] otherwise. An applied migration that
/// is not embedded is [`MigrationState::Unknown`], or [`MigrationState::Failed`] if it is
/// dirty.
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
    use std::sync::Arc;

    use mosaicod_query as query;
    use mosaicod_store as store;

    use super::*;

    const FUTURE_VERSION: i64 = 99991231000000;

    fn test_context(pool: sqlx::Pool<db::DatabaseType>) -> Context {
        let database = db::testing::Database::new(pool);
        let store = store::testing::Store::new_random_on_tmp().unwrap();
        let ts_gw = Arc::new(query::TimeseriesEngine::try_new((*store).clone(), 0).unwrap());

        Context::new((*store).clone(), (*database).clone(), ts_gw)
    }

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
        let context = test_context(pool);
        let total = db::migration_embedded().len();

        let status = status(&context).await.unwrap();
        assert_eq!(count(&status, MigrationState::Pending), total);
        assert!(is_error(check(&context).await, "MigrationsPending"));

        assert_eq!(apply(&context).await.unwrap().len(), total);

        let status = super::status(&context).await.unwrap();
        assert_eq!(count(&status, MigrationState::Applied), total);
        check(&context).await.unwrap();
        assert!(pending(&context).await.unwrap().is_empty());
    }

    #[sqlx::test(migrations = false)]
    async fn unknown_migration_blocks_apply(pool: sqlx::PgPool) {
        future_migrator().await.run(&pool).await.unwrap();
        let context = test_context(pool);

        let status = status(&context).await.unwrap();
        assert_eq!(count(&status, MigrationState::Unknown), 1);
        assert!(is_error(check(&context).await, "MigrationsUnknown"));
        assert!(is_error(apply(&context).await, "MigrationsUnknown"));
    }
}
