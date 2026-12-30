//! This module provides the core data access layer for the application, managing connections
//! to the database and offering utility functions for database operations.
//!
//! The central component is the [`Database`] struct, which holds the connection pool and
//! methods for interacting with the database. Error handling is unified through the
//! [`Error`] enum.

use log::LevelFilter;
use sqlx::postgres::PgConnectOptions;
use sqlx::{Connection, Pool};
use tracing::debug;
use url::Url;

use super::Error;
use crate::trace::{self, TracedExecutor};

/// The concrete database type used throughout this module.
pub(crate) type DatabaseType = sqlx::Postgres;

/// If the record has this id is not registered in the database.
pub const UNREGISTERED: i32 = -1;

pub(crate) trait Sealed {
    #[cfg_attr(
        not(any(test, feature = "postgres")),
        expect(dead_code, reason = "Only PostgreSQL queries use the executor")
    )]
    #[track_caller]
    fn as_exec(&mut self) -> impl sqlx::Executor<'_, Database = DatabaseType>;
}

/// A connection ([`Cx`]) or transaction ([`Tx`]) that database operations can use.
#[expect(
    private_bounds,
    reason = "Only this crate can implement AsExec or access the executor"
)]
pub trait AsExec: Sealed {}

/// A wrapper struct for a database **Transaction**.
///
/// This structure provides control over the transaction lifecycle—allowing
/// for atomic operations that can either be permanently saved
/// ([`Tx::commit`]) or discarded ([`Tx::rollback`]).
pub struct Tx<'a> {
    inner: sqlx::Transaction<'a, DatabaseType>,
}

impl<'a> Tx<'a> {
    #[track_caller]
    pub fn commit(self) -> impl Future<Output = Result<(), Error>> {
        let span = trace::span!("commit");
        async { Ok(trace::run(span, self.inner.commit()).await?) }
    }

    #[track_caller]
    pub fn rollback(self) -> impl Future<Output = Result<(), Error>> {
        let span = trace::span!("rollback");
        async { Ok(trace::run(span, self.inner.rollback()).await?) }
    }
}

impl AsExec for Tx<'_> {}

impl Sealed for Tx<'_> {
    fn as_exec(&mut self) -> impl sqlx::Executor<'_, Database = DatabaseType> {
        TracedExecutor::new(&mut *self.inner)
    }
}

/// The **Connection** truct, designed to hold a reference to a core resource pool.
pub struct Cx<'a> {
    inner: &'a Pool<DatabaseType>,
}

impl AsExec for Cx<'_> {}

impl Sealed for Cx<'_> {
    fn as_exec(&mut self) -> impl sqlx::Executor<'_, Database = DatabaseType> {
        TracedExecutor::new(self.inner)
    }
}

/// Configuration structure for initializing the [`Database`].
pub struct Config {
    /// Database URL, without credentials (e.g. `postgresql://host:port/dbname`).
    pub db_url: Url,

    /// Database user.
    pub user: String,

    /// Database password.
    pub password: String,

    /// Maximum number of connections established with the DMBS.
    pub max_connections: u32,
}

/// The connections of a [`Database`] at a given moment, see [`Database::pool_status`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolStatus {
    /// Connections that are open or being opened, idle ones included.
    pub open: u32,

    /// Open connections that no query or transaction is using, so they are free to be used.
    pub idle: u32,

    /// Maximum number of connections that can be open at the same time.
    pub max: u32,
}

#[derive(Clone)]
pub struct Database {
    pub(super) pool: Pool<DatabaseType>,
}

impl Database {
    /// Connects to the database and runs the migrations.
    pub async fn try_new(config: &Config) -> Result<Self, Error> {
        let database = Self::connect(config).await?;
        database.migrate().await?;
        Ok(database)
    }

    /// Connects to the database, without running the migrations. A failure that
    /// [`Error::is_retryable`] accepts may go away by connecting again later.
    pub async fn connect(config: &Config) -> Result<Self, Error> {
        debug!("creating database connection pool");
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(config.max_connections)
            .acquire_time_level(LevelFilter::Debug)
            .connect_with(connect_options(config)?)
            .await?;

        Ok(Self { pool })
    }

    /// Opens a single connection to the database, then closes it.
    ///
    /// Unlike [`Database::connect`], it returns the first failure as it is.
    pub async fn probe(config: &Config) -> Result<(), Error> {
        let connection =
            sqlx::postgres::PgConnection::connect_with(&connect_options(config)?).await?;
        connection.close().await?;
        Ok(())
    }

    /// Runs the migrations that the database has not run yet.
    pub async fn migrate(&self) -> Result<(), Error> {
        debug!("running migrations");
        sqlx::migrate!().run(&self.pool).await?;
        Ok(())
    }

    /// Builds a transaction.
    ///
    /// This call should be used when performing **write** operations on the
    /// database.
    #[track_caller]
    pub fn transaction(&self) -> impl Future<Output = Result<Tx<'_>, Error>> {
        let span = trace::span!("begin");
        async {
            Ok(Tx {
                inner: trace::run(span, self.pool.begin()).await?,
            })
        }
    }

    /// Returns a connection to perform operations on the database.
    ///
    /// This call should be used when performing **read-only** operations on the database.
    pub fn connection(&self) -> Cx<'_> {
        Cx { inner: &self.pool }
    }

    /// Returns the number of open connections, the number of idle ones, and the maximum number
    /// allowed.
    ///
    /// This method only reads counters kept in memory. It never waits for a connection or sends a
    /// query to the database, so calling it often is cheap.
    pub fn pool_status(&self) -> PoolStatus {
        let open = self.pool.size();
        let idle = u32::try_from(self.pool.num_idle()).unwrap_or(u32::MAX);

        PoolStatus {
            open,
            // The two counts are read at different moments, so `idle` could be the greater one.
            idle: idle.min(open),
            max: self.pool.options().get_max_connections(),
        }
    }
}

/// Builds the options to connect to the database of `config`.
fn connect_options(config: &Config) -> Result<PgConnectOptions, Error> {
    let options: PgConnectOptions = config.db_url.as_str().parse()?;
    Ok(options.username(&config.user).password(&config.password))
}

/// Testing utilities for the database module.
#[cfg(any(test, feature = "testing"))]
pub mod testing {
    pub static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

    use std::ops::Deref;

    /// Connection pool for database tests.
    pub type Pool = sqlx::Pool<super::DatabaseType>;

    /// PostgreSQL-specific helpers for testing lock contention.
    #[cfg(feature = "postgres")]
    pub mod postgres {
        pub use crate::sql::pg_queries::lock_testing::{lock_topic_table, waiting_pid};
    }

    /// A wrapper around the [`Database`] struct for testing purposes.
    pub struct Database {
        inner: super::Database,
    }

    impl Database {
        /// Creates a new [`Database`] instance for testing using the provided database pool.
        pub fn new(pool: Pool) -> Self {
            Self {
                inner: super::Database { pool },
            }
        }

        /// Provides access to the inner database pool.
        pub fn pool(&self) -> &Pool {
            &self.inner.pool
        }
    }

    /// Deref implementation to allow easy access to the inner [`Database`].
    impl Deref for Database {
        type Target = super::Database;

        fn deref(&self) -> &Self::Target {
            &self.inner
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use sqlx::postgres::PgPoolOptions;
    use tracing::{Event, Level, Subscriber};
    use tracing_subscriber::Layer;
    use tracing_subscriber::layer::{Context, SubscriberExt};

    use super::*;

    /// Records the level of each log that sqlx writes when a connection is taken
    /// from the pool.
    #[derive(Clone, Default)]
    struct AcquireLevels(Arc<Mutex<Vec<Level>>>);

    impl<S: Subscriber> Layer<S> for AcquireLevels {
        fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
            if event.metadata().target() == "sqlx::pool::acquire" {
                self.0.lock().unwrap().push(*event.metadata().level());
            }
        }
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn pool_status_follows_the_connections(_: PgPoolOptions, options: PgConnectOptions) {
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .connect_lazy_with(options);
        let db = Database { pool };
        let status = |open, idle| PoolStatus { open, idle, max: 2 };

        assert_eq!(db.pool_status(), status(0, 0));

        let first = db.transaction().await.unwrap();
        let second = db.transaction().await.unwrap();
        assert_eq!(db.pool_status(), status(2, 0));

        first.commit().await.unwrap();
        second.commit().await.unwrap();
        // A connection goes back to the pool in a background task.
        tokio::time::timeout(Duration::from_secs(10), async {
            while db.pool_status() != status(2, 2) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the connections never became idle");
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn every_connection_wait_is_logged(_: PgPoolOptions, options: PgConnectOptions) {
        let mut db_url: Url = std::env::var("DATABASE_URL").unwrap().parse().unwrap();
        let user = db_url.username().to_owned();
        let password = db_url.password().unwrap_or_default().to_owned();
        db_url.set_path(options.get_database().unwrap());

        let levels = AcquireLevels::default();
        let _guard =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(levels.clone()));

        let db = Database::connect(&Config {
            db_url,
            user,
            password,
            max_connections: 1,
        })
        .await
        .unwrap();
        levels.0.lock().unwrap().clear();

        db.transaction().await.unwrap().commit().await.unwrap();
        sqlx::query("SELECT 1")
            .execute(db.connection().as_exec())
            .await
            .unwrap();

        assert_eq!(*levels.0.lock().unwrap(), [Level::DEBUG, Level::DEBUG]);
    }
}
