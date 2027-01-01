//! This module provides the core data access layer for the application, managing connections
//! to the database and offering utility functions for database operations.
//!
//! The central component is the [`Database`] struct, which holds the connection pool and
//! methods for interacting with the database. Error handling is unified through the
//! [`Error`] enum.

use std::path::PathBuf;

use log::LevelFilter;
use mosaicod_core::types::DbTlsMode;
use sqlx::postgres::{PgConnectOptions, PgSslMode};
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

/// TLS configuration for database connections.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct TlsConfig {
    /// How TLS is negotiated with the database server.
    pub mode: DbTlsMode,

    /// Path to a CA certificate file used to verify the database server.
    pub root_certificate_file: Option<PathBuf>,

    /// Path to a client certificate file presented to the database server.
    pub certificate_file: Option<PathBuf>,

    /// Path to a client private key file matching [`Self::certificate_file`].
    pub private_key_file: Option<PathBuf>,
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

    /// TLS configuration for connections in this pool.
    pub tls: TlsConfig,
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
}

/// Builds the options to connect to the database of `config`.
fn connect_options(config: &Config) -> Result<PgConnectOptions, Error> {
    let options: PgConnectOptions = config.db_url.as_str().parse()?;
    let mut options = options.username(&config.user).password(&config.password);
    let tls = &config.tls;
    options = match tls.mode {
        DbTlsMode::DriverDefault => options,
        DbTlsMode::Disable => options.ssl_mode(PgSslMode::Disable),
        DbTlsMode::Allow => options.ssl_mode(PgSslMode::Allow),
        DbTlsMode::Prefer => options.ssl_mode(PgSslMode::Prefer),
        DbTlsMode::Require => options.ssl_mode(PgSslMode::Require),
        DbTlsMode::VerifyCa => options.ssl_mode(PgSslMode::VerifyCa),
        DbTlsMode::VerifyFull => options.ssl_mode(PgSslMode::VerifyFull),
    };
    if let Some(path) = &tls.root_certificate_file {
        options = options.ssl_root_cert(path);
    }
    if let Some(path) = &tls.certificate_file {
        options = options.ssl_client_cert(path);
    }
    if let Some(path) = &tls.private_key_file {
        options = options.ssl_client_key(path);
    }
    Ok(options)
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

    use sqlx::ConnectOptions;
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
            tls: TlsConfig::default(),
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

    fn test_config(tls: TlsConfig) -> Config {
        Config {
            db_url: "postgresql://localhost:5432/mosaico".parse().unwrap(),
            user: "postgres".to_owned(),
            password: "password".to_owned(),
            max_connections: 1,
            tls,
        }
    }

    #[test]
    fn omitted_tls_settings_preserve_driver_options() {
        let mut config = test_config(TlsConfig::default());
        config
            .db_url
            .set_query(Some("sslmode=verify-full&sslrootcert=/ca.pem"));
        let original: PgConnectOptions = config.db_url.as_str().parse().unwrap();
        let options = connect_options(&config).unwrap();
        assert_eq!(
            options.to_url_lossy().query(),
            original.to_url_lossy().query()
        );
    }

    #[test]
    fn explicit_tls_modes_override_the_driver_mode() {
        for mode in [
            "disable",
            "allow",
            "prefer",
            "require",
            "verify-ca",
            "verify-full",
        ] {
            let mut config = test_config(TlsConfig {
                mode: mode.to_ascii_uppercase().parse().unwrap(),
                ..Default::default()
            });
            config.db_url.set_query(Some(if mode == "disable" {
                "sslmode=require"
            } else {
                "sslmode=disable"
            }));
            let url = connect_options(&config).unwrap().to_url_lossy();
            assert!(
                url.query_pairs().any(|(k, v)| k == "sslmode" && v == mode),
                "{mode}"
            );
        }
    }

    #[test]
    fn explicit_certificate_paths_override_driver_options() {
        let config = test_config(TlsConfig {
            root_certificate_file: Some("/ca.pem".into()),
            certificate_file: Some("/client.pem".into()),
            private_key_file: Some("/client.key".into()),
            ..Default::default()
        });
        let options = connect_options(&config).unwrap();
        let expected = PgConnectOptions::new_without_pgpass()
            .ssl_root_cert("/ca.pem")
            .ssl_client_cert("/client.pem")
            .ssl_client_key("/client.key");
        assert_eq!(
            options.to_url_lossy().query(),
            expected.to_url_lossy().query()
        );
    }
}
