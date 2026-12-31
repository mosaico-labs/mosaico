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

pub(crate) trait Sealed {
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

/// The **Connection** struct, designed to hold a reference to a core resource pool.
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

    /// Maximum number of connections established with the DBMS.
    pub max_connections: u32,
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
    Ok(options.username(&config.user).password(&config.password))
}

/// Testing utilities for the database module.
#[cfg(any(test, feature = "testing"))]
pub mod testing {
    pub(crate) static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

    use std::ops::Deref;

    use sqlx::postgres::PgPoolOptions;
    use sqlx::testing::{TestArgs, TestFn};

    use super::Error;
    pub use crate::sql::pg_queries::notification_testing::sequence_notification_count;

    /// Connection pool for database tests.
    pub type Pool = sqlx::Pool<super::DatabaseType>;

    /// Runs a test in a fresh database with migrations applied.
    ///
    /// # Panics
    ///
    /// Panics if test database setup fails or the test panics.
    #[doc(hidden)]
    pub fn run_test<F>(name: &'static str, test: fn(Pool) -> F)
    where
        F: Future<Output = ()>,
    {
        // Keep this in sync with `expand_advanced` in sqlx-macros-core's test_attr.rs:
        // sqlx exposes its test runner for macro expansion, outside its stable public API.
        let mut args = TestArgs::new(name);
        args.migrator(&MIGRATOR);
        TestFn::run_test(test, args);
    }

    /// Opens a fresh pool using the same database connection options.
    ///
    /// The returned future can be moved to another runtime before it is polled.
    ///
    /// # Errors
    ///
    /// Returns an error if the connection fails.
    pub fn fresh_pool(pool: &Pool) -> impl Future<Output = Result<Pool, Error>> + use<> {
        let options = (*pool.connect_options()).clone();
        async move { Ok(PgPoolOptions::new().connect_with(options).await?) }
    }

    /// PostgreSQL-specific test helpers.
    pub mod postgres {
        use std::net::IpAddr;
        use std::sync::Arc;
        use std::time::Duration;

        use sqlx::ConnectOptions;
        use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

        use super::Pool;
        use crate::Error;
        pub use crate::sql::pg_queries::lock_testing::{lock_topic_table, waiting_pid};

        /// Returns the TCP host and port of the database connection.
        ///
        /// # Errors
        ///
        /// Returns an error if the connection uses a Unix socket.
        pub fn endpoint(pool: &Pool) -> Result<(String, u16), Error> {
            let options = tcp_options(pool)?;
            let host = options
                .to_url_lossy()
                .query_pairs()
                .find(|(key, _)| key == "hostaddr")
                .map(|(_, address)| address.into_owned())
                .unwrap_or_else(|| options.get_host().trim_matches(['[', ']']).to_owned());
            Ok((host, options.get_port()))
        }

        /// Opens a pool through a different TCP endpoint with a one-second acquire timeout.
        ///
        /// # Errors
        ///
        /// Returns an error if the original connection uses a Unix socket or if connecting fails.
        pub async fn connect_via(pool: &Pool, host: IpAddr, port: u16) -> Result<Pool, Error> {
            let options = tcp_options(pool)?;
            Ok(PgPoolOptions::new()
                .acquire_timeout(Duration::from_secs(1))
                .connect_with((*options).clone().hostaddr(host).port(port))
                .await?)
        }

        fn tcp_options(pool: &Pool) -> Result<Arc<PgConnectOptions>, Error> {
            let options = pool.connect_options();
            if options.get_socket().is_some() || options.get_host().starts_with('/') {
                return Err(sqlx::Error::Configuration(
                    "PostgreSQL proxy tests require a TCP connection".into(),
                )
                .into());
            }
            Ok(options)
        }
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
    use std::net::Ipv4Addr;
    use std::process::Command;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use sqlx::postgres::{PgPoolOptions, PgSslMode};
    use tracing::{Event, Level, Subscriber};
    use tracing_subscriber::Layer;
    use tracing_subscriber::layer::{Context, SubscriberExt};

    use super::*;

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn proxy_endpoint_resolves_hostaddr_and_bare_ipv6() {
        // SQLx inherits PGHOSTADDR even when the options specify a hostname.
        if std::env::var_os("PGHOSTADDR").is_some() {
            let output = Command::new(std::env::current_exe().unwrap())
                .env_remove("PGHOSTADDR")
                .args([
                    "--exact",
                    "core::tests::proxy_endpoint_resolves_hostaddr_and_bare_ipv6",
                ])
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(output.status.success(), "{stdout}\n{stderr}");
            assert!(
                stdout.contains("test result: ok. 1 passed; 0 failed;"),
                "{stdout}"
            );
            return;
        }

        for (options, host, port) in [
            (
                PgConnectOptions::new().host("127.0.0.1").port(1234),
                "127.0.0.1",
                1234,
            ),
            (
                PgConnectOptions::new()
                    .host("db.invalid")
                    .hostaddr(Ipv4Addr::LOCALHOST)
                    .port(4321),
                "127.0.0.1",
                4321,
            ),
            ("postgresql://[::1]:5432/test".parse().unwrap(), "::1", 5432),
        ] {
            let pool = PgPoolOptions::new().connect_lazy_with(options);
            assert_eq!(
                testing::postgres::endpoint(&pool).unwrap(),
                (host.to_owned(), port)
            );
            pool.close().await;
        }
    }

    #[sqlx::test(migrator = "testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn proxy_connect_via_preserves_hostname_and_sets_acquire_timeout(pool: testing::Pool) {
        let options = pool.connect_options();
        if options.get_socket().is_some() || options.get_host().starts_with('/') {
            return;
        }
        let (host, port) = testing::postgres::endpoint(&pool).unwrap();
        let stream = std::net::TcpStream::connect((host.as_str(), port)).unwrap();
        let peer = stream.peer_addr().unwrap();
        drop(stream);
        let different_address = if peer.ip() == Ipv4Addr::LOCALHOST {
            Ipv4Addr::new(127, 0, 0, 2)
        } else {
            Ipv4Addr::LOCALHOST
        };
        let different_port = if peer.port() == 1 { 2 } else { 1 };
        let source = PgPoolOptions::new().connect_lazy_with(
            (*pool.connect_options())
                .clone()
                .host("db.invalid")
                .hostaddr(different_address)
                .port(different_port)
                .ssl_mode(PgSslMode::Prefer),
        );
        let proxy = testing::postgres::connect_via(&source, peer.ip(), peer.port())
            .await
            .unwrap();
        assert_eq!(proxy.connect_options().get_host(), "db.invalid");
        assert_eq!(
            testing::postgres::endpoint(&proxy).unwrap(),
            (peer.ip().to_string(), peer.port())
        );
        assert_eq!(
            proxy.options().get_acquire_timeout(),
            Duration::from_secs(1)
        );
        proxy.close().await;
        source.close().await;
        pool.close().await;
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn proxy_helpers_reject_unix_socket_endpoints() {
        for options in [
            PgConnectOptions::new()
                .host("localhost")
                .socket("/var/run/postgresql"),
            PgConnectOptions::new().host("/var/run/postgresql"),
        ] {
            let pool = PgPoolOptions::new().connect_lazy_with(options);
            let endpoint_error = testing::postgres::endpoint(&pool).unwrap_err();
            let connection_error =
                testing::postgres::connect_via(&pool, Ipv4Addr::LOCALHOST.into(), 1)
                    .await
                    .unwrap_err();
            for error in [endpoint_error, connection_error] {
                let Error::BackendError { source, retryable } = error else {
                    panic!("expected a backend configuration error, got {error:?}");
                };
                assert!(!retryable);
                assert!(
                    source
                        .to_string()
                        .contains("PostgreSQL proxy tests require a TCP connection")
                );
            }
            pool.close().await;
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    fn database_runner_distinguishes_test_names() {
        static NAMES: Mutex<Vec<String>> = Mutex::new(Vec::new());

        async fn record_database_name(pool: testing::Pool) {
            let name = pool.connect_options().get_database().unwrap().to_owned();
            NAMES.lock().unwrap().push(name);
        }

        testing::run_test(concat!(module_path!(), "::first"), record_database_name);
        testing::run_test(concat!(module_path!(), "::second"), record_database_name);
        let names = NAMES.lock().unwrap();
        assert_eq!(names.len(), 2);
        assert_ne!(names[0], names[1]);
    }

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
