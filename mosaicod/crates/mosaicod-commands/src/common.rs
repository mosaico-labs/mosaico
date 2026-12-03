//! Common functions shared between multiple commands.

use std::sync::Arc;
use std::sync::OnceLock;
use std::thread;

use mosaicod_config::{self as config, default};
use mosaicod_core::{self as core, error::PublicResult as Result};
use mosaicod_db as db;
use mosaicod_facade as facade;
use mosaicod_query as query;
use mosaicod_store as store;
#[cfg(feature = "usage-reporting")]
use mosaicod_usage as usage;
use signal_hook::{consts::SIGINT, consts::SIGTERM, iterator::Signals};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info};

/// Stores startup time.
static STARTUP_TIME: OnceLock<std::time::Instant> = OnceLock::new();

pub(crate) fn pin_startup_time() {
    STARTUP_TIME
        .set(std::time::Instant::now())
        .expect("Startup time already set");
}

pub fn startup_time() -> &'static std::time::Instant {
    STARTUP_TIME.get().expect(
        "Startup time not initialized, plase call `common::pin_startup_time()` before accessing.",
    )
}

/// Builds the database configuration from `params`, with a pool of `max_connections`
/// connections.
fn db_config_with(params: &default::Params, max_connections: u32) -> Result<db::Config> {
    Ok(db::Config {
        db_url: params.db_url.value.parse().map_err(|_| {
            core::Error::invalid_configuration(
                params.db_url.env.clone(),
                "unable to parse".to_owned(),
            )
        })?,
        user: params.db_user.value.clone(),
        password: params.db_password.value.clone(),
        max_connections,
    })
}

/// Database configuration for the service commands (`server`, `cleanup`,
/// `store-optimizer`), with the pool size set by the `max_db_connections` parameter.
pub(crate) fn service_db_config() -> Result<db::Config> {
    let params = default::params();
    db_config_with(params, params.max_db_connections.value.get())
}

/// Database configuration for short-lived CLI commands.
///
/// Uses a single connection, since these commands run one operation at a time.
pub(crate) fn cli_db_config() -> Result<db::Config> {
    db_config_with(default::params(), 1)
}

/// Builds the facade context used by the CLI commands that act on the store and
/// the database (e.g. `api-key`, `hook`).
pub(crate) fn init_cli_context(rt: &tokio::runtime::Runtime) -> Result<facade::Context> {
    let store = init_store()?;
    let ts_gw = Arc::new(query::TimeseriesEngine::try_new(store.clone(), 0)?);
    let db = init_db(rt, &cli_db_config()?)?;

    Ok(facade::Context::new(store, db, ts_gw))
}

/// Resources needed by the service commands (`server`, `cleanup`, `store-optimizer`).
pub(crate) struct Services {
    pub(crate) rt: tokio::runtime::Runtime,
    pub(crate) store: store::StoreRef,
    pub(crate) db: db::Database,
    pub(crate) db_config: db::Config,
}

/// Starts the runtime, the store and the database connection, in this order. Fails if
/// any of them can't be started, including when the store can't be reached before the
/// connection timeout.
pub(crate) fn init_services() -> Result<Services> {
    info!("startup multi-threaded runtime");
    let rt = init_runtime()?;

    info!("startup store");
    let store = init_store()?;
    check_store_connectivity(&rt, &store)?;

    let db_config = service_db_config()?;

    info!("startup database connection");
    let db = init_db(&rt, &db_config)?;

    Ok(Services {
        rt,
        store,
        db,
        db_config,
    })
}

/// Returns a token that is cancelled when the process receives `SIGINT` or `SIGTERM`,
/// so a running loop can exit gracefully.
pub(crate) fn termination_token() -> Result<CancellationToken> {
    let token = CancellationToken::new();

    forward_termination_signals({
        let token = token.clone();
        move || token.cancel()
    })?;

    Ok(token)
}

/// Calls `on_signal` every time the process receives `SIGINT` or `SIGTERM`, from a
/// background thread, so a running command can shut down gracefully.
pub(crate) fn forward_termination_signals(
    mut on_signal: impl FnMut() + Send + 'static,
) -> Result<()> {
    let mut signals = Signals::new([SIGINT, SIGTERM]).map_err(|_| {
        core::Error::internal(Some("unable to create termination signal".to_owned()))
    })?;

    thread::spawn(move || {
        for sig in signals.forever() {
            debug!("received signal {:?}", sig);
            on_signal();
        }
    });

    Ok(())
}

pub fn init_db(rt: &tokio::runtime::Runtime, config: &db::Config) -> Result<db::Database> {
    let database = rt.block_on(async {
        let database = db::Database::try_new(config).await?;
        Ok::<db::Database, mosaicod_core::error::BoxPublicError>(database)
    })?;

    Ok(database)
}

pub fn init_runtime() -> Result<tokio::runtime::Runtime> {
    Ok(tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|_| core::Error::internal(Some("event loop startup failure".to_owned())))?)
}

pub fn init_store() -> Result<store::StoreRef> {
    let params = default::params();

    let endpoint_url: url::Url = params.store_endpoint.value.parse().map_err(|_| {
        core::Error::invalid_configuration(
            params.store_endpoint.env.clone(),
            "not a valid URL".to_owned(),
        )
    })?;

    let mut builder = store::Builder::new(endpoint_url, params.store_bucket.value.clone());

    if !params.store_region.value.is_empty() {
        builder = builder.with_region(params.store_region.value.clone());
    }

    let secret_key = params.store_secret_key.value.clone();
    let access_key = params.store_access_key.value.clone();

    if !access_key.is_empty() {
        builder = builder.with_access_key(access_key);
    }
    if !secret_key.is_empty() {
        builder = builder.with_secret_key(secret_key);
    }

    let store = Arc::new(builder.build()?);
    Ok(store)
}

pub fn check_store_connectivity(
    rt: &tokio::runtime::Runtime,
    store: &store::StoreRef,
) -> Result<()> {
    let timeout = std::time::Duration::from_secs(
        default::params().store_connection_timeout.value.get() as u64,
    );
    rt.block_on(store.check_connectivity(timeout))?;
    Ok(())
}

/// Starts usage reporting, unless the user turned it off: mosaicod then sends events about
/// how it is used to Mosaico, or to the endpoint the user set (see [`usage`]). The first
/// one, sent right away, says that this process started, along with its installation and
/// instance IDs.
///
/// `instance_id` is this process's entry in the instance registry.
///
/// Usage reporting never stops a command from starting: when it can't start, the command
/// runs without it. Keep the returned reporter until the command ends, and drop it before
/// `rt`: dropping it waits for what is still queued to be sent on `rt`.
#[cfg(feature = "usage-reporting")]
pub fn init_usage_reporting(
    rt: &tokio::runtime::Runtime,
    db: &db::Database,
    instance_id: i32,
) -> Option<usage::UsageReporter> {
    let params = default::params();

    if !params.usage_reporting_enabled.value {
        return None;
    }

    // When the installation ID can't be read, reporting goes on with the nil UUID instead.
    let installation_id = rt
        .block_on(db::installation_get_or_create(&mut db.connection()))
        .ok();

    let reporter = usage::UsageReporter::new(
        rt.handle(),
        usage::Config {
            endpoint: params.usage_reporting_endpoint.value.clone(),
            edition: params.edition,
            installation_id,
            instance_id,
        },
    )
    .ok()?;

    reporter.emit_identity_event();

    Some(reporter)
}

/// Builds the configuration from the sources of `builder` and sets it for the process.
///
/// `config_path` is the explicit `--config` CLI override, if any; otherwise the search
/// order is `MOSAICOD_CONFIG_FILE` env var > `$XDG_CONFIG_HOME/mosaicod/config.toml` (or
/// `~/.config/mosaicod/config.toml`) > `/etc/mosaicod/config.toml` > no config file.
pub(crate) fn load_config(
    builder: config::ConfigBuilder,
    config_path: Option<&std::path::Path>,
) -> Result<()> {
    dotenvy::dotenv().ok();
    config::set_config(build_config(builder, config_path)?)
}

fn build_config(
    builder: config::ConfigBuilder,
    config_path: Option<&std::path::Path>,
) -> Result<config::Config> {
    let config = builder.build(config::resolve_config_path(config_path)?.as_deref())?;

    if config.get::<default::Params>().is_none() {
        Err(core::Error::internal(Some(
            "no config source builds mosaicod's parameters: add `DefaultConfig::new()` \
             to the `ConfigBuilder`"
                .to_owned(),
        )))?;
    }

    Ok(config)
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use super::*;

    static ENV_LOCK: Mutex<()> = Mutex::new(());

    /// RAII guard that saves an env var's current value on construction and restores
    /// exactly that (set back, or removed if it was unset) on drop — so these tests
    /// don't clobber whatever a developer or CI already had set for
    /// `MOSAICOD_CONFIG_FILE`/`XDG_CONFIG_HOME`, even if a test panics.
    struct EnvVarGuard {
        key: &'static str,
        original: Option<String>,
    }

    impl EnvVarGuard {
        fn unset(key: &'static str) -> Self {
            let original = std::env::var(key).ok();
            unsafe { std::env::remove_var(key) };
            Self { key, original }
        }

        fn set(key: &'static str, value: impl AsRef<std::ffi::OsStr>) -> Self {
            let original = std::env::var(key).ok();
            unsafe { std::env::set_var(key, value) };
            Self { key, original }
        }
    }

    impl Drop for EnvVarGuard {
        fn drop(&mut self) {
            match &self.original {
                Some(value) => unsafe { std::env::set_var(self.key, value) },
                None => unsafe { std::env::remove_var(self.key) },
            }
        }
    }

    fn default_config() -> config::ConfigBuilder {
        config::ConfigBuilder::new().add_conf(default::DefaultConfig::testing())
    }

    #[test]
    fn build_config_loads_explicit_cli_path() {
        let _lock = ENV_LOCK.lock().unwrap();
        let _config_file = EnvVarGuard::unset("MOSAICOD_CONFIG_FILE");

        let path = std::env::temp_dir().join("mosaicod_test_build_params_options_cli.toml");
        std::fs::write(&path, "[server]\nhost = \"10.0.0.5\"\n").unwrap();

        let result = build_config(default_config().ignore_env(true), Some(&path));

        let _ = std::fs::remove_file(&path);

        let config = result.unwrap();
        let params = config.get::<default::Params>().unwrap();
        assert_eq!(
            params.host.value,
            "10.0.0.5".parse::<std::net::IpAddr>().unwrap()
        );
    }

    #[test]
    fn build_config_defaults_to_no_config_file_when_nothing_resolves() {
        let _lock = ENV_LOCK.lock().unwrap();
        let _config_file = EnvVarGuard::unset("MOSAICOD_CONFIG_FILE");

        // The `/etc` tier has no env var behind it, so nothing here can force it to
        // miss — skip rather than silently assume it's absent on the machine running
        // this test, which would otherwise make `resolve_config_path` correctly return
        // `Some(etc_path)` and fail this assertion.
        let etc_path = std::path::PathBuf::from("/etc/mosaicod/config.toml");
        if etc_path.exists() {
            eprintln!("skipping: {} exists on this machine", etc_path.display());
            return;
        }

        // Points XDG_CONFIG_HOME at an empty temp dir so that lookup misses too.
        let xdg_dir = std::env::temp_dir().join("mosaicod_test_build_params_options_xdg_empty");
        std::fs::create_dir_all(&xdg_dir).unwrap();
        let _xdg_home = EnvVarGuard::set("XDG_CONFIG_HOME", &xdg_dir);

        let result = build_config(default_config().ignore_env(true), None);

        let _ = std::fs::remove_dir_all(&xdg_dir);

        let config = result.unwrap();
        let params = config.get::<default::Params>().unwrap();
        assert_eq!(params.host.value, default::DEFAULT_HOST);
    }

    #[test]
    fn build_config_without_default_config_is_an_error() {
        let path = std::env::temp_dir().join("mosaicod_test_build_config_no_default.toml");
        std::fs::write(&path, "").unwrap();

        let result = build_config(config::ConfigBuilder::new().ignore_env(true), Some(&path));

        let _ = std::fs::remove_file(&path);

        let err = match result {
            Ok(_) => panic!("expected an error"),
            Err(e) => e.error().kind().clone(),
        };
        assert!(
            matches!(&err, core::error::ErrorKind::Internal(m) if m.contains("DefaultConfig")),
            "{err:?}"
        );
    }

    /// Writes `contents` to `file_name` in the temporary directory, calls `f` with its
    /// path, then removes the file.
    fn with_temp_file<T>(
        file_name: &str,
        contents: &str,
        f: impl FnOnce(&std::path::Path) -> T,
    ) -> T {
        let path = std::env::temp_dir().join(file_name);
        std::fs::write(&path, contents).unwrap();

        let result = f(&path);

        let _ = std::fs::remove_file(&path);

        result
    }

    /// Builds the configuration from a `config.toml` holding `contents`, ignoring the
    /// environment.
    fn config_from_file(file_name: &str, contents: &str) -> config::Config {
        with_temp_file(file_name, contents, |path| {
            default_config().ignore_env(true).build(Some(path))
        })
        .unwrap()
    }

    #[test]
    fn db_config_with_reads_the_database_params() {
        let config = with_temp_file(
            "mosaicod_test_db_config_with_password",
            "secret",
            |password| {
                config_from_file(
                    "mosaicod_test_db_config_with.toml",
                    &format!(
                        "[database]\n\
                         url = \"postgresql://db.example:5432/mosaico\"\n\
                         user = \"mosaico\"\n\
                         password_file = \"{}\"\n",
                        password.display()
                    ),
                )
            },
        );
        let params = config.get::<default::Params>().unwrap();

        let db_config = db_config_with(params, 3).unwrap();

        assert_eq!(
            db_config.db_url.as_str(),
            "postgresql://db.example:5432/mosaico"
        );
        assert_eq!(db_config.user, "mosaico");
        assert_eq!(db_config.password, "secret");
        assert_eq!(db_config.max_connections, 3);
    }

    #[test]
    fn cli_and_service_db_configs_use_their_pool_sizes() {
        // The process configuration can be set once per test binary, and no other test
        // of this binary sets it.
        config::set_config(config_from_file(
            "mosaicod_test_process_config.toml",
            "[database]\nurl = \"postgresql://db.example:5432/mosaico\"\nmax_connections = 7\n",
        ))
        .unwrap();

        assert_eq!(cli_db_config().unwrap().max_connections, 1);
        assert_eq!(service_db_config().unwrap().max_connections, 7);
    }

    /// Raises `signal` in this process, then waits until `delivered` returns true, failing
    /// after a few seconds.
    fn raise_and_wait(signal: i32, delivered: impl Fn() -> bool) {
        // Raising the signal does not kill the test binary: the caller has already
        // installed a handler, which replaces the default action (terminating the process).
        signal_hook::low_level::raise(signal).unwrap();

        let deadline = Instant::now() + Duration::from_secs(5);
        while !delivered() {
            assert!(Instant::now() < deadline, "signal {signal} not delivered");
            thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn forward_termination_signals_calls_back_on_every_signal() {
        let calls = Arc::new(AtomicUsize::new(0));
        forward_termination_signals({
            let calls = Arc::clone(&calls);
            move || {
                calls.fetch_add(1, Ordering::SeqCst);
            }
        })
        .unwrap();

        raise_and_wait(SIGINT, || calls.load(Ordering::SeqCst) == 1);
        raise_and_wait(SIGTERM, || calls.load(Ordering::SeqCst) == 2);
        raise_and_wait(SIGINT, || calls.load(Ordering::SeqCst) == 3);
    }
}
