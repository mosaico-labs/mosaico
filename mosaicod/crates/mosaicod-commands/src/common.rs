//! Common functions shared between multiple commands.

use std::sync::Arc;
use std::sync::OnceLock;

use mosaicod_config::{self as config, default};
use mosaicod_core::{self as core, error::PublicResult as Result};
use mosaicod_db as db;
use mosaicod_store as store;
#[cfg(feature = "usage-reporting")]
use mosaicod_usage as usage;

/// Stores startup time.
static STARTUP_TIME: OnceLock<std::time::Instant> = OnceLock::new();

pub(crate) fn pin_startup_time() {
    STARTUP_TIME
        .set(std::time::Instant::now())
        .expect("Startup time already set");
}

/// Returns the time at which the process started, pinned by [`crate::prepare`].
///
/// # Panics
///
/// If the startup time hasn't been pinned yet.
pub fn startup_time() -> &'static std::time::Instant {
    STARTUP_TIME.get().expect(
        "Startup time not initialized, plase call `common::pin_startup_time()` before accessing.",
    )
}

/// Connects to the database and runs the migrations.
///
/// # Errors
///
/// Returns an error if the database can't be reached with `config`, or if a migration fails.
pub fn init_db(rt: &tokio::runtime::Runtime, config: &db::Config) -> Result<db::Database> {
    let database = rt.block_on(async {
        let database = db::Database::try_new(config).await?;
        Ok::<db::Database, mosaicod_core::error::BoxPublicError>(database)
    })?;

    Ok(database)
}

/// Builds the multi-threaded Tokio runtime the commands run on.
///
/// # Errors
///
/// Returns an internal error if the runtime can't be built.
pub fn init_runtime() -> Result<tokio::runtime::Runtime> {
    Ok(tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|_| core::Error::internal(Some("event loop startup failure".to_owned())))?)
}

/// Builds the object store from the parameters.
///
/// # Errors
///
/// Returns an error if:
/// - `MOSAICOD_STORE_ENDPOINT` isn't a valid URL;
/// - the bucket, the region, the access key or the secret key isn't valid;
/// - only one of the access key and the secret key is set;
/// - the store can't be created.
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

/// Checks whether `store` can be reached.
///
/// # Errors
///
/// Returns an error if:
/// - `store` can't be reached within `MOSAICOD_STORE_CONNECTION_TIMEOUT`;
/// - `store` answers with an error, such as for wrong credentials or a missing bucket.
pub fn check_store_connectivity(
    rt: &tokio::runtime::Runtime,
    store: &store::StoreRef,
) -> Result<()> {
    let timeout = std::time::Duration::from_secs(u64::from(
        default::params().store_connection_timeout.value.get(),
    ));
    rt.block_on(store.check_connectivity(timeout))?;
    Ok(())
}

/// Gets or creates this installation.
///
/// # Errors
///
/// Returns an error if the installation can't be read from or written to the database.
#[inline]
pub fn init_installation(
    rt: &tokio::runtime::Runtime,
    db: &db::Database,
) -> std::result::Result<db::InstallationRecord, db::Error> {
    rt.block_on(db::installation_get_or_create(&mut db.connection()))
}

/// Starts usage reporting, unless the user turned it off: mosaicod then sends events about
/// how it is used to Mosaico, or to the endpoint the user set (see [`usage`]). The first
/// one, sent right away, says that this process started, along with its installation and
/// instance IDs.
///
/// `instance` is this process's entry in the instance registry, and `installation` comes
/// from [`init_installation`].
///
/// Usage reporting never stops a command from starting: when it can't start, the command
/// runs without it. Keep the returned reporter until the command ends: dropping it sends
/// what is still queued.
#[cfg(feature = "usage-reporting")]
pub fn init_usage_reporting(
    instance: &db::InstanceRegistryRecord,
    installation: Option<&db::InstallationRecord>,
) -> Option<usage::UsageReporter> {
    let params = default::params();

    if !params.usage_reporting_enabled.value {
        return None;
    }

    let reporter = usage::UsageReporter::new(usage::Config {
        endpoint: params.usage_reporting_endpoint.value.clone(),
        edition: params.edition,
        installation_id: installation.map(db::InstallationRecord::uuid),
        installation_creation_time: installation.map(db::InstallationRecord::creation_timestamp),
        instance_id: instance.instance_id,
        instance_creation_time: instance.started_datetime(),
    })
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
}
