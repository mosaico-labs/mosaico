//! [`DefaultConfig`], the [`ConfigSource`] of mosaicod's own parameters.

use std::net::IpAddr;
use std::num::NonZero;

use mosaicod_core::{error, types};
use mosaicod_log as log;
use url::Url;

use super::{
    CleanupConfig, ConfigFile, DEFAULT_API_KEY_ENABLED, DEFAULT_CLEANUP_RETENTION_DURATION,
    DEFAULT_CLEANUP_TIME_INTERVAL, DEFAULT_CONNECT_TIMEOUT, DEFAULT_DB_TLS_CERT_FILE,
    DEFAULT_DB_TLS_MODE, DEFAULT_DB_TLS_PRIVATE_KEY_FILE, DEFAULT_DB_TLS_ROOT_CERT_FILE,
    DEFAULT_GRPC_MAX_DECODE_MESSAGE_SIZE, DEFAULT_GRPC_TARGET_ENCODE_MESSAGE_SIZE, DEFAULT_GZIP,
    DEFAULT_HEALTH_PORT, DEFAULT_HOST, DEFAULT_LOG_FORMAT, DEFAULT_LOG_LEVEL,
    DEFAULT_MAX_BATCH_SIZE, DEFAULT_MAX_CONCURRENT_CHUNK_QUERIES, DEFAULT_MAX_CONNECTION_AGE,
    DEFAULT_MAX_CONNECTION_AGE_GRACE, DEFAULT_MAX_DB_CONNECTIONS, DEFAULT_MAX_SIZE_PLAIN_LIST_EQ,
    DEFAULT_PARQUET_IN_MEMORY_ENCODING_BUFFER_SIZE, DEFAULT_PORT,
    DEFAULT_QUERY_ENGINE_MEMORY_POOL_SIZE, DEFAULT_SHUTDOWN_DELAY, DEFAULT_STORE_ACCESS_KEY,
    DEFAULT_STORE_BUCKET, DEFAULT_STORE_CONNECTION_TIMEOUT, DEFAULT_STORE_ENDPOINT,
    DEFAULT_STORE_OPTIMIZER_MAX_CHUNK_SIZE, DEFAULT_STORE_OPTIMIZER_MEMORY_POOL_SIZE,
    DEFAULT_STORE_OPTIMIZER_TIME_INTERVAL, DEFAULT_STORE_REGION, DEFAULT_STORE_SECRET_KEY,
    DEFAULT_TLS_CERT_FILE, DEFAULT_TLS_ENABLED, DEFAULT_TLS_PRIVATE_KEY_FILE,
    DEFAULT_USAGE_REPORTING_ENABLED, DEFAULT_USAGE_REPORTING_ENDPOINT, DatabaseConfig,
    DatabaseTlsConfig, LoggingConfig, Params, QueryEngineConfig, ServerConfig, ServerGrpcConfig,
    ServerTlsConfig, StoreConfig, StoreOptimizerConfig, UsageReportingConfig,
};
use crate::builder::{ConfigSource, Env};
use crate::param::{Hidden, Param};

/// Source of mosaicod's own parameters: the `[server]`, `[database]`, ... sections of
/// `config.toml` and the `MOSAICOD_*` env vars. Builds [`Params`].
pub struct DefaultConfig {
    skip_db_config: bool,
    edition: &'static str,
}

impl Default for DefaultConfig {
    fn default() -> Self {
        Self {
            skip_db_config: false,
            edition: "oss",
        }
    }
}

impl DefaultConfig {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Doesn't require `MOSAICOD_DB_URL`.
    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn testing() -> Self {
        Self {
            skip_db_config: true,
            ..Self::default()
        }
    }

    /// Sets the edition of the binary, read as [`Params::edition`]. Without this call it is
    /// `oss`.
    #[must_use]
    pub fn with_edition(mut self, edition: &'static str) -> Self {
        self.edition = edition;
        self
    }
}

impl ConfigSource for DefaultConfig {
    type Sections = ConfigFile;
    type Output = Params;

    fn build(self, sections: ConfigFile, env: &Env) -> error::PublicResult<Params> {
        build_params(env, &sections, self.skip_db_config, self.edition)
    }
}

/// Builds and validates [`Params`], with precedence env var > `config.toml` > hard-coded
/// default for each field. Each section of `config.toml` is built by its own function.
fn build_params(
    env: &Env,
    cfg: &ConfigFile,
    skip_db_config: bool,
    edition: &'static str,
) -> error::PublicResult<Params> {
    let server = server_params(env, &cfg.server)?;
    let tls = tls_params(env, &cfg.server.tls)?;
    let grpc = grpc_params(env, &cfg.server.grpc)?;
    let database = database_params(env, &cfg.database, skip_db_config)?;
    let database_tls = database_tls_params(env, &cfg.database.tls)?;
    let store = store_params(env, &cfg.store)?;
    let query_engine = query_engine_params(env, &cfg.query_engine)?;
    let store_optimizer = store_optimizer_params(env, &cfg.store_optimizer)?;
    let cleanup = cleanup_params(env, &cfg.cleanup)?;
    let logging = logging_params(env, &cfg.logging)?;
    let usage_reporting = usage_reporting_params(env, &cfg.usage_reporting)?;

    let params = Params {
        edition,
        grpc_max_decode_message_size: grpc.max_decode_message_size,
        grpc_target_encode_message_size: grpc.target_encode_message_size,
        max_concurrent_chunk_queries: query_engine.max_concurrent_chunk_queries,
        max_size_plain_list_eq: query_engine.max_size_plain_list_eq,
        max_concurrent_writes: server.max_concurrent_writes,
        max_batch_size: server.max_batch_size,
        default_parallelism: server.default_parallelism,
        query_engine_memory_pool_size: query_engine.memory_pool_size,
        store_optimizer_memory_pool_size: store_optimizer.memory_pool_size,
        store_optimizer_time_interval: store_optimizer.time_interval,
        store_optimizer_max_chunk_size: store_optimizer.max_chunk_size,
        cleanup_time_interval: cleanup.time_interval,
        cleanup_retention_duration: cleanup.retention_duration,
        parquet_in_memory_encoding_buffer_size: Param::optional(
            "MOSAICOD_PARQUET_IN_MEMORY_ENCODING_BUFFER_SIZE",
            env,
            cfg.encoding.parquet_in_memory_encoding_buffer_size,
            DEFAULT_PARQUET_IN_MEMORY_ENCODING_BUFFER_SIZE,
        )?,
        log_level: logging.level,
        log_format: logging.format,
        host: server.host,
        port: server.port,
        tls_enabled: tls.enabled,
        tls_certificate_file: tls.certificate_file,
        tls_private_key_file: tls.private_key_file,
        gzip_enabled: server.gzip_enabled,
        health_port: server.health_port,
        connect_timeout: server.connect_timeout,
        shutdown_delay: server.shutdown_delay,
        max_connection_age: server.max_connection_age,
        max_connection_age_grace: server.max_connection_age_grace,
        api_key_enabled: server.api_key_enabled,
        db_url: database.url,
        db_user: database.user,
        db_password: database.password,
        max_db_connections: database.max_connections,
        db_tls_mode: database_tls.mode,
        db_tls_root_certificate_file: database_tls.root_certificate_file,
        db_tls_certificate_file: database_tls.certificate_file,
        db_tls_private_key_file: database_tls.private_key_file,
        store_endpoint: store.endpoint,
        store_bucket: store.bucket,
        store_region: store.region,
        store_secret_key: store.secret_key,
        store_access_key: store.access_key,
        store_connection_timeout: store.connection_timeout,
        usage_reporting_enabled: usage_reporting.enabled,
        usage_reporting_endpoint: usage_reporting.endpoint,
    };

    params.validate()?;

    Ok(params)
}

/// The parameters of the `[server]` section, without its `[server.tls]` and `[server.grpc]`
/// subsections.
struct ServerParams {
    host: Param<IpAddr>,
    port: Param<NonZero<u16>>,
    gzip_enabled: Param<bool>,
    api_key_enabled: Param<bool>,
    max_batch_size: Param<NonZero<usize>>,
    default_parallelism: Param<NonZero<usize>>,
    max_concurrent_writes: Param<NonZero<usize>>,
    health_port: Param<u16>,
    connect_timeout: Param<u32>,
    shutdown_delay: Param<u32>,
    max_connection_age: Param<u32>,
    max_connection_age_grace: Param<u32>,
}

fn server_params(env: &Env, cfg: &ServerConfig) -> error::PublicResult<ServerParams> {
    // An explicit value always wins and startup only fails when nothing is set and detection fails too.
    let default_parallelism = Param::required(
        "MOSAICOD_DEFAULT_PARALLELISM",
        env,
        cfg.default_parallelism
            .or_else(|| std::thread::available_parallelism().ok()),
    )?;

    Ok(ServerParams {
        host: Param::optional("MOSAICOD_HOST", env, cfg.host, DEFAULT_HOST)?,
        port: Param::optional("MOSAICOD_PORT", env, cfg.port, DEFAULT_PORT)?,
        gzip_enabled: Param::optional(
            "MOSAICOD_GZIP_ENABLED",
            env,
            cfg.gzip_enabled,
            DEFAULT_GZIP,
        )?,
        api_key_enabled: Param::optional(
            "MOSAICOD_API_KEY_ENABLED",
            env,
            cfg.api_key_enabled,
            DEFAULT_API_KEY_ENABLED,
        )?,
        max_batch_size: Param::optional(
            "MOSAICOD_MAX_BATCH_SIZE",
            env,
            cfg.max_batch_size,
            DEFAULT_MAX_BATCH_SIZE,
        )?,
        max_concurrent_writes: Param::optional(
            "MOSAICOD_MAX_CONCURRENT_WRITES",
            env,
            cfg.max_concurrent_writes,
            default_parallelism.value,
        )?,
        default_parallelism,
        health_port: Param::optional(
            "MOSAICOD_HEALTH_PORT",
            env,
            cfg.health_port,
            DEFAULT_HEALTH_PORT,
        )?,
        connect_timeout: Param::optional(
            "MOSAICOD_CONNECT_TIMEOUT",
            env,
            cfg.connect_timeout,
            DEFAULT_CONNECT_TIMEOUT,
        )?,
        shutdown_delay: Param::optional(
            "MOSAICOD_SHUTDOWN_DELAY",
            env,
            cfg.shutdown_delay,
            DEFAULT_SHUTDOWN_DELAY,
        )?,
        max_connection_age: Param::optional(
            "MOSAICOD_MAX_CONNECTION_AGE",
            env,
            cfg.max_connection_age,
            DEFAULT_MAX_CONNECTION_AGE,
        )?,
        max_connection_age_grace: Param::optional(
            "MOSAICOD_MAX_CONNECTION_AGE_GRACE",
            env,
            cfg.max_connection_age_grace,
            DEFAULT_MAX_CONNECTION_AGE_GRACE,
        )?,
    })
}

/// The parameters of the `[server.tls]` section.
struct TlsParams {
    enabled: Param<bool>,
    certificate_file: Param<String>,
    private_key_file: Param<String>,
}

fn tls_params(env: &Env, cfg: &ServerTlsConfig) -> error::PublicResult<TlsParams> {
    Ok(TlsParams {
        enabled: Param::optional(
            "MOSAICOD_TLS_ENABLED",
            env,
            cfg.enabled,
            DEFAULT_TLS_ENABLED,
        )?,
        certificate_file: Param::optional(
            "MOSAICOD_TLS_CERT_FILE",
            env,
            cfg.certificate_file.clone(),
            DEFAULT_TLS_CERT_FILE.to_owned(),
        )?,
        private_key_file: Param::optional(
            "MOSAICOD_TLS_PRIVATE_KEY_FILE",
            env,
            cfg.private_key_file.clone(),
            DEFAULT_TLS_PRIVATE_KEY_FILE.to_owned(),
        )?,
    })
}

/// The parameters of the `[server.grpc]` section.
struct GrpcParams {
    max_decode_message_size: Param<usize>,
    target_encode_message_size: Param<usize>,
}

fn grpc_params(env: &Env, cfg: &ServerGrpcConfig) -> error::PublicResult<GrpcParams> {
    Ok(GrpcParams {
        max_decode_message_size: Param::optional(
            "MOSAICOD_GRPC_MAX_DECODE_MESSAGE_SIZE",
            env,
            cfg.max_decode_message_size,
            DEFAULT_GRPC_MAX_DECODE_MESSAGE_SIZE,
        )?,
        target_encode_message_size: Param::optional(
            "MOSAICOD_GRPC_TARGET_ENCODE_MESSAGE_SIZE",
            env,
            cfg.target_encode_message_size,
            DEFAULT_GRPC_TARGET_ENCODE_MESSAGE_SIZE,
        )?,
    })
}

/// The parameters of the `[database]` section, without its `[database.tls]` subsection.
struct DatabaseParams {
    url: Param<String>,
    user: Param<String>,
    password: Param<String, Hidden>,
    max_connections: Param<NonZero<u32>>,
}

/// `skip_db_config` makes the URL optional, see [`DefaultConfig::testing`].
fn database_params(
    env: &Env,
    cfg: &DatabaseConfig,
    skip_db_config: bool,
) -> error::PublicResult<DatabaseParams> {
    let mut url: Param<String> = if skip_db_config {
        Param::optional("MOSAICOD_DB_URL", env, cfg.url.clone(), String::new())?
    } else {
        Param::required("MOSAICOD_DB_URL", env, cfg.url.clone())?
    };
    url.value = clean_db_url(&url.value);

    Ok(DatabaseParams {
        url,
        // Some databases do not require to specify a user for the connection.
        user: Param::optional("MOSAICOD_DB_USER", env, cfg.user.clone(), String::new())?,
        // Some databases do not require to specify a password for the connection.
        password: Param::optional_or_file(
            "MOSAICOD_DB_PASSWORD",
            env,
            cfg.password_file.clone(),
            String::new(),
        )?,
        max_connections: Param::optional(
            "MOSAICOD_MAX_DB_CONNECTIONS",
            env,
            cfg.max_connections,
            DEFAULT_MAX_DB_CONNECTIONS,
        )?,
    })
}

/// The parameters of the `[database.tls]` section.
struct DatabaseTlsParams {
    mode: Param<types::DbTlsMode>,
    root_certificate_file: Param<String>,
    certificate_file: Param<String>,
    private_key_file: Param<String>,
}

fn database_tls_params(
    env: &Env,
    cfg: &DatabaseTlsConfig,
) -> error::PublicResult<DatabaseTlsParams> {
    Ok(DatabaseTlsParams {
        mode: Param::optional("MOSAICOD_DB_TLS_MODE", env, cfg.mode, DEFAULT_DB_TLS_MODE)?,
        root_certificate_file: Param::optional(
            "MOSAICOD_DB_TLS_ROOT_CERT_FILE",
            env,
            cfg.root_certificate_file.clone(),
            DEFAULT_DB_TLS_ROOT_CERT_FILE.to_owned(),
        )?,
        certificate_file: Param::optional(
            "MOSAICOD_DB_TLS_CERT_FILE",
            env,
            cfg.certificate_file.clone(),
            DEFAULT_DB_TLS_CERT_FILE.to_owned(),
        )?,
        private_key_file: Param::optional(
            "MOSAICOD_DB_TLS_PRIVATE_KEY_FILE",
            env,
            cfg.private_key_file.clone(),
            DEFAULT_DB_TLS_PRIVATE_KEY_FILE.to_owned(),
        )?,
    })
}

/// The parameters of the `[store]` section.
struct StoreParams {
    endpoint: Param<String>,
    bucket: Param<String>,
    region: Param<String>,
    secret_key: Param<String, Hidden>,
    access_key: Param<String>,
    connection_timeout: Param<NonZero<u32>>,
}

fn store_params(env: &Env, cfg: &StoreConfig) -> error::PublicResult<StoreParams> {
    Ok(StoreParams {
        endpoint: Param::optional(
            "MOSAICOD_STORE_ENDPOINT",
            env,
            cfg.endpoint.clone(),
            DEFAULT_STORE_ENDPOINT.to_owned(),
        )?,
        bucket: Param::optional(
            "MOSAICOD_STORE_BUCKET",
            env,
            cfg.bucket.clone(),
            DEFAULT_STORE_BUCKET.to_owned(),
        )?,
        region: Param::optional(
            "MOSAICOD_STORE_REGION",
            env,
            cfg.region.clone(),
            DEFAULT_STORE_REGION.to_owned(),
        )?,
        secret_key: Param::optional_or_file(
            "MOSAICOD_STORE_SECRET_KEY",
            env,
            cfg.secret_key_file.clone(),
            DEFAULT_STORE_SECRET_KEY.to_owned(),
        )?,
        access_key: Param::optional(
            "MOSAICOD_STORE_ACCESS_KEY",
            env,
            cfg.access_key.clone(),
            DEFAULT_STORE_ACCESS_KEY.to_owned(),
        )?,
        connection_timeout: Param::optional(
            "MOSAICOD_STORE_CONNECTION_TIMEOUT",
            env,
            cfg.connection_timeout,
            DEFAULT_STORE_CONNECTION_TIMEOUT,
        )?,
    })
}

/// The parameters of the `[query_engine]` section.
struct QueryEngineParams {
    memory_pool_size: Param<usize>,
    max_concurrent_chunk_queries: Param<NonZero<usize>>,
    max_size_plain_list_eq: Param<NonZero<usize>>,
}

fn query_engine_params(
    env: &Env,
    cfg: &QueryEngineConfig,
) -> error::PublicResult<QueryEngineParams> {
    Ok(QueryEngineParams {
        memory_pool_size: Param::optional(
            "MOSAICOD_QUERY_ENGINE_MEMORY_POOL_SIZE",
            env,
            cfg.memory_pool_size,
            DEFAULT_QUERY_ENGINE_MEMORY_POOL_SIZE,
        )?,
        max_concurrent_chunk_queries: Param::optional(
            "MOSAICOD_MAX_CONCURRENT_CHUNK_QUERIES",
            env,
            cfg.max_concurrent_chunk_queries,
            DEFAULT_MAX_CONCURRENT_CHUNK_QUERIES,
        )?,
        max_size_plain_list_eq: Param::optional(
            "MOSAICOD_MAX_SIZE_PLAIN_LIST_EQ",
            env,
            cfg.max_size_plain_list_eq,
            DEFAULT_MAX_SIZE_PLAIN_LIST_EQ,
        )?,
    })
}

/// The parameters of the `[store_optimizer]` section.
struct StoreOptimizerParams {
    memory_pool_size: Param<usize>,
    time_interval: Param<u32>,
    max_chunk_size: Param<NonZero<usize>>,
}

fn store_optimizer_params(
    env: &Env,
    cfg: &StoreOptimizerConfig,
) -> error::PublicResult<StoreOptimizerParams> {
    Ok(StoreOptimizerParams {
        memory_pool_size: Param::optional(
            "MOSAICOD_STORE_OPTIMIZER_MEMORY_POOL_SIZE",
            env,
            cfg.memory_pool_size,
            DEFAULT_STORE_OPTIMIZER_MEMORY_POOL_SIZE,
        )?,
        time_interval: Param::optional(
            "MOSAICOD_STORE_OPTIMIZER_TIME_INTERVAL",
            env,
            cfg.time_interval,
            DEFAULT_STORE_OPTIMIZER_TIME_INTERVAL,
        )?,
        max_chunk_size: Param::optional(
            "MOSAICOD_STORE_OPTIMIZER_MAX_CHUNK_SIZE",
            env,
            cfg.max_chunk_size,
            DEFAULT_STORE_OPTIMIZER_MAX_CHUNK_SIZE,
        )?,
    })
}

/// The parameters of the `[cleanup]` section.
struct CleanupParams {
    time_interval: Param<u32>,
    retention_duration: Param<u32>,
}

fn cleanup_params(env: &Env, cfg: &CleanupConfig) -> error::PublicResult<CleanupParams> {
    Ok(CleanupParams {
        time_interval: Param::optional(
            "MOSAICOD_CLEANUP_TIME_INTERVAL",
            env,
            cfg.time_interval,
            DEFAULT_CLEANUP_TIME_INTERVAL,
        )?,
        retention_duration: Param::optional(
            "MOSAICOD_CLEANUP_RETENTION_DURATION",
            env,
            cfg.retention_duration,
            DEFAULT_CLEANUP_RETENTION_DURATION,
        )?,
    })
}

/// The parameters of the `[logging]` section.
struct LoggingParams {
    level: Param<log::Level>,
    format: Param<log::Format>,
}

fn logging_params(env: &Env, cfg: &LoggingConfig) -> error::PublicResult<LoggingParams> {
    Ok(LoggingParams {
        level: Param::optional("MOSAICOD_LOG_LEVEL", env, cfg.level, DEFAULT_LOG_LEVEL)?,
        format: Param::optional("MOSAICOD_LOG_FORMAT", env, cfg.format, DEFAULT_LOG_FORMAT)?,
    })
}

/// The parameters of the `[usage_reporting]` section.
struct UsageReportingParams {
    enabled: Param<bool>,
    endpoint: Param<Url>,
}

fn usage_reporting_params(
    env: &Env,
    cfg: &UsageReportingConfig,
) -> error::PublicResult<UsageReportingParams> {
    Ok(UsageReportingParams {
        enabled: Param::optional(
            "MOSAICOD_USAGE_REPORTING_ENABLED",
            env,
            cfg.enabled,
            DEFAULT_USAGE_REPORTING_ENABLED,
        )?,
        endpoint: Param::optional(
            "MOSAICOD_USAGE_REPORTING_ENDPOINT",
            env,
            cfg.endpoint.clone(),
            DEFAULT_USAGE_REPORTING_ENDPOINT.parse().unwrap(),
        )?,
    })
}

/// `raw` without its user, its password and its query parameters, so that the URL can be
/// printed and logged. Returns `raw` unchanged if it isn't a valid URL.
fn clean_db_url(raw: &str) -> String {
    let Ok(mut url) = Url::parse(raw) else {
        return raw.to_owned();
    };

    // Both only fail for URLs without a host, which can't hold a user or password.
    let _ = url.set_username("");
    let _ = url.set_password(None);
    url.set_query(None);
    url.into()
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr};
    use std::num::NonZero;

    use mosaicod_log as log;

    use super::*;
    use crate::default::{EncodingConfig, GRPC_MSG_MIN_SIZE_BYTES};

    // --- build_params field mapping ---

    // `Env::ignored()` makes these deterministic regardless of ambient `MOSAICOD_*`
    // variables set in the developer's shell or CI.
    fn params_from(config_file: &ConfigFile) -> Params {
        build_params(&Env::ignored(), config_file, true, "test").unwrap()
    }

    #[test]
    fn max_concurrent_writes_defaults_to_default_parallelism() {
        let p = params_from(&ConfigFile {
            server: ServerConfig {
                default_parallelism: NonZero::new(3),
                ..Default::default()
            },
            ..Default::default()
        });

        assert_eq!(p.max_concurrent_writes.value.get(), 3);
    }

    #[test]
    fn max_concurrent_writes_overrides_default_parallelism() {
        let p = params_from(&ConfigFile {
            server: ServerConfig {
                default_parallelism: NonZero::new(3),
                max_concurrent_writes: NonZero::new(7),
                ..Default::default()
            },
            ..Default::default()
        });

        assert_eq!(p.max_concurrent_writes.value.get(), 7);
    }

    #[test]
    fn default_parallelism_falls_back_to_detected_parallelism() {
        let p = params_from(&ConfigFile::default());

        assert_eq!(
            p.default_parallelism.value,
            std::thread::available_parallelism().unwrap()
        );
    }

    #[test]
    fn build_params_maps_the_server_section() {
        let p = params_from(&ConfigFile {
            server: ServerConfig {
                host: Some(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1))),
                port: NonZero::new(1234),
                gzip_enabled: Some(true),
                api_key_enabled: Some(true),
                max_batch_size: NonZero::new(4096),
                default_parallelism: NonZero::new(3),
                max_concurrent_writes: NonZero::new(7),
                health_port: Some(6727),
                connect_timeout: Some(0),
                shutdown_delay: Some(5),
                max_connection_age: Some(600),
                max_connection_age_grace: Some(300),
                tls: ServerTlsConfig {
                    enabled: Some(true),
                    certificate_file: Some("cert.pem".to_owned()),
                    private_key_file: Some("key.pem".to_owned()),
                },
                grpc: ServerGrpcConfig {
                    max_decode_message_size: Some(GRPC_MSG_MIN_SIZE_BYTES),
                    target_encode_message_size: Some(GRPC_MSG_MIN_SIZE_BYTES / 2),
                },
            },
            ..Default::default()
        });

        assert_eq!(p.host.value, IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        assert_eq!(p.port.value.get(), 1234);
        assert!(p.gzip_enabled.value);
        assert!(p.api_key_enabled.value);
        assert_eq!(p.max_batch_size.value.get(), 4096);
        assert_eq!(p.default_parallelism.value.get(), 3);
        assert_eq!(p.max_concurrent_writes.value.get(), 7);
        assert_eq!(p.health_port.value, 6727);
        assert_eq!(p.connect_timeout.value, 0);
        assert_eq!(p.shutdown_delay.value, 5);
        assert_eq!(p.max_connection_age.value, 600);
        assert_eq!(p.max_connection_age_grace.value, 300);
        assert!(p.tls_enabled.value);
        assert_eq!(p.tls_certificate_file.value, "cert.pem");
        assert_eq!(p.tls_private_key_file.value, "key.pem");
        assert_eq!(
            p.grpc_max_decode_message_size.value,
            GRPC_MSG_MIN_SIZE_BYTES
        );
        assert_eq!(
            p.grpc_target_encode_message_size.value,
            GRPC_MSG_MIN_SIZE_BYTES / 2
        );
    }

    #[test]
    fn build_params_maps_the_database_section() {
        let password_path = std::env::temp_dir().join("mosaicod_test_load_params_db_password");
        std::fs::write(&password_path, "db-password-from-file\n").unwrap();

        let config_file = ConfigFile {
            database: DatabaseConfig {
                url: Some("postgresql://host:5432/db".to_owned()),
                user: Some("dbuser".to_owned()),
                password_file: Some(password_path.to_str().unwrap().to_owned()),
                max_connections: NonZero::new(5),
                tls: DatabaseTlsConfig {
                    mode: Some(mosaicod_core::types::DbTlsMode::VerifyFull),
                    root_certificate_file: Some("/ca.pem".to_owned()),
                    certificate_file: Some("/client.pem".to_owned()),
                    private_key_file: Some("/client.key".to_owned()),
                },
            },
            ..Default::default()
        };

        let p = build_params(&Env::ignored(), &config_file, false, "test").unwrap();

        std::fs::remove_file(&password_path).unwrap();

        assert_eq!(p.db_url.value, "postgresql://host:5432/db");
        assert_eq!(p.db_user.value, "dbuser");
        assert_eq!(p.db_password.value, "db-password-from-file");
        assert_eq!(p.max_db_connections.value.get(), 5);
        assert_eq!(p.db_tls_mode.value, types::DbTlsMode::VerifyFull);
        assert_eq!(p.db_tls_root_certificate_file.value, "/ca.pem");
        assert_eq!(p.db_tls_certificate_file.value, "/client.pem");
        assert_eq!(p.db_tls_private_key_file.value, "/client.key");
    }

    #[test]
    fn build_params_maps_the_store_section() {
        let secret_key_path = std::env::temp_dir().join("mosaicod_test_load_params_secret_key");
        std::fs::write(&secret_key_path, "secret-key-from-file\n").unwrap();

        let config_file = ConfigFile {
            store: StoreConfig {
                endpoint: Some("https://store.example".to_owned()),
                bucket: Some("bucket-name".to_owned()),
                region: Some("eu-south-1".to_owned()),
                access_key: Some("access-key".to_owned()),
                secret_key_file: Some(secret_key_path.to_str().unwrap().to_owned()),
                connection_timeout: NonZero::new(15),
            },
            ..Default::default()
        };

        let p = build_params(&Env::ignored(), &config_file, true, "test").unwrap();

        std::fs::remove_file(&secret_key_path).unwrap();

        assert_eq!(p.store_endpoint.value, "https://store.example");
        assert_eq!(p.store_bucket.value, "bucket-name");
        assert_eq!(p.store_region.value, "eu-south-1");
        assert_eq!(p.store_access_key.value, "access-key");
        assert_eq!(p.store_secret_key.value, "secret-key-from-file");
        assert_eq!(p.store_connection_timeout.value.get(), 15);
    }

    #[test]
    fn build_params_maps_the_other_sections() {
        let config_file = ConfigFile {
            query_engine: QueryEngineConfig {
                memory_pool_size: Some(1000),
                max_concurrent_chunk_queries: NonZero::new(2),
                max_size_plain_list_eq: NonZero::new(512),
            },
            encoding: EncodingConfig {
                parquet_in_memory_encoding_buffer_size: Some(2_000_000),
            },
            store_optimizer: StoreOptimizerConfig {
                time_interval: Some(60),
                max_chunk_size: NonZero::new(1_000_000),
                memory_pool_size: Some(2000),
            },
            cleanup: CleanupConfig {
                time_interval: Some(120),
                retention_duration: Some(3600),
            },
            logging: LoggingConfig {
                level: Some(log::Level::Debug),
                format: Some(log::Format::Json),
            },
            usage_reporting: UsageReportingConfig {
                enabled: Some(false),
                endpoint: Some("http://collector.example:4318/v1/logs".parse().unwrap()),
            },
            ..Default::default()
        };

        let p = build_params(&Env::ignored(), &config_file, true, "custom").unwrap();

        assert_eq!(p.edition, "custom");

        assert_eq!(p.query_engine_memory_pool_size.value, 1000);
        assert_eq!(p.max_concurrent_chunk_queries.value.get(), 2);
        assert_eq!(p.max_size_plain_list_eq.value.get(), 512);

        assert_eq!(p.parquet_in_memory_encoding_buffer_size.value, 2_000_000);

        assert_eq!(p.store_optimizer_time_interval.value, 60);
        assert_eq!(p.store_optimizer_max_chunk_size.value.get(), 1_000_000);
        assert_eq!(p.store_optimizer_memory_pool_size.value, 2000);

        assert_eq!(p.cleanup_time_interval.value, 120);
        assert_eq!(p.cleanup_retention_duration.value, 3600);

        assert_eq!(p.log_level.value, log::Level::Debug);
        assert_eq!(p.log_format.value, log::Format::Json);

        assert!(!p.usage_reporting_enabled.value);
        assert_eq!(
            p.usage_reporting_endpoint.value.as_str(),
            "http://collector.example:4318/v1/logs"
        );
    }

    #[test]
    fn usage_reporting_is_on_by_default() {
        let p = params_from(&ConfigFile::default());

        assert!(p.usage_reporting_enabled.value);
    }

    #[test]
    fn db_url_strips_credentials_and_all_query_parameters() {
        let p = params_from(&ConfigFile {
            database: DatabaseConfig {
                url: Some(
                    "postgresql://user:secret@host:5432/db?password=secret&sslmode=verify-full\
                     &application_name=mosaicod&sslrootcert=/ca.pem"
                        .to_owned(),
                ),
                ..Default::default()
            },
            ..Default::default()
        });

        assert_eq!(p.db_url.value, "postgresql://host:5432/db");
    }

    #[test]
    fn db_tls_uses_driver_defaults_when_unset() {
        let p = params_from(&ConfigFile::default());

        assert_eq!(p.db_tls_mode.value, types::DbTlsMode::DriverDefault);
        assert_eq!(p.db_tls_root_certificate_file.value, "");
        assert_eq!(p.db_tls_certificate_file.value, "");
        assert_eq!(p.db_tls_private_key_file.value, "");
    }
}
