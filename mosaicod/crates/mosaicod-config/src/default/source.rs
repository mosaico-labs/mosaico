//! [`DefaultConfig`], the [`ConfigSource`] of mosaicod's own parameters.

use mosaicod_core::error;
use url::Url;

use super::*;
use crate::builder::{ConfigSource, Env};
use crate::param::Param;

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
    pub fn new() -> Self {
        Self::default()
    }

    /// Doesn't require `MOSAICOD_DB_URL`.
    #[cfg(any(test, feature = "testing"))]
    pub fn testing() -> Self {
        Self {
            skip_db_config: true,
            ..Self::default()
        }
    }

    /// Sets the edition of the binary, read as [`Params::edition`]. Without this call it is
    /// `oss`.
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
/// default for each field.
fn build_params(
    env: &Env,
    cfg: &ConfigFile,
    skip_db_config: bool,
    edition: &'static str,
) -> error::PublicResult<Params> {
    // An explicit value always wins and startup only fails when nothing is set and detection fails too.
    let default_parallelism = Param::required(
        "MOSAICOD_DEFAULT_PARALLELISM",
        env,
        cfg.server
            .default_parallelism
            .or_else(|| std::thread::available_parallelism().ok()),
    )?;

    let mut db_url: Param<String> = if skip_db_config {
        Param::optional(
            "MOSAICOD_DB_URL",
            env,
            cfg.database.url.clone(),
            String::new(),
        )?
    } else {
        Param::required("MOSAICOD_DB_URL", env, cfg.database.url.clone())?
    };
    db_url.value = clean_db_url(&db_url.value);

    let usage_reporting_enabled = Param::optional(
        "MOSAICOD_USAGE_REPORTING_ENABLED",
        env,
        cfg.usage_reporting.enabled,
        DEFAULT_USAGE_REPORTING_ENABLED,
    )?;

    let grpc_max_decode_message_size = Param::optional(
        "MOSAICOD_GRPC_MAX_DECODE_MESSAGE_SIZE",
        env,
        cfg.server.grpc.max_decode_message_size,
        DEFAULT_GRPC_MAX_DECODE_MESSAGE_SIZE,
    )?;
    let grpc_target_encode_message_size = Param::optional(
        "MOSAICOD_GRPC_TARGET_ENCODE_MESSAGE_SIZE",
        env,
        cfg.server.grpc.target_encode_message_size,
        DEFAULT_GRPC_TARGET_ENCODE_MESSAGE_SIZE,
    )?;

    let params = Params {
        // general
        edition,
        grpc_max_decode_message_size,
        grpc_target_encode_message_size,
        max_concurrent_chunk_queries: Param::optional(
            "MOSAICOD_MAX_CONCURRENT_CHUNK_QUERIES",
            env,
            cfg.query_engine.max_concurrent_chunk_queries,
            DEFAULT_MAX_CONCURRENT_CHUNK_QUERIES,
        )?,
        max_size_plain_list_eq: Param::optional(
            "MOSAICOD_MAX_SIZE_PLAIN_LIST_EQ",
            env,
            cfg.query_engine.max_size_plain_list_eq,
            DEFAULT_MAX_SIZE_PLAIN_LIST_EQ,
        )?,
        max_db_connections: Param::optional(
            "MOSAICOD_MAX_DB_CONNECTIONS",
            env,
            cfg.database.max_connections,
            DEFAULT_MAX_DB_CONNECTIONS,
        )?,
        max_concurrent_writes: Param::optional(
            "MOSAICOD_MAX_CONCURRENT_WRITES",
            env,
            cfg.server.max_concurrent_writes,
            default_parallelism.value,
        )?,
        default_parallelism,
        parquet_in_memory_encoding_buffer_size: Param::optional(
            "MOSAICOD_PARQUET_IN_MEMORY_ENCODING_BUFFER_SIZE",
            env,
            cfg.encoding.parquet_in_memory_encoding_buffer_size,
            DEFAULT_PARQUET_IN_MEMORY_ENCODING_BUFFER_SIZE,
        )?,
        max_batch_size: Param::optional(
            "MOSAICOD_MAX_BATCH_SIZE",
            env,
            cfg.server.max_batch_size,
            DEFAULT_MAX_BATCH_SIZE,
        )?,
        query_engine_memory_pool_size: Param::optional(
            "MOSAICOD_QUERY_ENGINE_MEMORY_POOL_SIZE",
            env,
            cfg.query_engine.memory_pool_size,
            DEFAULT_QUERY_ENGINE_MEMORY_POOL_SIZE,
        )?,

        // logging
        log_level: Param::optional(
            "MOSAICOD_LOG_LEVEL",
            env,
            cfg.logging.level,
            DEFAULT_LOG_LEVEL,
        )?,
        log_format: Param::optional(
            "MOSAICOD_LOG_FORMAT",
            env,
            cfg.logging.format,
            DEFAULT_LOG_FORMAT,
        )?,

        // server
        host: Param::optional("MOSAICOD_HOST", env, cfg.server.host, DEFAULT_HOST)?,
        port: Param::optional("MOSAICOD_PORT", env, cfg.server.port, DEFAULT_PORT)?,
        tls_enabled: Param::optional(
            "MOSAICOD_TLS_ENABLED",
            env,
            cfg.server.tls.enabled,
            DEFAULT_TLS_ENABLED,
        )?,
        gzip_enabled: Param::optional(
            "MOSAICOD_GZIP_ENABLED",
            env,
            cfg.server.gzip_enabled,
            DEFAULT_GZIP,
        )?,
        health_port: Param::optional(
            "MOSAICOD_HEALTH_PORT",
            env,
            cfg.server.health_port,
            DEFAULT_HEALTH_PORT,
        )?,
        connect_timeout: Param::optional(
            "MOSAICOD_CONNECT_TIMEOUT",
            env,
            cfg.server.connect_timeout,
            DEFAULT_CONNECT_TIMEOUT,
        )?,
        shutdown_delay: Param::optional(
            "MOSAICOD_SHUTDOWN_DELAY",
            env,
            cfg.server.shutdown_delay,
            DEFAULT_SHUTDOWN_DELAY,
        )?,
        max_connection_age: Param::optional(
            "MOSAICOD_MAX_CONNECTION_AGE",
            env,
            cfg.server.max_connection_age,
            DEFAULT_MAX_CONNECTION_AGE,
        )?,
        max_connection_age_grace: Param::optional(
            "MOSAICOD_MAX_CONNECTION_AGE_GRACE",
            env,
            cfg.server.max_connection_age_grace,
            DEFAULT_MAX_CONNECTION_AGE_GRACE,
        )?,
        api_key_enabled: Param::optional(
            "MOSAICOD_API_KEY_ENABLED",
            env,
            cfg.server.api_key_enabled,
            DEFAULT_API_KEY_ENABLED,
        )?,

        // tls
        tls_certificate_file: Param::optional(
            "MOSAICOD_TLS_CERT_FILE",
            env,
            cfg.server.tls.certificate_file.clone(),
            DEFAULT_TLS_CERT_FILE.to_owned(),
        )?,
        tls_private_key_file: Param::optional(
            "MOSAICOD_TLS_PRIVATE_KEY_FILE",
            env,
            cfg.server.tls.private_key_file.clone(),
            DEFAULT_TLS_PRIVATE_KEY_FILE.to_owned(),
        )?,

        // database
        db_url,
        // Some databases do not require to specify a user for the connection.
        db_user: Param::optional(
            "MOSAICOD_DB_USER",
            env,
            cfg.database.user.clone(),
            String::new(),
        )?,
        // Some databases do not require to specify a password for the connection.
        db_password: Param::optional_or_file(
            "MOSAICOD_DB_PASSWORD",
            env,
            cfg.database.password_file.clone(),
            String::new(),
        )?,
        db_tls_mode: Param::optional(
            "MOSAICOD_DB_TLS_MODE",
            env,
            cfg.database.tls.mode,
            DEFAULT_DB_TLS_MODE,
        )?,
        db_tls_root_certificate_file: Param::optional(
            "MOSAICOD_DB_TLS_ROOT_CERT_FILE",
            env,
            cfg.database.tls.root_certificate_file.clone(),
            DEFAULT_DB_TLS_ROOT_CERT_FILE.to_owned(),
        )?,
        db_tls_certificate_file: Param::optional(
            "MOSAICOD_DB_TLS_CERT_FILE",
            env,
            cfg.database.tls.certificate_file.clone(),
            DEFAULT_DB_TLS_CERT_FILE.to_owned(),
        )?,
        db_tls_private_key_file: Param::optional(
            "MOSAICOD_DB_TLS_PRIVATE_KEY_FILE",
            env,
            cfg.database.tls.private_key_file.clone(),
            DEFAULT_DB_TLS_PRIVATE_KEY_FILE.to_owned(),
        )?,

        // store
        store_endpoint: Param::optional(
            "MOSAICOD_STORE_ENDPOINT",
            env,
            cfg.store.endpoint.clone(),
            DEFAULT_STORE_ENDPOINT.to_owned(),
        )?,
        store_bucket: Param::optional(
            "MOSAICOD_STORE_BUCKET",
            env,
            cfg.store.bucket.clone(),
            DEFAULT_STORE_BUCKET.to_owned(),
        )?,
        store_region: Param::optional(
            "MOSAICOD_STORE_REGION",
            env,
            cfg.store.region.clone(),
            DEFAULT_STORE_REGION.to_owned(),
        )?,
        store_secret_key: Param::optional_or_file(
            "MOSAICOD_STORE_SECRET_KEY",
            env,
            cfg.store.secret_key_file.clone(),
            DEFAULT_STORE_SECRET_KEY.to_owned(),
        )?,
        store_access_key: Param::optional(
            "MOSAICOD_STORE_ACCESS_KEY",
            env,
            cfg.store.access_key.clone(),
            DEFAULT_STORE_ACCESS_KEY.to_owned(),
        )?,
        store_connection_timeout: Param::optional(
            "MOSAICOD_STORE_CONNECTION_TIMEOUT",
            env,
            cfg.store.connection_timeout,
            DEFAULT_STORE_CONNECTION_TIMEOUT,
        )?,

        // store optimizer
        store_optimizer_memory_pool_size: Param::optional(
            "MOSAICOD_STORE_OPTIMIZER_MEMORY_POOL_SIZE",
            env,
            cfg.store_optimizer.memory_pool_size,
            DEFAULT_STORE_OPTIMIZER_MEMORY_POOL_SIZE,
        )?,
        store_optimizer_time_interval: Param::optional(
            "MOSAICOD_STORE_OPTIMIZER_TIME_INTERVAL",
            env,
            cfg.store_optimizer.time_interval,
            DEFAULT_STORE_OPTIMIZER_TIME_INTERVAL,
        )?,
        store_optimizer_max_chunk_size: Param::optional(
            "MOSAICOD_STORE_OPTIMIZER_MAX_CHUNK_SIZE",
            env,
            cfg.store_optimizer.max_chunk_size,
            DEFAULT_STORE_OPTIMIZER_MAX_CHUNK_SIZE,
        )?,

        // cleanup
        cleanup_time_interval: Param::optional(
            "MOSAICOD_CLEANUP_TIME_INTERVAL",
            env,
            cfg.cleanup.time_interval,
            DEFAULT_CLEANUP_TIME_INTERVAL,
        )?,
        cleanup_retention_duration: Param::optional(
            "MOSAICOD_CLEANUP_RETENTION_DURATION",
            env,
            cfg.cleanup.retention_duration,
            DEFAULT_CLEANUP_RETENTION_DURATION,
        )?,

        // usage reporting
        usage_reporting_enabled,
        usage_reporting_endpoint: Param::optional(
            "MOSAICOD_USAGE_REPORTING_ENDPOINT",
            env,
            cfg.usage_reporting.endpoint.clone(),
            DEFAULT_USAGE_REPORTING_ENDPOINT.parse().unwrap(),
        )?,
    };

    params.validate()?;

    Ok(params)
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

    // --- build_params field mapping ---

    // `Env::ignored()` makes these deterministic regardless of ambient `MOSAICOD_*`
    // variables set in the developer's shell or CI.
    fn params_from(config_file: ConfigFile) -> Params {
        build_params(&Env::ignored(), &config_file, true, "test").unwrap()
    }

    #[test]
    fn max_concurrent_writes_defaults_to_default_parallelism() {
        let p = params_from(ConfigFile {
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
        let p = params_from(ConfigFile {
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
        let p = params_from(ConfigFile::default());

        assert_eq!(
            p.default_parallelism.value,
            std::thread::available_parallelism().unwrap()
        );
    }

    #[test]
    fn build_params_maps_every_config_file_field_to_the_correct_param() {
        let password_path = std::env::temp_dir().join("mosaicod_test_load_params_db_password");
        std::fs::write(&password_path, "db-password-from-file\n").unwrap();
        let secret_key_path = std::env::temp_dir().join("mosaicod_test_load_params_secret_key");
        std::fs::write(&secret_key_path, "secret-key-from-file\n").unwrap();

        let config_file = ConfigFile {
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
            store: StoreConfig {
                endpoint: Some("https://store.example".to_owned()),
                bucket: Some("bucket-name".to_owned()),
                region: Some("eu-south-1".to_owned()),
                access_key: Some("access-key".to_owned()),
                secret_key_file: Some(secret_key_path.to_str().unwrap().to_owned()),
                connection_timeout: NonZero::new(15),
            },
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
        };

        let p = build_params(&Env::ignored(), &config_file, false, "custom");

        let _ = std::fs::remove_file(&password_path);
        let _ = std::fs::remove_file(&secret_key_path);

        let p = p.unwrap();

        assert_eq!(p.edition, "custom");
        assert_eq!(p.host.value, IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        assert_eq!(p.port.value.get(), 1234);
        assert!(p.gzip_enabled.value);
        assert_eq!(p.health_port.value, 6727);
        assert_eq!(p.connect_timeout.value, 0);
        assert_eq!(p.shutdown_delay.value, 5);
        assert_eq!(p.max_connection_age.value, 600);
        assert_eq!(p.max_connection_age_grace.value, 300);
        assert!(p.api_key_enabled.value);
        assert_eq!(p.max_batch_size.value.get(), 4096);
        assert_eq!(p.default_parallelism.value.get(), 3);
        assert_eq!(p.max_concurrent_writes.value.get(), 7);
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

        assert_eq!(p.db_url.value, "postgresql://host:5432/db");
        assert_eq!(p.db_user.value, "dbuser");
        assert_eq!(p.db_password.value, "db-password-from-file");
        assert_eq!(p.max_db_connections.value.get(), 5);
        assert_eq!(
            p.db_tls_mode.value,
            mosaicod_core::types::DbTlsMode::VerifyFull
        );
        assert_eq!(p.db_tls_root_certificate_file.value, "/ca.pem");
        assert_eq!(p.db_tls_certificate_file.value, "/client.pem");
        assert_eq!(p.db_tls_private_key_file.value, "/client.key");

        assert_eq!(p.store_endpoint.value, "https://store.example");
        assert_eq!(p.store_bucket.value, "bucket-name");
        assert_eq!(p.store_region.value, "eu-south-1");
        assert_eq!(p.store_access_key.value, "access-key");
        assert_eq!(p.store_secret_key.value, "secret-key-from-file");
        assert_eq!(p.store_connection_timeout.value.get(), 15);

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
        let p = params_from(ConfigFile::default());

        assert!(p.usage_reporting_enabled.value);
    }

    #[test]
    fn db_url_strips_credentials_and_all_query_parameters() {
        let p = params_from(ConfigFile {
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
        let p = params_from(ConfigFile::default());

        assert_eq!(
            p.db_tls_mode.value,
            mosaicod_core::types::DbTlsMode::DriverDefault
        );
        assert!(p.db_tls_root_certificate_file.value.is_empty());
        assert!(p.db_tls_certificate_file.value.is_empty());
        assert!(p.db_tls_private_key_file.value.is_empty());
    }
}
