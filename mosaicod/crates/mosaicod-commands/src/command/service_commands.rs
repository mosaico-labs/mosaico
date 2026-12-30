use clap::Subcommand;
use mosaicod_core::error::PublicResult as Result;

use super::{Cleanup, Server, StoreOptimizer};
use crate::{Context, Execute};

/// The commands that run a mosaicod service: the server and its background routines.
/// A binary adds them to its own commands with `#[command(flatten)]`.
#[derive(Subcommand, Debug)]
pub enum ServiceCommands {
    Server(Server),
    Cleanup(Cleanup),
    StoreOptimizer(StoreOptimizer),
}

impl Execute for ServiceCommands {
    fn execute(self, ctx: &Context) -> Result<()> {
        match self {
            Self::Server(cmd) => cmd.execute(ctx),
            Self::Cleanup(cmd) => cmd.execute(ctx),
            Self::StoreOptimizer(cmd) => cmd.execute(ctx),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;
    use std::num::NonZero;
    use std::sync::Arc;
    use std::thread;

    use mosaicod_config::default::{DefaultConfig, Params};
    use mosaicod_config::{ConfigBuilder, ConfigSource, Env, testing};
    use mosaicod_log as log;
    use mosaicod_store as store;
    use sqlx::ConnectOptions;
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
    use url::Url;

    use super::*;
    use crate::LogSettings;

    const CONNECTED: &str = "on_connect was called";

    /// Builds the default configuration, but makes the commands use the database and the store
    /// created by the test.
    struct TestConfig {
        database: Url,
        store: Url,
    }

    impl ConfigSource for TestConfig {
        type Sections = <DefaultConfig as ConfigSource>::Sections;
        type Output = Params;

        fn build(self, sections: Self::Sections, env: &Env) -> Result<Self::Output> {
            let mut params = DefaultConfig::testing().build(sections, env)?;
            params.db_user.value = self.database.username().to_owned();
            params.db_password.value = self.database.password().unwrap_or_default().to_owned();
            params.db_url.value = self.database.into();
            params.store_endpoint.value = self.store.into();
            params.store_bucket.value = "mosaico".to_owned();
            Ok(params)
        }
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn every_service_command_calls_on_connect(_: PgPoolOptions, options: PgConnectOptions) {
        let store = store::testing::Store::new_random_on_tmp().unwrap();
        testing::set_config(ConfigBuilder::new().ignore_env(true).add_conf(TestConfig {
            database: options.to_url_lossy(),
            store: Url::from_directory_path(&store.root).unwrap(),
        }));

        // The port is taken, so a server that doesn't call `on_connect` stops instead of running
        // forever.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();

        let commands = [
            ServiceCommands::Server(Server {
                host: Some(address.ip()),
                port: NonZero::new(address.port()),
            }),
            ServiceCommands::Cleanup(Cleanup {
                time_interval: None,
                retention_duration: None,
            }),
            ServiceCommands::StoreOptimizer(StoreOptimizer {
                time_interval: None,
                max_chunk_size: None,
            }),
        ];

        for command in commands {
            let name = format!("{command:?}");
            let mut ctx = Context::new(LogSettings {
                format: log::Format::Json,
                level: log::Level::Warning,
            });
            // The panic stops the command as soon as it is connected.
            ctx.on_connect = Some(Arc::new(|db| {
                assert!(db.pool_status().open > 0);
                panic!("{CONNECTED}");
            }));

            // Each command starts its own Tokio runtime. Tokio panics if that happens on a thread
            // that is already running the test's runtime, so the command needs a separate thread.
            let panic = thread::spawn(move || {
                command
                    .execute(&ctx)
                    .map_err(|e| format!("{:?}", e.error()))
            })
            .join()
            .expect_err(&format!("{name} didn't call `on_connect`"));

            assert_eq!(
                panic.downcast_ref::<String>().map(String::as_str),
                Some(CONNECTED),
                "{name}"
            );
        }
    }
}
