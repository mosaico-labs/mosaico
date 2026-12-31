use std::net::IpAddr;
use std::num::NonZero;
use std::thread;
use std::time::Duration;

use clap::Args;
use mosaicod_api_key as api_key;
use mosaicod_config::default;
use mosaicod_core::{self as core, error::PublicResult as Result, types};
use mosaicod_db as db;
use mosaicod_grpc as grpc;
use mosaicod_os::local_hostname;
use mosaicod_store as store;
use signal_hook::{consts::SIGINT, consts::SIGTERM, iterator::Signals};
use tokio::time::Instant;
use tracing::{debug, info, warn};

use crate::{Context, Execute, common, print};

/// Start the mosaicod server.
#[derive(Args, Debug)]
pub struct Server {
    /// Specify a host address. Defaults to `MOSAICOD_HOST`, then the loopback address
    /// `127.0.0.1`.
    #[arg(long)]
    pub host: Option<IpAddr>,

    /// Defines the port to listen on. Defaults to `MOSAICOD_PORT`, then `6726`.
    #[arg(long)]
    pub port: Option<NonZero<u16>>,
}

fn tls_config() -> grpc::TlsConfig {
    grpc::TlsConfig {
        certificate_file: default::params().tls_certificate_file.value.clone().into(),
        private_key_file: default::params().tls_private_key_file.value.clone().into(),
    }
}

impl Execute for Server {
    fn execute(self, ctx: &Context) -> Result<()> {
        server(
            &self,
            ctx.is_json_output,
            ctx.grpc_layer.clone(),
            ctx.authenticator.clone(),
        )
    }
}

/// How long the server waits, after a failed attempt at startup to reach the object
/// store or the database, before it tries again. The wait is cut short when
/// `MOSAICOD_CONNECT_TIMEOUT` expires.
const CONNECT_RETRY_INTERVAL: Duration = Duration::from_secs(5);

/// Start mosaicod server.
///
/// If `json_log` is enabled logs will be formatted in JSON format and startup info
/// are hidden. `grpc_layer` goes around the gRPC services, see [`Context::grpc_layer`].
/// `authenticator`, if set, authenticates the requests in place of the API keys,
/// see [`Context::authenticator`].
fn server(
    args: &Server,
    json_format: bool,
    grpc_layer: Option<grpc::Layer>,
    authenticator: Option<grpc::AuthenticatorFactory>,
) -> Result<()> {
    info!("startup multi-threaded runtime");
    let rt = common::init_runtime()?;

    info!("startup store");
    let store = common::init_store()?;
    let store_display_name = print::store_display_name(&store);

    let params = default::params();

    let db_config = db::Config {
        db_url: params.db_url.value.parse().map_err(|_| {
            core::Error::invalid_configuration(
                params.db_url.env.clone(),
                "unable to parse".to_owned(),
            )
        })?,
        user: params.db_user.value.clone(),
        password: params.db_password.value.clone(),
        max_connections: params.max_db_connections.value.get(),
    };

    let (store, db) = rt.block_on(connect(store, &db_config))?;

    let host = args.host.unwrap_or(params.host.value);
    let port = args.port.unwrap_or(params.port.value).get();

    let mut server = grpc::Server::new(host, port, store, db.clone());

    set_options(&mut server, grpc_layer, authenticator)?;

    // (cabba) NOTE: maybe we need to return a more specific error ?
    let mut signals = Signals::new([SIGINT, SIGTERM]).map_err(|_| {
        core::Error::internal(Some("unable to create termination signal".to_owned()))
    })?;

    // The first signal drains the server: the health service reports it as not ready, so
    // the load balancer stops sending it connections, and after the delay the server sends
    // `GOAWAY` and waits for the calls in progress. A second signal skips what is left of
    // the delay, but the calls in progress still finish first.
    let drain = server.drain();
    let runtime = rt.handle().clone();
    let delay = Duration::from_secs(params.shutdown_delay.value.into());
    thread::spawn(move || {
        let mut draining = false;
        for sig in signals.forever() {
            debug!("received signal {:?}", sig);
            if draining {
                drain.stop();
            } else {
                draining = true;
                runtime.spawn(drain.clone().run(delay));
            }
        }
    });

    // Registered before usage reporting starts, since every report carries the instance ID.
    let instance = rt.block_on(db::instance_registry_create(
        &mut db.connection(),
        types::InstanceKind::Server,
        &local_hostname(),
        i32::try_from(std::process::id()).map_err(|e| {
            core::Error::internal(Some(format!("unable to convert the process ID: {e}")))
        })?,
        jiff::Timestamp::now().as_second(),
        // The server has no one-shot mode: it always runs until shut down.
        false,
    ))?;
    let instance_id = instance.instance_id;

    let installation = common::init_installation(&rt, &db)
        .inspect_err(|e| warn!("unable to read the installation ID: {e}"))
        .ok();

    // The server holds the reporter until the function returns, then dropping it sends what
    // is still queued.
    #[cfg(feature = "usage-reporting")]
    if let Some(usage) = common::init_usage_reporting(&instance, installation.as_ref()) {
        server.options.usage_reporting(usage);
    }

    let result = server.start_and_wait(&rt, instance_id, || {
        if !json_format {
            print::startup_info(
                &host,
                port,
                &store_display_name,
                &db_config,
                installation.as_ref(),
                &default::version(),
                common::startup_time(),
            );
        }
    });

    // Deregistered even when the server failed, so that its row doesn't linger as stale
    // until it expires.
    if let Err(e) = rt.block_on(db::instance_registry_delete(
        &mut db.connection(),
        instance_id,
    )) {
        warn!("failed to deregister instance {instance_id}: {e}");
    }

    result
}

/// Sets the options of `server` from the parameters, plus `grpc_layer` and `authenticator`,
/// see [`Context::grpc_layer`] and [`Context::authenticator`].
fn set_options(
    server: &mut grpc::Server,
    grpc_layer: Option<grpc::Layer>,
    authenticator: Option<grpc::AuthenticatorFactory>,
) -> Result<()> {
    let params = default::params();

    if let Some(authenticator) = authenticator {
        if params.api_key_enabled.value {
            warn!(
                "API keys are enabled in the configuration but ignored: requests are authenticated by the authenticator of this build."
            );
        }
        server.options.authenticator(authenticator);
    } else if params.api_key_enabled.value {
        server
            .options
            .authenticator(api_key::ApiKeyAuthenticator::factory());
    }

    if params.tls_enabled.value {
        server.options.tls(tls_config());
    }

    if params.gzip_enabled.value {
        server.options.gzip(true);
    }

    if let Some(layer) = grpc_layer {
        server.options.layer(layer);
    }

    if params.health_port.value != 0 {
        server.options.health_port(params.health_port.value);
    }

    let grace = params.max_connection_age_grace.value;
    if params.max_connection_age.value != 0 {
        server.options.max_connection_age(
            Duration::from_secs(params.max_connection_age.value.into()),
            (grace != 0).then(|| Duration::from_secs(grace.into())),
        );
    } else if grace != 0 {
        return Err(core::Error::invalid_configuration(
            params.max_connection_age_grace.env.clone(),
            format!("requires {} to be set", params.max_connection_age.env),
        )
        .into());
    }

    Ok(())
}

/// Reaches the object store and connects to the database, then runs the migrations.
///
/// A failure that may go away, such as an unreachable endpoint, is retried after
/// [`CONNECT_RETRY_INTERVAL`]. The store and the database share one deadline,
/// `MOSAICOD_CONNECT_TIMEOUT`, so the time spent on the store shortens the wait for the
/// database. Any other failure, such as wrong credentials, a missing bucket or a failed
/// migration, stops the startup at once.
async fn connect(
    store: store::StoreRef,
    config: &db::Config,
) -> Result<(store::StoreRef, db::Database)> {
    let params = default::params();
    let timeout = Duration::from_secs(params.store_connection_timeout.value.get().into());
    let limit = Duration::from_secs(params.connect_timeout.value.into());
    let deadline = (!limit.is_zero()).then(|| Instant::now() + limit);

    retry(
        "object store",
        deadline,
        store::Error::is_retryable,
        async || store.check_connectivity(timeout).await,
    )
    .await?;

    info!("startup database connection");
    let db = retry("database", deadline, db::Error::is_retryable, async || {
        // Probe the database for immediate failure
        db::Database::probe(config).await?;
        db::Database::connect(config).await
    })
    .await?;

    db.migrate().await?;

    Ok((store, db))
}

/// Calls `attempt` until it succeeds, and returns its value.
///
/// After a failure that `is_retryable` accepts, waits [`CONNECT_RETRY_INTERVAL`] and calls
/// `attempt` again. Any other failure is returned at once. When `deadline` passes, even in
/// the middle of an attempt, returns an error that names `dependency`. Without a
/// `deadline`, it keeps trying for as long as it takes.
async fn retry<T, E>(
    dependency: &str,
    deadline: Option<Instant>,
    is_retryable: fn(&E) -> bool,
    mut attempt: impl AsyncFnMut() -> std::result::Result<T, E>,
) -> Result<T>
where
    E: std::error::Error + Into<core::error::BoxPublicError>,
{
    let mut last_error = None;

    let attempts = async {
        loop {
            match attempt().await {
                Ok(value) => return Ok(value),
                Err(e) if is_retryable(&e) => {
                    let reason = core::error::with_sources(&e);
                    warn!(
                        "{dependency} not reachable, retrying in {CONNECT_RETRY_INTERVAL:?}: {reason}"
                    );
                    last_error = Some(reason);
                    tokio::time::sleep(CONNECT_RETRY_INTERVAL).await;
                }
                Err(e) => return Err(e.into()),
            }
        }
    };

    match deadline {
        Some(deadline) => match tokio::time::timeout_at(deadline, attempts).await {
            Ok(result) => result,
            Err(_) => Err(timed_out(dependency, last_error)),
        },
        None => attempts.await,
    }
}

/// Builds the error returned when `dependency` is still not reachable once
/// `MOSAICOD_CONNECT_TIMEOUT` expires.
///
/// The message ends with the reason: `last_error`, which describes why the last attempt
/// failed. `last_error` is `None` when time ran out before the first attempt finished.
fn timed_out(dependency: &str, last_error: Option<String>) -> core::error::BoxPublicError {
    let limit = Duration::from_secs(default::params().connect_timeout.value.into());
    let reason =
        last_error.unwrap_or_else(|| "the first attempt did not finish in time".to_owned());
    core::Error::internal(Some(format!(
        "{dependency} not reachable within MOSAICOD_CONNECT_TIMEOUT ({limit:?}): {reason}"
    )))
    .to_public_error()
}
