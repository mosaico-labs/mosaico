use std::net::IpAddr;
use std::num::NonZero;
use std::thread;
use std::time::Duration;

use clap::Args;
use mosaicod_config::default;
use mosaicod_core::{self as core, error::PublicResult as Result, types};
use mosaicod_db as db;
use mosaicod_grpc as grpc;
use mosaicod_os::local_hostname;
use signal_hook::{consts::SIGINT, consts::SIGTERM, iterator::Signals};
use tracing::{debug, info, warn};

use crate::{Context, Execute, common, print};

/// Start the mosaicod server.
#[derive(Args, Debug)]
pub struct Server {
    /// Specify a host address. Defaults to MOSAICOD_HOST, then the loopback address
    /// `127.0.0.1`.
    #[arg(long)]
    pub host: Option<IpAddr>,

    /// Defines the port to listen on. Defaults to MOSAICOD_PORT, then `6726`.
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
        server(self, ctx.is_json_output, ctx.grpc_layer.clone())
    }
}

/// Start mosaicod server.
///
/// If `json_log` is enabled logs will be formatted in JSON format and startup info
/// are hidden. `grpc_layer` goes around the gRPC services, see [`Context::grpc_layer`].
fn server(args: Server, json_format: bool, grpc_layer: Option<grpc::Layer>) -> Result<()> {
    info!("startup multi-threaded runtime");
    let rt = common::init_runtime()?;

    info!("startup store");
    let store = common::init_store()?;
    common::check_store_connectivity(&rt, &store)?;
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

    info!("startup database connection");
    let db = common::init_db(&rt, &db_config)?;

    let host = args.host.unwrap_or(params.host.value);
    let port = args.port.unwrap_or(params.port.value).get();

    let mut server = grpc::Server::new(host, port, store, db.clone());

    if params.api_key_enabled.value {
        server.options.enable_api_key_management();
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

    // (cabba) NOTE: maybe we need to return a more specific error ?
    let mut signals = Signals::new([SIGINT, SIGTERM]).map_err(|_| {
        core::Error::internal(Some("unable to create termination signal".to_owned()))
    })?;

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
    let instance_id = rt
        .block_on(db::instance_registry_create(
            &mut db.connection(),
            types::InstanceKind::Server,
            &local_hostname(),
            std::process::id() as i32,
            jiff::Timestamp::now().as_second(),
            // The server has no one-shot mode: it always runs until shut down.
            false,
        ))?
        .instance_id;

    // The server holds the reporter until the function returns. Dropping it waits for a task
    // on `rt` to send what is still queued, so it must drop before `rt`: locals drop in
    // reverse order, and `server` is declared after `rt`.
    #[cfg(feature = "usage-reporting")]
    if let Some(usage) = common::init_usage_reporting(&rt, &db, instance_id) {
        server.options.usage_reporting(usage);
    }

    let result = server.start_and_wait(&rt, instance_id, || {
        if !json_format {
            print::startup_info(
                &host,
                port,
                &store_display_name,
                &db_config,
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
