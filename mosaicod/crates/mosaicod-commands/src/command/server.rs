use std::net::IpAddr;
use std::num::NonZero;

use clap::Args;
use mosaicod_config::default;
use mosaicod_core::{error::PublicResult as Result, types};
use mosaicod_db as db;
use mosaicod_grpc as grpc;
use mosaicod_os::local_hostname;
use tracing::warn;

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
        server(self, ctx.is_json_output)
    }
}

/// Start mosaicod server.
///
/// If `json_log` is enabled logs will be formatted in JSON format and startup info
/// are hidden.
fn server(args: Server, json_format: bool) -> Result<()> {
    let common::Services {
        rt,
        store,
        db,
        db_config,
    } = common::init_services()?;
    let store_display_name = print::store_display_name(&store);

    let params = default::params();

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

    let shutdown = server.shutdown.clone();
    common::forward_termination_signals(move || shutdown.shutdown())?;

    // Registered before usage reporting starts, since every report carries the instance ID.
    let instance_id = rt
        .block_on(db::instance_registry_create(
            &mut db.connection(),
            types::InstanceKind::Server,
            &local_hostname(),
            std::process::id() as i32,
            chrono::Utc::now().timestamp(),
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
