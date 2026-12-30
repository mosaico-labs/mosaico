use std::num::NonZero;
use std::thread;
use std::time::Duration;

use clap::Args;
use mosaicod_config::default;
use mosaicod_core::{self as core, error::PublicResult as Result};
use mosaicod_db as db;
use mosaicod_task as task;
use signal_hook::{consts::SIGINT, consts::SIGTERM, iterator::Signals};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info};

use crate::{Context, Execute, common};

/// Run the store optimization routine.
#[derive(Args, Debug)]
pub struct StoreOptimizer {
    /// Minimum interval, in seconds, that must pass between an optimization run and the next one.
    ///
    /// When set to `0` a single run is performed and then the process terminates. Any value
    /// greater than `0` runs the routine in a loop, sleeping `time_interval` seconds between
    /// each. Defaults to MOSAICOD_STORE_OPTIMIZER_TIME_INTERVAL, then `0`.
    #[arg(long)]
    pub time_interval: Option<u32>,

    /// Maximum size (in bytes) for an output chunk after optimization.
    /// This is a soft limit, actual files on store may exceed this value slightly.
    /// Defaults to MOSAICOD_STORE_OPTIMIZER_MAX_CHUNK_SIZE, then `268_435_456` (256 MiB).
    #[arg(long)]
    pub max_chunk_size: Option<NonZero<usize>>,
}

impl Execute for StoreOptimizer {
    fn execute(self, ctx: &Context) -> Result<()> {
        store_optimization(self, ctx)
    }
}

/// Run the store optimization routine.
fn store_optimization(args: StoreOptimizer, ctx: &Context) -> Result<()> {
    info!("startup multi-threaded runtime");
    let rt = common::init_runtime()?;

    info!("startup store");
    let store = common::init_store()?;
    common::check_store_connectivity(&rt, &store)?;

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
    ctx.connected(&db);

    let shutdown = CancellationToken::new();

    // Forward SIGINT to the cancellation token so a running loop can exit gracefully.
    let mut signals = Signals::new([SIGINT, SIGTERM]).map_err(|_| {
        core::Error::internal(Some("unable to create termination signal".to_owned()))
    })?;

    let shutdown_signal = shutdown.clone();
    thread::spawn(move || {
        for sig in signals.forever() {
            debug!("received signal {:?}", sig);
            shutdown_signal.cancel();
        }
    });

    let time_interval = Duration::from_secs(u64::from(
        args.time_interval
            .unwrap_or(params.store_optimizer_time_interval.value),
    ));
    let max_chunk_size = args
        .max_chunk_size
        .unwrap_or(params.store_optimizer_max_chunk_size.value);

    rt.block_on(async {
        let store_optimizer = task::StoreOptimizer::new(db, store)
            .with_time_interval(time_interval)
            .with_max_file_size(max_chunk_size.get());

        store_optimizer.run(shutdown).await
    })?;

    Ok(())
}
