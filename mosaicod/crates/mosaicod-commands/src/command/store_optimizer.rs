use std::num::NonZero;
use std::time::Duration;

use clap::Args;
use mosaicod_config::default;
use mosaicod_core::error::PublicResult as Result;
use mosaicod_task as task;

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
    fn execute(self, _ctx: &Context) -> Result<()> {
        store_optimization(self)
    }
}

/// Run the store optimization routine.
fn store_optimization(args: StoreOptimizer) -> Result<()> {
    let common::Services { rt, store, db, .. } = common::init_services()?;
    let shutdown = common::termination_token()?;
    let params = default::params();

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
