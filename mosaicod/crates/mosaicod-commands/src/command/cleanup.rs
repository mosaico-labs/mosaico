use std::time::Duration;

use clap::Args;
use mosaicod_config::default;
use mosaicod_core::error::PublicResult as Result;
use mosaicod_task as task;

use crate::{Context, Execute, common};

/// Run the store cleanup routine.
#[derive(Args, Debug)]
pub struct Cleanup {
    /// Minimum interval, in seconds, that must pass between a cleanup run and the next one.
    ///
    /// When set to `0` a single cleanup is performed and then the process terminates. Any
    /// value greater than `0` runs the cleanup routine in a loop, sleeping `time_interval`
    /// seconds between runs. Defaults to MOSAICOD_CLEANUP_TIME_INTERVAL, then `0`.
    #[arg(long)]
    pub time_interval: Option<u32>,

    /// Maximum period, in seconds, an obsolete file is kept in the store before being
    /// permanently deleted. Defaults to MOSAICOD_CLEANUP_RETENTION_DURATION, then `86400`.
    #[arg(long)]
    pub retention_duration: Option<u32>,
}

impl Execute for Cleanup {
    fn execute(self, _ctx: &Context) -> Result<()> {
        cleanup(self)
    }
}

/// Run the store cleanup routine.
fn cleanup(args: Cleanup) -> Result<()> {
    let common::Services { rt, store, db, .. } = common::init_services()?;
    let shutdown = common::termination_token()?;
    let params = default::params();

    let time_interval = Duration::from_secs(u64::from(
        args.time_interval
            .unwrap_or(params.cleanup_time_interval.value),
    ));
    let retention_duration = Duration::from_secs(u64::from(
        args.retention_duration
            .unwrap_or(params.cleanup_retention_duration.value),
    ));

    rt.block_on(async {
        let cleanup = task::Cleanup::new(db, store)
            .with_time_interval(time_interval)
            .with_retention_duration(retention_duration);

        cleanup.run(shutdown).await
    })?;

    Ok(())
}
