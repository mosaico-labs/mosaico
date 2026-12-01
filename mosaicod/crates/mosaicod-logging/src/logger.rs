use tracing_subscriber::prelude::*;

use crate::{LogFormat, LogLevel};

/// The prefix shared by the names of all mosaicod crates.
///
/// Logs from other crates, such as `tonic` or `sqlx`, are too noisy, so we only keep
/// the logs whose target starts with this prefix.
const MOSAICOD_TARGET: &str = "mosaico";

/// Makes a logger with `format` and `level` the one used by every `tracing` macro of the
/// process. When `RUST_LOG` is set, it replaces `level`.
///
/// # Panics
///
/// Panics when the process already has a global logger.
pub fn init_logger(format: LogFormat, level: LogLevel) {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(level_directive(level)));

    match format {
        LogFormat::Json => tracing_subscriber::FmtSubscriber::builder()
            .with_max_level(tracing::Level::TRACE)
            .json()
            .finish()
            .with(filter)
            .init(),
        LogFormat::Pretty => tracing_subscriber::FmtSubscriber::builder()
            .with_target(false)
            .with_ansi(true)
            .with_max_level(tracing::Level::TRACE)
            .finish()
            .with(filter)
            .init(),
        LogFormat::Plain => tracing_subscriber::FmtSubscriber::builder()
            .with_target(false)
            .with_ansi(false)
            .with_max_level(tracing::Level::TRACE)
            .finish()
            .with(filter)
            .init(),
    }
}

/// The filter directive that keeps the logs of mosaicod at `level`.
///
/// [`LogLevel::Debug`] keeps the `trace` logs too: mosaicod has no separate trace
/// level, so `debug` already means every log.
fn level_directive(level: LogLevel) -> String {
    let level = match level {
        LogLevel::Warning => "warn",
        LogLevel::Info => "info",
        LogLevel::Debug => "trace",
    };
    format!("{MOSAICOD_TARGET}={level}")
}
