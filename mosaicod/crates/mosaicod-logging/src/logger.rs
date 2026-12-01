use tracing_subscriber::prelude::*;
use tracing_subscriber::util::TryInitError;

use crate::{LogFormat, LogLevel};

/// The prefix that all mosaicod crate names start with.
///
/// Dependencies such as `tonic` or `sqlx` produce too many logs, so we only keep logs
/// whose target starts with this prefix.
const MOSAICOD_TARGET: &str = "mosaico";

/// Sets up the global logger with the given format and level.
///
/// After this call, every `tracing` event in the process goes through this logger. If
/// the `RUST_LOG` environment variable holds a valid filter, it is used instead of
/// `level`.
///
/// # Errors
///
/// Returns a [`TryInitError`] if a global logger has already been set, either a
/// `tracing` subscriber or a `log` logger.
pub fn init_logger(format: LogFormat, level: LogLevel) -> Result<(), TryInitError> {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(level_directive(level)));

    match format {
        LogFormat::Json => tracing_subscriber::FmtSubscriber::builder()
            .with_max_level(tracing::Level::TRACE)
            .json()
            .finish()
            .with(filter)
            .try_init(),
        LogFormat::Pretty => tracing_subscriber::FmtSubscriber::builder()
            .with_target(false)
            .with_ansi(true)
            .with_max_level(tracing::Level::TRACE)
            .finish()
            .with(filter)
            .try_init(),
        LogFormat::Plain => tracing_subscriber::FmtSubscriber::builder()
            .with_target(false)
            .with_ansi(false)
            .with_max_level(tracing::Level::TRACE)
            .finish()
            .with(filter)
            .try_init(),
    }
}

/// Builds the filter that keeps mosaicod logs at `level` or above.
///
/// mosaicod has no separate trace level, so [`LogLevel::Debug`] also includes `trace`
/// logs.
fn level_directive(level: LogLevel) -> String {
    let level = match level {
        LogLevel::Warning => "warn",
        LogLevel::Info => "info",
        LogLevel::Debug => "trace",
    };
    format!("{MOSAICOD_TARGET}={level}")
}
