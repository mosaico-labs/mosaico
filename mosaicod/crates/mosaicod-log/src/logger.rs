use tracing_subscriber::prelude::*;
use tracing_subscriber::util::TryInitError;
use tracing_subscriber::{EnvFilter, Registry, fmt};

use crate::{Format, Level};

/// The prefix that all mosaicod crate names start with.
///
/// Dependencies such as `tonic` or `sqlx` produce too many logs, so we only
/// keep logs whose target starts with this prefix.
const MOSAICOD_TARGET: &str = "mosaico";

/// A `tracing` layer that another crate adds to the logger with [`init`].
pub type Layer = Box<dyn tracing_subscriber::Layer<Registry> + Send + Sync>;

/// Sets up the global logger with the given format and level, plus `layers`.
///
/// After this call, every `tracing` event in the process goes through this
/// logger. The log output only prints the events that [`filter`] keeps, while
/// `layers` receive every span and event, whatever the level. A layer that
/// should only receive the logged events applies [`filter`] itself.
///
/// # Errors
///
/// Returns a [`TryInitError`] if a global logger has already been set, either a
/// `tracing` subscriber or a `log` logger.
pub fn init(format: Format, level: Level, layers: Vec<Layer>) -> Result<(), TryInitError> {
    let output = match format {
        Format::Json => fmt::layer().json().boxed(),
        Format::Pretty => fmt::layer().with_target(false).with_ansi(true).boxed(),
        Format::Plain => fmt::layer().with_target(false).with_ansi(false).boxed(),
    };

    let layers = (!layers.is_empty()).then_some(layers);

    tracing_subscriber::registry()
        .with(layers)
        .with(output.with_filter(filter(level)))
        .try_init()
}

/// Returns the filter of the log output.
#[inline]
pub fn filter(level: Level) -> EnvFilter {
    EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(level_directive(level)))
}

/// Builds the filter that keeps mosaicod logs at `level` or above.
///
/// mosaicod has no separate trace level, so [`Level::Debug`] also includes
/// `trace` logs.
fn level_directive(level: Level) -> String {
    let level = match level {
        Level::Warning => "warn",
        Level::Info => "info",
        Level::Debug => "trace",
    };
    format!("{MOSAICOD_TARGET}={level}")
}
