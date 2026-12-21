use std::ffi::OsStr;
use std::io::{self, IsTerminal};

use tracing::Subscriber;
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::fmt::{self, MakeWriter};
use tracing_subscriber::prelude::*;
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::util::TryInitError;
use tracing_subscriber::{EnvFilter, Registry};

use crate::{Format, Level};

/// The prefix that all mosaicod crate names start with.
///
/// Dependencies such as `tonic` or `sqlx` produce too many logs, so we only
/// keep logs whose target starts with this prefix.
const MOSAICOD_TARGET: &str = "mosaico";

/// The environment variable that sets the log level of single mosaicod crates
/// or dependencies, for example `RUST_LOG=mosaicod_store=trace,sqlx=debug`.
///
/// Unlike the configured level, it can also show the logs of dependencies,
/// such as `sqlx`. It adds to the configured level instead of replacing it,
/// see [`filter`].
pub const RUST_LOG_VAR: &str = "RUST_LOG";

/// The environment variable that turns colors off, see <https://no-color.org>.
const NO_COLOR_VAR: &str = "NO_COLOR";

/// A `tracing` layer that another crate adds to the logger with [`init`].
pub type Layer = Box<dyn tracing_subscriber::Layer<Registry> + Send + Sync>;

/// Sets up the global logger with the given format and level, plus `layers`.
///
/// After this call, every `tracing` event in the process goes through this
/// logger. The log output only prints the events that [`filter`] keeps, while
/// `layers` receive every span and event, whatever the level. A layer that
/// should only receive the logged events applies [`filter`] itself.
///
/// If [`RUST_LOG_VAR`] is invalid, it is ignored and a warning is logged.
///
/// # Errors
///
/// Returns a [`TryInitError`] if a global logger has already been set, either a
/// `tracing` subscriber or a `log` logger.
pub fn init(format: Format, level: Level, layers: Vec<Layer>) -> Result<(), TryInitError> {
    let (filter, warning) = filter_with(level, std::env::var(RUST_LOG_VAR).ok().as_deref());
    let ansi = colors(
        io::stdout().is_terminal(),
        std::env::var_os(NO_COLOR_VAR).as_deref(),
    );
    subscriber(format, ansi, filter, layers, io::stdout).try_init()?;
    // Logged only now, because before this point no logger would print it.
    if let Some(warning) = warning {
        tracing::warn!("{warning}");
    }
    Ok(())
}

/// Returns whether the logs are written with colors. Colors are used only when
/// the logs go to a terminal and [`NO_COLOR_VAR`] is unset or empty. In a file or
/// in `docker logs`, colors would show as unreadable codes.
///
/// It takes the terminal check and the variable as arguments, so tests can try
/// every case without a real terminal or changing the environment.
fn colors(is_terminal: bool, no_color: Option<&OsStr>) -> bool {
    is_terminal && no_color.is_none_or(OsStr::is_empty)
}

/// Returns the filter of the log output.
///
/// Without [`RUST_LOG_VAR`], it keeps the mosaicod logs at `level` and hides the
/// logs of the dependencies. A valid [`RUST_LOG_VAR`] adds to `level` instead of
/// replacing it:
///
/// - `RUST_LOG=sqlx=debug` also shows the `debug` logs of the `sqlx` dependency
/// - When it names a mosaicod crate, like `RUST_LOG=mosaicod_store=trace`, that
///   crate uses the level from `RUST_LOG`
/// - A level without a crate name, like `RUST_LOG=debug`, is the level of all
///   the dependencies. For mosaicod, it is used only if it shows more logs than
///   `level`. This way a `RUST_LOG=off` left over in the environment of a
///   service never hides the logs of the configuration, such as audit logs
///
/// An invalid or blank [`RUST_LOG_VAR`] is ignored.
#[inline]
pub fn filter(level: Level) -> EnvFilter {
    filter_with(level, std::env::var(RUST_LOG_VAR).ok().as_deref()).0
}

/// Same as [`filter`], with `rust_log` as the value of [`RUST_LOG_VAR`]. Also
/// returns the warning to log when `rust_log` is invalid.
pub(crate) fn filter_with(level: Level, rust_log: Option<&str>) -> (EnvFilter, Option<String>) {
    let Some(rust_log) = rust_log.filter(|value| !value.trim().is_empty()) else {
        return (level_only(level), None);
    };
    match with_level(level, rust_log) {
        Ok(filter) => (filter, None),
        Err(e) => {
            let warning = format!("{RUST_LOG_VAR}={rust_log:?} is ignored: {e}");
            (level_only(level), Some(warning))
        }
    }
}

fn level_only(level: Level) -> EnvFilter {
    EnvFilter::new(format!("{MOSAICOD_TARGET}={}", level_filter(level)))
}

/// Builds the logger that [`init`] installs. Tests pass their own `writer` to
/// read the logs back.
///
/// `ansi` turns colors on in the [`Format::Pretty`] format.
pub(crate) fn subscriber<W>(
    format: Format,
    ansi: bool,
    filter: EnvFilter,
    layers: Vec<Layer>,
    writer: W,
) -> impl Subscriber + for<'a> LookupSpan<'a> + Send + Sync
where
    W: for<'w> MakeWriter<'w> + Send + Sync + 'static,
{
    let output = match format {
        Format::Json => fmt::layer().json().with_writer(writer).boxed(),
        Format::Pretty | Format::Plain => fmt::layer()
            .with_target(false)
            .with_ansi(ansi && format == Format::Pretty)
            .with_writer(writer)
            .boxed(),
    };

    let layers = (!layers.is_empty()).then_some(layers);

    tracing_subscriber::registry()
        .with(layers)
        .with(output.with_filter(filter))
}

/// mosaicod has no separate trace level, so [`Level::Debug`] also keeps the
/// `trace` logs.
const fn level_filter(level: Level) -> LevelFilter {
    match level {
        Level::Warning => LevelFilter::WARN,
        Level::Info => LevelFilter::INFO,
        Level::Debug => LevelFilter::TRACE,
    }
}

/// `rust_log` comes after the mosaicod level, so it wins for the crates it names.
fn with_level(
    level: Level,
    rust_log: &str,
) -> Result<EnvFilter, tracing_subscriber::filter::ParseError> {
    EnvFilter::try_new(rust_log)?;
    // A more verbose `LevelFilter` is greater, so the maximum keeps the most logs.
    let mosaicod_level = global_levels(rust_log).fold(level_filter(level), Ord::max);
    EnvFilter::try_new(format!("{MOSAICOD_TARGET}={mosaicod_level},{rust_log}"))
}

/// The levels without a crate name, like the `warn` of `warn,sqlx=debug`.
fn global_levels(rust_log: &str) -> impl Iterator<Item = LevelFilter> + '_ {
    rust_log
        .split(',')
        .filter_map(|directive| directive.trim().parse::<LevelFilter>().ok())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn colors_only_on_a_terminal_without_no_color() {
        assert!(colors(true, None));
        assert!(colors(true, Some(OsStr::new(""))));
        assert!(!colors(true, Some(OsStr::new("1"))));
        assert!(!colors(false, None));
    }
}
