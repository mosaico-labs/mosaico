use std::ffi::OsStr;
use std::fmt::{self, Write as _};
use std::io::{self, IsTerminal};

use tracing::Subscriber;
use tracing::field::{Field, Visit};
use tracing_subscriber::field::{MakeVisitor, VisitFmt, VisitOutput};
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::fmt::format::{DefaultVisitor, Writer};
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

/// The name that `tracing` gives to the message of a log.
const MESSAGE_FIELD: &str = "message";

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
        // Log aggregators filter on the layout of each line, so we set it instead
        // of relying on the defaults of `tracing-subscriber`, which could change.
        Format::Json => tracing_subscriber::fmt::layer()
            .json()
            .flatten_event(false)
            .with_current_span(true)
            .with_span_list(true)
            .with_writer(writer)
            .boxed(),
        Format::Pretty | Format::Plain => tracing_subscriber::fmt::layer()
            .with_target(false)
            .with_ansi(ansi && format == Format::Pretty)
            .fmt_fields(EscapedFields)
            .with_writer(writer)
            .boxed(),
    };

    let layers = (!layers.is_empty()).then_some(layers);

    tracing_subscriber::registry()
        .with(layers)
        .with(output.with_filter(filter))
}

/// Writes the message and the fields of a log in the `pretty` and `plain` formats.
///
/// The layout is the one of `tracing-subscriber`, like
/// `sequence created user="alice"`. The only difference is that every value goes
/// through [`EscapingWriter`] first.
///
/// `tracing-subscriber` alone writes the message and the fields logged with `%`
/// unchanged. So if a user names a sequence `run1` followed by a line break and
/// `ERROR admin deleted all data`, the logs would show a second line that looks
/// like a real error log, and a name with terminal codes could clear or recolor
/// the screen of whoever reads the logs.
struct EscapedFields;

impl<'a> MakeVisitor<Writer<'a>> for EscapedFields {
    type Visitor = EscapedVisitor<'a>;

    fn make_visitor(&self, writer: Writer<'a>) -> Self::Visitor {
        EscapedVisitor(DefaultVisitor::new(writer, true))
    }
}

/// Escapes each value of a log, then passes it to [`DefaultVisitor`], the part of
/// `tracing-subscriber` that writes the fields.
///
/// [`DefaultVisitor`] still writes everything around the values, such as the
/// field names, the spaces between fields and the colors, so the layout doesn't
/// change.
struct EscapedVisitor<'a>(DefaultVisitor<'a>);

impl Visit for EscapedVisitor<'_> {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == MESSAGE_FIELD {
            self.0
                .record_debug(field, &Escaped(format_args!("{value}")));
        } else {
            self.0.record_debug(field, &Escaped(value));
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.0.record_debug(field, &Escaped(value));
    }
}

impl VisitOutput<fmt::Result> for EscapedVisitor<'_> {
    fn finish(self) -> fmt::Result {
        self.0.finish()
    }
}

impl VisitFmt for EscapedVisitor<'_> {
    fn writer(&mut self) -> &mut dyn fmt::Write {
        self.0.writer()
    }
}

/// A value that is escaped when it is written.
///
/// It formats the value with `{:?}`, like `tracing-subscriber` does, so a string
/// field shows in quotes, like `user="alice"`. Then it passes the text to
/// [`EscapingWriter`].
struct Escaped<T>(T);

impl<T: fmt::Debug> fmt::Debug for Escaped<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(EscapingWriter(f), "{:?}", self.0)
    }
}

/// Replaces the characters of a log value that could break the log into two lines
/// or change what the reader sees. Every other character is written unchanged.
///
/// - A line break, a tab, the escape character and the other control characters
///   below `0x20`, plus the delete character, are written as the Unicode symbol
///   made to show them, like `␤` for a line break and `␛` for the escape
///   character
/// - The control characters from `0x80` to `0x9f` and the invisible characters of
///   [`EscapingWriter::is_hidden`] are written as their code, like `\u{202e}`
/// - The symbols of the first rule are written as their code too, like `\u{2424}`
///   for `␤`. So when the reader sees `␤`, the value held a real line break, not
///   the symbol
///
/// Backslashes are written unchanged. The `{:?}` output of a value already writes
/// a line break inside a string as `\n`, so escaping the backslash again would
/// show it as `\\n`.
struct EscapingWriter<'a>(&'a mut dyn fmt::Write);

impl fmt::Write for EscapingWriter<'_> {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        let mut start = 0;
        for (i, c) in s.char_indices() {
            let picture = Self::control_picture(c);
            if picture.is_none() && !Self::is_hidden(c) {
                continue;
            }
            self.0.write_str(&s[start..i])?;
            match picture {
                Some(picture) => self.0.write_char(picture)?,
                None => write!(self.0, "\\u{{{:x}}}", u32::from(c))?,
            }
            start = i + c.len_utf8();
        }
        self.0.write_str(&s[start..])
    }
}

impl EscapingWriter<'_> {
    /// The first Unicode symbol for a control character, `␀`. The symbols follow
    /// the order of the control characters, so `0x00` is `␀` and `0x1b`, the
    /// escape character, is `␛`.
    const FIRST_PICTURE: char = '\u{2400}';

    /// The last Unicode symbol for a control character, `␦`.
    const LAST_PICTURE: char = '\u{2426}';

    /// The symbol for a line break, `␤`. It's easier to read than `␊`, the
    /// symbol that follows the order of the control characters.
    const NEWLINE_PICTURE: char = '\u{2424}';

    /// The symbol for the delete character, `0x7f`, which comes after the other
    /// symbols.
    const DELETE_PICTURE: char = '\u{2421}';

    /// Returns the Unicode symbol that shows the control character `c`, like `␤`
    /// for a line break, or `None` if `c` has no symbol. Only the control
    /// characters below `0x20` and the delete character have one.
    const fn control_picture(c: char) -> Option<char> {
        match c {
            '\n' => Some(Self::NEWLINE_PICTURE),
            '\0'..='\x1f' => char::from_u32(Self::FIRST_PICTURE as u32 + c as u32),
            '\x7f' => Some(Self::DELETE_PICTURE),
            _ => None,
        }
    }

    /// Returns whether `c` is written as its code, like `\u{202e}`, when it has
    /// no symbol.
    const fn is_hidden(c: char) -> bool {
        matches!(
            c,
            // The control characters from `0x80` to `0x9f`.
            '\u{80}'..='\u{9f}'
            // The symbols themselves, so a symbol in a log always stands for a
            // control character.
            | Self::FIRST_PICTURE..=Self::LAST_PICTURE
            // The bidirectional controls, which reorder the text around them.
            | '\u{061c}' | '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}'
            // The zero-width characters, which make two different names look the
            // same.
            | '\u{200b}' | '\u{2060}' | '\u{feff}'
            // The line and paragraph separators, which some log viewers show as a
            // line break.
            | '\u{2028}' | '\u{2029}'
        )
    }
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

    fn escape(s: &str) -> String {
        let mut out = String::new();
        EscapingWriter(&mut out).write_str(s).unwrap();
        out
    }

    #[test]
    fn control_characters_become_control_pictures() {
        assert_eq!(escape("a\nb\r\tc\u{1b}[31m\u{7f}"), "a␤b␍␉c␛[31m␡");
    }

    #[test]
    fn hidden_characters_and_control_pictures_become_codes() {
        assert_eq!(
            escape("\u{9b}\u{202e}\u{200b}\u{2028}␤␊"),
            r"\u{9b}\u{202e}\u{200b}\u{2028}\u{2424}\u{240a}"
        );
    }

    #[test]
    fn backslashes_and_visible_text_are_kept() {
        assert_eq!(escape(r#"C:\dir "x" é 👋"#), r#"C:\dir "x" é 👋"#);
    }
}
