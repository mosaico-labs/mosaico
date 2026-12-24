//! Tests of the use cases of the logs: which logs we keep and what they carry.
//!
//! Each logger writes to its own buffer in memory, so a test can read its logs
//! back without changing the environment of the process.

use std::io::{self, Write};
use std::sync::{Arc, Mutex};

use tracing::Dispatch;
use tracing_subscriber::fmt::MakeWriter;

use crate::{Format, Level, filter_with, subscriber};

/// The logs written by a test logger, kept in memory.
#[derive(Clone, Default)]
struct MemLog(Arc<Mutex<Vec<u8>>>);

impl MemLog {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }

    /// The logs in the JSON format, one object per line.
    fn json_lines(&self) -> Vec<serde_json::Value> {
        self.text()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }
}

impl Write for MemLog {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for MemLog {
    type Writer = Self;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// Sends the logs of `log` to `logger` only, without installing it, so each test
/// keeps its own destination.
fn emit(logger: &Dispatch, log: impl FnOnce()) {
    tracing::dispatcher::with_default(logger, log);
}

/// A logger for `level` and `format`, with `rust_log` as the value of
/// `RUST_LOG`, and the buffer that receives its logs.
fn mem_logger(level: Level, format: Format, rust_log: Option<&str>) -> (Dispatch, MemLog) {
    let log = MemLog::default();
    let (filter, _) = filter_with(level, rust_log);
    let logger = Dispatch::new(subscriber(format, false, filter, Vec::new(), log.clone()));
    (logger, log)
}

#[test]
fn the_destination_receives_the_logs() {
    let (logger, log) = mem_logger(Level::Info, Format::Plain, None);

    emit(&logger, || {
        tracing::info!(tag = "ingest", "wrote {} rows", 42)
    });

    let text = log.text();
    assert!(text.contains("INFO"), "{text}");
    assert!(text.contains("wrote 42 rows"), "{text}");
    assert!(text.contains("tag=\"ingest\""), "{text}");
}

#[test]
fn logs_below_the_level_are_dropped() {
    let (logger, log) = mem_logger(Level::Warning, Format::Plain, None);

    emit(&logger, || tracing::info!("too detailed"));
    emit(&logger, || tracing::warn!("disk almost full"));

    let text = log.text();
    assert!(!text.contains("too detailed"), "{text}");
    assert!(text.contains("disk almost full"), "{text}");
}

#[test]
fn debug_level_keeps_trace_logs() {
    let (logger, log) = mem_logger(Level::Debug, Format::Plain, None);

    emit(&logger, || tracing::trace!("every detail"));

    assert!(log.text().contains("every detail"));
}

/// Logs of dependencies, like `sqlx`, are too noisy, so we drop them.
#[test]
fn logs_of_dependencies_are_dropped() {
    let (logger, log) = mem_logger(Level::Debug, Format::Plain, None);

    emit(
        &logger,
        || tracing::info!(target: "sqlx::query", "select 1"),
    );

    assert_eq!(log.text(), "");
}

/// A developer can still show the logs of a dependency with `RUST_LOG`.
#[test]
fn rust_log_shows_a_dependency() {
    let (logger, log) = mem_logger(Level::Warning, Format::Plain, Some("sqlx=debug"));

    emit(
        &logger,
        || tracing::debug!(target: "sqlx::query", "select 1"),
    );

    assert!(log.text().contains("select 1"));
}

/// `RUST_LOG=sqlx=debug` only adds the logs of `sqlx`: mosaicod keeps logging at
/// the configured level, no more and no less.
#[test]
fn rust_log_adds_to_the_level() {
    let (logger, log) = mem_logger(Level::Warning, Format::Plain, Some("sqlx=debug"));

    emit(&logger, || {
        tracing::warn!(target: "mosaicod_core", "permission denied");
        tracing::info!(target: "mosaicod_core", "too detailed");
    });

    let text = log.text();
    assert!(text.contains("permission denied"), "{text}");
    assert!(!text.contains("too detailed"), "{text}");
}

/// When `RUST_LOG` names a mosaicod crate, that crate uses the level from
/// `RUST_LOG`, while the rest of mosaicod keeps the configured level.
#[test]
fn rust_log_sets_the_level_of_the_crates_it_names() {
    let (logger, log) = mem_logger(Level::Warning, Format::Plain, Some("mosaicod_store=debug"));

    emit(&logger, || {
        tracing::debug!(target: "mosaicod_store", "chunk written");
        tracing::debug!(target: "mosaicod_core", "too detailed");
    });

    let text = log.text();
    assert!(text.contains("chunk written"), "{text}");
    assert!(!text.contains("too detailed"), "{text}");
}

/// Naming a mosaicod crate is a deliberate choice, so `RUST_LOG` can also lower
/// the level of that crate below the configured level.
#[test]
fn rust_log_can_lower_the_level_of_the_crates_it_names() {
    let (logger, log) = mem_logger(Level::Info, Format::Plain, Some("mosaicod_store=off"));

    emit(&logger, || {
        tracing::info!(target: "mosaicod_store", "chunk written");
        tracing::info!(target: "mosaicod_core", "sequence downloaded");
    });

    let text = log.text();
    assert!(!text.contains("chunk written"), "{text}");
    assert!(text.contains("sequence downloaded"), "{text}");
}

/// A level without a crate name, like `RUST_LOG=debug`, is the level of the
/// dependencies, and of mosaicod when it shows more logs than the configured
/// level.
#[test]
fn a_global_rust_log_level_applies_to_mosaicod() {
    let (logger, log) = mem_logger(Level::Warning, Format::Plain, Some("debug"));

    emit(&logger, || {
        tracing::debug!(target: "mosaicod_core", "every detail");
        tracing::debug!(target: "sqlx::query", "select 1");
    });

    let text = log.text();
    assert!(text.contains("every detail"), "{text}");
    assert!(text.contains("select 1"), "{text}");
}

/// A `RUST_LOG=off` or `RUST_LOG=error` left over in the environment of a service
/// applies to the dependencies, but never hides the mosaicod logs of the
/// configured level, such as audit logs.
#[test]
fn a_quieter_global_rust_log_level_keeps_the_level() {
    for rust_log in ["off", "error"] {
        let (logger, log) = mem_logger(Level::Info, Format::Plain, Some(rust_log));

        emit(&logger, || {
            tracing::info!(target: "mosaicod_core", "sequence downloaded");
            tracing::warn!(target: "sqlx::query", "slow query");
        });

        let text = log.text();
        assert!(text.contains("sequence downloaded"), "{rust_log}: {text}");
        assert!(!text.contains("slow query"), "{rust_log}: {text}");
    }
}

#[test]
fn a_blank_rust_log_keeps_the_level() {
    let (logger, log) = mem_logger(Level::Warning, Format::Plain, Some(" "));

    emit(&logger, || tracing::info!("too detailed"));

    assert_eq!(log.text(), "");
}

/// An invalid `RUST_LOG` produces a warning, which `init` logs, so a developer
/// who mistypes it learns why the logs they asked for are missing.
#[test]
fn an_invalid_rust_log_is_reported() {
    let (_, warning) = filter_with(Level::Warning, Some("sqlx=loud"));

    let warning = warning.expect("a warning for an invalid RUST_LOG");
    assert!(
        warning.contains("RUST_LOG=\"sqlx=loud\" is ignored"),
        "{warning}"
    );
}

/// An invalid `RUST_LOG` is ignored as a whole, so the logger keeps the
/// configured level, even for the valid parts of the value.
#[test]
fn an_invalid_rust_log_keeps_the_level() {
    let (logger, log) = mem_logger(
        Level::Warning,
        Format::Plain,
        Some("sqlx=debug,mosaicod_core=loud"),
    );

    emit(&logger, || {
        tracing::warn!(target: "mosaicod_core", "permission denied");
        tracing::info!(target: "mosaicod_core", "too detailed");
        tracing::debug!(target: "sqlx::query", "select 1");
    });

    let text = log.text();
    assert!(text.contains("permission denied"), "{text}");
    assert!(!text.contains("too detailed"), "{text}");
    assert!(!text.contains("select 1"), "{text}");
}

#[test]
fn a_valid_rust_log_is_not_reported() {
    let (_, warning) = filter_with(Level::Warning, Some("sqlx=debug"));

    assert_eq!(warning, None);
}

/// Use case: a tool collects the logs of mosaicod and sends them to a log search
/// service. In the `json` format, each log is one line with a JSON object, and the
/// time, the level, the message and each field have their own key. So the tool
/// reads them directly instead of guessing them from the text.
#[test]
fn json_output_is_one_object_per_log() {
    let (logger, log) = mem_logger(Level::Info, Format::Json, None);

    emit(&logger, || {
        tracing::info!(tag = "ingest", rows = 42, "batch written")
    });
    emit(&logger, || tracing::error!(status = 500, "write failed"));

    let lines = log.json_lines();
    assert_eq!(lines.len(), 2);
    assert!(lines[0]["timestamp"].is_string());
    assert_eq!(lines[0]["level"], "INFO");
    assert_eq!(lines[0]["fields"]["message"], "batch written");
    assert_eq!(lines[0]["fields"]["tag"], "ingest");
    assert_eq!(lines[0]["fields"]["rows"], 42);
    assert_eq!(lines[1]["level"], "ERROR");
    assert_eq!(lines[1]["fields"]["status"], 500);
}

/// Use case: the sysadmin looks for malicious accesses, like a user that
/// downloads every sequence. The user, the resource and the status code are
/// separate fields, so the aggregator can filter and count them.
#[test]
fn audit_fields_are_separate() {
    let (logger, log) = mem_logger(Level::Info, Format::Json, None);

    emit(&logger, || {
        tracing::info!(
            tag = "audit",
            user = "alice",
            sequence = "run_42",
            status = 200,
            "sequence downloaded"
        )
    });
    emit(&logger, || {
        tracing::warn!(
            tag = "audit",
            user = "bob",
            status = 403,
            "permission denied"
        )
    });

    let lines = log.json_lines();
    assert_eq!(lines.len(), 2);

    let fields = &lines[0]["fields"];
    assert_eq!(fields["message"], "sequence downloaded");
    assert_eq!(fields["tag"], "audit");
    assert_eq!(fields["user"], "alice");
    assert_eq!(fields["sequence"], "run_42");
    assert_eq!(fields["status"], 200);

    assert_eq!(lines[1]["level"], "WARN");
    assert_eq!(lines[1]["fields"]["user"], "bob");
    assert_eq!(lines[1]["fields"]["status"], 403);
}

/// Use case: a user picks a name with a line break, hoping to forge a log in the
/// logs that the sysadmin reads.
#[test]
fn a_line_break_in_a_value_stays_in_its_log() {
    for format in [Format::Plain, Format::Pretty, Format::Json] {
        let (logger, log) = mem_logger(Level::Info, format, None);

        emit(&logger, || {
            let name = "evil\nERROR fake log";
            let span = tracing::info_span!("request", user = %name);
            let _entered = span.enter();
            tracing::info!(user = "a\nb", sequence = %name, "sequence {name} created");
        });

        let text = log.text();
        assert_eq!(text.lines().count(), 1, "{format:?}: {text}");
    }
}

/// Use case: a user picks a name with a terminal escape sequence, hoping to
/// recolor or rewrite what the sysadmin reads.
#[test]
fn a_terminal_escape_in_a_value_is_escaped() {
    for format in [Format::Plain, Format::Pretty, Format::Json] {
        let (logger, log) = mem_logger(Level::Info, format, None);

        emit(&logger, || {
            let name = "\u{1b}[2Jevil";
            let span = tracing::info_span!("request", user = %name);
            let _entered = span.enter();
            tracing::info!(user = name, sequence = %name, "sequence {name} created");
        });

        let text = log.text();
        assert!(!text.contains('\u{1b}'), "{format:?}: {text}");
    }
}

/// The `{:?}` output already escapes its strings with backslashes, so they are
/// not escaped twice.
#[test]
fn debug_output_is_not_escaped_twice() {
    let (logger, log) = mem_logger(Level::Info, Format::Plain, None);

    emit(
        &logger,
        || tracing::info!(user = ?"a\nb", "filter {:?}", ["c\\d"]),
    );

    let text = log.text();
    assert!(text.contains(r#"filter ["c\\d"] user="a\nb""#), "{text}");
}

/// The aggregators and the sysadmins read the fields in this layout: the message
/// first, then `name=value`, with strings quoted.
#[test]
fn text_fields_keep_their_layout() {
    let (logger, log) = mem_logger(Level::Info, Format::Plain, None);

    emit(&logger, || {
        let span = tracing::info_span!("request", id = 7);
        let _entered = span.enter();
        tracing::info!(user = "alice", rows = 42, r#type = %"chunk", "batch written");
    });

    let text = log.text();
    let fields = r#" INFO request{id=7}: batch written user="alice" rows=42 type=chunk"#;
    assert!(text.trim_end().ends_with(fields), "{text}");
}
