//! Tracing of the database queries and transactions.
//!
//! Each query runs inside a `DEBUG` span named `query`, so that its logs show which query they
//! belong to. The start and the end of a transaction have a span too, named `begin`, `commit` or
//! `rollback`. The spans have these fields:
//!
//! - `code.file.path` and `code.line.number`: the place in the code that runs the operation
//! - `db.system.name`: the database system, always `postgresql`
//! - `db.operation.name`: the SQL command, such as `SELECT` or `COMMIT`
//! - `db.collection.name`: the first table that the query names, such as `topic_t`
//! - `db.query.summary`: the command and the table together, such as `SELECT topic_t`
//! - `error`: the error of the operation, only when it fails
//!
//! A field is left out when its value is not known. The full text of a query is never recorded,
//! because it can be very long.
//!
//! A failed operation also logs a `DEBUG` event inside its span.
//!
//! A transaction that is dropped before calling `commit` or `rollback` is rolled back
//! automatically. This automatic rollback has no span.

use std::borrow::Cow;

use futures::future::{BoxFuture, FutureExt};
use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use sqlx::error::BoxDynError;
use sqlx::{Database, Describe, Either, Error, Execute, Executor, SqlStr};
use tracing::field::display;
use tracing::{Instrument, Span, debug};

use crate::core::DatabaseType;

type Arguments = <DatabaseType as Database>::Arguments;
type QueryResult = <DatabaseType as Database>::QueryResult;
type Row = <DatabaseType as Database>::Row;
type Statement = <DatabaseType as Database>::Statement;
type TypeInfo = <DatabaseType as Database>::TypeInfo;

/// Target of the spans of the database queries and transactions.
///
/// It is public so that other crates can select these spans in a `tracing` filter without copying
/// the name, which would stop matching without any error if the target were renamed.
pub const SPAN_TARGET: &str = "mosaicod_db::trace";

/// Opens the span of a database operation, such as a query or a commit.
///
/// - `span!("commit", "COMMIT")` opens a span named `commit` for the SQL command `COMMIT`
/// - `span!("query")` opens a span named `query` without a command, because the SQL is not known
///   yet. [`record_summary`] adds the command once the query runs
///
/// The span records the place in the code that calls the function using this macro, so that
/// function needs `#[track_caller]`.
///
/// This is a macro because `tracing` needs the name of a span at compile time.
macro_rules! span {
    ($name:literal) => {
        $crate::trace::span!($name, tracing::field::Empty)
    };
    ($name:literal, $command:expr) => {{
        let caller = std::panic::Location::caller();
        tracing::debug_span!(
            target: $crate::trace::SPAN_TARGET,
            $name,
            code.file.path = caller.file(),
            code.line.number = caller.line(),
            db.system.name = "postgresql",
            db.query.summary = $command,
            db.operation.name = $command,
            db.collection.name = tracing::field::Empty,
            error = tracing::field::Empty,
        )
    }};
}
pub(crate) use span;

/// Runs `operation` inside `span` and returns its result. If it fails, `span` records the error.
pub(crate) async fn run<T>(
    span: Span,
    operation: impl Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    operation
        .instrument(span.clone())
        .await
        .inspect_err(|e| record_failure(&span, e))
}

/// Records `error` on `span`, the span of the failed operation, and logs there that it failed.
fn record_failure(span: &Span, error: &Error) {
    span.record("error", display(error));
    if let Some(metadata) = span.metadata() {
        span.in_scope(|| debug!("{} failed", metadata.name()));
    }
}

/// Fills the `db.*` fields of `span` with the command and the table of the query `sql`.
///
/// For example, `SELECT * FROM topic_t` is recorded as the command `SELECT`, the table `topic_t`
/// and the summary `SELECT topic_t`. Without a table, the summary is the command alone. If the
/// query doesn't start with an upper-case word, as in `(SELECT ...)`, nothing is recorded.
fn record_summary(span: &Span, sql: &str) {
    if span.is_disabled() {
        return;
    }
    let first_word = sql.split_whitespace().next();
    let Some(command) = first_word.filter(|word| word.bytes().all(|b| b.is_ascii_uppercase()))
    else {
        return;
    };

    span.record("db.operation.name", command);
    let summary = match table(sql) {
        Some(table) => {
            span.record("db.collection.name", table);
            Cow::Owned(format!("{command} {table}"))
        }
        None => Cow::Borrowed(command),
    };
    span.record("db.query.summary", &*summary);
}

/// Returns the name of the first table in the query `sql`.
///
/// The name is the word that follows the first `FROM`, `INTO` or `UPDATE`:
///
/// - `SELECT * FROM topic_t` returns `topic_t`
/// - `INSERT INTO chunk_t (a) VALUES ($1)` returns `chunk_t`
/// - `SELECT 1` returns `None`, because it has no table
/// - `SELECT * FROM (SELECT ...)` returns `None`, because a subquery follows `FROM`
fn table(sql: &str) -> Option<&str> {
    let word = sql
        .split_whitespace()
        .skip_while(|word| !matches!(*word, "FROM" | "INTO" | "UPDATE"))
        .nth(1)?;
    // The columns can follow the name without a space, as in `INTO chunk_t(column_id, ...)`.
    let name = word.split('(').next()?;
    (!name.is_empty()).then_some(name)
}

/// A query whose SQL can be read before it runs.
///
/// The span needs the SQL, but [`Execute::sql`] consumes the query, which could then no longer run.
/// This type takes all the parts of the query first, and runs in its place.
struct QueryParts {
    sql: SqlStr,
    statement: Option<Statement>,
    arguments: Option<Result<Arguments, BoxDynError>>,
    persistent: bool,
}

impl QueryParts {
    fn new<'q>(mut query: impl Execute<'q, DatabaseType>) -> Self {
        Self {
            arguments: query.take_arguments().transpose(),
            statement: query.statement().cloned(),
            persistent: query.persistent(),
            sql: query.sql(),
        }
    }
}

impl Execute<'_, DatabaseType> for QueryParts {
    fn sql(self) -> SqlStr {
        self.sql
    }

    fn statement(&self) -> Option<&Statement> {
        self.statement.as_ref()
    }

    fn take_arguments(&mut self) -> Result<Option<Arguments>, BoxDynError> {
        self.arguments.take().transpose()
    }

    fn persistent(&self) -> bool {
        self.persistent
    }
}

/// An executor that runs its query inside a span.
///
/// With a pool, the span also covers the wait for a free connection.
#[derive(Debug)]
pub(crate) struct TracedExecutor<E> {
    inner: E,
    span: Span,
}

impl<E> TracedExecutor<E> {
    /// Wraps `inner` and opens the span, which records the caller as the place of the query.
    #[track_caller]
    pub(crate) fn new(inner: E) -> Self {
        Self {
            inner,
            span: span!("query"),
        }
    }
}

impl<'c, E> Executor<'c> for TracedExecutor<E>
where
    E: Executor<'c, Database = DatabaseType>,
{
    type Database = DatabaseType;

    fn fetch_many<'e, 'q: 'e, Q>(
        self,
        query: Q,
    ) -> BoxStream<'e, Result<Either<QueryResult, Row>, Error>>
    where
        'c: 'e,
        Q: 'q + Execute<'q, DatabaseType>,
    {
        let Self { inner, span } = self;
        let query = QueryParts::new(query);
        record_summary(&span, query.sql.as_str());
        let failed = span.clone();
        let mut results = inner
            .fetch_many(query)
            .inspect_err(move |e| record_failure(&failed, e));

        stream::poll_fn(move |cx| span.in_scope(|| results.poll_next_unpin(cx))).boxed()
    }

    fn fetch_optional<'e, 'q: 'e, Q>(self, query: Q) -> BoxFuture<'e, Result<Option<Row>, Error>>
    where
        'c: 'e,
        Q: 'q + Execute<'q, DatabaseType>,
    {
        let Self { inner, span } = self;
        let query = QueryParts::new(query);
        record_summary(&span, query.sql.as_str());
        run(span, inner.fetch_optional(query)).boxed()
    }

    fn prepare_with<'e>(
        self,
        sql: SqlStr,
        parameters: &'e [TypeInfo],
    ) -> BoxFuture<'e, Result<Statement, Error>>
    where
        'c: 'e,
    {
        self.inner.prepare_with(sql, parameters)
    }

    fn describe<'e>(self, sql: SqlStr) -> BoxFuture<'e, Result<Describe<DatabaseType>, Error>>
    where
        'c: 'e,
    {
        self.inner.describe(sql)
    }
}

#[cfg(test)]
mod tests {
    use std::io::{self, Write};
    use std::sync::{Arc, Mutex};

    use sqlx::PgPool;
    use tracing::field::Empty;
    use tracing::subscriber::{DefaultGuard, NoSubscriber};
    use tracing::{Dispatch, Instrument, Level, info, info_span};
    use tracing_subscriber::fmt::format::FmtSpan;

    use super::record_summary;
    use crate::core::Sealed;
    use crate::testing::Database;

    #[derive(Clone, Default)]
    struct Logs(Arc<Mutex<Vec<u8>>>);

    impl Logs {
        fn lines_with(&self, text: &str) -> Vec<String> {
            String::from_utf8(self.0.lock().unwrap().clone())
                .unwrap()
                .lines()
                .filter(|line| line.contains(text))
                .map(str::to_owned)
                .collect()
        }
    }

    impl Write for Logs {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().write(buf)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// Captures what a test logs up to `level`, so that it can check the spans of its queries.
    ///
    /// Tests run in parallel, each on its own thread, and only some of them capture logs. The two
    /// returned guards keep them from affecting each other, so hold both until the test ends:
    ///
    /// - The `DefaultGuard` limits the capture to the thread of this test, and ends it when dropped
    /// - The `Dispatch` makes sure that the spans of this test are created. When a query first
    ///   runs, `tracing` decides whether its span is needed, and applies the answer to all threads.
    ///   If this `Dispatch` didn't exist, a test that captures nothing could run a query first, and
    ///   `tracing` would then create no spans for this test either
    fn capture(level: Level) -> (Logs, (Dispatch, DefaultGuard)) {
        let logs = Logs::default();
        let writer = logs.clone();
        let dispatch_guard = Dispatch::new(NoSubscriber::new());
        let capture_guard = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_max_level(level)
                .with_span_events(FmtSpan::NEW)
                .with_writer(move || writer.clone())
                .with_ansi(false)
                .finish(),
        );
        (logs, (dispatch_guard, capture_guard))
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn spans_point_to_the_code_that_runs_the_query(pool: PgPool) {
        let db = Database::new(pool);
        let mut cx = db.connection();
        let mut tx = db.transaction().await.unwrap();
        let (logs, _guards) = capture(Level::DEBUG);

        let (pool_line, executor) = (line!(), cx.as_exec());
        sqlx::query("SELECT 1").fetch_one(executor).await.unwrap();
        let (tx_line, executor) = (line!(), tx.as_exec());
        sqlx::query("SELECT 1").execute(executor).await.unwrap();

        let spans = logs.lines_with("query{");
        let spans: Vec<_> = spans.iter().filter(|line| line.ends_with("new")).collect();
        assert_eq!(spans.len(), 2, "{spans:?}");
        for (span, line) in spans.iter().zip([pool_line, tx_line]) {
            assert!(span.contains(file!()), "{span}");
            assert!(
                span.contains(&format!("code.line.number={line} ")),
                "{span}"
            );
        }
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn transactions_have_spans(pool: PgPool) {
        let db = Database::new(pool);
        let (logs, _guards) = capture(Level::DEBUG);

        let (begin_line, begun) = (line!(), db.transaction().await);
        let (commit_line, committed) = (line!(), begun.unwrap().commit().await);
        committed.unwrap();
        let tx = db.transaction().await.unwrap();
        let (rollback_line, rolled_back) = (line!(), tx.rollback().await);
        rolled_back.unwrap();

        for (name, line) in [
            ("begin", begin_line),
            ("commit", commit_line),
            ("rollback", rollback_line),
        ] {
            let spans = logs.lines_with(&format!("{name}{{"));
            let place = format!("{:?} code.line.number={line} ", file!());
            assert!(
                spans
                    .iter()
                    .any(|span| span.contains(&place) && span.ends_with("new")),
                "{name}: {spans:?}"
            );
        }
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn failed_transactions_are_recorded(pool: PgPool) {
        let db = Database::new(pool);
        let (logs, _guards) = capture(Level::DEBUG);

        db.pool().close().await;
        assert!(db.transaction().await.is_err());

        let failures = logs.lines_with("begin failed");
        assert_eq!(failures.len(), 1, "{failures:?}");
        assert!(failures[0].contains("error="), "{failures:?}");
    }

    #[test]
    fn summaries() {
        for (sql, summary) in [
            (
                "SELECT * FROM topic_t WHERE id = $1",
                Some("SELECT topic_t"),
            ),
            (
                "\n  INSERT INTO chunk_t (a) VALUES ($1)",
                Some("INSERT chunk_t"),
            ),
            ("INSERT INTO chunk_t(a) VALUES ($1)", Some("INSERT chunk_t")),
            ("UPDATE topic_t SET a = $1", Some("UPDATE topic_t")),
            ("DELETE FROM chunk_t WHERE a = $1", Some("DELETE chunk_t")),
            ("SELECT 1", Some("SELECT")),
            ("SELECT * FROM (SELECT 1) AS t", Some("SELECT")),
            ("(SELECT 1) UNION (SELECT 2)", None),
            ("", None),
        ] {
            let (logs, _guards) = capture(Level::DEBUG);
            let span = span!("query");
            record_summary(&span, sql);
            span.in_scope(|| info!("recorded"));

            let lines = logs.lines_with("recorded");
            match summary {
                Some(summary) => assert!(
                    lines[0].contains(&format!("db.query.summary={summary:?}")),
                    "{lines:?}"
                ),
                None => assert!(!lines[0].contains("db.query.summary"), "{lines:?}"),
            }
        }
    }

    /// Reading the SQL of a query must not change how the query runs.
    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn queries_keep_their_arguments(pool: PgPool) {
        let db = Database::new(pool);
        let (logs, _guards) = capture(Level::DEBUG);

        for persistent in [true, false] {
            let sum: i32 = sqlx::query_scalar("SELECT $1 + $2")
                .bind(40)
                .bind(2)
                .persistent(persistent)
                .fetch_one(db.connection().as_exec())
                .await
                .unwrap();
            assert_eq!(sum, 42);
        }
        // Without arguments, `sqlx` can run several statements at once.
        let script = sqlx::raw_sql("SELECT 1; SELECT 2");
        assert!(script.execute(db.connection().as_exec()).await.is_ok());

        db.pool().close().await;
        let query = sqlx::query("SELECT * FROM topic_t");
        assert!(query.execute(db.connection().as_exec()).await.is_err());
        let failures = logs.lines_with("query failed");
        assert!(
            failures[0].contains(r#"db.query.summary="SELECT topic_t""#),
            "a query has a summary even without a connection: {failures:?}"
        );
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn failures_are_recorded(pool: PgPool) {
        let db = Database::new(pool);
        let (logs, _guards) = capture(Level::DEBUG);

        let fetched = sqlx::query("SELECT * FROM missing_t")
            .fetch_optional(db.connection().as_exec())
            .await;
        assert!(fetched.is_err());
        let executed = sqlx::query("DELETE FROM missing_t")
            .execute(db.connection().as_exec())
            .await;
        assert!(executed.is_err());

        let failures = logs.lines_with("query failed");
        assert_eq!(failures.len(), 2, "{failures:?}");
        for failure in failures {
            assert!(
                failure.contains(r#"relation "missing_t" does not exist"#),
                "{failure}"
            );
        }
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn failures_do_not_change_the_span_of_the_caller(pool: PgPool) {
        let db = Database::new(pool);
        let (logs, _guards) = capture(Level::INFO);

        async {
            let mut cx = db.connection();
            let query = "SELECT * FROM missing_t";
            assert!(
                sqlx::query(query)
                    .fetch_optional(cx.as_exec())
                    .await
                    .is_err()
            );
            assert!(sqlx::query(query).execute(cx.as_exec()).await.is_err());
            info!("caller done");
        }
        .instrument(info_span!("caller", error = Empty))
        .await;

        let lines = logs.lines_with("caller done");
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(!lines[0].contains("missing_t"), "{lines:?}");
    }
}
