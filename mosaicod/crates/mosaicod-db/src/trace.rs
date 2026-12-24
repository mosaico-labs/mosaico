//! Tracing of the database queries.
//!
//! Each query runs inside a `DEBUG` span named `query`, so that its logs show which query they
//! belong to. The span has these fields:
//!
//! - `code.file.path` and `code.line.number`: the place in the code that runs the query
//! - `error`: the error of the query, only when it fails
//!
//! A failed query also logs a `DEBUG` event inside its span.

use std::panic::Location;
use std::task::Poll;

use futures::future::{BoxFuture, FutureExt};
use futures::stream::{self, BoxStream, StreamExt};
use sqlx::{Database, Describe, Either, Error, Execute, Executor, SqlStr};
use tracing::field::{Empty, display};
use tracing::{Instrument, Span, debug, debug_span};

use crate::core::DatabaseType;

type QueryResult = <DatabaseType as Database>::QueryResult;
type Row = <DatabaseType as Database>::Row;
type Statement = <DatabaseType as Database>::Statement;
type TypeInfo = <DatabaseType as Database>::TypeInfo;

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
        let caller = Location::caller();
        let span = debug_span!(
            "query",
            code.file.path = caller.file(),
            code.line.number = caller.line(),
            error = Empty,
        );
        Self { inner, span }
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
        let mut results = inner.fetch_many(query);

        stream::poll_fn(move |cx| {
            let result = span.in_scope(|| results.poll_next_unpin(cx));
            if let Poll::Ready(Some(Err(e))) = &result {
                record_failure(&span, e);
            }
            result
        })
        .boxed()
    }

    fn fetch_optional<'e, 'q: 'e, Q>(self, query: Q) -> BoxFuture<'e, Result<Option<Row>, Error>>
    where
        'c: 'e,
        Q: 'q + Execute<'q, DatabaseType>,
    {
        let Self { inner, span } = self;
        inner
            .fetch_optional(query)
            .instrument(span.clone())
            .inspect(move |result| {
                if let Err(e) = result {
                    record_failure(&span, e);
                }
            })
            .boxed()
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

/// Saves `error` in the `error` field of `span`, the span of the query, and logs that the query
/// failed.
fn record_failure(span: &Span, error: &Error) {
    span.record("error", display(error));
    span.in_scope(|| debug!("query failed"));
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
                span.contains(&format!("code.line.number={line}}}")),
                "{span}"
            );
        }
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
