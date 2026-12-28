//! Traces the requests made to the object store.
//!
//! Each request runs inside its own `tracing` span, which records the name of the operation, such
//! as `get` or `put`, and the path it works on, if there is one. When a request fails, the span
//! also records the error, and a `request failed` event is logged inside it.
//!
//! Spans and events have level `DEBUG`, so nothing is traced at `INFO` or above.

use std::fmt::{self, Display, Formatter};
use std::ops::Range;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{
    CopyOptions, Error, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
    Result,
};
use tracing::field::{Empty, display};
use tracing::{Instrument, Span, debug, debug_span};

/// Target of the spans of the requests to the object store.
///
/// It is public so that other crates can select these spans in a `tracing` filter without copying
/// the name, which would stop matching without any error if the target were renamed.
pub const SPAN_TARGET: &str = "mosaicod_store::request";

/// An object store that runs each request inside a span.
///
/// The span of a download or of a listing stays open until the caller has read all of it, or drops
/// it.
#[derive(Debug)]
pub(crate) struct TracedStore<T>(T);

impl<T> TracedStore<T> {
    pub(crate) fn new(store: T) -> Self {
        Self(store)
    }

    fn request_span(operation: &str, path: Option<&Path>) -> Span {
        debug_span!(
            target: SPAN_TARGET,
            "request",
            operation,
            path = path.map(Path::as_ref),
            error = Empty,
        )
    }

    async fn run<R>(span: Span, request: impl Future<Output = Result<R>>) -> Result<R> {
        request
            .instrument(span.clone())
            .await
            .inspect_err(|e| Self::record_failure(&span, e))
    }

    fn run_stream<R: 'static>(
        span: Span,
        items: BoxStream<'static, Result<R>>,
    ) -> BoxStream<'static, Result<R>> {
        if span.is_disabled() {
            return items;
        }

        let failed = span.clone();
        let mut items = items.inspect_err(move |e| Self::record_failure(&failed, e));

        stream::poll_fn(move |cx| span.in_scope(|| items.poll_next_unpin(cx))).boxed()
    }

    fn record_failure(span: &Span, error: &Error) {
        span.record("error", display(error));
        span.in_scope(|| debug!(target: SPAN_TARGET, "request failed"));
    }
}

impl<T: Display> Display for TracedStore<T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[async_trait]
impl<T: ObjectStore> ObjectStore for TracedStore<T> {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        let span = Self::request_span("put", Some(location));
        Self::run(span, self.0.put_opts(location, payload, opts)).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let span = Self::request_span("create_multipart", Some(location));
        Self::run(span, self.0.put_multipart_opts(location, opts)).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let operation = if options.head { "head" } else { "get" };
        let span = Self::request_span(operation, Some(location));
        let mut result = Self::run(span.clone(), self.0.get_opts(location, options)).await?;

        if let GetResultPayload::Stream(body) = result.payload {
            result.payload = GetResultPayload::Stream(Self::run_stream(span, body));
        }
        Ok(result)
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        let span = Self::request_span("get_ranges", Some(location));
        Self::run(span, self.0.get_ranges(location, ranges)).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        Self::run_stream(
            Self::request_span("delete", None),
            self.0.delete_stream(locations),
        )
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        Self::run_stream(Self::request_span("list", prefix), self.0.list(prefix))
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        Self::run_stream(
            Self::request_span("list", prefix),
            self.0.list_with_offset(prefix, offset),
        )
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let span = Self::request_span("list", prefix);
        Self::run(span, self.0.list_with_delimiter(prefix)).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        let span = Self::request_span("copy", Some(from));
        Self::run(span, self.0.copy_opts(from, to, options)).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        let span = Self::request_span("rename", Some(from));
        Self::run(span, self.0.rename_opts(from, to, options)).await
    }
}

#[cfg(test)]
mod tests {
    use std::io::{self, Write};
    use std::sync::{Arc, Mutex};

    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use tracing::subscriber::{DefaultGuard, NoSubscriber};
    use tracing::{Dispatch, Level};
    use tracing_subscriber::fmt::format::FmtSpan;

    use super::*;
    use crate::testing::Store;

    #[derive(Clone, Default)]
    struct Logs(Arc<Mutex<Vec<u8>>>);

    impl Logs {
        /// Returns the logged lines that end with `suffix`, with the suffix removed.
        ///
        /// An empty `suffix` returns every line.
        fn ending_with(&self, suffix: &str) -> Vec<String> {
            String::from_utf8(self.0.lock().unwrap().clone())
                .unwrap()
                .lines()
                .filter_map(|line| line.strip_suffix(suffix))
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

    /// Captures what a test logs up to `level`, so that it can check the spans of its requests.
    ///
    /// Tests run in parallel, each on its own thread, and only some of them capture logs. The two
    /// returned guards keep them from affecting each other, so hold both until the test ends:
    ///
    /// - The `DefaultGuard` limits the capture to the thread of this test, and ends it when dropped
    /// - The `Dispatch` makes sure that the spans of this test are created. When a request first
    ///   runs, `tracing` decides whether its span is needed, and applies the answer to all threads.
    ///   If this `Dispatch` didn't exist, a test that captures nothing could make a request first,
    ///   and `tracing` would then create no spans for this test either
    fn capture(level: Level) -> (Logs, (Dispatch, DefaultGuard)) {
        let logs = Logs::default();
        let writer = logs.clone();
        let dispatch_guard = Dispatch::new(NoSubscriber::new());
        let capture_guard = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_max_level(level)
                .with_span_events(FmtSpan::NEW | FmtSpan::CLOSE)
                .with_writer(move || writer.clone())
                .with_ansi(false)
                .with_level(false)
                .with_target(false)
                .without_time()
                .finish(),
        );
        (logs, (dispatch_guard, capture_guard))
    }

    /// Calls every operation that [`TracedStore`] traces, and checks the results to make sure that
    /// tracing a request doesn't change what it does.
    async fn use_every_operation(store: &impl ObjectStore) {
        let (a, b) = (Path::from("d/a"), Path::from("d/b"));

        store.put(&a, "data".into()).await.unwrap();
        assert_eq!(store.head(&a).await.unwrap().size, 4);
        assert_eq!(store.get(&a).await.unwrap().bytes().await.unwrap(), "data");
        assert_eq!(
            store.get_ranges(&a, &[0..1, 2..4]).await.unwrap(),
            ["d", "ta"]
        );

        store.put_multipart(&b).await.unwrap();
        store.copy(&a, &b).await.unwrap();

        let prefix = Path::from("d");
        let listed: Vec<_> = store.list(Some(&prefix)).try_collect().await.unwrap();
        assert_eq!(listed.len(), 2);
        let after_a: Vec<_> = store
            .list_with_offset(Some(&prefix), &a)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(after_a.len(), 1);
        assert_eq!(after_a[0].location, b);
        let folders = store.list_with_delimiter(None).await.unwrap();
        assert_eq!(folders.common_prefixes, [prefix]);

        store.rename(&b, &Path::from("d/c")).await.unwrap();
        store.delete(&a).await.unwrap();
        assert!(store.head(&a).await.is_err());
    }

    #[tokio::test]
    async fn requests_run_in_a_span() {
        let (logs, _guards) = capture(Level::DEBUG);

        use_every_operation(&TracedStore::new(InMemory::new())).await;

        assert_eq!(
            logs.ending_with(": new"),
            [
                r#"request{operation="put" path="d/a"}"#,
                r#"request{operation="head" path="d/a"}"#,
                r#"request{operation="get" path="d/a"}"#,
                r#"request{operation="get_ranges" path="d/a"}"#,
                r#"request{operation="create_multipart" path="d/b"}"#,
                r#"request{operation="copy" path="d/a"}"#,
                r#"request{operation="list" path="d"}"#,
                r#"request{operation="list" path="d"}"#,
                r#"request{operation="list"}"#,
                r#"request{operation="rename" path="d/b"}"#,
                r#"request{operation="delete"}"#,
                r#"request{operation="head" path="d/a"}"#,
            ]
        );
    }

    #[tokio::test]
    async fn requests_have_no_span_above_debug() {
        let (logs, _guards) = capture(Level::INFO);

        use_every_operation(&TracedStore::new(InMemory::new())).await;

        assert_eq!(logs.ending_with(""), [""; 0]);
    }

    #[tokio::test]
    async fn failures_are_recorded() {
        let (logs, _guards) = capture(Level::DEBUG);
        let store = TracedStore::new(InMemory::new());

        store.get(&Path::from("missing")).await.unwrap_err();
        let failing = stream::iter([Err(Error::NotImplemented {
            operation: "delete".to_owned(),
            implementer: "test".to_owned(),
        })]);
        let deleted: Result<Vec<_>> = store.delete_stream(failing.boxed()).try_collect().await;
        deleted.unwrap_err();

        let failures = logs.ending_with(": request failed");
        assert_eq!(failures.len(), 2, "{failures:?}");
        assert!(failures[0].contains(r#"operation="get" path="missing" error="#));
        assert!(failures[1].contains(r#"operation="delete" error="#));
    }

    #[tokio::test]
    async fn a_download_ends_when_its_body_is_read() {
        let store = TracedStore::new(InMemory::new());
        let path = Path::from("a");
        store.put(&path, "data".into()).await.unwrap();
        let (logs, _guards) = capture(Level::DEBUG);
        let closed = || {
            logs.ending_with("")
                .iter()
                .filter(|line| line.contains(": close"))
                .count()
        };

        let result = store.get(&path).await.unwrap();
        assert_eq!(closed(), 0);
        result.bytes().await.unwrap();
        assert_eq!(closed(), 1);
    }

    #[tokio::test]
    async fn the_registry_is_traced_too() {
        let store = Store::new_random_on_tmp().unwrap();
        store.write_bytes("a", "data").await.unwrap();
        let (logs, _guards) = capture(Level::DEBUG);

        store.read_bytes("a").await.unwrap();
        let registered = store.registry().get_store(&store.url_schema).unwrap();
        registered.get(&Path::from("a")).await.unwrap();

        assert_eq!(
            logs.ending_with(": new"),
            [r#"request{operation="get" path="a"}"#; 2]
        );
    }
}
