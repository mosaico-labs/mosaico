//! The TCP sockets of the connections, which collect small writes and send them together. If the
//! server does not answer an attempt to connect in time, the calls that wait for it fail together.

use std::io::{self, IoSlice};
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use futures::FutureExt;
use futures::future::BoxFuture;
use http::Uri;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::time::{Instant, Sleep};
use tower::{BoxError, Service};

const FLUSH_AT: usize = 256 << 10;
/// How long after an attempt to connect has run out of time the next one can start.
pub(crate) const CONNECT_RETRY: Duration = Duration::from_millis(25);

type LastTimeout = Arc<Mutex<Option<Instant>>>;

#[derive(Clone)]
pub(crate) struct Connector<R> {
    http: HttpConnector<R>,
    timeout: Option<Duration>,
    last_timeout: LastTimeout,
}

pub(crate) fn connector<R>(resolver: R, timeout: Option<Duration>) -> Connector<R> {
    let mut http = HttpConnector::new_with_resolver(resolver);
    http.enforce_http(false);
    http.set_nodelay(true);
    http.set_connect_timeout(timeout);
    Connector {
        http,
        timeout,
        last_timeout: LastTimeout::default(),
    }
}

fn no_answer() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "the server did not answer")
}

impl<R> Service<Uri> for Connector<R>
where
    HttpConnector<R>:
        Service<Uri, Response = TokioIo<TcpStream>, Error: Into<BoxError>, Future: Send + 'static>,
{
    type Response = TokioIo<BufferedWrites<TcpStream>>;
    type Error = BoxError;
    type Future = BoxFuture<'static, Result<Self::Response, BoxError>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), BoxError>> {
        self.http.poll_ready(cx).map_err(Into::into)
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        let last_timeout = *self
            .last_timeout
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if last_timeout.is_some_and(|at| at.elapsed() < CONNECT_RETRY) {
            return futures::future::ready(Err(no_answer().into())).boxed();
        }
        let attempt = self.timeout.map(|timeout| Attempt {
            timeout: Box::pin(tokio::time::sleep(timeout)),
            last_timeout: self.last_timeout.clone(),
        });
        let connecting = self.http.call(uri);
        async move {
            let io = connecting.await.map_err(Into::into)?.into_inner();
            Ok(TokioIo::new(BufferedWrites {
                attempt,
                ..BufferedWrites::new(io)
            }))
        }
        .boxed()
    }
}

struct Attempt {
    timeout: Pin<Box<Sleep>>,
    last_timeout: LastTimeout,
}

impl Drop for Attempt {
    fn drop(&mut self) {
        let deadline = self.timeout.deadline();
        if deadline <= Instant::now() {
            let last_timeout = self.last_timeout.lock();
            *last_timeout.unwrap_or_else(PoisonError::into_inner) = Some(deadline);
        }
    }
}

pub(crate) struct BufferedWrites<T> {
    inner: T,
    buf: Vec<u8>,
    written: usize,
    deferred: bool,
    attempt: Option<Attempt>,
}

impl<T> BufferedWrites<T> {
    fn new(inner: T) -> Self {
        Self {
            inner,
            buf: Vec::with_capacity(2 * FLUSH_AT),
            written: 0,
            deferred: false,
            attempt: None,
        }
    }
}

impl<T: AsyncWrite + Unpin> BufferedWrites<T> {
    fn poll_drain(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while self.written < self.buf.len() {
            let n = ready!(Pin::new(&mut self.inner).poll_write(cx, &self.buf[self.written..]))?;
            if n == 0 {
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
            }
            self.written += n;
        }
        self.buf.clear();
        self.written = 0;
        Poll::Ready(Ok(()))
    }
}

impl<T: AsyncRead + AsyncWrite + Unpin> AsyncRead for BufferedWrites<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = &mut *self;
        if !this.buf.is_empty()
            && let Poll::Ready(Err(error)) = this.poll_drain(cx)
        {
            return Poll::Ready(Err(error));
        }
        let mut read = Pin::new(&mut this.inner).poll_read(cx, buf);
        if read.is_pending()
            && let Some(attempt) = &mut this.attempt
        {
            ready!(attempt.timeout.as_mut().poll(cx));
            read = Poll::Ready(Err(no_answer()));
        }
        if read.is_ready() {
            this.attempt = None;
        }
        read
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for BufferedWrites<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.poll_write_vectored(cx, &[IoSlice::new(data)])
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        slices: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        if this.buf.len() >= FLUSH_AT {
            ready!(this.poll_drain(cx))?;
        }
        let total: usize = slices.iter().map(|slice| slice.len()).sum();
        if this.buf.is_empty() && total >= FLUSH_AT {
            return Pin::new(&mut this.inner).poll_write_vectored(cx, slices);
        }
        for slice in slices {
            this.buf.extend_from_slice(slice);
        }
        this.deferred = false;
        Poll::Ready(Ok(total))
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = &mut *self;
        if !this.deferred && !this.buf.is_empty() && this.buf.len() < FLUSH_AT {
            this.deferred = true;
            cx.waker().wake_by_ref();
            return Poll::Ready(Ok(()));
        }
        ready!(this.poll_drain(cx))?;
        this.deferred = false;
        Pin::new(&mut this.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = &mut *self;
        ready!(this.poll_drain(cx))?;
        Pin::new(&mut this.inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use hyper_util::client::legacy::connect::dns::{GaiResolver, Name};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tower::ServiceExt;

    use super::*;

    #[derive(Default)]
    struct Recorder {
        data: Vec<u8>,
        writes: Arc<AtomicUsize>,
    }

    impl AsyncWrite for Recorder {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            data: &[u8],
        ) -> Poll<io::Result<usize>> {
            self.writes.fetch_add(1, Ordering::Relaxed);
            self.data.extend_from_slice(data);
            Poll::Ready(Ok(data.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    impl AsyncRead for Recorder {
        fn poll_read(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            _: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Poll::Pending
        }
    }

    fn pattern(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i % 251) as u8).collect()
    }

    #[tokio::test]
    async fn small_writes_coalesce() {
        let writes = Arc::new(AtomicUsize::new(0));
        let mut io = BufferedWrites::new(Recorder {
            writes: writes.clone(),
            ..Recorder::default()
        });
        let frame = pattern(16 << 10);
        let mut expected = Vec::new();
        for _ in 0..64 {
            io.write_all(&frame).await.unwrap();
            io.flush().await.unwrap();
            expected.extend_from_slice(&frame);
        }
        io.flush().await.unwrap();
        assert_eq!(io.inner.data, expected);
        assert!(writes.load(Ordering::Relaxed) <= 8);
    }

    #[tokio::test]
    async fn second_flush_sends_buffer() {
        let mut io = BufferedWrites::new(Recorder::default());
        io.write_all(b"ping").await.unwrap();
        io.flush().await.unwrap();
        assert_eq!(io.inner.data, [] as [u8; 0]);
        io.flush().await.unwrap();
        assert_eq!(io.inner.data, b"ping");
    }

    #[test]
    fn read_sends_deferred_flush() {
        let mut io = BufferedWrites::new(Recorder::default());
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let written = Pin::new(&mut io).poll_write(&mut cx, b"client hello");
        assert!(matches!(written, Poll::Ready(Ok(12))));
        assert!(Pin::new(&mut io).poll_flush(&mut cx).is_ready());
        assert_eq!(io.inner.data, [] as [u8; 0]);
        let mut space = [0u8; 16];
        let mut buf = ReadBuf::new(&mut space);
        assert!(Pin::new(&mut io).poll_read(&mut cx, &mut buf).is_pending());
        assert_eq!(io.inner.data, b"client hello");
    }

    #[tokio::test]
    async fn skips_silent_address() {
        let good = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = good.local_addr().unwrap().port();
        let silent = std::net::SocketAddr::from(([127, 0, 0, 2], port));
        let probe = tokio::time::timeout(Duration::from_millis(200), TcpStream::connect(silent));
        if probe.await.is_ok() {
            return;
        }
        let addrs = vec![silent, good.local_addr().unwrap()];
        let resolver = tower::service_fn(move |_: Name| {
            let addrs = addrs.clone();
            async move { Ok::<_, io::Error>(addrs.into_iter()) }
        });
        let uri: Uri = format!("http://mosaicod.test:{port}").parse().unwrap();
        let connecting = connector(resolver, Some(Duration::from_millis(400))).oneshot(uri);
        let connected = tokio::time::timeout(Duration::from_secs(1), connecting).await;
        assert!(matches!(connected, Ok(Ok(_))));
    }

    #[tokio::test]
    async fn first_answer_ends_timeout() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri: Uri = format!("http://{}", listener.local_addr().unwrap())
            .parse()
            .unwrap();
        let timeout = Duration::from_millis(250);
        for answers in [false, true] {
            let connector = connector(GaiResolver::new(), Some(timeout));
            let mut client = connector.oneshot(uri.clone()).await.unwrap().into_inner();
            let (mut server, _) = listener.accept().await.unwrap();
            if answers {
                server.write_all(b"a").await.unwrap();
                client.read_u8().await.unwrap();
            }
            let read = tokio::time::timeout(3 * timeout, client.read_u8()).await;
            let failed = matches!(read, Ok(Err(error)) if error.kind() == io::ErrorKind::TimedOut);
            assert_eq!(failed, !answers);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn timeout_shared_briefly() {
        let resolver = tower::service_fn(|_: Name| {
            std::future::pending::<io::Result<std::vec::IntoIter<std::net::SocketAddr>>>()
        });
        let timeout = Duration::from_secs(5);
        let connector = connector(resolver, Some(timeout));
        let connect = |timeout| {
            let connecting = connector
                .clone()
                .oneshot(Uri::from_static("http://mosaicod.test:1"));
            tokio::time::timeout(timeout, connecting)
        };
        assert!(connect(timeout).await.is_err());
        let error = connect(timeout).await.unwrap().err().unwrap();
        assert_eq!(error.to_string(), "the server did not answer");
        tokio::time::sleep(CONNECT_RETRY).await;
        assert!(
            connect(2 * timeout).await.is_err(),
            "no new attempt was made"
        );
        assert!(connect(timeout).await.is_err(), "an old timeout was shared");
    }

    #[tokio::test]
    async fn refusal_not_shared() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let uri: Uri = format!("http://{addr}").parse().unwrap();
        let connector = connector(GaiResolver::new(), Some(Duration::from_secs(5)));
        assert!(connector.clone().oneshot(uri.clone()).await.is_err());
        let _listener = tokio::net::TcpListener::bind(addr).await.unwrap();
        assert!(connector.oneshot(uri).await.is_ok());
    }

    #[tokio::test]
    async fn large_writes_skip_buffer() {
        let mut io = BufferedWrites::new(Recorder::default());
        let large = pattern(FLUSH_AT + 1);
        io.write_all(b"head").await.unwrap();
        io.write_all(&large).await.unwrap();
        io.write_all(b"tail").await.unwrap();
        io.shutdown().await.unwrap();
        let mut expected = b"head".to_vec();
        expected.extend_from_slice(&large);
        expected.extend_from_slice(b"tail");
        assert_eq!(io.inner.data, expected);
    }
}
