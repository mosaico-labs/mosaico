//! The streamer that reads one topic as Arrow batches, used by all the others, and the handle that
//! closes a stream from another task or thread.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::RecordBatch;
use arrow_schema::{Schema, SchemaRef};
use futures::Stream;
use futures::future::BoxFuture;

use crate::error::Result;
use crate::read::batch_reader::BatchReader;
use crate::scope::{self, Token};
use crate::time::Timestamp;

/// A handle that closes a stream from anywhere, such as another task or thread.
///
/// Get one from [`TopicBatchStreamer::close_handle`], [`TopicDataStreamer::close_handle`],
/// [`SequenceWindowStreamer::close_handles`] or [`SequenceDataStreamer::close_handles`]. It
/// can be cloned and sent to other threads, and it does not keep the stream alive.
///
/// [`TopicDataStreamer::close_handle`]: crate::TopicDataStreamer::close_handle
/// [`SequenceWindowStreamer::close_handles`]: crate::SequenceWindowStreamer::close_handles
/// [`SequenceDataStreamer::close_handles`]: crate::SequenceDataStreamer::close_handles
#[derive(Clone)]
pub struct CloseHandle {
    token: Arc<Token>,
    linked: Arc<[Arc<Token>]>,
}

impl std::fmt::Debug for CloseHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CloseHandle")
            .field("closed", &self.is_closed())
            .finish()
    }
}

impl CloseHandle {
    pub(crate) fn new(token: Arc<Token>) -> Self {
        Self::linked(token, Vec::new())
    }

    pub(crate) fn linked(token: Arc<Token>, linked: Vec<Arc<Token>>) -> Self {
        Self {
            token,
            linked: linked.into(),
        }
    }

    /// Returns whether the stream is closed.
    ///
    /// A stream is closed by its `close` method, by a close handle, by an error, or when a
    /// handler it was opened from, or the client, is closed. A stream that reached the end of
    /// its data is not closed.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.token.is_closed()
    }

    /// Closes the stream.
    ///
    /// A call waiting for data on the stream wakes up and fails with
    /// [`ErrorKind::Closed`](crate::ErrorKind::Closed), and so do later calls. For the handles
    /// of a merged read, [`SequenceWindowStreamer::close_handles`] tells what each one closes.
    ///
    /// [`SequenceWindowStreamer::close_handles`]: crate::SequenceWindowStreamer::close_handles
    pub fn close(&self) {
        self.token.close();
        self.linked.iter().for_each(|token| token.close());
    }

    #[doc(hidden)]
    pub fn any_closed(handles: &[CloseHandle], checked: &AtomicU64) -> bool {
        let closes = scope::closes();
        if checked.load(Ordering::Acquire) == closes {
            return false;
        }
        if handles.iter().any(CloseHandle::is_closed) {
            return true;
        }
        checked.store(closes, Ordering::Release);
        false
    }
}

pub(crate) fn until_error<S, T, F>(
    state: S,
    next: F,
) -> impl Stream<Item = Result<T>> + Send + 'static
where
    S: Send + 'static,
    T: Send + 'static,
    F: for<'a> FnMut(&'a mut S) -> BoxFuture<'a, Result<Option<T>>> + Send + 'static,
{
    futures::stream::unfold(Some((state, next)), |held| async move {
        let (mut state, mut next) = held?;
        match next(&mut state).await {
            Ok(Some(item)) => Some((Ok(item), Some((state, next)))),
            Ok(None) => None,
            Err(error) => Some((Err(error), None)),
        }
    })
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct ReadInfo {
    pub(crate) msg_count: u64,
    pub(crate) timestamp_ns_min: Option<Timestamp>,
    pub(crate) timestamp_ns_max: Option<Timestamp>,
}

/// A stream of the Arrow record batches of one topic, in timestamp order.
///
/// Opened by [`TopicHandler::get_batch_streamer`] or, one for each topic, by
/// [`SequenceHandler::get_batch_streamers`]. Each batch holds the `timestamp_ns` column, then
/// the fields of the ontology of the topic; the schema is known before the first batch
/// arrives. Read the batches with [`Self::next_batch`], or turn the streamer into a
/// [`Stream`] with [`Self::into_stream`].
///
/// The streamer reads ahead in the background: it decodes one batch before it is asked for,
/// and the server sends at most one read window beyond that, then waits for the stream to be
/// read. The read window is an amount of data in bytes, not a time range: the client chooses
/// it, smaller when several topics are read at once, and [`ConnectOptions::read_window_size`]
/// sets it for every stream instead.
///
/// At the end of the data, [`Self::next_batch`] returns `Ok(None)`, and again at later calls.
/// The stream is closed after an error, by [`Self::close`] or a [`CloseHandle`] of the stream,
/// and when one of these is closed: its topic handler, the sequence handler that gave that
/// topic handler or opened the stream, or the client. Later calls to [`Self::next_batch`] then
/// fail with [`ErrorKind::Closed`]. Dropping the streamer also stops the read.
///
/// [`TopicHandler::get_batch_streamer`]: crate::TopicHandler::get_batch_streamer
/// [`SequenceHandler::get_batch_streamers`]: crate::SequenceHandler::get_batch_streamers
/// [`ConnectOptions::read_window_size`]: crate::ConnectOptions::read_window_size()
/// [`ErrorKind::Closed`]: crate::ErrorKind::Closed
pub struct TopicBatchStreamer {
    schema: SchemaRef,
    source: Option<BatchReader>,
    info: ReadInfo,
    token: Arc<Token>,
}

impl std::fmt::Debug for TopicBatchStreamer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TopicBatchStreamer")
            .field("msg_count", &self.msg_count())
            .field("closed", &self.token.is_closed())
            .finish_non_exhaustive()
    }
}

impl TopicBatchStreamer {
    pub(crate) fn single(reader: BatchReader, info: ReadInfo, token: Arc<Token>) -> Self {
        Self {
            schema: reader.schema().clone(),
            source: Some(reader),
            info,
            token,
        }
    }

    pub(crate) fn empty(token: Arc<Token>) -> Self {
        Self {
            schema: Arc::new(Schema::empty()),
            source: None,
            info: ReadInfo::default(),
            token,
        }
    }

    /// Returns a handle that closes this stream from another task or thread.
    ///
    /// Closing through the handle also wakes up a call to [`Self::next_batch`] that is waiting
    /// for data.
    #[must_use]
    pub fn close_handle(&self) -> CloseHandle {
        CloseHandle::new(self.token.clone())
    }

    pub(crate) fn token(&self) -> &Arc<Token> {
        &self.token
    }

    /// Returns the Arrow schema of the batches.
    ///
    /// The schema has no fields when the stream has nothing to read from the server: for a
    /// topic with no data and, in a read of several topics, for a topic still being written or
    /// with no rows in the time range.
    #[must_use]
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Returns the number of rows that the stream reads: of the whole topic, or of the time
    /// range.
    #[must_use]
    pub fn msg_count(&self) -> u64 {
        self.info.msg_count
    }

    /// Returns the lowest timestamp that the stream reads, or `None` when it reads no rows.
    #[must_use]
    pub fn timestamp_ns_min(&self) -> Option<Timestamp> {
        self.info.timestamp_ns_min
    }

    /// Returns the highest timestamp that the stream reads, or `None` when it reads no rows.
    #[must_use]
    pub fn timestamp_ns_max(&self) -> Option<Timestamp> {
        self.info.timestamp_ns_max
    }

    pub(crate) fn info(&self) -> ReadInfo {
        self.info
    }

    /// Returns the next batch, or `Ok(None)` at the end of the stream.
    ///
    /// Waits until the batch arrives. Batches are never empty. After the end, later calls
    /// return `Ok(None)` again. The call is cancel safe: if its future is dropped before it
    /// completes, no batch is lost, and the next call goes on with the stream.
    ///
    /// # Errors
    ///
    /// - [`ErrorKind::Closed`](crate::ErrorKind::Closed) if the stream is closed, also while the
    ///   call waits.
    /// - Any error of the server or the connection while reading, such as
    ///   [`ErrorKind::Stream`](crate::ErrorKind::Stream); the stream is then closed.
    pub async fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        self.ensure_open()?;
        let Some(source) = self.source.as_mut() else {
            return Ok(None);
        };
        let item = source.next_batch().await;
        match &item {
            Ok(Some(_)) => {}
            Ok(None) => {
                self.source = None;
                self.ensure_open()?;
            }
            Err(_) => self.close(),
        }
        item
    }

    /// Turns the streamer into a [`Stream`] of batches.
    ///
    /// The stream ends at the end of the data or after its first error. It can feed
    /// [`TopicWriter::push_stream`] to copy the topic. Take a [`Self::close_handle`] first to
    /// close it from elsewhere.
    ///
    /// [`TopicWriter::push_stream`]: crate::TopicWriter::push_stream
    pub fn into_stream(self) -> impl Stream<Item = Result<RecordBatch>> + Send + 'static {
        until_error(self, |streamer| Box::pin(streamer.next_batch()))
    }

    /// Closes the stream and stops its read.
    ///
    /// Later calls to [`Self::next_batch`] fail with
    /// [`ErrorKind::Closed`](crate::ErrorKind::Closed). Other streams, even of the same topic,
    /// are not affected.
    pub fn close(&mut self) {
        self.token.close();
        self.source = None;
    }

    pub(crate) fn is_finished(&self) -> bool {
        self.source.is_none()
    }

    pub(crate) fn ensure_open(&self) -> Result<()> {
        if self.token.is_closed() {
            return Err(self.token.closed("stream"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use arrow_array::Int64Array;
    use arrow_schema::{DataType, Field};
    use futures::{StreamExt, TryStreamExt};

    use super::*;
    use crate::error::ErrorKind;
    use crate::read::batch_reader::testing::{Tail, streamer};

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new(
            "timestamp_ns",
            DataType::Int64,
            false,
        )]))
    }

    fn batch(values: &[i64]) -> RecordBatch {
        RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(values.to_vec()))]).unwrap()
    }

    #[test]
    fn any_closed_sees_close() {
        let scope = crate::scope::Scope::root();
        let handles = vec![
            CloseHandle::new(scope.token()),
            CloseHandle::new(scope.token()),
        ];
        let checked = AtomicU64::new(u64::MAX);
        assert!(!CloseHandle::any_closed(&handles, &checked));
        assert!(!CloseHandle::any_closed(&handles, &checked));
        handles[1].close();
        assert!(CloseHandle::any_closed(&handles, &checked));
    }

    #[tokio::test]
    async fn end_repeats() {
        let mut stream = streamer(schema(), vec![batch(&[1, 2]), batch(&[3])], Tail::End).await;
        assert_eq!(stream.next_batch().await.unwrap().unwrap().num_rows(), 2);
        assert_eq!(stream.next_batch().await.unwrap().unwrap().num_rows(), 1);
        assert!(stream.next_batch().await.unwrap().is_none());
        assert!(stream.next_batch().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn error_then_closed() {
        let mut stream = streamer(schema(), vec![batch(&[1])], Tail::Fail).await;
        assert!(stream.next_batch().await.unwrap().is_some());
        let failed = stream.next_batch().await.unwrap_err();
        assert_eq!(failed.kind(), ErrorKind::Stream);
        let closed = stream.next_batch().await.unwrap_err();
        assert_eq!(closed.kind(), ErrorKind::Closed);
    }

    fn push_input<S, E>(stream: S) -> S
    where
        S: futures::Stream<Item = std::result::Result<RecordBatch, E>> + Send + 'static,
        E: std::error::Error + Send + Sync + 'static,
    {
        stream
    }

    #[tokio::test]
    async fn stream_yields_batches() {
        let stream = streamer(schema(), vec![batch(&[1, 2]), batch(&[3])], Tail::End).await;
        let rows: Vec<usize> = push_input(stream.into_stream())
            .map_ok(|b| b.num_rows())
            .try_collect()
            .await
            .unwrap();
        assert_eq!(rows, [2, 1]);
    }

    #[tokio::test]
    async fn stream_ends_after_error() {
        let stream = streamer(schema(), vec![batch(&[1])], Tail::Fail).await;
        let items: Vec<_> = stream.into_stream().collect().await;
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].as_ref().unwrap().num_rows(), 1);
        assert_eq!(items[1].as_ref().unwrap_err().kind(), ErrorKind::Stream);
    }

    #[tokio::test]
    async fn close_stops_wait() {
        let mut stream = streamer(schema(), Vec::new(), Tail::Hang).await;
        let handle = stream.close_handle();
        let waiting = tokio::spawn(async move { stream.next_batch().await.map(|b| b.is_some()) });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!waiting.is_finished());
        handle.close();
        let ended = tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ended.unwrap_err().kind(), ErrorKind::Closed);
        assert!(handle.is_closed());
    }
}
