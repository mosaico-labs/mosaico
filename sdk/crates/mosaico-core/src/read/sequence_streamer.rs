//! The streamers that read several topics merged by timestamp, as windows of Arrow batches or one
//! row at a time.

use std::any::{Any, TypeId};
use std::sync::{Arc, OnceLock};

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::SchemaRef;
use futures::Stream;

use crate::error::{Error, ErrorKind, Result};
use crate::ontology::Ontology;
use crate::read::merge_reader::{MergeReader, MergeWindow};
use crate::read::streamer::{CloseHandle, ReadInfo, TopicBatchStreamer, until_error};
use crate::read::topic::TopicHandler;
use crate::scope::Token;
use crate::time::Timestamp;

type Columns = Box<dyn Any + Send + Sync>;

enum Cached {
    Ready(TypeId, Columns),
    Failed(TypeId, ErrorKind, String),
}

struct Current {
    batch: RecordBatch,
    timestamps: Int64Array,
    row: usize,
    columns: OnceLock<Cached>,
}

/// A read of several topics of a sequence, merged in timestamp order, as windows of Arrow
/// batches.
///
/// Opened by [`SequenceHandler::get_window_streamer`] or
/// [`SequenceHandler::get_window_streamer_for`]. Each [`MergeWindow`] holds the batches that
/// arrived since the previous window and the timestamp order of the next rows, which can point
/// into batches of earlier windows. The streamer builds no rows, which suits callers that work
/// on columns. [`SequenceDataStreamer`] gives the same rows one at a time.
///
/// The topics are indexed in the order they were given, or in the order of
/// [`SequenceHandler::topics`] when none was given, and rows with equal timestamps follow
/// that order. A topic with nothing to read, because it has no data, is still being written
/// or has no rows in the time range, gives no rows and adds nothing to the counts and time
/// bounds.
///
/// Each topic is read by its own stream. The streams open together and read ahead in the
/// background as a [`TopicBatchStreamer`] does, each by one batch and at most one read window
/// of bytes, which shrinks as the number of topics grows; [`ConnectOptions::read_window_size`]
/// sets one window for every stream instead.
///
/// At the end of the data, [`Self::next_window`] returns `Ok(None)`, and again at later
/// calls. An error in any topic closes the whole read. The read is also closed by
/// [`Self::close`], by any of its [`Self::close_handles`], and by a close of the sequence
/// handler it was opened from, of the handler of one of its topics or of the client: later
/// calls to [`Self::next_window`] then fail with [`ErrorKind::Closed`]. Dropping the streamer
/// also stops the read.
///
/// [`SequenceHandler::get_window_streamer`]: crate::SequenceHandler::get_window_streamer
/// [`SequenceHandler::get_window_streamer_for`]: crate::SequenceHandler::get_window_streamer_for
/// [`SequenceHandler::topics`]: crate::SequenceHandler::topics
/// [`ConnectOptions::read_window_size`]: crate::ConnectOptions::read_window_size()
pub struct SequenceWindowStreamer {
    topics: Vec<TopicHandler>,
    reader: MergeReader,
    info: ReadInfo,
}

impl std::fmt::Debug for SequenceWindowStreamer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let topics: Vec<String> = self.topics.iter().map(TopicHandler::locator).collect();
        f.debug_struct("SequenceWindowStreamer")
            .field("topics", &topics)
            .field("msg_count", &self.msg_count())
            .finish_non_exhaustive()
    }
}

impl SequenceWindowStreamer {
    pub(crate) fn new(
        topics: Vec<TopicHandler>,
        streams: Vec<TopicBatchStreamer>,
        window_rows: usize,
        token: Arc<Token>,
    ) -> Result<Self> {
        let infos: Vec<ReadInfo> = streams
            .iter()
            .map(super::streamer::TopicBatchStreamer::info)
            .collect();
        let info = ReadInfo {
            msg_count: infos.iter().map(|i| i.msg_count).sum(),
            timestamp_ns_min: infos.iter().filter_map(|i| i.timestamp_ns_min).min(),
            timestamp_ns_max: infos.iter().filter_map(|i| i.timestamp_ns_max).max(),
        };
        let labels = topics
            .iter()
            .map(super::topic::TopicHandler::locator)
            .collect();
        Ok(Self {
            reader: MergeReader::with_token(streams, window_rows, token)?.labeled(labels),
            topics,
            info,
        })
    }

    /// Returns the handlers of the topics of the read, in the order of the topic indexes of
    /// the windows.
    #[must_use]
    pub fn topics(&self) -> &[TopicHandler] {
        &self.topics
    }

    /// Returns the Arrow schema of the batches of each topic, in the order of [`Self::topics`].
    ///
    /// The schema of a topic with nothing to read has no fields.
    #[must_use]
    pub fn schemas(&self) -> Vec<SchemaRef> {
        self.reader.schemas()
    }

    /// Returns handles that close this read from another task or thread.
    ///
    /// The first handle closes the read and the streams of all its topics at once. Each other
    /// handle, one for each topic in the order of [`Self::topics`], closes the stream of its
    /// topic, which stops the whole read: the read closes its other streams at its next call,
    /// or at once if a call is waiting for data. Either way, a waiting call wakes up and fails
    /// with [`ErrorKind::Closed`], and so do later calls. The read is closed as soon as any of
    /// its handles is, so check them all with [`CloseHandle::is_closed`] to know.
    #[must_use]
    pub fn close_handles(&self) -> Vec<CloseHandle> {
        self.reader.close_handles()
    }

    /// Returns the number of rows that the read gives, over all its topics.
    #[must_use]
    pub fn msg_count(&self) -> u64 {
        self.info.msg_count
    }

    /// Returns the lowest timestamp that the read gives, or `None` when it gives no rows.
    #[must_use]
    pub fn timestamp_ns_min(&self) -> Option<Timestamp> {
        self.info.timestamp_ns_min
    }

    /// Returns the highest timestamp that the read gives, or `None` when it gives no rows.
    #[must_use]
    pub fn timestamp_ns_max(&self) -> Option<Timestamp> {
        self.info.timestamp_ns_max
    }

    /// Returns the next window, or `Ok(None)` at the end of the read.
    ///
    /// Waits until each topic that has used up its batch has a new one or has ended. After the
    /// end, later calls return `Ok(None)` again. The call is cancel safe: if its future is
    /// dropped before it completes, no data is lost, and the next call goes on with the read.
    ///
    /// # Errors
    ///
    /// - [`ErrorKind::Closed`] if the read is closed, also while the call waits.
    /// - [`ErrorKind::Schema`] if a batch has no `Int64` `timestamp_ns` column, or has nulls in
    ///   it.
    /// - Any error of the server or the connection while reading a topic.
    ///
    /// Every error closes the read, and every error but [`ErrorKind::Closed`] names its topic.
    pub async fn next_window(&mut self) -> Result<Option<MergeWindow>> {
        self.reader.next_window().await
    }

    /// Turns the streamer into a [`Stream`] of windows.
    ///
    /// The stream ends at the end of the data or after its first error. Take
    /// [`Self::close_handles`] first to close it from elsewhere.
    pub fn into_stream(self) -> impl Stream<Item = Result<MergeWindow>> + Send + 'static {
        until_error(self, |streamer| Box::pin(streamer.next_window()))
    }

    /// Closes the read and the streams of all its topics.
    ///
    /// Later calls to [`Self::next_window`] fail with [`ErrorKind::Closed`].
    pub fn close(&mut self) {
        self.reader.close();
    }

    fn ensure_open(&mut self) -> Result<()> {
        self.reader.ensure_open()
    }
}

/// A read of several topics of a sequence, merged into one stream of rows in timestamp order.
///
/// Opened by [`SequenceHandler::get_data_streamer`] or
/// [`SequenceHandler::get_data_streamer_for`]. Each call to [`Self::next`] returns a
/// [`RowRef`]: the timestamp of the row, the handler of its topic and its place in an Arrow
/// batch, with a typed view from [`RowRef::view`]. Rows with equal timestamps follow the
/// order of [`Self::topics`], and the rows of one topic keep their order.
///
/// It reads the topics as a [`SequenceWindowStreamer`] does, with the same counts, time
/// bounds, read-ahead limits and closing rules.
///
/// [`SequenceHandler::get_data_streamer`]: crate::SequenceHandler::get_data_streamer
/// [`SequenceHandler::get_data_streamer_for`]: crate::SequenceHandler::get_data_streamer_for
pub struct SequenceDataStreamer {
    windows: SequenceWindowStreamer,
    current: Vec<Option<Current>>,
    order: Vec<u16>,
    position: usize,
}

impl std::fmt::Debug for SequenceDataStreamer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SequenceDataStreamer")
            .field("windows", &self.windows)
            .finish_non_exhaustive()
    }
}

impl SequenceDataStreamer {
    #[cfg(test)]
    pub(crate) fn new(topics: Vec<TopicHandler>, streams: Vec<TopicBatchStreamer>) -> Result<Self> {
        Self::with_window(topics, streams, crate::read::merge_reader::WINDOW_ROWS)
    }

    #[cfg(test)]
    fn with_window(
        topics: Vec<TopicHandler>,
        streams: Vec<TopicBatchStreamer>,
        window_rows: usize,
    ) -> Result<Self> {
        Ok(Self::from_windows(SequenceWindowStreamer::new(
            topics,
            streams,
            window_rows,
            crate::scope::Scope::root().token(),
        )?))
    }

    pub(crate) fn from_windows(windows: SequenceWindowStreamer) -> Self {
        let current = windows.topics.iter().map(|_| None).collect();
        Self {
            windows,
            current,
            order: Vec::new(),
            position: 0,
        }
    }

    /// Returns the handlers of the topics of the read, in the order that rows with equal
    /// timestamps follow.
    #[must_use]
    pub fn topics(&self) -> &[TopicHandler] {
        self.windows.topics()
    }

    /// Returns the number of rows that the read gives, over all its topics.
    #[must_use]
    pub fn msg_count(&self) -> u64 {
        self.windows.msg_count()
    }

    /// Returns the lowest timestamp that the read gives, or `None` when it gives no rows.
    #[must_use]
    pub fn timestamp_ns_min(&self) -> Option<Timestamp> {
        self.windows.timestamp_ns_min()
    }

    /// Returns the highest timestamp that the read gives, or `None` when it gives no rows.
    #[must_use]
    pub fn timestamp_ns_max(&self) -> Option<Timestamp> {
        self.windows.timestamp_ns_max()
    }

    /// Returns handles that close this read from another task or thread.
    ///
    /// They work as the handles of [`SequenceWindowStreamer::close_handles`].
    #[must_use]
    pub fn close_handles(&self) -> Vec<CloseHandle> {
        self.windows.close_handles()
    }

    /// Returns the next row, or `Ok(None)` at the end of the read.
    ///
    /// Waits for data when the rows already received are used up. The row borrows the streamer
    /// until it is dropped. After the end, later calls return `Ok(None)` again. The call is
    /// cancel safe: if its future is dropped before it completes, no row is lost, and the next
    /// call goes on with the read.
    ///
    /// # Errors
    ///
    /// Fails as [`SequenceWindowStreamer::next_window`] does.
    #[allow(
        clippy::missing_panics_doc,
        reason = "the topic of the row is checked to have a batch just before the expect"
    )]
    pub async fn next(&mut self) -> Result<Option<RowRef<'_>>> {
        if !self.ready().await? {
            return Ok(None);
        }
        let topic = usize::from(self.order[self.position]);
        self.position += 1;
        if self.current[topic].is_none() {
            self.close();
            return Err(no_batch());
        }
        let current = self.current[topic].as_mut().expect("checked above");
        let row = current.row;
        current.row += 1;
        let current = &*current;
        Ok(Some(RowRef {
            timestamp_ns: Timestamp::from_ns(current.timestamps.value(row)),
            topic: &self.windows.topics[topic],
            current,
            row,
        }))
    }

    /// Returns the timestamp of the next row without consuming the row, or `Ok(None)` at the
    /// end of the read.
    ///
    /// # Errors
    ///
    /// Fails as [`Self::next`] does.
    pub async fn next_timestamp(&mut self) -> Result<Option<Timestamp>> {
        if !self.ready().await? {
            return Ok(None);
        }
        let topic = usize::from(self.order[self.position]);
        if let Some(c) = self.current[topic].as_ref() {
            Ok(Some(Timestamp::from_ns(c.timestamps.value(c.row))))
        } else {
            self.close();
            Err(no_batch())
        }
    }

    /// Closes the read and the streams of all its topics.
    ///
    /// Later calls to [`Self::next`] fail with [`ErrorKind::Closed`].
    pub fn close(&mut self) {
        self.windows.close();
        self.clear();
    }

    async fn ready(&mut self) -> Result<bool> {
        if let Err(e) = self.windows.ensure_open() {
            self.clear();
            return Err(e);
        }
        if self.position < self.order.len() {
            return Ok(true);
        }
        let window = match self.windows.next_window().await {
            Ok(Some(window)) => window,
            Ok(None) => {
                self.clear();
                return Ok(false);
            }
            Err(e) => {
                self.clear();
                return Err(e);
            }
        };
        for b in window.batches {
            self.current[usize::from(b.topic)] = Some(Current {
                timestamps: b.timestamps,
                batch: b.batch,
                row: 0,
                columns: OnceLock::new(),
            });
        }
        self.order = window.order;
        self.position = 0;
        Ok(!self.order.is_empty())
    }

    fn clear(&mut self) {
        self.order = Vec::new();
        self.position = 0;
        self.current.iter_mut().for_each(|c| *c = None);
    }
}

/// A row of a [`SequenceDataStreamer`]: its timestamp, its topic and its place in an Arrow
/// batch.
///
/// [`Self::view`] reads the row as an [`Ontology`] type. The row borrows the streamer, so drop
/// it before the next call to [`SequenceDataStreamer::next`]; clone the batch or the topic
/// handler to keep them longer.
pub struct RowRef<'a> {
    /// The timestamp of the row.
    pub timestamp_ns: Timestamp,
    topic: &'a TopicHandler,
    current: &'a Current,
    row: usize,
}

impl std::fmt::Debug for RowRef<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RowRef")
            .field("timestamp_ns", &self.timestamp_ns)
            .field("topic", &self.topic.locator())
            .field("row", &self.row)
            .finish_non_exhaustive()
    }
}

impl<'a> RowRef<'a> {
    /// Returns the handler of the topic of the row, the same for every row of the topic.
    #[must_use]
    pub fn topic(&self) -> &'a TopicHandler {
        self.topic
    }

    /// Returns the Arrow record batch that holds the row, with the `timestamp_ns` column.
    #[must_use]
    pub fn batch(&self) -> &'a RecordBatch {
        &self.current.batch
    }

    /// Returns the index of the row in [`Self::batch`].
    #[must_use]
    pub fn row(&self) -> usize {
        self.row
    }

    /// Returns a view of the row as `T`, or `Ok(None)` if the topic holds another ontology.
    ///
    /// The view is made only when the ontology tag of the topic equals [`Ontology::TAG`] of
    /// `T`. The batch of the row is checked against `T` at the first call for one of its rows;
    /// later calls for rows of the same batch reuse the result, a failure included. A failure
    /// is an error of this batch only: the read goes on.
    ///
    /// # Errors
    ///
    /// - [`ErrorKind::Schema`] if the batch does not match `T`; the message names the topic.
    /// - [`ErrorKind::InvalidArgument`] if rows of the same batch were already read as another
    ///   type with the same tag.
    pub fn view<T: Ontology>(&self) -> Result<Option<T::View<'a>>> {
        if self.topic.ontology_tag() != T::TAG {
            return Ok(None);
        }
        let current: &'a Current = self.current;
        let id = TypeId::of::<T>();
        let cached = current
            .columns
            .get_or_init(|| match T::columns(&current.batch) {
                Ok(columns) => Cached::Ready(id, Box::new(columns)),
                Err(e) => {
                    let e = e.in_topic(&self.topic.locator());
                    Cached::Failed(id, e.kind(), e.to_string())
                }
            });
        let columns = match cached {
            Cached::Ready(ready, columns) if *ready == id => columns.downcast_ref::<T::Columns>(),
            Cached::Failed(failed, kind, message) if *failed == id => {
                return Err(Error::new(*kind, message.clone()));
            }
            _ => None,
        };
        let columns = columns.ok_or_else(|| {
            Error::new(
                ErrorKind::InvalidArgument,
                format!(
                    "topic '{}' was already read as another type with tag '{}'",
                    self.topic.locator(),
                    T::TAG
                ),
            )
        })?;
        Ok(Some(T::view(columns, self.row)))
    }
}

fn no_batch() -> Error {
    Error::new(ErrorKind::Protocol, "merge row without a batch")
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    use arrow_schema::{DataType, Field, Schema, SchemaRef};
    use futures::TryStreamExt;

    use super::*;
    use crate::comm::connection::Connection;
    use crate::read::batch_reader::testing::{Tail, delayed, streamer_with};
    use crate::scope::Scope;

    struct Value;

    impl Ontology for Value {
        const TAG: &'static str = "Value";
        type Columns = Int64Array;
        type View<'a> = i64;

        fn columns(batch: &RecordBatch) -> Result<Int64Array> {
            batch
                .column_by_name("value")
                .and_then(|c| c.as_primitive_opt::<Int64Type>())
                .cloned()
                .ok_or_else(|| Error::schema("missing field value"))
        }

        fn view(columns: &Int64Array, row: usize) -> i64 {
            columns.value(row)
        }

        fn from_view(_: &i64) -> Result<Self> {
            Ok(Value)
        }
    }

    struct Same;

    impl Ontology for Same {
        const TAG: &'static str = "Value";
        type Columns = Int64Array;
        type View<'a> = i64;

        fn columns(batch: &RecordBatch) -> Result<Int64Array> {
            Value::columns(batch)
        }

        fn view(columns: &Int64Array, row: usize) -> i64 {
            columns.value(row)
        }

        fn from_view(_: &i64) -> Result<Self> {
            Ok(Same)
        }
    }

    struct Twin;

    impl Ontology for Twin {
        const TAG: &'static str = "Value";
        type Columns = ();
        type View<'a> = ();

        fn columns(_: &RecordBatch) -> Result<()> {
            Ok(())
        }

        fn view((): &(), _: usize) {}

        fn from_view((): &()) -> Result<Self> {
            Ok(Twin)
        }
    }

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("timestamp_ns", DataType::Int64, false),
            Field::new("value", DataType::Int64, false),
        ]))
    }

    fn batch(timestamps: &[i64]) -> RecordBatch {
        let values = Int64Array::from_iter_values(timestamps.iter().map(|t| t * 10));
        RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from(timestamps.to_vec())),
                Arc::new(values),
            ],
        )
        .unwrap()
    }

    struct Topic {
        name: &'static str,
        tag: &'static str,
        batches: Vec<&'static [i64]>,
        info: ReadInfo,
    }

    fn topic(name: &'static str, tag: &'static str, batches: Vec<&'static [i64]>) -> Topic {
        Topic {
            name,
            tag,
            batches,
            info: ReadInfo::default(),
        }
    }

    async fn open(topics: Vec<Topic>, window_rows: usize) -> (SequenceDataStreamer, Scope) {
        let connection = Connection::offline(1 << 20);
        let scope = Scope::root();
        let mut handlers = Vec::new();
        let mut streams = Vec::new();
        for t in topics {
            let handler = TopicHandler::offline(
                &connection,
                scope.child("topic handler"),
                "seq",
                t.name,
                t.tag,
            );
            let batches = t.batches.iter().map(|b| batch(b)).collect();
            streams
                .push(streamer_with(schema(), batches, Tail::End, t.info, handler.token()).await);
            handlers.push(handler);
        }
        let streamer = SequenceDataStreamer::with_window(handlers, streams, window_rows).unwrap();
        (streamer, scope)
    }

    async fn collect(streamer: &mut SequenceDataStreamer) -> Vec<(String, i64, Option<i64>)> {
        let mut out = Vec::new();
        while let Some(row) = streamer.next().await.unwrap() {
            let value = row.view::<Value>().unwrap();
            out.push((
                row.topic().name().to_owned(),
                row.timestamp_ns.as_ns(),
                value,
            ));
        }
        out
    }

    #[tokio::test]
    async fn rows_in_time_order() {
        let (mut streamer, _scope) = open(
            vec![
                topic("/a", "Value", vec![&[1, 4], &[6]]),
                topic("/b", "Other", vec![&[2, 4, 7]]),
            ],
            3,
        )
        .await;
        let rows = collect(&mut streamer).await;
        let expected = [
            ("/a", 1, Some(10)),
            ("/b", 2, None),
            ("/a", 4, Some(40)),
            ("/b", 4, None),
            ("/a", 6, Some(60)),
            ("/b", 7, None),
        ];
        let expected: Vec<_> = expected
            .iter()
            .map(|(n, t, v)| (n.to_string(), *t, *v))
            .collect();
        assert_eq!(rows, expected);
        assert!(streamer.next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn raw_row_access() {
        let (mut streamer, _scope) = open(vec![topic("/a", "Value", vec![&[1, 2]])], 8).await;
        streamer.next().await.unwrap();
        let row = streamer.next().await.unwrap().unwrap();
        assert_eq!(row.row(), 1);
        assert_eq!(row.batch().num_rows(), 2);
        assert_eq!(row.view::<Value>().unwrap(), Some(20));
        assert_eq!(row.view::<Value>().unwrap(), Some(20));
    }

    #[tokio::test]
    async fn windows_as_stream() {
        let topics = vec![
            topic("/a", "Value", vec![&[1, 3]]),
            topic("/b", "Value", vec![&[2]]),
        ];
        let (streamer, _scope) = open(topics, 8).await;
        let windows: Vec<MergeWindow> = streamer.windows.into_stream().try_collect().await.unwrap();
        let rows: usize = windows
            .iter()
            .flat_map(|w| &w.batches)
            .map(|b| b.batch.num_rows())
            .sum();
        assert_eq!(rows, 3);
    }

    #[tokio::test]
    async fn same_tag_other_type() {
        let (mut streamer, _scope) = open(vec![topic("/a", "Value", vec![&[1]])], 8).await;
        let row = streamer.next().await.unwrap().unwrap();
        assert_eq!(row.view::<Value>().unwrap(), Some(10));
        let error = row.view::<Twin>().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        let error = row.view::<Same>().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        assert_eq!(
            error.to_string(),
            "topic 'seq/a' was already read as another type with tag 'Value'"
        );
    }

    #[tokio::test]
    async fn view_schema_error() {
        let connection = Connection::offline(1 << 20);
        let scope = Scope::root();
        let handler = TopicHandler::offline(
            &connection,
            scope.child("topic handler"),
            "seq",
            "/a",
            "Value",
        );
        let only_time: SchemaRef = Arc::new(Schema::new(vec![Field::new(
            "timestamp_ns",
            DataType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            only_time.clone(),
            vec![Arc::new(Int64Array::from(vec![1, 2]))],
        )
        .unwrap();
        let stream = streamer_with(
            only_time,
            vec![batch],
            Tail::End,
            ReadInfo::default(),
            handler.token(),
        )
        .await;
        let mut streamer = SequenceDataStreamer::new(vec![handler], vec![stream]).unwrap();
        let row = streamer.next().await.unwrap().unwrap();
        assert_eq!(row.timestamp_ns, Timestamp::from_ns(1));
        let first = row.view::<Value>().unwrap_err();
        let again = row.view::<Value>().unwrap_err();
        assert_eq!(first.kind(), ErrorKind::Schema);
        assert_eq!(again.kind(), ErrorKind::Schema);
        assert_eq!(first.to_string(), again.to_string());
        assert!(first.to_string().starts_with("topic 'seq/a': "), "{first}");
        assert_eq!(first.to_string().matches("seq/a").count(), 1);
        assert_eq!(
            row.view::<Twin>().unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
        assert_eq!(
            row.view::<Same>().unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
        let next = streamer.next().await.unwrap().unwrap();
        assert_eq!(next.row(), 1);
        assert_eq!(
            next.view::<Value>().unwrap_err().to_string(),
            first.to_string()
        );
    }

    #[tokio::test]
    async fn handles_wake_next() {
        let connection = Connection::offline(1 << 20);
        let scope = Scope::root();
        let handler = TopicHandler::offline(
            &connection,
            scope.child("topic handler"),
            "seq",
            "/a",
            "Value",
        );
        let slow = delayed(
            schema(),
            vec![batch(&[1])],
            std::time::Duration::from_secs(30),
        )
        .await;
        let mut streamer = SequenceDataStreamer::new(vec![handler], vec![slow]).unwrap();
        let handles = streamer.close_handles();
        let waiting = tokio::spawn(async move { streamer.next().await.map(|r| r.is_some()) });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert!(!waiting.is_finished());
        handles[0].close();
        let ended = tokio::time::timeout(std::time::Duration::from_secs(1), waiting)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ended.unwrap_err().kind(), ErrorKind::Closed);
    }

    #[tokio::test]
    async fn next_timestamp_peeks() {
        let (mut streamer, _scope) = open(
            vec![
                topic("/a", "Value", vec![&[3]]),
                topic("/b", "Value", vec![&[1]]),
            ],
            8,
        )
        .await;
        let ts = Timestamp::from_ns;
        assert_eq!(streamer.next_timestamp().await.unwrap(), Some(ts(1)));
        assert_eq!(streamer.next_timestamp().await.unwrap(), Some(ts(1)));
        assert_eq!(streamer.next().await.unwrap().unwrap().timestamp_ns, ts(1));
        assert_eq!(streamer.next_timestamp().await.unwrap(), Some(ts(3)));
        assert_eq!(streamer.next().await.unwrap().unwrap().timestamp_ns, ts(3));
        assert_eq!(streamer.next_timestamp().await.unwrap(), None);
    }

    #[tokio::test]
    async fn info_combines_topics() {
        let mut a = topic("/a", "Value", vec![&[5]]);
        a.info = ReadInfo {
            msg_count: 3,
            timestamp_ns_min: Some(Timestamp::from_ns(5)),
            timestamp_ns_max: Some(Timestamp::from_ns(9)),
        };
        let mut b = topic("/b", "Value", vec![&[2]]);
        b.info = ReadInfo {
            msg_count: 4,
            timestamp_ns_min: Some(Timestamp::from_ns(2)),
            timestamp_ns_max: Some(Timestamp::from_ns(6)),
        };
        let empty = topic("/c", "Value", vec![]);
        let (streamer, _scope) = open(vec![a, b, empty], 8).await;
        assert_eq!(streamer.msg_count(), 7);
        assert_eq!(streamer.timestamp_ns_min(), Some(Timestamp::from_ns(2)));
        assert_eq!(streamer.timestamp_ns_max(), Some(Timestamp::from_ns(9)));
        assert_eq!(streamer.topics().len(), 3);
    }

    #[tokio::test]
    async fn close_then_closed() {
        let (mut streamer, _scope) = open(vec![topic("/a", "Value", vec![&[1, 2]])], 8).await;
        streamer.next().await.unwrap();
        streamer.close();
        let error = streamer.next().await.err().unwrap();
        assert_eq!(error.kind(), ErrorKind::Closed);
    }

    #[tokio::test]
    async fn scope_close_cascades() {
        let (mut streamer, scope) = open(
            vec![
                topic("/a", "Value", vec![&[1, 2]]),
                topic("/b", "Value", vec![&[3]]),
            ],
            8,
        )
        .await;
        streamer.next().await.unwrap();
        scope.close();
        let error = streamer.next().await.err().unwrap();
        assert_eq!(error.kind(), ErrorKind::Closed);
    }

    #[tokio::test]
    async fn topic_close_cascades() {
        let (mut streamer, _scope) = open(
            vec![
                topic("/a", "Value", vec![&[1, 2]]),
                topic("/b", "Value", vec![&[3]]),
            ],
            8,
        )
        .await;
        streamer.next().await.unwrap();
        streamer.topics()[1].clone().close();
        let error = streamer.next().await.err().unwrap();
        assert_eq!(error.kind(), ErrorKind::Closed);
    }

    #[tokio::test]
    async fn no_topics_empty() {
        let mut streamer = SequenceDataStreamer::new(Vec::new(), Vec::new()).unwrap();
        assert!(streamer.next().await.unwrap().is_none());
        assert_eq!(streamer.msg_count(), 0);
        assert_eq!(streamer.timestamp_ns_min(), None);
    }

    #[test]
    fn streamer_is_send() {
        fn send<T: Send>() {}
        send::<SequenceDataStreamer>();
    }
    #[tokio::test]
    async fn next_retry_after_cancel() {
        let connection = Connection::offline(1 << 20);
        let scope = Scope::root();
        let a = TopicHandler::offline(
            &connection,
            scope.child("topic handler"),
            "seq",
            "/a",
            "Value",
        );
        let b = TopicHandler::offline(
            &connection,
            scope.child("topic handler"),
            "seq",
            "/b",
            "Value",
        );
        let fast = streamer_with(
            schema(),
            vec![batch(&[1, 2])],
            Tail::End,
            ReadInfo::default(),
            a.token(),
        )
        .await;
        let slow = delayed(
            schema(),
            vec![batch(&[3])],
            std::time::Duration::from_millis(200),
        )
        .await;
        let mut streamer = SequenceDataStreamer::new(vec![a, b], vec![fast, slow]).unwrap();
        let cut = tokio::time::timeout(std::time::Duration::from_millis(50), streamer.next()).await;
        assert!(cut.is_err());
        let rows = collect(&mut streamer).await;
        let got: Vec<_> = rows.iter().map(|(n, t, _)| (n.as_str(), *t)).collect();
        assert_eq!(got, vec![("/a", 1), ("/a", 2), ("/b", 3)]);
    }
}
