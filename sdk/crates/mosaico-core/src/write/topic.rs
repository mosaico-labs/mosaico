//! The writer of a topic: it checks the pushed records and buffers them, passes them to the upload,
//! and applies the policy of the topic to the errors.

use std::ops::ControlFlow;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StateLock, MutexGuard, PoisonError};
use std::time::Duration;

use arrow_array::{Array, Int64Array, RecordBatch};
use futures::{Stream, StreamExt};
use tokio::sync::{Mutex, watch};
use tokio::task::AbortHandle;

use crate::comm::action::ActionKind;
use crate::comm::budget::limits;
use crate::comm::connection::Connection;
use crate::error::{Error, ErrorKind, Result};
use crate::ontology::{Encode, SerializationFormat, TIMESTAMP_COLUMN};
use crate::time::Timestamp;
use crate::write::batch_writer::{BatchWriter, Layout, estimate};
use crate::write::data_writer::TopicDataWriter;
use crate::write::rows::{BatchRows, Chunk, Ready, RowBuffer, Rows, ValueRows, record_schema};
use crate::write::session::interrupted_error;
use crate::write::values::Row;

/// What a topic does with an error of the code that feeds it, applied by
/// [`TopicWriter::handle_error`].
///
/// The policy is given to [`crate::SequenceWriter::topic_create`] or
/// [`crate::SequenceWriter::topic_create_for`]. It decides whether such an error fails the
/// whole session: [`Self::Ignore`] and [`Self::Finalize`] let the session go on, [`Self::Raise`]
/// passes the error on to the session. It applies only when your code calls
/// [`TopicWriter::handle_error`] with the error, as the `with` block of a topic writer does in
/// the Python package; it does not change what the push methods return.
///
/// A failed upload of the topic fails the session whatever the policy:
/// [`crate::SequenceWriter::finish`] returns its error and applies the
/// [`crate::SessionLevelErrorPolicy`]. The topic policy decides only whether the failure is
/// also sent to the server as a notification of the topic: with [`Self::Ignore`] and
/// [`Self::Finalize`] it is, with [`Self::Raise`] it is not. When the session is aborted, the
/// topics still open are closed as the [`crate::SessionLevelErrorPolicy`] says, whatever their
/// policy; with [`crate::SessionLevelErrorPolicy::Report`], an upload failure found while
/// closing them is still sent or not as above. Nothing is sent when the session is dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum TopicLevelErrorPolicy {
    /// Passes the error on to the session.
    ///
    /// [`TopicWriter::handle_error`] sets the status to [`TopicWriterStatus::Raised`] and gives
    /// the error back, so that your code returns it, for example to
    /// [`crate::SequenceWriter::complete`], where the session policy applies. The topic stays
    /// open.
    Raise,
    /// Reports the error and closes the topic, while the other topics go on.
    ///
    /// [`TopicWriter::handle_error`] finalizes the topic with the error, as
    /// [`TopicWriter::finalize`] does: the data pushed until then is kept in the topic, and the
    /// error is sent to the server as a notification of the topic. It then returns
    /// [`ControlFlow::Break`], or the error of the close.
    Finalize,
    /// Reports the error and goes on.
    ///
    /// [`TopicWriter::handle_error`] sends the error to the server as a notification of the
    /// topic, sets the status to [`TopicWriterStatus::IgnoredLastError`] and returns
    /// [`ControlFlow::Continue`]. The topic stays open and keeps accepting data.
    Ignore,
}

/// The state of a [`TopicWriter`], as [`TopicWriter::status`] returns it.
///
/// In [`Self::Finalized`] and [`Self::FinalizedWithError`] the topic is closed. In the other
/// states it is open, and the next successful push sets [`Self::Active`] again. An open topic
/// can still refuse data: after its client is closed or its session dropped, the status becomes
/// [`Self::FinalizedWithError`] only when a later call fails. [`TopicWriter::last_error`] gives
/// the message behind the error states.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum TopicWriterStatus {
    /// The topic is open, and no error happened since its last successful push.
    Active,
    /// The topic was closed, without an error so far, by [`TopicWriter::finalize`] without an
    /// error or by [`crate::SequenceWriter::finish`]. The writer no longer accepts data.
    ///
    /// The writer takes this status as soon as the topic starts to close, and changes it to
    /// [`Self::FinalizedWithError`] if the upload then fails. Only `Ok` from one of those calls
    /// means that the server has stored the data.
    Finalized,
    /// The topic was closed because of an error: [`TopicWriter::finalize`] with an error, the
    /// [`TopicLevelErrorPolicy::Finalize`] policy, a failed upload or close, or a session that
    /// was aborted or dropped. The writer no longer accepts data.
    FinalizedWithError,
    /// [`TopicWriter::handle_error`] applied the [`TopicLevelErrorPolicy::Ignore`] policy to
    /// the last error. The topic is open.
    IgnoredLastError,
    /// A call on the writer failed, or [`TopicWriter::handle_error`] applied the
    /// [`TopicLevelErrorPolicy::Raise`] policy. The topic is open.
    Raised,
}

/// When a [`TopicWriter`] sends the data it holds, set with [`TopicWriter::set_flush_policy`].
///
/// By default, with no limit set, a writer joins the pushed data into messages of up to about
/// the server's message size limit ([`crate::ServerInfo::max_batch_size_bytes`]) and sends a
/// message when it is full. Each limit set here makes the writer send what it holds as soon as
/// that limit is reached. The limits are checked when data is pushed or the policy is set, not
/// on a timer: when a topic receives no more data, the writer sends what it holds at
/// [`TopicWriter::flush`], at [`TopicWriter::finalize`] or at the end of the session, unless
/// the session is aborted with [`crate::SessionLevelErrorPolicy::Delete`].
///
/// Build a policy from [`FlushPolicy::default`] with the methods of the same names as the
/// fields, for example `FlushPolicy::default().max_rows(100)`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct FlushPolicy {
    /// Sends once the held data reaches this many bytes, or `None` for the server's limit.
    ///
    /// The bytes are an estimate of the size of the Arrow data. A value above
    /// [`crate::ServerInfo::max_batch_size_bytes`] acts as that limit.
    pub max_bytes: Option<u64>,
    /// Sends once the held data reaches this many rows, or `None` for no row limit.
    pub max_rows: Option<usize>,
    /// Sends once the oldest held row has waited this long, or `None` for no age limit.
    pub max_age: Option<Duration>,
}

impl FlushPolicy {
    /// Returns this policy with a limit of `bytes` bytes.
    #[must_use]
    pub fn max_bytes(mut self, bytes: u64) -> Self {
        self.max_bytes = Some(bytes);
        self
    }

    /// Returns this policy with a limit of `rows` rows.
    #[must_use]
    pub fn max_rows(mut self, rows: usize) -> Self {
        self.max_rows = Some(rows);
        self
    }

    /// Returns this policy with an age limit of `age`.
    #[must_use]
    pub fn max_age(mut self, age: Duration) -> Self {
        self.max_age = Some(age);
        self
    }

    pub(super) fn byte_limit(&self, target: usize) -> usize {
        self.max_bytes
            .and_then(|bytes| usize::try_from(bytes).ok())
            .map_or(target, |bytes| bytes.min(target))
    }
}

/// Writes the records of one topic during a write session.
///
/// [`crate::SequenceWriter::topic_create`] returns a writer, and
/// [`crate::SequenceWriter::topic_writer`] gives it back by name. A [`TopicDataWriter`], from
/// [`crate::SequenceWriter::topic_create_for`] or [`Self::typed`], adds typed values to the
/// topic through a writer like this one. A writer is a handle: its clones write the same topic,
/// and dropping one changes nothing. The topic stays open until [`Self::finalize`] or the end
/// of the session.
///
/// [`TopicDataWriter::push`] adds a value of an [`Encode`] type and [`Self::push_row`] a record
/// already in Arrow; both are buffered and joined with the next records. [`Self::push_batch`]
/// adds a whole [`RecordBatch`], and [`Self::push_stream`] every batch of a stream.
///
/// # Timestamps
///
/// Every record has an Int64 `timestamp_ns`, in nanoseconds. The timestamps of a topic must
/// not decrease, within a batch and across all the pushes of the topic: a record may have the
/// timestamp of the previous one, but a lower timestamp is refused with
/// [`crate::ErrorKind::InvalidArgument`].
///
/// # Sending and back-pressure
///
/// The writer sends the data in the background. By default it joins the pushed records into
/// messages of up to about the server's message size limit
/// ([`crate::ServerInfo::max_batch_size_bytes`]) and sends a message when it is full, or
/// earlier when the memory budget that the topics of a client share runs short.
/// [`Self::set_flush_policy`] sets earlier limits, [`Self::flush`] sends what the writer holds
/// at once, and [`Self::finalize`] or the end of the session sends the rest. Only a session
/// aborted with [`crate::SessionLevelErrorPolicy::Delete`] drops it.
///
/// The queue of each topic holds at most about four times the server's message size limit,
/// and all the topics of a client share one memory budget. When either is full, a push waits
/// until the upload frees space, so a slow server slows the pushes down instead of filling
/// memory.
///
/// # Records too large
///
/// A record larger than [`crate::ServerInfo::max_batch_size_bytes`], even alone, cannot be
/// sent, and [`Self::dropped_record_count`] counts it. [`TopicDataWriter::push`] and
/// [`Self::push_row`] check their record at the push: a record too large is dropped and the
/// call fails with [`crate::ErrorKind::InvalidArgument`], so [`Self::handle_error`] can apply
/// the topic's [`TopicLevelErrorPolicy`] to it. Every record is checked again when it is
/// encoded in the background, and so is each row of [`Self::push_batch`]: a record found too
/// large there is dropped without an error, the server gets a notification of the topic, and
/// the status does not change, so the count may grow after a call has returned.
///
/// # Errors
///
/// When a push, flush or change of the flush policy fails, the status becomes
/// [`TopicWriterStatus::Raised`] and the writer goes on accepting data, except in the first
/// two cases below: after them the writer accepts no more data, and [`TopicWriterStatus`]
/// says which status each one sets. [`Self::handle_error`] applies the topic's
/// [`TopicLevelErrorPolicy`] to an error. Besides their own errors, these calls fail with:
/// - [`crate::ErrorKind::Closed`] if the topic is finalized, or if its session was aborted or
///   dropped, or its client closed;
/// - the error of the upload, of the kind of its cause, such as
///   [`crate::ErrorKind::Connection`] or [`crate::ErrorKind::Server`], when the upload failed
///   in the background. That call finalizes the topic with
///   [`TopicWriterStatus::FinalizedWithError`], and the later ones fail with
///   [`crate::ErrorKind::Closed`];
/// - [`crate::ErrorKind::Schema`] if the records that [`TopicDataWriter::push`] buffered do not
///   make a batch of the topic schema when they are sent, because the builder of their type
///   does not follow its fields. Those records are dropped.
///
/// # Concurrency
///
/// The calls on one topic, through any of its clones, run one at a time: each waits for the
/// previous one to end. Different topics can be written at the same time from different
/// tasks. The methods that read the state, such as [`Self::status`], do not wait for the calls
/// in progress.
///
/// Dropping the future of a push while it waits is safe: the writer keeps either all of its
/// data, to send like the rest of the data it holds, or none of it.
#[derive(Clone)]
pub struct TopicWriter {
    topic: Arc<TopicState>,
}

impl std::fmt::Debug for TopicWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TopicWriter")
            .field("name", &self.name())
            .field("status", &self.status())
            .finish_non_exhaustive()
    }
}

impl TopicWriter {
    pub(super) fn new(topic: Arc<TopicState>) -> Self {
        Self { topic }
    }

    /// Returns the [normalized](crate#concepts) name of the topic, such as `/imu`.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.topic.reporter.name
    }

    /// Returns the ontology tag the topic was created with.
    #[must_use]
    pub fn ontology_tag(&self) -> &str {
        &self.topic.ontology_tag
    }

    /// Returns whether the topic is open: `false` from the moment it starts to close, with or
    /// without an error.
    ///
    /// It reads only the [`TopicWriterStatus`]: after the client is closed or the session
    /// dropped, it turns `false` only when a later call on the writer fails.
    #[must_use]
    pub fn is_active(&self) -> bool {
        !matches!(
            self.status(),
            TopicWriterStatus::Finalized | TopicWriterStatus::FinalizedWithError
        )
    }

    /// Returns the number of records dropped because each was larger than
    /// [`crate::ServerInfo::max_batch_size_bytes`], by a push or in the background, see
    /// [`TopicWriter`].
    ///
    /// The count is kept after the topic is finalized.
    #[must_use]
    pub fn dropped_record_count(&self) -> u64 {
        self.topic.reporter.status.dropped()
    }

    /// Returns the number of records sent to the server so far.
    ///
    /// The upload runs in the background, so a pushed record counts only once it is sent, and
    /// the count is final once the topic is finalized. A record that was rejected, dropped or
    /// never sent does not count. The count is kept after the topic is finalized: if it was
    /// finalized without an error, comparing the count with the records pushed tells how many
    /// were lost. After a failed upload the count does not tell how many of the records sent the
    /// server kept.
    #[must_use]
    pub fn written_record_count(&self) -> u64 {
        self.topic.reporter.written()
    }

    /// Returns the current status of the writer.
    #[must_use]
    pub fn status(&self) -> TopicWriterStatus {
        self.topic.reporter.status.lock().status
    }

    /// Returns the message of the error behind the current status, or `None` while the status
    /// is [`TopicWriterStatus::Active`] or [`TopicWriterStatus::Finalized`].
    #[must_use]
    pub fn last_error(&self) -> Option<String> {
        self.topic.reporter.status.lock().last_error.clone()
    }

    /// Adds a batch of records to the topic.
    ///
    /// The batch must have the columns of the topic schema, with the same names, in the same
    /// order and of the same types. Top-level columns may differ in nullability, and string or
    /// binary view columns (`Utf8View`, `BinaryView`) are accepted and converted. Its Int64
    /// `timestamp_ns` column must have no nulls and must not decrease, also from the last
    /// timestamp pushed before.
    ///
    /// The records that [`TopicDataWriter::push`] and [`Self::push_row`] buffered are sent
    /// first, so the order is kept. A batch larger than
    /// [`crate::ServerInfo::max_batch_size_bytes`] is split, and a row that alone is larger
    /// than that limit is dropped, see [`TopicWriter`]. An empty batch adds nothing. The call
    /// may wait for room in the topic's queue.
    ///
    /// # Errors
    ///
    /// Besides the errors common to the calls of the writer (see [`TopicWriter`]):
    /// - [`crate::ErrorKind::Schema`] if the batch does not match the topic schema, has no
    ///   Int64 `timestamp_ns` column, or holds nulls in a column that does not allow them,
    ///   `timestamp_ns` included;
    /// - [`crate::ErrorKind::InvalidArgument`] if `timestamp_ns` decreases within the batch, or
    ///   starts lower than the last timestamp pushed.
    pub async fn push_batch(&self, batch: RecordBatch) -> Result<()> {
        let mut guard = self.topic.slot.lock().await;
        let slot = self.topic.open(&mut guard).await?;
        let result = self.topic.push_batch(slot, batch).await.map(|()| true);
        self.topic.settle(&mut guard, result).await.map(drop)
    }

    /// Returns a writer that adds values of the type `T` to this topic.
    ///
    /// Use it on a writer found with [`crate::SequenceWriter::topic_writer`], or returned by
    /// [`crate::SequenceWriter::topic_create`]. `T` must be a type that the topic can hold: its
    /// tag and its serialization format must be those of the topic, and its schema
    /// ([`crate::record_schema`]) must match the topic schema, as they do for a topic created
    /// for `T` with [`crate::SequenceWriter::topic_create_for`].
    ///
    /// # Errors
    ///
    /// - [`crate::ErrorKind::InvalidArgument`] if the tag or the format of `T` differs from the
    ///   topic's.
    /// - [`crate::ErrorKind::Schema`] if the schema of `T` does not match the topic schema.
    pub fn typed<T: Encode>(&self) -> Result<TopicDataWriter<T>> {
        self.topic.check_type::<T>()?;
        Ok(TopicDataWriter::new(self.clone()))
    }

    /// Adds one value as [`TopicDataWriter::push`] does, and checks its type as [`Self::typed`]
    /// does.
    #[doc(hidden)]
    pub async fn push<T: Encode>(
        &self,
        timestamp_ns: impl Into<Timestamp>,
        value: &T,
    ) -> Result<()> {
        let timestamp_ns = timestamp_ns.into().as_ns();
        let mut guard = self.topic.slot.lock().await;
        let slot = self.topic.open(&mut guard).await?;
        let result = self.topic.push_record(slot, timestamp_ns, value).await;
        self.topic.settle(&mut guard, result).await.map(drop)
    }

    /// Adds one record given as a one-row batch, for topics whose type has no [`Encode`]
    /// implementation.
    ///
    /// The row is checked as by [`Self::push_batch`], then buffered and joined with the next
    /// records, as a value of [`TopicDataWriter::push`] is, instead of being queued as a batch
    /// of its own. The call may wait for room in the topic's queue.
    ///
    /// # Errors
    ///
    /// Besides the errors common to the calls of the writer (see [`TopicWriter`]):
    /// - [`crate::ErrorKind::InvalidArgument`] if the batch does not have exactly one row, if
    ///   its timestamp is null or lower than the last timestamp pushed, or if the row alone is
    ///   larger than [`crate::ServerInfo::max_batch_size_bytes`], in which case it is dropped;
    /// - [`crate::ErrorKind::Schema`] if the row does not match the topic schema, has no Int64
    ///   `timestamp_ns` column, or holds a null in a column that does not allow it.
    pub async fn push_row(&self, row: RecordBatch) -> Result<()> {
        let mut guard = self.topic.slot.lock().await;
        let slot = self.topic.open(&mut guard).await?;
        let result = self.topic.push_row(slot, row).await;
        self.topic.settle(&mut guard, result).await.map(drop)
    }

    /// Adds one record given as a row of values in the order of the topic schema.
    ///
    /// The row is checked against the topic schema before anything is appended, then buffered
    /// as a value of [`TopicDataWriter::push`] is.
    #[doc(hidden)]
    pub async fn push_values(&self, timestamp_ns: impl Into<Timestamp>, row: &Row) -> Result<()> {
        let timestamp_ns = timestamp_ns.into().as_ns();
        let mut guard = self.topic.slot.lock().await;
        let slot = self.topic.open(&mut guard).await?;
        let result = self.topic.push_values(slot, timestamp_ns, row).await;
        self.topic.settle(&mut guard, result).await.map(drop)
    }

    /// Records a push that failed before its data reached the writer, and returns its error.
    ///
    /// The status becomes [`TopicWriterStatus::Raised`] with the message of `error`. On a
    /// finalized topic the status is kept, and the error that a push would get is returned
    /// instead of `error`.
    #[doc(hidden)]
    pub async fn reject(&self, error: Error) -> Error {
        let guard = self.topic.slot.lock().await;
        if guard.is_none() {
            return self.topic.ended().await;
        }
        self.topic
            .set_state(TopicWriterStatus::Raised, Some(error.to_string()));
        error
    }

    /// Applies the topic's [`TopicLevelErrorPolicy`] to an error of the code that feeds the
    /// topic, and tells that code how to go on.
    ///
    /// Call it when the work for this topic fails, with the error of a push or with an error of
    /// your own code that [`Error::other`] turned into an [`Error`]. The outcome is one of:
    /// - [`ControlFlow::Continue`]: the topic is open, so go on feeding it.
    ///   [`TopicLevelErrorPolicy::Ignore`] gives it, after sending the error to the server as a
    ///   notification of the topic and setting the status to
    ///   [`TopicWriterStatus::IgnoredLastError`];
    /// - [`ControlFlow::Break`]: the topic is closed, so stop feeding it. The error does not
    ///   fail the session. [`TopicLevelErrorPolicy::Finalize`] gives it, after finalizing the
    ///   topic with the error, as [`Self::finalize`] does. A topic that was already closed, for
    ///   example by another clone of the writer, gives it too, and nothing is sent to the server;
    /// - an error: the session must fail, so return the error, for example to
    ///   [`crate::SequenceWriter::complete`]. [`TopicLevelErrorPolicy::Raise`] gives back
    ///   `error`, after setting the status to [`TopicWriterStatus::Raised`].
    ///
    /// # Errors
    ///
    /// - Under [`TopicLevelErrorPolicy::Raise`], `error` itself, unless it only says that the
    ///   topic was already closed ([`crate::ErrorKind::Closed`]).
    /// - The error of the upload, if the upload of the topic failed: it fails the session
    ///   whatever the policy.
    /// - Under [`TopicLevelErrorPolicy::Finalize`], the errors of [`Self::finalize`].
    ///
    /// # Examples
    ///
    /// This loop goes on, stops or fails as the policy of the topic says:
    ///
    /// ```rust,no_run
    /// # async fn example(
    /// #     topic: mosaico_core::TopicWriter,
    /// #     batches: Vec<mosaico_core::arrow_array::RecordBatch>,
    /// # ) -> mosaico_core::Result<()> {
    /// for batch in batches {
    ///     if let Err(error) = topic.push_batch(batch).await {
    ///         if topic.handle_error(error).await?.is_break() {
    ///             break;
    ///         }
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn handle_error(&self, error: Error) -> Result<ControlFlow<()>> {
        let mut guard = self.topic.slot.lock().await;
        let refused = guard.is_none() && error.kind() == ErrorKind::Closed;
        if self.topic.on_error == TopicLevelErrorPolicy::Raise && !refused {
            self.topic
                .set_state(TopicWriterStatus::Raised, Some(error.to_string()));
            return Err(error);
        }
        if guard.as_ref().is_some_and(|slot| slot.writer.interrupted()) {
            return Err(interrupted_error());
        }
        if let Err(ended) = self.topic.open(&mut guard).await {
            if ended.kind() != ErrorKind::Closed {
                return Err(ended);
            }
            let failure = self.topic.upload_failure();
            return failure.map_or(Ok(ControlFlow::Break(())), Err);
        }
        self.topic
            .apply_policy(&mut guard, &error.to_string())
            .await?;
        Ok(match *guard {
            Some(_) => ControlFlow::Continue(()),
            None => ControlFlow::Break(()),
        })
    }

    /// Applies the topic's policy to the exception that ended the `with` block of the writer in
    /// the Python package, and returns whether the block suppresses it.
    #[doc(hidden)]
    pub async fn suppress_error(&self, reason: &str) -> Result<bool> {
        let mut guard = self.topic.slot.lock().await;
        let policy = self.topic.on_error;
        if guard.is_none() {
            let _ = self.topic.closed().await;
            return Ok(policy == TopicLevelErrorPolicy::Ignore);
        }
        self.topic.apply_policy(&mut guard, reason).await?;
        Ok(policy != TopicLevelErrorPolicy::Raise)
    }

    /// Closes the topic before its session ends.
    ///
    /// It sends the data the writer holds, ends the upload and waits for the server to answer
    /// it. The topic no longer accepts data but stays in the session. With `error` set to
    /// `None`, the status becomes [`TopicWriterStatus::Finalized`]. An error message is also
    /// sent to the server as a notification of the topic, and the status becomes
    /// [`TopicWriterStatus::FinalizedWithError`]. `Ok` means that the server has stored the data
    /// that was sent. On a topic already finalized the call sends nothing, and fails again if a
    /// failure closed the topic.
    ///
    /// This stops one topic, for example a failing sensor, while the other topics go on.
    /// [`crate::SequenceWriter::finish`] finalizes the topics still open, so the call is not
    /// needed otherwise.
    ///
    /// If the returned future is dropped once the topic has started to close, the topic still
    /// closes in the background; the next call on the writer, and the end of the session, wait
    /// for it. Dropped earlier, for example while it waits for room in the topic's queue to send
    /// the data the writer holds, the call leaves the topic open, with that data.
    ///
    /// # Errors
    ///
    /// - The error of the upload, of the kind of its cause, if the upload failed; the status
    ///   becomes [`TopicWriterStatus::FinalizedWithError`].
    /// - [`crate::ErrorKind::Closed`] if the session was dropped, its client closed, or the data
    ///   of the topic discarded by [`crate::SessionLevelErrorPolicy::Delete`].
    /// - [`crate::ErrorKind::Schema`] if the records that [`TopicDataWriter::push`] buffered do
    ///   not make a batch of the topic schema, as described on [`TopicWriter`].
    pub async fn finalize(&self, error: Option<&str>) -> Result<()> {
        let close = match error {
            Some(reason) => Close::Report(reason),
            None => Close::Finish,
        };
        self.topic.close(close).await?;
        self.topic.failure().map_or(Ok(()), Err)
    }

    /// Sends the data the writer holds now, without waiting for the flush policy.
    ///
    /// The call returns once the data has been handed to the upload; it does not wait for the
    /// server to store it, so an error of the server shows up at a later call or when the topic
    /// is finalized.
    ///
    /// # Errors
    ///
    /// The errors common to the calls of the writer, see [`TopicWriter`].
    pub async fn flush(&self) -> Result<()> {
        let mut guard = self.topic.slot.lock().await;
        let slot = self.topic.open(&mut guard).await?;
        let result = match self.topic.send_rows(slot, true).await {
            Ok(()) => slot.writer.flush().await,
            Err(error) => Err(error),
        };
        self.topic
            .settle(&mut guard, result.map(|()| false))
            .await?;
        Ok(())
    }

    /// Sets when the writer sends the data it holds, replacing the previous policy.
    ///
    /// The data already held beyond the new limits is sent at once. See [`FlushPolicy`].
    ///
    /// # Errors
    ///
    /// The errors common to the calls of the writer, see [`TopicWriter`].
    pub async fn set_flush_policy(&self, policy: FlushPolicy) -> Result<()> {
        let mut guard = self.topic.slot.lock().await;
        let slot = self.topic.open(&mut guard).await?;
        if let Err(error) = slot.writer.set_policy(policy) {
            return self.topic.settle(&mut guard, Err(error)).await.map(drop);
        }
        slot.policy = policy;
        let ready = slot.rows.as_ref().map_or(Ready::No, |rows| {
            rows.ready(&policy, slot.writer.target_bytes())
        });
        let result = match ready {
            Ready::No => Ok(false),
            Ready::Chunk | Ready::Policy => self.topic.send_rows(slot, true).await.map(|()| false),
        };
        self.topic.settle(&mut guard, result).await.map(drop)
    }

    /// Adds every batch of a stream to the topic, in order, as [`Self::push_batch`] does.
    ///
    /// It stops at the end of the stream or at the first error. To copy a topic without
    /// decoding its records, pass the batches of a topic read, from
    /// [`crate::TopicBatchStreamer::into_stream`]: `writer.push_stream(streamer.into_stream())`.
    ///
    /// # Errors
    ///
    /// - The errors of [`Self::push_batch`], for the first batch it refuses.
    /// - An error read from the stream, returned with the message `cannot read batch` and its
    ///   cause: of the kind of the cause when that is an [`Error`], of kind
    ///   [`crate::ErrorKind::Stream`] otherwise. The status becomes
    ///   [`TopicWriterStatus::Raised`].
    pub async fn push_stream<S, E>(&self, batches: S) -> Result<()>
    where
        S: Stream<Item = std::result::Result<RecordBatch, E>>,
        E: std::error::Error + Send + Sync + 'static,
    {
        let mut batches = std::pin::pin!(batches);
        while let Some(batch) = batches.next().await {
            match batch {
                Ok(batch) => self.push_batch(batch).await?,
                Err(e) => {
                    let kind = (&e as &(dyn std::error::Error + 'static))
                        .downcast_ref::<Error>()
                        .map_or(ErrorKind::Stream, Error::kind);
                    let error = Error::new(kind, "cannot read batch").with_source(e);
                    return Err(self.reject(error).await);
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(super) enum Close<'a> {
    Finish,
    Report(&'a str),
    Discard(&'a str),
}

struct Slot {
    writer: BatchWriter,
    rows: Option<Box<dyn Rows>>,
    ready: Option<Chunk>,
    policy: FlushPolicy,
}

pub(crate) struct Reporter {
    name: String,
    locator: String,
    connection: Connection,
    limit: usize,
    status: Status,
}

impl Reporter {
    pub(super) fn new(name: String, locator: String, connection: Connection) -> Self {
        let (limit, _) = limits(connection.info());
        Self {
            name,
            locator,
            connection,
            limit,
            status: Status::new(),
        }
    }

    pub(crate) fn locator(&self) -> &str {
        &self.locator
    }

    pub(crate) fn limit(&self) -> usize {
        self.limit
    }

    pub(crate) fn record_written(&self, rows: u64) {
        self.status.written.fetch_add(rows, Ordering::Relaxed);
    }

    pub(crate) fn written(&self) -> u64 {
        self.status.written.load(Ordering::Relaxed)
    }

    pub(crate) async fn record_dropped(&self, count: u64, largest: usize) {
        self.status.dropped.fetch_add(count, Ordering::Relaxed);
        self.notify(format!(
            "{count} record(s) dropped for topic '{}': each is larger alone than the message size limit ({} bytes), the largest is {largest} bytes",
            self.name, self.limit
        ))
        .await;
    }

    async fn report(&self, reason: &str) {
        self.notify(format!("topic '{}' failed: {reason}", self.locator))
            .await;
    }

    async fn notify(&self, message: String) {
        let _ = self
            .connection
            .notify_error(ActionKind::TopicNotificationCreate, &self.locator, message)
            .await;
    }
}

pub(super) struct TopicState {
    ontology_tag: String,
    format: SerializationFormat,
    layout: Arc<Layout>,
    on_error: TopicLevelErrorPolicy,
    reporter: Arc<Reporter>,
    slot: Mutex<Option<Slot>>,
    last_timestamp: AtomicI64,
    upload_failure: StateLock<Option<(Error, bool)>>,
    closing: StateLock<Option<Closing>>,
}

struct Closing {
    task: AbortHandle,
    done: watch::Receiver<bool>,
    outcome: Arc<StateLock<Option<Result<()>>>>,
    end_sent: Arc<AtomicBool>,
}

struct Status {
    state: StateLock<State>,
    dropped: AtomicU64,
    written: AtomicU64,
}

struct State {
    status: TopicWriterStatus,
    last_error: Option<String>,
    failure: Option<ErrorKind>,
}

impl Status {
    fn new() -> Self {
        Self {
            state: StateLock::new(State {
                status: TopicWriterStatus::Active,
                last_error: None,
                failure: None,
            }),
            dropped: AtomicU64::new(0),
            written: AtomicU64::new(0),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn set(&self, status: TopicWriterStatus, last_error: Option<String>) {
        let mut state = self.lock();
        if terminal(state.status) && !terminal(status) {
            return;
        }
        *state = State {
            status,
            last_error,
            failure: None,
        };
    }

    fn fail(&self, kind: ErrorKind, reason: String) {
        *self.lock() = State {
            status: TopicWriterStatus::FinalizedWithError,
            last_error: Some(reason),
            failure: Some(kind),
        };
    }

    fn close(&self) {
        let mut state = self.lock();
        if !terminal(state.status) {
            *state = State {
                status: TopicWriterStatus::Finalized,
                last_error: None,
                failure: None,
            };
        }
    }

    fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
}

impl TopicState {
    pub(super) fn new(
        ontology_tag: String,
        format: SerializationFormat,
        on_error: TopicLevelErrorPolicy,
        reporter: Arc<Reporter>,
        writer: BatchWriter,
    ) -> Self {
        Self {
            ontology_tag,
            format,
            layout: writer.layout().clone(),
            on_error,
            reporter,
            slot: Mutex::new(Some(Slot {
                writer,
                rows: None,
                ready: None,
                policy: FlushPolicy::default(),
            })),
            last_timestamp: AtomicI64::new(i64::MIN),
            upload_failure: StateLock::new(None),
            closing: StateLock::new(None),
        }
    }

    pub(super) fn name(&self) -> &str {
        &self.reporter.name
    }

    pub(super) fn locator(&self) -> &str {
        &self.reporter.locator
    }

    pub(super) fn upload_failure(&self) -> Option<Error> {
        self.failed_upload().map(|(error, _)| error)
    }

    pub(super) fn failed_upload(&self) -> Option<(Error, bool)> {
        self.upload_failure
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(|(error, end_sent)| (error.duplicate(), *end_sent))
    }

    fn upload_error(&self, cause: Error, end_sent: bool) -> (Error, Option<String>) {
        if cause.kind() == ErrorKind::Closed {
            return (cause, None);
        }
        let reason = cause.to_string();
        let error = Error::new(
            cause.kind(),
            format!("the upload of topic '{}' failed", self.reporter.name),
        )
        .with_source(cause);
        *self
            .upload_failure
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some((error.duplicate(), end_sent));
        (
            error,
            (self.on_error != TopicLevelErrorPolicy::Raise).then_some(reason),
        )
    }

    fn start_closing(&self, writer: BatchWriter) {
        let end_sent = writer.end_sent();
        let outcome = Arc::new(StateLock::new(None));
        let (finished, done) = watch::channel(false);
        let task = tokio::spawn({
            let outcome = outcome.clone();
            async move {
                let result = writer.finish().await;
                *outcome.lock().unwrap_or_else(PoisonError::into_inner) = Some(result);
                finished.send_replace(true);
            }
        })
        .abort_handle();
        *self.closing.lock().unwrap_or_else(PoisonError::into_inner) = Some(Closing {
            task,
            done,
            outcome,
            end_sent,
        });
    }

    fn discard_closing(&self, reason: &str) {
        let closing = self
            .closing
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(closing) = closing {
            closing.task.abort();
            self.discarded(reason);
        }
    }

    fn discarded(&self, reason: &str) {
        self.reporter
            .status
            .fail(ErrorKind::Closed, reason.to_owned());
    }

    async fn closed(&self) -> Result<()> {
        let mut done = match &*self.closing.lock().unwrap_or_else(PoisonError::into_inner) {
            Some(closing) => closing.done.clone(),
            None => return Ok(()),
        };
        let _ = done.wait_for(|finished| *finished).await;
        let Some(closing) = self
            .closing
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        else {
            return Ok(());
        };
        let outcome = closing
            .outcome
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .unwrap_or_else(|| Err(Error::new(ErrorKind::Stream, "topic writer task failed")));
        let cause = match outcome {
            Ok(()) => {
                self.reporter.status.close();
                return Ok(());
            }
            Err(cause) => cause,
        };
        let (error, report) = self.upload_error(cause, closing.end_sent.load(Ordering::Relaxed));
        self.reporter.status.fail(error.kind(), error.to_string());
        if let Some(reason) = report {
            self.reporter.report(&reason).await;
        }
        Err(error)
    }

    fn finalized(&self) -> Error {
        let state = self.reporter.status.lock();
        let message = match (&state.status, &state.last_error) {
            (TopicWriterStatus::FinalizedWithError, Some(reason)) => {
                format!("topic '{}' is finalized: {reason}", self.reporter.name)
            }
            _ => format!("topic '{}' is finalized", self.reporter.name),
        };
        Error::new(ErrorKind::Closed, message)
    }

    fn failure(&self) -> Option<Error> {
        let kind = self.reporter.status.lock().failure?;
        if kind == ErrorKind::Closed {
            return Some(self.finalized());
        }
        let reason = self.reporter.status.lock().last_error.clone()?;
        Some(Error::new(kind, reason))
    }

    async fn ended(&self) -> Error {
        match self.closed().await {
            Ok(()) => self.finalized(),
            Err(error) => error,
        }
    }

    async fn open<'a>(&self, slot: &'a mut Option<Slot>) -> Result<&'a mut Slot> {
        if slot.as_ref().is_some_and(|open| open.writer.failed()) {
            return Err(self.fail(slot).await);
        }
        if slot.is_none() {
            return Err(self.ended().await);
        }
        slot.as_mut().ok_or_else(|| self.finalized())
    }

    async fn settle(&self, slot: &mut Option<Slot>, result: Result<bool>) -> Result<bool> {
        if result.is_err() && slot.as_ref().is_some_and(|open| open.writer.failed()) {
            return Err(self.fail(slot).await);
        }
        self.record(result.as_ref().map(|sent| *sent));
        result
    }

    async fn fail(&self, slot: &mut Option<Slot>) -> Error {
        if let Some(open) = slot.take() {
            self.start_closing(open.writer);
        }
        self.ended().await
    }

    pub(super) fn set_state(&self, status: TopicWriterStatus, last_error: Option<String>) {
        self.reporter.status.set(status, last_error);
    }

    fn record(&self, result: std::result::Result<bool, &Error>) {
        match result {
            Ok(true) => self.set_state(TopicWriterStatus::Active, None),
            Ok(false) => {}
            Err(error) => self.set_state(TopicWriterStatus::Raised, Some(error.to_string())),
        }
    }

    async fn push_batch(&self, slot: &mut Slot, batch: RecordBatch) -> Result<()> {
        if slot.writer.interrupted() {
            return Err(interrupted_error());
        }
        let conversion = slot.writer.accept(&batch)?;
        let range = timestamp_range(&batch)?;
        if let Some((first, _)) = range {
            self.admit(slot, first)?;
        }
        self.send_rows(slot, false).await?;
        let Some((_, last)) = range else {
            return Ok(());
        };
        let batch = slot.writer.convert(batch, conversion).await?;
        slot.writer
            .enqueue(batch, None, false, || {
                self.last_timestamp.store(last, Ordering::Relaxed);
            })
            .await
    }

    fn check_type<T: Encode>(&self) -> Result<()> {
        if T::TAG != self.ontology_tag || T::SERIALIZATION_FORMAT != self.format {
            return Err(Error::invalid_argument(format!(
                "topic '{}' stores {} ({:?}), not {} ({:?})",
                self.reporter.name,
                self.ontology_tag,
                self.format,
                T::TAG,
                T::SERIALIZATION_FORMAT
            )));
        }
        self.layout.check(&record_schema::<T>()).map(drop)
    }

    async fn push_record<T: Encode>(
        &self,
        slot: &mut Slot,
        timestamp_ns: i64,
        value: &T,
    ) -> Result<bool> {
        self.admit(slot, timestamp_ns)?;
        let reuse = slot
            .rows
            .as_mut()
            .is_some_and(|rows| rows.as_any().is::<RowBuffer<T>>());
        let fresh: Option<Box<dyn Rows>> = if reuse {
            None
        } else {
            self.check_type::<T>()?;
            Some(Box::new(RowBuffer::<T>::new()?))
        };
        value.check()?;
        let size = value.size();
        self.fits(size)?;
        let rows = self.switch_rows(slot, fresh).await?;
        let Some(buffer) = rows.as_any().downcast_mut::<RowBuffer<T>>() else {
            return Err(other_buffer());
        };
        buffer.append(timestamp_ns, value, size);
        self.appended(slot, timestamp_ns).await
    }

    async fn push_row(&self, slot: &mut Slot, row: RecordBatch) -> Result<bool> {
        let (timestamp_ns, _) = match (row.num_rows(), timestamp_range(&row)?) {
            (1, Some(range)) => range,
            (rows, _) => {
                return Err(Error::invalid_argument(format!(
                    "expected one record, got {rows} rows"
                )));
            }
        };
        self.admit(slot, timestamp_ns)?;
        let schema = row.schema();
        let reuse = slot.rows.as_mut().is_some_and(|rows| {
            rows.as_any()
                .downcast_ref::<BatchRows>()
                .is_some_and(|buffer| buffer.accepts(&schema))
        });
        let fresh: Option<Box<dyn Rows>> = if reuse {
            None
        } else {
            self.layout.check(&schema)?;
            Some(Box::new(BatchRows::new(schema)))
        };
        slot.writer.check_nulls(&row)?;
        let size = estimate(&row);
        self.fits(size)?;
        let rows = self.switch_rows(slot, fresh).await?;
        let Some(buffer) = rows.as_any().downcast_mut::<BatchRows>() else {
            return Err(other_buffer());
        };
        buffer.append(row, size);
        self.appended(slot, timestamp_ns).await
    }

    async fn push_values(&self, slot: &mut Slot, timestamp_ns: i64, row: &Row) -> Result<bool> {
        self.admit(slot, timestamp_ns)?;
        let reuse = slot
            .rows
            .as_mut()
            .is_some_and(|rows| rows.as_any().is::<ValueRows>());
        let fresh = if reuse {
            None
        } else {
            Some(ValueRows::new(self.layout.schema().clone())?)
        };
        let size = match &fresh {
            Some(buffer) => buffer.check(row)?,
            None => slot
                .rows
                .as_mut()
                .and_then(|rows| rows.as_any().downcast_mut::<ValueRows>())
                .ok_or_else(other_buffer)?
                .check(row)?,
        };
        self.fits(size)?;
        let fresh = fresh.map(|buffer| Box::new(buffer) as Box<dyn Rows>);
        let rows = self.switch_rows(slot, fresh).await?;
        let Some(buffer) = rows.as_any().downcast_mut::<ValueRows>() else {
            return Err(other_buffer());
        };
        buffer.append(timestamp_ns, row, size);
        self.appended(slot, timestamp_ns).await
    }

    fn admit(&self, slot: &Slot, timestamp_ns: i64) -> Result<()> {
        if slot.writer.interrupted() {
            return Err(interrupted_error());
        }
        check_follows(
            &self.reporter.name,
            self.last_timestamp.load(Ordering::Relaxed),
            timestamp_ns,
        )
    }

    fn fits(&self, size: usize) -> Result<()> {
        if size <= self.reporter.limit {
            return Ok(());
        }
        self.reporter.status.dropped.fetch_add(1, Ordering::Relaxed);
        Err(Error::new(
            ErrorKind::InvalidArgument,
            format!(
                "record of {size} bytes dropped for topic '{}': it is larger alone than the message size limit ({} bytes)",
                self.reporter.name, self.reporter.limit
            ),
        ))
    }

    async fn switch_rows<'a>(
        &self,
        slot: &'a mut Slot,
        fresh: Option<Box<dyn Rows>>,
    ) -> Result<&'a mut Box<dyn Rows>> {
        self.send_ready(slot).await?;
        if let Some(fresh) = fresh {
            if slot.rows.is_some() {
                self.send_rows(slot, false).await?;
            }
            slot.rows = Some(fresh);
        }
        slot.rows.as_mut().ok_or_else(other_buffer)
    }

    async fn appended(&self, slot: &mut Slot, timestamp_ns: i64) -> Result<bool> {
        self.last_timestamp.store(timestamp_ns, Ordering::Relaxed);
        if let Some(rows) = slot.rows.as_mut() {
            match rows.ready(&slot.policy, slot.writer.target_bytes()) {
                Ready::No => {}
                Ready::Chunk => slot.ready = rows.take(false)?,
                Ready::Policy => slot.ready = rows.take(true)?,
            }
        }
        self.send_ready(slot).await?;
        Ok(true)
    }

    async fn send_rows(&self, slot: &mut Slot, urgent: bool) -> Result<()> {
        self.send_ready(slot).await?;
        if let Some(rows) = slot.rows.as_mut() {
            slot.ready = rows.take(urgent)?;
        }
        self.send_ready(slot).await?;
        slot.writer.drain().await
    }

    async fn send_ready(&self, slot: &mut Slot) -> Result<()> {
        let Some(chunk) = &slot.ready else {
            return Ok(());
        };
        let (since, urgent) = (chunk.since, chunk.urgent);
        let batch = match slot.writer.conform(chunk.batch.clone()).await {
            Ok(batch) => batch,
            Err(error) => {
                slot.ready = None;
                return Err(error);
            }
        };
        let ready = &mut slot.ready;
        slot.writer
            .enqueue(batch, since, urgent, || *ready = None)
            .await
    }

    pub(super) async fn report(&self, reason: &str) {
        self.reporter.report(reason).await;
    }

    async fn apply_policy(&self, slot: &mut Option<Slot>, reason: &str) -> Result<()> {
        match self.on_error {
            TopicLevelErrorPolicy::Raise => {
                self.set_state(TopicWriterStatus::Raised, Some(reason.to_owned()));
                Ok(())
            }
            TopicLevelErrorPolicy::Ignore => {
                self.report(reason).await;
                self.set_state(TopicWriterStatus::IgnoredLastError, Some(reason.to_owned()));
                Ok(())
            }
            TopicLevelErrorPolicy::Finalize => self.close_slot(slot, Close::Report(reason)).await,
        }
    }

    pub(super) async fn close(&self, close: Close<'_>) -> Result<()> {
        let mut guard = self.slot.lock().await;
        self.close_slot(&mut guard, close).await
    }

    async fn close_slot(&self, slot: &mut Option<Slot>, close: Close<'_>) -> Result<()> {
        let Some(open) = slot.as_mut() else {
            if let Close::Discard(reason) = close {
                self.discard_closing(reason);
                return Ok(());
            }
            return self.closed().await;
        };
        let (sent, reason) = match close {
            Close::Finish => (self.send_rows(open, false).await, None),
            Close::Report(reason) => (self.send_rows(open, false).await, Some(reason)),
            Close::Discard(reason) => {
                *slot = None;
                self.discarded(reason);
                return Ok(());
            }
        };
        let Some(open) = slot.take() else {
            return sent;
        };
        match reason {
            None => self.set_state(TopicWriterStatus::Finalized, None),
            Some(reason) => self.set_state(
                TopicWriterStatus::FinalizedWithError,
                Some(reason.to_owned()),
            ),
        }
        self.start_closing(open.writer);
        let report = reason.map(|reason| {
            let reporter = self.reporter.clone();
            let reason = reason.to_owned();
            tokio::spawn(async move { reporter.report(&reason).await })
        });
        let result = match self.closed().await {
            Ok(()) => sent,
            Err(error) if error.kind() == ErrorKind::Closed => sent.and(Err(error)),
            Err(error) => Err(error),
        };
        if let Some(report) = report {
            let _ = report.await;
        }
        if let Err(error) = &result {
            self.reporter.status.fail(error.kind(), error.to_string());
        }
        result
    }
}

fn terminal(status: TopicWriterStatus) -> bool {
    matches!(
        status,
        TopicWriterStatus::Finalized | TopicWriterStatus::FinalizedWithError
    )
}

fn other_buffer() -> Error {
    Error::new(ErrorKind::Stream, "record buffer of another type")
}

fn timestamp_range(batch: &RecordBatch) -> Result<Option<(i64, i64)>> {
    let timestamps = batch
        .column_by_name(TIMESTAMP_COLUMN)
        .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
        .ok_or_else(|| {
            Error::schema(format!(
                "batch must have a '{TIMESTAMP_COLUMN}' Int64 column"
            ))
        })?;
    if timestamps.null_count() > 0 {
        return Err(Error::new(
            ErrorKind::InvalidArgument,
            format!("'{TIMESTAMP_COLUMN}' must not contain nulls"),
        ));
    }
    let values = timestamps.values();
    if values.windows(2).any(|pair| pair[0] > pair[1]) {
        return Err(Error::new(
            ErrorKind::InvalidArgument,
            format!(
                "'{TIMESTAMP_COLUMN}' must be non-decreasing: found a timestamp lower than the previous one"
            ),
        ));
    }
    Ok(values.first().copied().zip(values.last().copied()))
}

fn check_follows(topic: &str, previous: i64, first: i64) -> Result<()> {
    if first < previous {
        return Err(Error::new(
            ErrorKind::InvalidArgument,
            format!(
                "'{TIMESTAMP_COLUMN}' must be non-decreasing across pushes on topic '{topic}': got {first}, lower than the last pushed timestamp {previous}"
            ),
        ));
    }
    Ok(())
}

#[cfg(test)]
impl TopicState {
    pub(crate) fn offline(name: &str, failed: Option<bool>) -> Arc<Self> {
        let connection = Connection::offline(1 << 20);
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            TIMESTAMP_COLUMN,
            arrow_schema::DataType::Int64,
            false,
        )]));
        let reporter = Arc::new(Reporter::new(
            name.to_owned(),
            format!("run{name}"),
            connection.clone(),
        ));
        let writer = BatchWriter::open(
            &connection,
            reporter.clone(),
            String::new(),
            &schema,
            connection.scope().token(),
            crate::write::session::Interrupter::new(),
            false,
        );
        let topic = Self::new(
            "Empty".to_owned(),
            SerializationFormat::Default,
            TopicLevelErrorPolicy::Raise,
            reporter,
            writer,
        );
        if let Some(end_sent) = failed {
            let cause = Error::new(ErrorKind::Connection, "broken pipe");
            let _ = topic.upload_error(cause, end_sent);
        }
        Arc::new(topic)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::builder::BinaryBuilder;
    use arrow_array::{ArrayRef, Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Fields, Schema};

    use super::*;
    use crate::ontology::{Ontology, RecordBuilder};
    use crate::write::session::Interrupter;

    fn offline_writer(on_error: TopicLevelErrorPolicy) -> TopicWriter {
        let schema = Arc::new(Schema::new(vec![Field::new(
            TIMESTAMP_COLUMN,
            DataType::Int64,
            false,
        )]));
        writer_on(&Connection::offline(1 << 20), &schema, "Empty", on_error)
    }

    fn writer_on(
        connection: &Connection,
        schema: &Schema,
        tag: &str,
        on_error: TopicLevelErrorPolicy,
    ) -> TopicWriter {
        let reporter = Arc::new(Reporter::new(
            "/t".to_owned(),
            "run/t".to_owned(),
            connection.clone(),
        ));
        let writer = BatchWriter::open(
            connection,
            reporter.clone(),
            String::new(),
            schema,
            connection.scope().token(),
            Interrupter::new(),
            false,
        );
        let topic = TopicState::new(
            tag.to_owned(),
            SerializationFormat::Default,
            on_error,
            reporter,
            writer,
        );
        TopicWriter::new(Arc::new(topic))
    }

    #[tokio::test]
    async fn writer_tag_and_activity() {
        let writer = offline_writer(TopicLevelErrorPolicy::Raise);
        assert_eq!(writer.ontology_tag(), "Empty");
        assert!(writer.is_active());
        writer.topic.close(Close::Discard("closed")).await.unwrap();
        assert!(!writer.is_active());
    }

    #[tokio::test]
    async fn error_after_finalize() {
        for policy in [
            TopicLevelErrorPolicy::Raise,
            TopicLevelErrorPolicy::Ignore,
            TopicLevelErrorPolicy::Finalize,
        ] {
            let writer = offline_writer(policy);
            writer.topic.close(Close::Discard("closed")).await.unwrap();
            let suppressed = writer.suppress_error("late push").await.unwrap();
            assert_eq!(suppressed, policy == TopicLevelErrorPolicy::Ignore);
            assert_eq!(writer.status(), TopicWriterStatus::FinalizedWithError);
            assert_eq!(writer.last_error().as_deref(), Some("closed"));
        }
    }

    #[tokio::test]
    async fn finalize_policy_failed_close() {
        let writer = offline_writer(TopicLevelErrorPolicy::Finalize);
        let error = writer.suppress_error("sensor lost").await.unwrap_err();
        assert_eq!(writer.status(), TopicWriterStatus::FinalizedWithError);
        assert_eq!(writer.last_error(), Some(error.to_string()));
        assert!(!writer.suppress_error("again").await.unwrap());
    }

    #[tokio::test]
    async fn finalize_once() {
        for reason in [None, Some("camera unplugged")] {
            let writer = offline_writer(TopicLevelErrorPolicy::Raise);
            let error = writer.finalize(reason).await.unwrap_err();
            assert_eq!(writer.status(), TopicWriterStatus::FinalizedWithError);
            assert_eq!(writer.last_error(), Some(error.to_string()));
            let again = writer.finalize(None).await.unwrap_err();
            assert_eq!(again.kind(), error.kind());
            assert_eq!(again.to_string(), error.to_string());
            assert_eq!(writer.status(), TopicWriterStatus::FinalizedWithError);
            assert_eq!(writer.last_error(), Some(error.to_string()));
            let pushed = writer.push_batch(batch(vec![Some(1)])).await;
            assert_eq!(kind(pushed), ErrorKind::Closed);
        }
    }

    #[tokio::test]
    async fn stream_read_error_sets_raised() {
        let writer = offline_writer(TopicLevelErrorPolicy::Raise);
        let failing = futures::stream::iter([Err::<RecordBatch, _>(std::io::Error::other(
            "camera unplugged",
        ))]);
        let error = writer.push_stream(failing).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Stream);
        assert_eq!(writer.status(), TopicWriterStatus::Raised);
        assert_eq!(
            writer.last_error().as_deref(),
            Some("cannot read batch: camera unplugged")
        );
        let lost = futures::stream::iter([Err::<RecordBatch, _>(Error::new(
            ErrorKind::Connection,
            "connection reset",
        ))]);
        let error = writer.push_stream(lost).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Connection);
        assert_eq!(error.to_string(), "cannot read batch: connection reset");
    }

    #[tokio::test]
    async fn error_close_sends_rows() {
        let (connection, mock) =
            crate::mock::serve_uploads(|_, _| crate::mock::Reply::Bodies(Vec::new())).await;
        let row = batch(vec![Some(1)]);
        let finalized = writer_on(
            &connection,
            &row.schema(),
            "Empty",
            TopicLevelErrorPolicy::Raise,
        );
        let handled = writer_on(
            &connection,
            &row.schema(),
            "Empty",
            TopicLevelErrorPolicy::Finalize,
        );
        for writer in [&finalized, &handled] {
            writer.push_row(row.clone()).await.unwrap();
        }
        finalized.finalize(Some("camera unplugged")).await.unwrap();
        let unplugged = Error::other("camera unplugged");
        assert!(handled.handle_error(unplugged).await.unwrap().is_break());
        for writer in [finalized, handled] {
            writer.finalize(None).await.unwrap();
            assert_eq!(writer.written_record_count(), 1);
            assert_eq!(writer.status(), TopicWriterStatus::FinalizedWithError);
            assert_eq!(writer.last_error().as_deref(), Some("camera unplugged"));
        }
        assert_eq!(mock.rows(), 2);
    }

    type Outcome = std::result::Result<ControlFlow<()>, ErrorKind>;

    const STOP: Outcome = Ok(ControlFlow::Break(()));

    async fn outcome(writer: &TopicWriter, error: Error) -> Outcome {
        writer.handle_error(error).await.map_err(|e| e.kind())
    }

    #[tokio::test]
    async fn policy_outcomes() {
        use prost::Message as _;

        let report = "topic 'run/t' failed: camera unplugged";
        for (policy, expected, status, notes) in [
            (
                TopicLevelErrorPolicy::Raise,
                Err(ErrorKind::Other),
                TopicWriterStatus::Raised,
                vec![],
            ),
            (
                TopicLevelErrorPolicy::Ignore,
                Ok(ControlFlow::Continue(())),
                TopicWriterStatus::IgnoredLastError,
                vec![report],
            ),
            (
                TopicLevelErrorPolicy::Finalize,
                STOP,
                TopicWriterStatus::FinalizedWithError,
                vec![report],
            ),
        ] {
            let (connection, mock) =
                crate::mock::serve_uploads(|_, _| crate::mock::Reply::Bodies(Vec::new())).await;
            let writer = writer_on(&connection, &batch(vec![]).schema(), "Empty", policy);
            let unplugged = Error::other("camera unplugged");
            assert_eq!(outcome(&writer, unplugged).await, expected);
            assert_eq!(writer.status(), status);
            assert_eq!(writer.last_error().as_deref(), Some("camera unplugged"));
            let sent: Vec<_> = mock
                .calls()
                .iter()
                .map(|(_, body)| {
                    crate::comm::proto::requests::NotificationCreate::decode(body.as_slice())
                        .unwrap()
                        .msg
                })
                .collect();
            assert_eq!(sent, notes);
        }
    }

    #[tokio::test]
    async fn closed_topic_outcomes() {
        for (policy, own) in [
            (TopicLevelErrorPolicy::Raise, Err(ErrorKind::Other)),
            (TopicLevelErrorPolicy::Ignore, STOP),
            (TopicLevelErrorPolicy::Finalize, STOP),
        ] {
            let (connection, mock) =
                crate::mock::serve_uploads(|_, _| crate::mock::Reply::Bodies(Vec::new())).await;
            let row = batch(vec![Some(1)]);
            let writer = writer_on(&connection, &row.schema(), "Empty", policy);
            writer.clone().finalize(None).await.unwrap();
            let refused = writer.push_row(row).await.unwrap_err();
            assert_eq!(outcome(&writer, refused).await, STOP, "{policy:?}");
            let unplugged = Error::other("camera unplugged");
            assert_eq!(outcome(&writer, unplugged).await, own, "{policy:?}");
            assert_eq!(writer.status(), TopicWriterStatus::Finalized);
            assert_eq!(mock.actions(), Vec::<String>::new());
        }
    }

    #[tokio::test]
    async fn unnoticed_dead_upload() {
        for policy in [
            TopicLevelErrorPolicy::Ignore,
            TopicLevelErrorPolicy::Finalize,
        ] {
            let writer = offline_writer(policy);
            wait_for_the_upload_to_fail(&writer).await;
            let unplugged = Error::other("camera unplugged");
            let error = writer.handle_error(unplugged).await.unwrap_err();
            assert!(
                error
                    .to_string()
                    .starts_with("the upload of topic '/t' failed: ")
            );
            assert_eq!(writer.status(), TopicWriterStatus::FinalizedWithError);
            assert_eq!(writer.last_error(), Some(error.to_string()));
        }
    }

    async fn wait_for_the_upload_to_fail(writer: &TopicWriter) {
        for _ in 0..500 {
            let guard = writer.topic.slot.lock().await;
            if guard.as_ref().is_some_and(|slot| slot.writer.failed()) {
                return;
            }
            drop(guard);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the upload did not fail");
    }

    #[tokio::test]
    async fn dead_upload_finalizes_topic() {
        for policy in [
            TopicLevelErrorPolicy::Raise,
            TopicLevelErrorPolicy::Ignore,
            TopicLevelErrorPolicy::Finalize,
        ] {
            let writer = offline_writer(policy);
            wait_for_the_upload_to_fail(&writer).await;
            let row = batch(vec![Some(1)]);
            let error = writer.push_row(row.clone()).await.unwrap_err();
            assert_ne!(error.kind(), ErrorKind::Closed);
            assert!(
                error
                    .to_string()
                    .starts_with("the upload of topic '/t' failed: ")
            );
            assert_eq!(writer.status(), TopicWriterStatus::FinalizedWithError);
            assert_eq!(writer.last_error(), Some(error.to_string()));
            let recorded = writer.topic.upload_failure().unwrap();
            assert_eq!(recorded.to_string(), error.to_string());
            assert_eq!(recorded.kind(), error.kind());
            let again = writer.push_row(row).await.unwrap_err();
            assert_eq!(again.kind(), ErrorKind::Closed);
            assert_eq!(
                again.to_string(),
                format!("topic '/t' is finalized: {error}")
            );
            assert_eq!(
                writer.suppress_error(&again.to_string()).await.unwrap(),
                policy == TopicLevelErrorPolicy::Ignore
            );
            let handled = writer.handle_error(again).await.unwrap_err();
            assert_eq!(handled.to_string(), error.to_string());
            assert_eq!(handled.kind(), error.kind());
            assert_eq!(writer.status(), TopicWriterStatus::FinalizedWithError);
            assert_eq!(writer.last_error(), Some(error.to_string()));
            assert_eq!(kind(writer.flush().await), ErrorKind::Closed);
            let finalized = writer.finalize(None).await.unwrap_err();
            assert_eq!(finalized.to_string(), error.to_string());
        }
    }

    #[tokio::test]
    async fn upload_failure_at_close() {
        let writer = offline_writer(TopicLevelErrorPolicy::Raise);
        wait_for_the_upload_to_fail(&writer).await;
        let error = writer.finalize(None).await.unwrap_err();
        assert!(
            error
                .to_string()
                .starts_with("the upload of topic '/t' failed: ")
        );
        assert_eq!(writer.last_error(), Some(error.to_string()));
        assert_eq!(
            writer.topic.upload_failure().map(|e| e.to_string()),
            Some(error.to_string())
        );
    }

    #[tokio::test]
    async fn cancelled_close_status() {
        use futures::FutureExt;

        let cancelled = offline_writer(TopicLevelErrorPolicy::Raise);
        assert!(cancelled.finalize(None).now_or_never().is_none());
        let failed = offline_writer(TopicLevelErrorPolicy::Ignore);
        wait_for_the_upload_to_fail(&failed).await;
        let row = batch(vec![Some(1)]);
        assert!(failed.push_row(row.clone()).now_or_never().is_none());
        for writer in [cancelled, failed] {
            assert!(writer.topic.slot.lock().await.is_none());
            let error = writer.finalize(None).await.unwrap_err();
            assert!(
                error
                    .to_string()
                    .starts_with("the upload of topic '/t' failed: ")
            );
            assert_eq!(writer.status(), TopicWriterStatus::FinalizedWithError);
            assert_eq!(writer.last_error(), Some(error.to_string()));
            let pushed = writer.push_row(row.clone()).await.unwrap_err();
            assert_eq!(
                pushed.to_string(),
                format!("topic '/t' is finalized: {error}")
            );
        }
    }

    #[tokio::test]
    async fn discard_skips_pending_close() {
        use futures::FutureExt;

        let writer = offline_writer(TopicLevelErrorPolicy::Raise);
        assert!(writer.finalize(None).now_or_never().is_none());
        let discarded = writer.topic.close(Close::Discard("deleted")).now_or_never();
        assert!(matches!(discarded, Some(Ok(()))));
        assert_eq!(writer.status(), TopicWriterStatus::FinalizedWithError);
        assert_eq!(writer.last_error().as_deref(), Some("deleted"));
        let error = writer.finalize(None).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Closed);
        assert_eq!(error.to_string(), "topic '/t' is finalized: deleted");
    }

    #[tokio::test]
    async fn closed_client_fails_finalize() {
        let (connection, _mock) =
            crate::mock::serve_stalled(|_, _| crate::mock::Reply::Bodies(Vec::new())).await;
        let schema = batch(vec![]).schema();
        let writer = writer_on(&connection, &schema, "Empty", TopicLevelErrorPolicy::Raise);
        connection.close();
        for _ in 0..2 {
            assert_eq!(kind(writer.finalize(None).await), ErrorKind::Closed);
        }
    }

    #[tokio::test]
    async fn cancelled_push_status() {
        use futures::FutureExt;

        let writer = offline_writer(TopicLevelErrorPolicy::Ignore);
        wait_for_the_upload_to_fail(&writer).await;
        let row = batch(vec![Some(1)]);
        assert!(writer.push_row(row.clone()).now_or_never().is_none());
        let error = writer.push_row(row.clone()).await.unwrap_err();
        assert!(
            error
                .to_string()
                .starts_with("the upload of topic '/t' failed: ")
        );
        assert_eq!(writer.status(), TopicWriterStatus::FinalizedWithError);
        assert_eq!(writer.last_error(), Some(error.to_string()));
        let pushed = writer.push_row(row).await.unwrap_err();
        assert_eq!(
            pushed.to_string(),
            format!("topic '/t' is finalized: {error}")
        );
    }

    #[tokio::test]
    async fn interrupted_upload_not_failed() {
        let writer = offline_writer(TopicLevelErrorPolicy::Raise);
        let (closed, report) = writer.topic.upload_error(interrupted_error(), false);
        assert_eq!(closed.kind(), ErrorKind::Closed);
        assert!(report.is_none());
        assert!(writer.topic.upload_failure().is_none());
        let (failed, report) = writer
            .topic
            .upload_error(Error::new(ErrorKind::Connection, "broken pipe"), true);
        assert!(report.is_none());
        assert_eq!(
            failed.to_string(),
            "the upload of topic '/t' failed: broken pipe"
        );
        assert!(writer.topic.upload_failure().is_some());
    }

    #[test]
    fn final_status_is_sticky() {
        let status = Status::new();
        status.set(
            TopicWriterStatus::FinalizedWithError,
            Some("dead".to_owned()),
        );
        status.set(TopicWriterStatus::Raised, Some("late".to_owned()));
        status.set(TopicWriterStatus::Active, None);
        assert_eq!(status.lock().status, TopicWriterStatus::FinalizedWithError);
        assert_eq!(status.lock().last_error.as_deref(), Some("dead"));
        status.set(TopicWriterStatus::Finalized, None);
        assert_eq!(status.lock().status, TopicWriterStatus::Finalized);
    }

    #[test]
    fn flush_policy_builder() {
        let limit: u64 = 10;
        let policy = FlushPolicy::default()
            .max_bytes(limit)
            .max_rows(2)
            .max_age(Duration::from_millis(5));
        assert_eq!(
            (policy.max_bytes, policy.max_rows, policy.max_age),
            (Some(limit), Some(2), Some(Duration::from_millis(5)))
        );
    }

    #[tokio::test]
    async fn background_drop_notified() {
        use prost::Message as _;

        let (connection, mock) =
            crate::mock::serve(|_, _| crate::mock::Reply::Bodies(Vec::new())).await;
        let reporter = Reporter::new("/t".to_owned(), "run/t".to_owned(), connection);
        reporter
            .status
            .set(TopicWriterStatus::Raised, Some("before".to_owned()));
        reporter.record_dropped(3, 2_000_000).await;
        reporter.record_dropped(1, 10).await;
        {
            let state = reporter.status.lock();
            assert_eq!(state.status, TopicWriterStatus::Raised);
            assert_eq!(state.last_error.as_deref(), Some("before"));
        }
        assert_eq!(reporter.status.dropped(), 4);
        let (action, body) = mock.calls().swap_remove(0);
        assert_eq!(action, "topic_notification_create");
        let note =
            crate::comm::proto::requests::NotificationCreate::decode(body.as_slice()).unwrap();
        assert_eq!(note.locator, "run/t");
        assert_eq!(
            note.msg,
            format!(
                "3 record(s) dropped for topic '/t': each is larger alone than the message size limit ({} bytes), the largest is 2000000 bytes",
                reporter.limit
            )
        );
    }

    fn batch(timestamps: Vec<Option<i64>>) -> RecordBatch {
        let column: ArrayRef = Arc::new(Int64Array::from(timestamps));
        RecordBatch::try_from_iter([(TIMESTAMP_COLUMN, column)]).unwrap()
    }

    fn kind(result: Result<impl std::fmt::Debug>) -> ErrorKind {
        result.unwrap_err().kind()
    }

    #[test]
    fn equal_timestamps_accepted() {
        let range = timestamp_range(&batch(vec![Some(1), Some(1), Some(2), Some(2)]));
        assert_eq!(range.unwrap(), Some((1, 2)));
        assert_eq!(timestamp_range(&batch(vec![])).unwrap(), None);
    }

    #[test]
    fn rejects_bad_timestamps() {
        let decreasing = timestamp_range(&batch(vec![Some(2), Some(1)]));
        assert_eq!(kind(decreasing), ErrorKind::InvalidArgument);
        let nulls = timestamp_range(&batch(vec![Some(1), None]));
        assert_eq!(kind(nulls), ErrorKind::InvalidArgument);
    }

    #[test]
    fn push_after_last_timestamp() {
        assert!(check_follows("/t", i64::MIN, i64::MIN).is_ok());
        assert!(check_follows("/t", 5, 5).is_ok());
        assert!(check_follows("/t", 5, 6).is_ok());
        let error = check_follows("/t", 5, 4).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        assert!(
            error
                .to_string()
                .contains("got 4, lower than the last pushed timestamp 5")
        );
    }

    #[derive(Default)]
    struct NoColumns;

    impl<T> RecordBuilder<T> for NoColumns {
        fn append(&mut self, _: &T) {}

        fn finish(&mut self) -> Vec<(&'static str, ArrayRef)> {
            Vec::new()
        }
    }

    macro_rules! empty_record {
        ($name:ident, $tag:literal, $format:expr, $size:expr, $check:expr) => {
            struct $name;

            impl Ontology for $name {
                const TAG: &'static str = $tag;
            }

            impl Encode for $name {
                const SERIALIZATION_FORMAT: SerializationFormat = $format;
                type Builder = NoColumns;

                fn fields() -> Fields {
                    Fields::empty()
                }

                fn size(&self) -> usize {
                    $size
                }

                fn check(&self) -> Result<()> {
                    $check
                }
            }
        };
    }

    empty_record!(Empty, "Empty", SerializationFormat::Default, 8, Ok(()));
    empty_record!(Other, "Other", SerializationFormat::Default, 8, Ok(()));
    empty_record!(
        HugeOther,
        "Other",
        SerializationFormat::Default,
        1 << 21,
        Ok(())
    );
    empty_record!(
        HugeEmpty,
        "Empty",
        SerializationFormat::Default,
        1 << 21,
        Ok(())
    );
    empty_record!(RaggedEmpty, "Empty", SerializationFormat::Ragged, 8, Ok(()));
    empty_record!(
        Invalid,
        "Empty",
        SerializationFormat::Default,
        8,
        Err(Error::invalid_argument("invalid value"))
    );

    #[tokio::test]
    async fn push_checks_value() {
        let writer = offline_writer(TopicLevelErrorPolicy::Raise);
        let error = writer.push(1, &Invalid).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        assert_eq!(error.to_string(), "invalid value");
        assert_eq!(writer.dropped_record_count(), 0);
        writer.push(1, &Empty).await.unwrap();
    }

    #[tokio::test]
    async fn push_checks_tag_and_format() {
        let writer = offline_writer(TopicLevelErrorPolicy::Raise);
        let error = writer.push(1, &Other).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        assert_eq!(
            error.to_string(),
            "topic '/t' stores Empty (Default), not Other (Default)"
        );
        let error = writer.push(1, &RaggedEmpty).await.unwrap_err();
        assert_eq!(
            error.to_string(),
            "topic '/t' stores Empty (Default), not Empty (Ragged)"
        );
        let error = writer.push(1, &HugeOther).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        assert_eq!(writer.dropped_record_count(), 0);
        writer.push(1, &Empty).await.unwrap();
        writer.push(2, &Empty).await.unwrap();
    }

    #[tokio::test]
    async fn oversized_value_refused() {
        let writer = offline_writer(TopicLevelErrorPolicy::Raise);
        writer.push(1, &Empty).await.unwrap();
        let error = writer.push(2, &HugeEmpty).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        assert!(
            error
                .to_string()
                .starts_with("record of 2097152 bytes dropped for topic '/t'"),
            "{error}"
        );
        assert_eq!(writer.dropped_record_count(), 1);
        assert_eq!(writer.status(), TopicWriterStatus::Raised);
        writer.push(2, &Empty).await.unwrap();
        assert_eq!(writer.status(), TopicWriterStatus::Active);
        assert_eq!(writer.dropped_record_count(), 1);
    }

    #[tokio::test]
    async fn oversized_row_checked_first() {
        let writer = offline_writer(TopicLevelErrorPolicy::Raise);
        let timestamps: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        let payload: ArrayRef = Arc::new(arrow_array::BinaryArray::from(vec![
            vec![0u8; 1 << 21].as_slice(),
        ]));
        let row =
            RecordBatch::try_from_iter([(TIMESTAMP_COLUMN, timestamps), ("payload", payload)])
                .unwrap();
        assert!(writer.push_row(row).await.is_err());
        assert_eq!(writer.dropped_record_count(), 0);
    }

    struct Reading(Option<i64>);

    #[derive(Default)]
    struct ReadingBuilder(Vec<Option<i64>>);

    impl RecordBuilder<Reading> for ReadingBuilder {
        fn append(&mut self, value: &Reading) {
            self.0.push(value.0);
        }

        fn finish(&mut self) -> Vec<(&'static str, ArrayRef)> {
            let values = Int64Array::from(std::mem::take(&mut self.0));
            vec![("value", Arc::new(values))]
        }
    }

    impl Ontology for Reading {
        const TAG: &'static str = "Reading";
    }

    impl Encode for Reading {
        type Builder = ReadingBuilder;

        fn fields() -> Fields {
            Fields::from(vec![Field::new("value", DataType::Int64, true)])
        }
    }

    struct Unbuilt;

    impl Ontology for Unbuilt {
        const TAG: &'static str = "Reading";
    }

    impl Encode for Unbuilt {
        type Builder = NoColumns;

        fn fields() -> Fields {
            Reading::fields()
        }
    }

    struct Blob(Vec<u8>);

    #[derive(Default)]
    struct BlobBuilder(BinaryBuilder);

    impl RecordBuilder<Blob> for BlobBuilder {
        fn append(&mut self, value: &Blob) {
            self.0.append_value(&value.0);
        }

        fn finish(&mut self) -> Vec<(&'static str, ArrayRef)> {
            vec![("data", Arc::new(self.0.finish()))]
        }
    }

    impl Ontology for Blob {
        const TAG: &'static str = "Blob";
    }

    impl Encode for Blob {
        type Builder = BlobBuilder;

        fn fields() -> Fields {
            Fields::from(vec![Field::new("data", DataType::Binary, false)])
        }
    }

    #[tokio::test]
    async fn default_size_checked() {
        assert_eq!(Reading(Some(1)).size(), 8);
        assert_eq!(Blob(vec![0; 100]).size(), 100 + 4);
        let connection = Connection::offline(1 << 20);
        let schema = crate::record_schema::<Blob>();
        let writer = writer_on(&connection, &schema, "Blob", TopicLevelErrorPolicy::Raise);
        writer.push(1, &Blob(vec![0; 100])).await.unwrap();
        let error = writer.push(2, &Blob(vec![0; 1 << 20])).await;
        assert_eq!(kind(error), ErrorKind::InvalidArgument);
        assert_eq!(writer.dropped_record_count(), 1);
    }

    #[tokio::test]
    async fn typed_checks_type() {
        let connection = Connection::offline(1 << 20);
        let schema = crate::record_schema::<Reading>();
        let writer = writer_on(
            &connection,
            &schema,
            "Reading",
            TopicLevelErrorPolicy::Raise,
        );
        let error = writer.typed::<Other>().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        assert_eq!(
            error.to_string(),
            "topic '/t' stores Reading (Default), not Other (Default)"
        );
        let readings = writer.typed::<Reading>().unwrap();
        readings.push(2, &Reading(Some(2))).await.unwrap();
        let late = readings.clone().push(1, &Reading(Some(1))).await;
        assert_eq!(kind(late), ErrorKind::InvalidArgument);
        assert_eq!(writer.status(), TopicWriterStatus::Raised);
        assert_eq!(readings.topic_writer().status(), writer.status());
    }

    #[tokio::test]
    async fn typed_checks_schema() {
        let connection = Connection::offline(1 << 20);
        let writer = writer_on(
            &connection,
            &batch(vec![]).schema(),
            "Reading",
            TopicLevelErrorPolicy::Raise,
        );
        let error = writer.typed::<Reading>().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Schema);
        assert_eq!(writer.status(), TopicWriterStatus::Active);
    }

    #[tokio::test]
    async fn wrong_builder_fails_first() {
        let connection = Connection::offline(1 << 20);
        let schema = crate::record_schema::<Reading>();
        let writer = writer_on(
            &connection,
            &schema,
            "Reading",
            TopicLevelErrorPolicy::Raise,
        );
        let error = writer.push(1, &Unbuilt).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Schema);
        assert_eq!(
            error.to_string(),
            "cannot build 'Reading' records: the builder gives no column 'value'"
        );
        writer.push(1, &Reading(Some(1))).await.unwrap();
    }

    #[tokio::test]
    async fn batch_shape_checked_first() {
        let writer = offline_writer(TopicLevelErrorPolicy::Raise);
        let schema = Arc::new(Schema::new(vec![Field::new("t", DataType::Int64, false)]));
        let values = Arc::new(Int64Array::from(vec![2, 1]));
        let batch = RecordBatch::try_new(schema, vec![values]).unwrap();
        let error = writer.push_batch(batch).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Schema);
        assert!(error.to_string().starts_with("column 't'"), "{error}");
    }

    #[tokio::test]
    async fn refused_chunk_dropped() {
        let (connection, _mock) =
            crate::mock::serve_stalled(|_, _| crate::mock::Reply::Bodies(Vec::new())).await;
        let schema = Arc::new(Schema::new(vec![
            Field::new(TIMESTAMP_COLUMN, DataType::Int64, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let writer = writer_on(
            &connection,
            &schema,
            "Reading",
            TopicLevelErrorPolicy::Raise,
        );
        writer
            .set_flush_policy(FlushPolicy::default().max_rows(1))
            .await
            .unwrap();
        let error = writer.push(1, &Reading(None)).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Schema);
        writer.push(2, &Reading(Some(2))).await.unwrap();
        writer.push(3, &Reading(Some(3))).await.unwrap();
    }

    #[tokio::test]
    async fn refused_rows_fail_close() {
        let (connection, _mock) =
            crate::mock::serve_uploads(|_, _| crate::mock::Reply::Bodies(Vec::new())).await;
        let schema = Schema::new(vec![
            Field::new(TIMESTAMP_COLUMN, DataType::Int64, false),
            Field::new("value", DataType::Int64, false),
        ]);
        let writer = writer_on(
            &connection,
            &schema,
            "Reading",
            TopicLevelErrorPolicy::Raise,
        );
        writer.push(1, &Reading(None)).await.unwrap();
        let error = writer.finalize(Some("camera unplugged")).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Schema);
        assert_eq!(writer.status(), TopicWriterStatus::FinalizedWithError);
        assert_eq!(writer.last_error(), Some(error.to_string()));
        let again = writer.finalize(None).await.unwrap_err();
        assert_eq!(again.kind(), ErrorKind::Schema);
        assert_eq!(again.to_string(), error.to_string());
    }
}
