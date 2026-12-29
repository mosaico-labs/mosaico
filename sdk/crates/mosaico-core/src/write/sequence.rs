//! The writer of a sequence: it creates the topics of a write session, and ends the session when
//! the code that writes succeeds or fails.

use std::sync::Arc;

use arrow_schema::SchemaRef;

use crate::comm::connection::Connection;
use crate::error::{Error, ErrorKind, Result};
use crate::locator::{self, new_topic_name};
use crate::metadata::UserMetadata;
use crate::ontology::{Encode, SerializationFormat};
use crate::write::batch_writer::BatchWriter;
use crate::write::data_writer::TopicDataWriter;
use crate::write::rows::record_schema;
use crate::write::schema_rules::check_schema;
use crate::write::session::{
    Interrupter, Session, SessionLevelErrorPolicy, SessionStatus, interrupted_error,
};
use crate::write::topic::{Close, Reporter, TopicLevelErrorPolicy, TopicState, TopicWriter};

const INTERRUPTED: &str = "interrupted";

/// A write session that adds topics to a sequence.
///
/// [`crate::MosaicoClient::sequence_create`] creates a sequence and opens a session on it;
/// [`crate::MosaicoClient::sequence_update`] opens a session on an existing sequence, to add
/// topics to it. The session creates topics with [`Self::topic_create`] or
/// [`Self::topic_create_for`], writes each through its [`TopicWriter`] or [`TopicDataWriter`],
/// and ends with one of:
/// - [`Self::finish`], which finalizes the topics and the session, so that the data becomes
///   readable;
/// - [`Self::abort`], which ends the session with its [`SessionLevelErrorPolicy`];
/// - [`Self::complete`], which calls one or the other from the outcome of your code.
///
/// Once one of these calls has started, the session ends in the background: dropping the future
/// of the call, for example with a timeout, stops only the wait. The session is still closed, as
/// long as the Tokio runtime runs and the client is open. [`crate::MosaicoClient::close`] stops
/// a close that takes too long, and the session can then stay open on the server.
///
/// If the server cannot be reached when the session is closed, for example because it is
/// restarting, these calls keep trying for about 30 seconds before they fail.
///
/// Dropping the writer without one of them applies no policy: the uploads of its topics are
/// cancelled, the data not uploaded yet is lost, the pushes on the writers of its topics fail
/// with [`crate::ErrorKind::Closed`], and the session stays open on the server, neither
/// finalized nor aborted. [`crate::MosaicoClient::sequence_delete`] aborts it, together with
/// the rest of the sequence. A `?` that returns early drops the writer, so prefer
/// [`Self::complete`] to end a session whatever the outcome.
///
/// One task drives the session: [`Self::topic_create`] takes `&mut self`, and the methods that
/// end the session take `self`. The writers of the topics can be moved to other tasks.
///
/// # Stopping early
///
/// To stop a recording before its end, for example on Ctrl+C, stop your code and then end the
/// session as usual: the data pushed until then is kept. Here `record_run` stands for your
/// code, which creates the topics and pushes the data, and `stop` for the future that ends the
/// recording, such as `tokio::signal::ctrl_c()`:
///
/// ```rust,no_run
/// # use mosaico_core::{Result, SequenceWriter};
/// # async fn record_run(_: &mut SequenceWriter) -> Result<()> {
/// #     Ok(())
/// # }
/// # async fn example(mut writer: SequenceWriter, stop: impl Future<Output = ()>) -> Result<()> {
/// let result = tokio::select! {
///     result = record_run(&mut writer) => result,
///     _ = stop => Ok(()),
/// };
/// writer.complete(result).await
/// # }
/// ```
///
/// Keep the call that ends the session out of the `select!`: if `stop` ends your code before
/// that call, the session stays open on the server.
///
/// # Examples
///
/// The session writes one batch and ends with [`Self::complete`], so that the
/// [`SessionLevelErrorPolicy::Delete`] policy deletes the new sequence if a step fails:
///
/// ```rust,no_run
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// use std::sync::Arc;
///
/// use mosaico_core::arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch};
/// use mosaico_core::arrow_schema::{DataType, Field, Schema};
/// use mosaico_core::{
///     ConnectOptions, MosaicoClient, SerializationFormat, SessionLevelErrorPolicy,
///     TopicLevelErrorPolicy,
/// };
///
/// let schema = Arc::new(Schema::new(vec![
///     Field::new("timestamp_ns", DataType::Int64, false),
///     Field::new("celsius", DataType::Float64, false),
/// ]));
/// let timestamps: ArrayRef = Arc::new(Int64Array::from(vec![1_000, 2_000, 3_000]));
/// let celsius: ArrayRef = Arc::new(Float64Array::from(vec![21.5, 21.6, 21.8]));
/// let batch = RecordBatch::try_new(schema.clone(), vec![timestamps, celsius])?;
///
/// let client = MosaicoClient::connect(ConnectOptions::new("localhost", 6726)).await?;
/// let mut writer = client
///     .sequence_create("run_042", None, SessionLevelErrorPolicy::Delete)
///     .await?;
/// let result = async {
///     let topic = writer
///         .topic_create(
///             "sensors/temperature",
///             "Temperature",
///             SerializationFormat::Default,
///             schema,
///             None,
///             TopicLevelErrorPolicy::Raise,
///         )
///         .await?;
///     topic.push_batch(batch).await
/// }
/// .await;
/// writer.complete(result).await?;
/// # Ok(())
/// # }
/// ```
pub struct SequenceWriter {
    session: Session,
    topics: Vec<Arc<TopicState>>,
}

impl std::fmt::Debug for SequenceWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SequenceWriter")
            .field("name", &self.name())
            .field("session_locator", &self.session_locator())
            .finish_non_exhaustive()
    }
}

impl SequenceWriter {
    pub(crate) async fn create(
        connection: &Connection,
        name: &str,
        metadata: Option<&UserMetadata>,
        on_error: SessionLevelErrorPolicy,
    ) -> Result<Self> {
        let session = Session::create(connection, name, metadata, on_error).await?;
        Ok(Self {
            session,
            topics: Vec::new(),
        })
    }

    pub(crate) async fn update(
        connection: &Connection,
        name: &str,
        on_error: SessionLevelErrorPolicy,
    ) -> Result<Self> {
        let session = Session::update(connection, name, on_error).await?;
        Ok(Self {
            session,
            topics: Vec::new(),
        })
    }

    /// Returns the name of the sequence the session writes to.
    pub fn name(&self) -> &str {
        self.session.sequence()
    }

    /// Returns the locator of the session on the server, as
    /// `sequence_name:session_identifier`, the form that [`crate::Session::locator`] has.
    pub fn session_locator(&self) -> &str {
        self.session.locator()
    }

    /// Returns a handle that interrupts the session from another task or thread, see
    /// [`Interrupter`].
    #[doc(hidden)]
    pub fn interrupter(&self) -> Interrupter {
        self.session.interrupter().clone()
    }

    /// Creates a topic in the sequence and returns its writer.
    ///
    /// The topic is created on the server at once, with `ontology_tag`, `format` and
    /// `metadata`, and its upload starts in the background. `topic_name` is
    /// [normalized](crate#concepts), so `imu` becomes `/imu`; after its leading `/`, the
    /// normalized name must begin with an ASCII letter or digit and hold only ASCII letters,
    /// digits, `-`, `_` and `/`. A topic name can be created only once in a sequence.
    ///
    /// `schema` is the Arrow schema of every record of the topic. It needs a non-nullable
    /// Int64 `timestamp_ns` column, field names made only of ASCII letters, digits and `_`,
    /// and distinct names among sibling fields, nested ones included. It is not checked against
    /// `ontology_tag`, but a typed read of the topic, such as
    /// [`crate::TopicHandler::get_data_streamer`], fails with [`crate::ErrorKind::Schema`] when
    /// the schema does not match the type of that tag. [`Self::topic_create_for`] takes the
    /// tag, the format and the schema from a type. `on_error` is the policy that
    /// [`TopicWriter::handle_error`] applies.
    ///
    /// If the returned future is dropped, or its answer is lost, the server may have created a
    /// topic that the session does not know: [`Self::finish`] then deletes that topic, with a
    /// notification of the sequence, so that the session can be finalized. With an API key
    /// ([`crate::ConnectOptions::api_key`]), this deletion needs a key with the delete
    /// permission; otherwise [`Self::finish`] fails.
    ///
    /// # Errors
    ///
    /// - [`crate::ErrorKind::Closed`] if the client is closed.
    /// - [`crate::ErrorKind::InvalidArgument`] if `topic_name` is not a valid name.
    /// - [`crate::ErrorKind::AlreadyExists`] if the topic was already created, in this session
    ///   or in an earlier one.
    /// - [`crate::ErrorKind::Schema`] if `schema` breaks the rules above.
    /// - Any other error of the server or the connection, such as
    ///   [`crate::ErrorKind::PermissionDenied`] or [`crate::ErrorKind::Connection`], with the
    ///   topic named in the message.
    pub async fn topic_create(
        &mut self,
        topic_name: &str,
        ontology_tag: &str,
        format: SerializationFormat,
        schema: SchemaRef,
        metadata: Option<&UserMetadata>,
        on_error: TopicLevelErrorPolicy,
    ) -> Result<TopicWriter> {
        if self.session.interrupter().interrupted() {
            return Err(interrupted_error());
        }
        let name = new_topic_name(topic_name)?;
        let locator = format!("{}{name}", self.session.sequence());
        if self.topics.iter().any(|topic| topic.name() == name) {
            return Err(Error::new(
                ErrorKind::AlreadyExists,
                format!("topic '{locator}' already created in this session"),
            ));
        }
        check_schema(&schema).map_err(|error| error.in_topic(&locator))?;
        let created = self
            .session
            .create_topic(&name, ontology_tag, format, metadata)
            .await?;
        let connection = self.session.connection();
        let reporter = Arc::new(Reporter::new(name, created.locator, connection.clone()));
        let writer = BatchWriter::open(
            connection,
            reporter.clone(),
            created.uuid,
            &schema,
            self.session.token(),
            self.session.interrupter().clone(),
            self.session.deletes_on_error(),
        );
        let topic = Arc::new(TopicState::new(
            ontology_tag.to_owned(),
            format,
            on_error,
            reporter,
            writer,
        ));
        self.topics.push(topic.clone());
        Ok(TopicWriter::new(topic))
    }

    /// Creates a topic for the type `T` and returns its writer, which takes only values of `T`.
    ///
    /// The topic gets the [`crate::Ontology::TAG`] and the [`Encode::SERIALIZATION_FORMAT`] of
    /// `T`, and the schema of [`crate::record_schema`]; [`TopicDataWriter::push`] then adds
    /// values of `T`. It works otherwise as [`Self::topic_create`].
    ///
    /// # Errors
    ///
    /// The errors of [`Self::topic_create`].
    pub async fn topic_create_for<T: Encode>(
        &mut self,
        topic_name: &str,
        metadata: Option<&UserMetadata>,
        on_error: TopicLevelErrorPolicy,
    ) -> Result<TopicDataWriter<T>> {
        let schema = record_schema::<T>();
        let format = T::SERIALIZATION_FORMAT;
        self.topic_create(topic_name, T::TAG, format, schema, metadata, on_error)
            .await
            .map(TopicDataWriter::new)
    }

    /// Returns a new handle to a topic created earlier in this session.
    ///
    /// `topic_name` is [normalized](crate#concepts), so `imu` and `/imu` name the same topic.
    /// The handle is a clone of the writer that [`Self::topic_create`] returned and shares its
    /// state; [`TopicWriter::typed`] turns it into a writer of typed values. It is returned
    /// also for a topic that is already finalized, whose pushes then fail with
    /// [`crate::ErrorKind::Closed`].
    ///
    /// # Errors
    ///
    /// [`crate::ErrorKind::NotFound`] if no topic of that name was created in this session.
    pub fn topic_writer(&self, topic_name: &str) -> Result<TopicWriter> {
        let name = locator::topic_name(topic_name);
        self.topics
            .iter()
            .find(|topic| topic.name() == name)
            .map(|topic| TopicWriter::new(topic.clone()))
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::NotFound,
                    format!("topic '{name}' was not created in this session"),
                )
            })
    }

    /// Finalizes the topics and the session, so that the data becomes readable.
    ///
    /// Each topic still open sends the data it holds and ends its upload, as
    /// [`TopicWriter::finalize`] does; the topics already finalized keep their status. Once
    /// every upload has ended, the session is finalized on the server. If any of this fails,
    /// the session is then closed with its [`SessionLevelErrorPolicy`], and the error is
    /// returned. The policy is not applied if the server cannot be reached to finalize the
    /// session. All of this goes on in the background if the returned future is dropped, see
    /// [`SequenceWriter`].
    ///
    /// Returns [`SessionStatus::Finalized`], or [`SessionStatus::Discarded`] if the session
    /// has no topic: it is then deleted instead of being finalized, and a sequence created by
    /// [`crate::MosaicoClient::sequence_create`] is left empty.
    ///
    /// # Errors
    ///
    /// - The error of a topic that could not be closed or whose upload failed, of the kind of
    ///   its cause.
    /// - [`crate::ErrorKind::FailedPrecondition`] if the server refuses to finalize the
    ///   session.
    /// - [`crate::ErrorKind::Connection`] if the server cannot be reached.
    /// - [`crate::ErrorKind::Closed`] if the client is closed.
    ///
    /// If the session could not be closed, the message says so and
    /// [`crate::Error::left_open`] returns `true`: the session, or the sequence, may still be
    /// on the server.
    pub async fn finish(self) -> Result<SessionStatus> {
        in_background(self.finish_session()).await
    }

    async fn finish_session(self) -> Result<SessionStatus> {
        if self.session.interrupter().interrupted() {
            return self.close_interrupted(Vec::new()).await;
        }
        let closed =
            futures::future::join_all(self.topics.iter().map(|topic| topic.close(Close::Finish)))
                .await;
        if self.session.interrupter().interrupted() {
            return self.close_interrupted(closed).await;
        }
        let failed = closed
            .into_iter()
            .find_map(Result::err)
            .or_else(|| self.upload_failure());
        let error = match failed {
            Some(error) => error,
            None => match self.session.finalize(&self.topics).await {
                Ok(status) => return Ok(status),
                Err(error) if error.kind() == ErrorKind::Connection => {
                    return Err(error.unanswered(false));
                }
                Err(error) => error,
            },
        };
        match self.session.abort(&error.to_string(), &self.topics).await {
            Err(abort) if abort.left_open() => Err(error.left_open_by(&abort)),
            _ => Err(error),
        }
    }

    /// Ends the session from the outcome of the work done in it: [`Self::finish`] if `result`
    /// is `Ok`, [`Self::abort`] with the error's message as reason if it is an error.
    ///
    /// This applies the session's error policy to a failure of your code, as the `with` block
    /// of a session does in the Python package. On success it returns the value of `result`; a
    /// session without topics is then discarded, as [`Self::finish`] describes, which is not an
    /// error.
    ///
    /// # Errors
    ///
    /// - If `result` is an error, that error, once the session is aborted. If the abort could
    ///   not close the session, the message says so and [`crate::Error::left_open`] returns
    ///   `true`.
    /// - Otherwise, the errors of [`Self::finish`].
    ///
    /// # Examples
    ///
    /// Here `record_run` stands for your code, which creates the topics and pushes the data.
    /// [`Error::other`] turns an error that does not come from the SDK, such as a file that
    /// cannot be read, into the [`Error`] that this method takes:
    ///
    /// ```rust,no_run
    /// # use mosaico_core::{MosaicoClient, Result, SequenceWriter};
    /// # async fn record_run(_: &mut SequenceWriter, _: &str) -> Result<u64> {
    /// #     Ok(0)
    /// # }
    /// # async fn example(client: MosaicoClient) -> Result<()> {
    /// use mosaico_core::{Error, SessionLevelErrorPolicy};
    ///
    /// let mut writer = client
    ///     .sequence_create("run_042", None, SessionLevelErrorPolicy::Report)
    ///     .await?;
    /// let result = async {
    ///     let settings = std::fs::read_to_string("robot.json").map_err(Error::other)?;
    ///     record_run(&mut writer, &settings).await
    /// }
    /// .await;
    /// let records = writer.complete(result).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn complete<T>(self, result: Result<T>) -> Result<T> {
        let error = match result {
            Ok(value) => return self.finish().await.map(|_| value),
            Err(error) => error,
        };
        match self.abort(&error.to_string()).await {
            Err(abort) if abort.left_open() => Err(error.left_open_by(&abort)),
            _ => Err(error),
        }
    }

    /// Ends the session without finalizing it normally, applying its
    /// [`SessionLevelErrorPolicy`].
    ///
    /// `reason` is the cause of the failure. With [`SessionLevelErrorPolicy::Report`], each
    /// topic still open sends the data its writer holds, ends its upload and gets `reason` as a
    /// notification; the sequence gets one too, and the session is finalized, or deleted if it
    /// has no topic. With [`SessionLevelErrorPolicy::Delete`], the uploads are cancelled at once
    /// and the session is deleted, with the sequence if this session created it. All of this
    /// goes on in the background if the returned future is dropped, see [`SequenceWriter`].
    ///
    /// # Errors
    ///
    /// Returns an error if the policy could not be applied, for example because the
    /// connection was lost; [`crate::Error::left_open`] then tells whether the session, or the
    /// sequence, may still be on the server. With [`SessionLevelErrorPolicy::Report`], a
    /// session that was closed but whose notification could not be sent gives an error that
    /// says so, with `left_open` returning `false`.
    pub async fn abort(self, reason: &str) -> Result<()> {
        let reason = reason.to_owned();
        in_background(async move { self.abort_session(&reason).await }).await
    }

    async fn abort_session(self, reason: &str) -> Result<()> {
        let close = if self.session.deletes_on_error() {
            self.session.cancel_uploads();
            Close::Discard(reason)
        } else {
            Close::Report(reason)
        };
        futures::future::join_all(self.topics.iter().map(|topic| topic.close(close))).await;
        self.session.abort(reason, &self.topics).await
    }

    fn upload_failure(&self) -> Option<Error> {
        self.topics.iter().find_map(|topic| topic.upload_failure())
    }

    async fn close_interrupted(self, finished: Vec<Result<()>>) -> Result<SessionStatus> {
        if !self.session.deletes_on_error() {
            let cut = self
                .topics
                .iter()
                .zip(&finished)
                .filter(|(_, closed)| matches!(closed, Err(e) if e.kind() == ErrorKind::Closed))
                .map(|(topic, _)| topic.report(INTERRUPTED));
            futures::future::join_all(cut).await;
        }
        match self.abort_session(INTERRUPTED).await {
            Err(abort) if abort.left_open() => Err(interrupted_error().left_open_by(&abort)),
            _ => Err(interrupted_error()),
        }
    }
}

async fn in_background<T: Send + 'static>(
    close: impl Future<Output = Result<T>> + Send + 'static,
) -> Result<T> {
    tokio::spawn(close).await.unwrap_or_else(|e| {
        Err(
            Error::new(ErrorKind::Stream, "the task that ends the session failed")
                .with_source(e)
                .session_left_open(),
        )
    })
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;
    use std::time::Duration;

    use arrow_array::{ArrayRef, BinaryArray, Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use futures::FutureExt;
    use futures::future::BoxFuture;
    use prost::Message as _;

    use super::*;
    use crate::comm::proto;
    use crate::mock::{Reply, serve_stalled, serve_uploads};
    use crate::ontology::TIMESTAMP_COLUMN;

    fn offline(policy: SessionLevelErrorPolicy) -> SequenceWriter {
        SequenceWriter {
            session: Session::offline(policy),
            topics: Vec::new(),
        }
    }

    fn answer(action: &str, _: &[u8]) -> Reply {
        Reply::Bodies(match action {
            "topic_create" => vec![
                proto::responses::ResourceUuid {
                    uuid: "u".to_owned(),
                }
                .encode_to_vec(),
            ],
            _ => Vec::new(),
        })
    }

    fn row(timestamp_ns: i64) -> RecordBatch {
        let column: ArrayRef = Arc::new(Int64Array::from(vec![timestamp_ns]));
        RecordBatch::try_from_iter([(TIMESTAMP_COLUMN, column)]).unwrap()
    }

    async fn with_topic(
        policy: SessionLevelErrorPolicy,
        on_error: TopicLevelErrorPolicy,
        connection: Connection,
    ) -> (SequenceWriter, TopicWriter) {
        let mut writer = SequenceWriter {
            session: Session::offline_on(policy, connection),
            topics: Vec::new(),
        };
        let topic = writer
            .topic_create(
                "imu",
                "IMU",
                SerializationFormat::Default,
                row(1).schema(),
                None,
                on_error,
            )
            .await
            .unwrap();
        (writer, topic)
    }

    async fn with_rows(
        policy: SessionLevelErrorPolicy,
        connection: Connection,
    ) -> (SequenceWriter, TopicWriter) {
        let (writer, topic) = with_topic(policy, TopicLevelErrorPolicy::Raise, connection).await;
        for _ in 0..3 {
            topic.push_row(row(1)).await.unwrap();
        }
        (writer, topic)
    }

    async fn feed(topic: &TopicWriter, timestamps: [i64; 4]) -> Result<()> {
        for timestamp_ns in timestamps {
            if let Err(error) = topic.push_row(row(timestamp_ns)).await
                && topic.handle_error(error).await?.is_break()
            {
                break;
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn late_record_outcomes() {
        for (on_error, written, last) in [
            (TopicLevelErrorPolicy::Raise, 0, "sequence_delete"),
            (TopicLevelErrorPolicy::Ignore, 3, "session_finalize"),
            (TopicLevelErrorPolicy::Finalize, 2, "session_finalize"),
        ] {
            let (connection, mock) = serve_uploads(answer).await;
            let (writer, topic) =
                with_topic(SessionLevelErrorPolicy::Delete, on_error, connection).await;
            let fed = feed(&topic, [1, 2, 1, 3]).await;
            let completed = writer.complete(fed).await;
            assert_eq!(mock.actions().last().unwrap(), last, "{on_error:?}");
            assert_eq!(completed.is_ok(), last == "session_finalize");
            assert_eq!(topic.written_record_count(), written, "{on_error:?}");
        }
    }

    #[tokio::test]
    async fn interrupt_stops_feeding() {
        for policy in [
            SessionLevelErrorPolicy::Report,
            SessionLevelErrorPolicy::Delete,
        ] {
            let (connection, mock) = serve_uploads(answer).await;
            let (writer, topic) =
                with_topic(policy, TopicLevelErrorPolicy::Ignore, connection).await;
            writer.session.interrupter().interrupt();
            let error = feed(&topic, [1, 2, 3, 4]).await.unwrap_err();
            assert_eq!(error.to_string(), interrupted_error().to_string());
            assert_eq!(mock.actions(), ["topic_create"], "{policy:?}");
        }
    }

    #[tokio::test]
    async fn abort_sends_rows() {
        for (policy, interrupted, sent) in [
            (SessionLevelErrorPolicy::Report, false, 3),
            (SessionLevelErrorPolicy::Report, true, 0),
            (SessionLevelErrorPolicy::Delete, false, 0),
        ] {
            let (connection, mock) = serve_uploads(answer).await;
            let (writer, topic) = with_rows(policy, connection).await;
            if interrupted {
                writer.session.interrupter().interrupt();
            }
            writer.abort("camera unplugged").await.unwrap();
            assert_eq!(topic.written_record_count(), sent, "{policy:?}");
            assert_eq!(mock.rows() as u64, sent, "{policy:?}");
        }
    }

    #[tokio::test]
    async fn dropped_close_goes_on() {
        type End = fn(SequenceWriter) -> BoxFuture<'static, bool>;
        let finish: End = |writer| async { writer.finish().await.is_ok() }.boxed();
        let complete: End = |writer| async { writer.complete(Ok(())).await.is_ok() }.boxed();
        let abort: End = |writer| async { writer.abort("stop").await.is_ok() }.boxed();
        for (policy, end, last) in [
            (SessionLevelErrorPolicy::Report, finish, "session_finalize"),
            (
                SessionLevelErrorPolicy::Report,
                complete,
                "session_finalize",
            ),
            (SessionLevelErrorPolicy::Report, abort, "session_finalize"),
            (SessionLevelErrorPolicy::Delete, abort, "sequence_delete"),
        ] {
            let (connection, mock) = serve_uploads(answer).await;
            let (writer, _) = with_rows(policy, connection).await;
            assert!(end(writer).now_or_never().is_none());
            let closed = async {
                while mock.actions().last().is_none_or(|action| action != last) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            };
            tokio::time::timeout(Duration::from_secs(5), closed)
                .await
                .unwrap_or_else(|_| panic!("no {last} in {:?}", mock.actions()));
        }
    }

    #[tokio::test]
    async fn abort_skips_blocked_push() {
        let (connection, mock) = serve_stalled(answer).await;
        let mut writer = SequenceWriter {
            session: Session::offline_on(SessionLevelErrorPolicy::Delete, connection),
            topics: Vec::new(),
        };
        let schema = Arc::new(Schema::new(vec![
            Field::new(TIMESTAMP_COLUMN, DataType::Int64, false),
            Field::new("data", DataType::Binary, false),
        ]));
        let topic = writer
            .topic_create(
                "cam",
                "Blob",
                SerializationFormat::Default,
                schema.clone(),
                None,
                TopicLevelErrorPolicy::Raise,
            )
            .await
            .unwrap();
        let frame = vec![0u8; 64 << 10];
        let data: ArrayRef = Arc::new(BinaryArray::from_iter_values(std::iter::repeat_n(
            frame.as_slice(),
            16,
        )));
        let pushes = tokio::spawn(async move {
            for start in (0..4096).step_by(16) {
                let timestamps: ArrayRef =
                    Arc::new(Int64Array::from_iter_values(start..start + 16));
                let batch =
                    RecordBatch::try_new(schema.clone(), vec![timestamps, data.clone()]).unwrap();
                if let Err(error) = topic.push_batch(batch).await {
                    return Some(error);
                }
            }
            None
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!pushes.is_finished());
        tokio::time::timeout(Duration::from_secs(5), writer.abort("stop"))
            .await
            .expect("abort waited for the blocked push")
            .unwrap();
        let error = tokio::time::timeout(Duration::from_secs(5), pushes)
            .await
            .unwrap()
            .unwrap()
            .expect("the push should fail");
        assert_eq!(error.kind(), ErrorKind::Closed, "{error}");
        assert_eq!(
            mock.actions(),
            ["topic_create", "info", "session_abort", "sequence_delete"]
        );
    }

    #[tokio::test]
    async fn schema_error_named() {
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "x",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let error = offline(SessionLevelErrorPolicy::Report)
            .topic_create(
                "imu",
                "IMU",
                SerializationFormat::Default,
                schema,
                None,
                TopicLevelErrorPolicy::Raise,
            )
            .await
            .err()
            .unwrap();
        assert_eq!(error.kind(), ErrorKind::Schema);
        assert!(
            error.to_string().starts_with("topic 'run/imu': "),
            "{error}"
        );
    }

    #[tokio::test]
    async fn complete_err_returns_error() {
        for policy in [
            SessionLevelErrorPolicy::Report,
            SessionLevelErrorPolicy::Delete,
        ] {
            let unplugged = std::io::Error::other("camera unplugged");
            let failed: Result<()> = Err(Error::other(unplugged));
            let (connection, _) = serve_uploads(|action, _| match action {
                "info" => Reply::Bodies(Vec::new()),
                _ => Reply::Refuse(tonic::Status::unavailable("connection reset")),
            })
            .await;
            let writer = SequenceWriter {
                session: Session::offline_on(policy, connection),
                topics: Vec::new(),
            };
            let error = writer.complete(failed).await.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Other);
            assert!(error.source().unwrap().is::<std::io::Error>());
            assert!(error.left_open() && error.left_open_uncertain());
            assert!(
                error
                    .to_string()
                    .starts_with("camera unplugged; the session may stay open on the server")
            );
        }
    }

    #[tokio::test]
    async fn interrupted_finish() {
        for policy in [
            SessionLevelErrorPolicy::Report,
            SessionLevelErrorPolicy::Delete,
        ] {
            let writer = offline(policy);
            writer.session.interrupter().interrupt();
            let error = writer.finish().await.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Closed);
            assert!(error.left_open() && error.left_open_uncertain());
            assert!(error.to_string().starts_with(&format!(
                "{}; the session may stay open on the server",
                interrupted_error()
            )));
        }
    }

    #[tokio::test]
    async fn interrupted_topic_create() {
        let mut writer = offline(SessionLevelErrorPolicy::Report);
        writer.session.interrupter().interrupt();
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "timestamp_ns",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let Err(error) = writer
            .topic_create(
                "/imu",
                "IMU",
                SerializationFormat::Default,
                schema,
                None,
                TopicLevelErrorPolicy::Finalize,
            )
            .await
        else {
            panic!("topic created after an interrupt");
        };
        assert_eq!(error.to_string(), interrupted_error().to_string());
        assert!(writer.topics.is_empty());
    }

    #[tokio::test]
    async fn lost_server_ends_finish() {
        let (connection, mock) =
            serve_uploads(|_, _| Reply::Refuse(tonic::Status::unavailable("connection reset")))
                .await;
        let writer = SequenceWriter {
            session: Session::offline_on(SessionLevelErrorPolicy::Delete, connection),
            topics: Vec::new(),
        };
        let error = writer.finish().await.unwrap_err();
        assert!(error.left_open_uncertain());
        assert_eq!(
            error.to_string(),
            "connection reset (Unavailable); the session may stay open on the server"
        );
        let actions = mock.actions();
        assert!(actions.iter().all(|action| action == "session_finalize"));
        assert!(actions.len() <= 6, "{} requests", actions.len());
    }

    #[tokio::test]
    async fn complete_ok_finishes() {
        let error = offline(SessionLevelErrorPolicy::Report)
            .complete(Ok(7))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Connection);
        assert!(error.left_open());
    }
}
