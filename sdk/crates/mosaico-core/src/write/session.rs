//! A write session on the server: how it is opened and ended, what happens to its data after an
//! error, and the handle that interrupts it.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::Instant;

use crate::comm::action::ActionKind;
use crate::comm::connection::Connection;
use crate::comm::proto;
use crate::error::{Error, ErrorKind, Result};
use crate::locator::{new_sequence_name, sequence_name};
use crate::metadata::UserMetadata;
use crate::ontology::SerializationFormat;
use crate::scope::{Scope, Token};
use crate::write::topic::TopicState;

/// A handle that stops a write session from another task or thread, for example on Ctrl+C.
///
/// [`crate::SequenceWriter::interrupter`] gives one; its clones share the same state. After
/// [`Self::interrupt`]:
/// - [`crate::SequenceWriter::topic_create`] and the pushes of the session's topics fail with
///   [`crate::ErrorKind::Closed`];
/// - the topics stop sending the data they still hold;
/// - [`crate::SequenceWriter::finish`] does not end the session normally: it applies its
///   [`SessionLevelErrorPolicy`], as [`crate::SequenceWriter::abort`] does, and returns a
///   [`crate::ErrorKind::Closed`] error;
/// - the calls that end the session try again only once if the server cannot be reached, instead
///   of waiting for it.
///
/// The interrupt does not end the session by itself: the task that writes sees its calls fail,
/// and then ends the session as usual, for example with [`crate::SequenceWriter::complete`].
/// An interrupt cannot be undone.
///
/// The interrupt wakes no call that is already waiting. A push that waits for room in the
/// topic's queue fails only once the upload frees room or ends, so it keeps waiting while the
/// server does not read the upload. A call that ends the session after the interrupt
/// ([`crate::SequenceWriter::finish`], [`crate::SequenceWriter::abort`] or
/// [`crate::SequenceWriter::complete`]) waits for that push and for the upload under
/// [`SessionLevelErrorPolicy::Report`], while under [`SessionLevelErrorPolicy::Delete`] it
/// cancels the uploads first, which stops the push. Dropping the future of the push, or closing
/// the client, stops it too.
#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct Interrupter(Arc<AtomicBool>);

impl Interrupter {
    /// Creates a handle that is not attached to a session.
    #[doc(hidden)]
    #[must_use]
    pub fn new() -> Self {
        Self(Arc::default())
    }

    /// Interrupts the session.
    ///
    /// It returns at once, without waiting for the session to stop, and may be called any
    /// number of times.
    pub fn interrupt(&self) {
        self.0.store(true, Ordering::Relaxed);
    }

    /// Returns whether [`Self::interrupt`] was called on this handle or on one of its clones.
    #[must_use]
    pub fn interrupted(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }

    /// Returns an identifier shared by this handle and its clones.
    #[doc(hidden)]
    #[must_use]
    pub fn id(&self) -> usize {
        Arc::as_ptr(&self.0) as usize
    }
}

const FINALIZE_WAIT: Duration = Duration::from_millis(200);
const FINALIZE_WAITS: u32 = 10;
/// Long enough for a restart of the server.
const SERVER_WAIT: Duration = Duration::from_secs(30);

pub(crate) fn interrupted_error() -> Error {
    Error::new(ErrorKind::Closed, "the write session was interrupted")
}

pub(crate) struct CreatedTopic {
    pub(crate) locator: String,
    pub(crate) uuid: String,
}

/// What a write session does with its data when it fails or is aborted.
///
/// The policy is given to [`crate::MosaicoClient::sequence_create`] or
/// [`crate::MosaicoClient::sequence_update`]. It applies when
/// [`crate::SequenceWriter::abort`] is called, when [`crate::SequenceWriter::complete`] gets
/// an error, and when [`crate::SequenceWriter::finish`] fails, for example because the upload
/// of a topic failed. A session that finishes without error is finalized whatever its policy,
/// or discarded if it has no topic (see [`SessionStatus::Discarded`]).
///
/// Dropping a [`crate::SequenceWriter`] without ending it applies no policy: the uploads of its
/// topics are cancelled and nothing is finalized, deleted or reported, so the session stays
/// open on the server.
///
/// When the policy cannot be applied, for example because the connection was lost,
/// [`crate::Error::left_open`] returns `true` on the returned error. The errors of
/// [`crate::SequenceWriter::finish`] and [`crate::SequenceWriter::complete`] also say so in
/// their message, while [`crate::SequenceWriter::abort`] returns the error of the request that
/// failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SessionLevelErrorPolicy {
    /// Keeps the data pushed until the failure and reports the error.
    ///
    /// The reason of the failure is sent to the server as a notification of the sequence. On
    /// abort, each topic still open sends the data its writer holds, gets the reason as a
    /// notification of the topic, and is closed. The session is then finalized, so that the
    /// data becomes readable; a session without topics is deleted instead. A topic whose upload
    /// failed, or whose creation was not confirmed, may be deleted, with a notification of the
    /// sequence, so that the rest of the session can be finalized; if every topic of the
    /// session is deleted this way, the session is deleted too. As for [`Self::Delete`], with
    /// an API key ([`crate::ConnectOptions::api_key`]) these deletions need a key with the
    /// delete permission: otherwise the session stays open on the server.
    Report,
    /// Deletes the data of the session.
    ///
    /// The uploads of the topics are cancelled at once, and the session is deleted with its
    /// topics. If the session created the sequence, with
    /// [`crate::MosaicoClient::sequence_create`], the whole sequence is deleted; a session of
    /// [`crate::MosaicoClient::sequence_update`] deletes only the topics it added. With an API
    /// key ([`crate::ConnectOptions::api_key`]), deleting needs a key with the delete
    /// permission: otherwise the session stays open on the server.
    ///
    /// [`Self::Abort`] is an alias of this policy.
    Delete,
}

impl SessionLevelErrorPolicy {
    /// Alias of [`Self::Delete`].
    #[allow(non_upper_case_globals, reason = "it is named like the variants")]
    pub const Abort: Self = Self::Delete;
}

/// How [`crate::SequenceWriter::finish`] ended a session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SessionStatus {
    /// The session was finalized: its data is readable.
    Finalized,
    /// The session had no topics, so it was deleted instead of being finalized. No data was
    /// uploaded, and a sequence created by [`crate::MosaicoClient::sequence_create`] is left
    /// empty.
    Discarded,
}

pub(crate) struct Session {
    connection: Connection,
    scope: Scope,
    sequence: String,
    locator: String,
    uuid: String,
    policy: SessionLevelErrorPolicy,
    owns_sequence: bool,
    unconfirmed: Mutex<Vec<String>>,
    interrupter: Interrupter,
    server_wait: Duration,
}

impl Session {
    pub(crate) async fn create(
        connection: &Connection,
        sequence: &str,
        metadata: Option<&UserMetadata>,
        policy: SessionLevelErrorPolicy,
    ) -> Result<Self> {
        let sequence = new_sequence_name(sequence)?.to_owned();
        let request = proto::requests::SequenceCreate {
            locator: sequence.clone(),
            user_metadata: metadata.map_or_default(UserMetadata::to_wire),
        };
        connection
            .action_empty(ActionKind::SequenceCreate, &request)
            .await
            .map_err(|error| match error.kind() {
                ErrorKind::AlreadyExists => Error::new(
                    ErrorKind::AlreadyExists,
                    format!("sequence '{sequence}' already exists"),
                ),
                _ => error.unanswered(true),
            })?;
        match Self::open(connection, sequence.clone(), policy, true).await {
            Ok(session) => Ok(session),
            Err(error) => {
                let request = proto::requests::ResourceLocator { locator: sequence };
                match connection
                    .action_empty(ActionKind::SequenceDelete, &request)
                    .await
                {
                    Ok(()) => Err(error),
                    Err(cleanup) if cleanup.kind() == ErrorKind::NotFound => Err(error),
                    Err(cleanup) => Err(error.left_open_by(&cleanup.sequence_left_open())),
                }
            }
        }
    }

    pub(crate) async fn update(
        connection: &Connection,
        sequence: &str,
        policy: SessionLevelErrorPolicy,
    ) -> Result<Self> {
        let sequence = sequence_name(sequence)?.to_owned();
        Self::open(connection, sequence, policy, false)
            .await
            .map_err(|error| error.unanswered(false))
    }

    async fn open(
        connection: &Connection,
        sequence: String,
        policy: SessionLevelErrorPolicy,
        owns_sequence: bool,
    ) -> Result<Self> {
        let request = proto::requests::ResourceLocator {
            locator: sequence.clone(),
        };
        let created: proto::responses::SessionCreate = connection
            .action(ActionKind::SessionCreate, &request)
            .await?;
        Ok(Self {
            connection: connection.clone(),
            scope: connection.scope().child("sequence writer"),
            sequence,
            locator: created.locator,
            uuid: created.uuid,
            policy,
            owns_sequence,
            unconfirmed: Mutex::default(),
            interrupter: Interrupter::new(),
            server_wait: SERVER_WAIT,
        })
    }

    pub(crate) fn connection(&self) -> &Connection {
        &self.connection
    }

    pub(crate) fn deletes_on_error(&self) -> bool {
        self.policy == SessionLevelErrorPolicy::Delete
    }

    pub(crate) fn sequence(&self) -> &str {
        &self.sequence
    }

    pub(crate) fn locator(&self) -> &str {
        &self.locator
    }

    pub(crate) fn interrupter(&self) -> &Interrupter {
        &self.interrupter
    }

    pub(crate) async fn create_topic(
        &self,
        name: &str,
        ontology_tag: &str,
        format: SerializationFormat,
        metadata: Option<&UserMetadata>,
    ) -> Result<CreatedTopic> {
        let locator = format!("{}{name}", self.sequence);
        let request = proto::requests::TopicCreate {
            locator: locator.clone(),
            session_uuid: self.uuid.clone(),
            serialization_format: format.to_proto(),
            ontology_tag: ontology_tag.to_owned(),
            user_metadata: metadata.map_or_default(UserMetadata::to_wire),
        };
        self.unconfirmed().push(locator.clone());
        let created: proto::responses::ResourceUuid = self
            .connection
            .action(ActionKind::TopicCreate, &request)
            .await
            .map_err(|error| match error.kind() {
                ErrorKind::AlreadyExists => Error::new(
                    ErrorKind::AlreadyExists,
                    format!("topic '{locator}' already exists"),
                ),
                _ => error.in_topic(&locator),
            })?;
        self.unconfirmed()
            .retain(|unconfirmed| *unconfirmed != locator);
        Ok(CreatedTopic {
            locator,
            uuid: created.uuid,
        })
    }

    fn unconfirmed(&self) -> std::sync::MutexGuard<'_, Vec<String>> {
        self.unconfirmed
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn token(&self) -> Arc<Token> {
        self.scope.token()
    }

    pub(super) fn cancel_uploads(&self) {
        self.scope.close();
    }

    pub(super) async fn abort(self, reason: &str, topics: &[Arc<TopicState>]) -> Result<()> {
        self.wait_for_server()
            .await
            .map_err(Error::session_left_open)?;
        match self.policy {
            SessionLevelErrorPolicy::Report => {
                let message = format!(
                    "session {} of sequence '{}' failed: {reason}",
                    self.locator, self.sequence
                );
                let reported = self
                    .connection
                    .notify_error(
                        ActionKind::SequenceNotificationCreate,
                        &self.sequence,
                        message,
                    )
                    .await;
                let closed = if topics.is_empty() {
                    self.send_abort().await
                } else {
                    self.finalize(topics).await.map(|_| ())
                };
                match closed {
                    Ok(()) => reported.map_err(|error| {
                        error.prefixed("the session was closed, but its error was not reported")
                    }),
                    Err(error) => Err(error.session_left_open()),
                }
            }
            SessionLevelErrorPolicy::Delete => {
                let deleted = self.send_abort().await.map_err(Error::session_left_open);
                if !self.owns_sequence {
                    return deleted;
                }
                let request = proto::requests::ResourceLocator {
                    locator: self.sequence.clone(),
                };
                let removed = self
                    .connection
                    .action_empty(ActionKind::SequenceDelete, &request)
                    .await;
                match (removed, deleted) {
                    (Ok(()), _) => Ok(()),
                    (Err(_), Err(session)) if session.left_open() => Err(session),
                    (Err(error), _) => Err(error.sequence_left_open()),
                }
            }
        }
    }

    pub(super) async fn finalize(&self, topics: &[Arc<TopicState>]) -> Result<SessionStatus> {
        let mut failed: Vec<(&str, Error, bool)> = topics
            .iter()
            .filter_map(|topic| {
                let (error, end_sent) = topic.failed_upload()?;
                Some((topic.locator(), error, end_sent))
            })
            .collect();
        let mut unconfirmed = self.unconfirmed().clone();
        let mut kept = topics.len();
        let mut waits = 0;
        loop {
            let refusal = match self.send_finalize().await {
                Ok(status) => return Ok(status),
                Err(error) => error,
            };
            let index = match refused_topic(&refusal, &self.locator, &failed, &unconfirmed) {
                Refusal::Finalized => return Ok(SessionStatus::Finalized),
                Refusal::Unconfirmed(index) => {
                    let locator = unconfirmed.swap_remove(index);
                    self.delete_refused(&refusal, &locator, "its creation was not confirmed")
                        .await?;
                    continue;
                }
                Refusal::Empty(index) => index,
                Refusal::Uploading(index) if !failed[index].2 => index,
                Refusal::Uploading(_) if waits < FINALIZE_WAITS => {
                    waits += 1;
                    tokio::time::sleep(FINALIZE_WAIT).await;
                    continue;
                }
                Refusal::Uploading(_) | Refusal::Other => return Err(refusal),
            };
            let (locator, cause, _) = failed.swap_remove(index);
            self.delete_refused(&refusal, locator, &cause.to_string())
                .await?;
            kept -= 1;
            if kept == 0 {
                return self.send_abort().await.map(|()| SessionStatus::Discarded);
            }
        }
    }

    async fn delete_refused(&self, refusal: &Error, locator: &str, cause: &str) -> Result<()> {
        let request = proto::requests::ResourceLocator {
            locator: locator.to_owned(),
        };
        if let Err(denied) = self
            .connection
            .action_empty(ActionKind::TopicDelete, &request)
            .await
        {
            return Err(Error::new(
                refusal.kind(),
                format!("{refusal}; topic '{locator}' could not be deleted: {denied}"),
            ));
        }
        let message = format!("topic '{locator}' was deleted: {cause}");
        let _ = self
            .connection
            .notify_error(
                ActionKind::SequenceNotificationCreate,
                &self.sequence,
                message,
            )
            .await;
        Ok(())
    }

    async fn send_abort(&self) -> Result<()> {
        let request = proto::requests::SessionAbort {
            target: Some(proto::requests::session_abort::Target::SessionUuid(
                self.uuid.clone(),
            )),
        };
        self.connection
            .action_empty(ActionKind::SessionAbort, &request)
            .await
    }

    async fn send_finalize(&self) -> Result<SessionStatus> {
        let request = proto::requests::SessionUuid {
            session_uuid: self.uuid.clone(),
        };
        let finalize = || {
            self.connection
                .action_or_default(ActionKind::SessionFinalize, &request)
        };
        let reply: proto::responses::SessionFinalize = self.until_answered(finalize).await?;
        Ok(if reply.discarded {
            SessionStatus::Discarded
        } else {
            SessionStatus::Finalized
        })
    }

    async fn wait_for_server(&self) -> Result<()> {
        let info = || self.connection.do_action(ActionKind::Info, Vec::new());
        match self.until_answered(info).await {
            Err(error) if error.kind() == ErrorKind::Connection => Err(error),
            _ => Ok(()),
        }
    }

    async fn until_answered<T, F>(&self, call: impl Fn() -> F) -> Result<T>
    where
        F: Future<Output = Result<T>>,
    {
        let lost = |error: &Error| error.kind() == ErrorKind::Connection;
        let mut answer = call().await;
        let deadline = Instant::now() + self.server_wait;
        while answer.as_ref().is_err_and(lost) {
            tokio::time::sleep(FINALIZE_WAIT).await;
            answer = call().await;
            if self.interrupter.interrupted() || Instant::now() >= deadline {
                break;
            }
        }
        answer
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Refusal {
    Finalized,
    Unconfirmed(usize),
    Empty(usize),
    Uploading(usize),
    Other,
}

fn refused_topic(
    refusal: &Error,
    session: &str,
    failed: &[(&str, Error, bool)],
    unconfirmed: &[String],
) -> Refusal {
    if refusal.kind() != ErrorKind::FailedPrecondition {
        return Refusal::Other;
    }
    let text = refusal.to_string();
    if text.contains(&format!("Session `{session}` already finalized")) {
        return Refusal::Finalized;
    }
    for (index, (locator, _, _)) in failed.iter().enumerate() {
        if text.contains(&format!("DoPut not called for topic `{locator}`")) {
            return Refusal::Empty(index);
        }
        if text.contains(&format!("Topic `{locator}` is already uploading data")) {
            return Refusal::Uploading(index);
        }
    }
    let empty =
        |locator: &String| text.contains(&format!("DoPut not called for topic `{locator}`"));
    match unconfirmed.iter().position(empty) {
        Some(index) => Refusal::Unconfirmed(index),
        None => Refusal::Other,
    }
}

#[cfg(test)]
impl Session {
    pub(crate) fn offline(policy: SessionLevelErrorPolicy) -> Self {
        Self::offline_on(policy, Connection::offline(1 << 20))
    }

    pub(crate) fn offline_on(policy: SessionLevelErrorPolicy, connection: Connection) -> Self {
        Self {
            scope: connection.scope().child("sequence writer"),
            connection,
            sequence: "run".to_owned(),
            locator: "run:1".to_owned(),
            uuid: "uuid-1".to_owned(),
            policy,
            owns_sequence: true,
            unconfirmed: Mutex::default(),
            interrupter: Interrupter::new(),
            server_wait: 5 * FINALIZE_WAIT,
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.scope.close();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use super::*;

    fn offline_session(policy: SessionLevelErrorPolicy) -> Session {
        Session::offline(policy)
    }

    #[test]
    fn abort_is_delete() {
        assert_eq!(
            SessionLevelErrorPolicy::Abort,
            SessionLevelErrorPolicy::Delete
        );
    }

    #[test]
    fn refused_topic_matching() {
        let failed = vec![
            (
                "run/imu",
                Error::new(ErrorKind::Connection, "broken pipe"),
                false,
            ),
            ("run/imu2", Error::new(ErrorKind::Connection, "reset"), true),
        ];
        let refusal = |kind, topic: &str| {
            Error::new(
                kind,
                format!(
                    "DoPut not called for topic `{topic}`. At least one with an empty batch is required to finalize the topic. (FailedPrecondition)"
                ),
            )
        };
        let named = refusal(ErrorKind::FailedPrecondition, "run/imu2");
        assert_eq!(
            refused_topic(&named, "run:1", &failed, &[]),
            Refusal::Empty(1)
        );
        let other = refusal(ErrorKind::FailedPrecondition, "run/camera");
        assert_eq!(refused_topic(&other, "run:1", &failed, &[]), Refusal::Other);
        let lost = refusal(ErrorKind::Connection, "run/imu");
        assert_eq!(refused_topic(&lost, "run:1", &failed, &[]), Refusal::Other);
        assert_eq!(refused_topic(&named, "run:1", &[], &[]), Refusal::Other);
        let uploading = Error::new(
            ErrorKind::FailedPrecondition,
            "Topic `run/imu` is already uploading data. (FailedPrecondition)",
        );
        assert_eq!(
            refused_topic(&uploading, "run:1", &failed, &[]),
            Refusal::Uploading(0)
        );
        let finalized = Error::new(
            ErrorKind::FailedPrecondition,
            "Session `run:1` already finalized. (FailedPrecondition)",
        );
        assert_eq!(
            refused_topic(&finalized, "run:1", &failed, &[]),
            Refusal::Finalized
        );
        assert_eq!(
            refused_topic(&finalized, "run:2", &failed, &[]),
            Refusal::Other
        );
    }

    fn finalize_replies(
        replies: Vec<tonic::Status>,
    ) -> impl Fn(&str, &[u8]) -> crate::mock::Reply + Send + Sync + 'static {
        let replies = std::sync::Mutex::new(std::collections::VecDeque::from(replies));
        move |action, _| match action {
            "session_finalize" => match replies.lock().unwrap().pop_front() {
                Some(status) => crate::mock::Reply::Refuse(status),
                None => crate::mock::Reply::Bodies(Vec::new()),
            },
            _ => crate::mock::Reply::Bodies(Vec::new()),
        }
    }

    fn uploading(locator: &str) -> tonic::Status {
        tonic::Status::failed_precondition(format!("Topic `{locator}` is already uploading data."))
    }

    #[tokio::test]
    async fn finalize_deletes_failed_topic() {
        let empty = "DoPut not called for topic `run/a`. At least one with an empty batch is required to finalize the topic.";
        for (names, last, status) in [
            (
                vec!["/a", "/b"],
                "session_finalize",
                SessionStatus::Finalized,
            ),
            (vec!["/a"], "session_abort", SessionStatus::Discarded),
        ] {
            let (connection, mock) =
                crate::mock::serve(finalize_replies(vec![tonic::Status::failed_precondition(
                    empty,
                )]))
                .await;
            let topics: Vec<_> = names
                .iter()
                .map(|name| TopicState::offline(name, (*name == "/a").then_some(false)))
                .collect();
            let session = Session::offline_on(SessionLevelErrorPolicy::Report, connection);
            assert_eq!(session.finalize(&topics).await.unwrap(), status);
            let expected = [
                "session_finalize",
                "topic_delete",
                "sequence_notification_create",
                last,
            ];
            assert_eq!(mock.actions(), expected, "{names:?}");
            let deleted =
                <proto::requests::ResourceLocator as prost::Message>::decode(&*mock.calls()[1].1)
                    .unwrap();
            assert_eq!(deleted.locator, "run/a");
        }
    }

    #[tokio::test]
    async fn finalize_reports_discard() {
        let discarded =
            prost::Message::encode_to_vec(&proto::responses::SessionFinalize { discarded: true });
        for (bodies, status) in [
            (vec![discarded], SessionStatus::Discarded),
            (vec![Vec::new()], SessionStatus::Finalized),
            (Vec::new(), SessionStatus::Finalized),
        ] {
            let (connection, _mock) =
                crate::mock::serve(move |_, _| crate::mock::Reply::Bodies(bodies.clone())).await;
            let session = Session::offline_on(SessionLevelErrorPolicy::Report, connection);
            assert_eq!(session.finalize(&[]).await.unwrap(), status);
        }
    }

    #[tokio::test]
    async fn unanswered_open_left_open() {
        let (connection, _mock) = crate::mock::serve(|_, _| {
            crate::mock::Reply::Refuse(tonic::Status::unavailable("reset"))
        })
        .await;
        let policy = SessionLevelErrorPolicy::Report;
        let created = Session::create(&connection, "run", None, policy)
            .await
            .err()
            .unwrap();
        assert!(created.left_open_uncertain());
        assert!(
            created
                .to_string()
                .contains("the sequence may stay on the server")
        );
        let updated = Session::update(&connection, "run", policy)
            .await
            .err()
            .unwrap();
        assert!(updated.left_open_uncertain());
        assert!(
            updated
                .to_string()
                .contains("the session may stay open on the server")
        );
        let (refused, _mock) = crate::mock::serve(|_, _| {
            crate::mock::Reply::Refuse(tonic::Status::not_found("no sequence"))
        })
        .await;
        let missing = Session::update(&refused, "run", policy)
            .await
            .err()
            .unwrap();
        assert!(!missing.left_open());
    }

    #[tokio::test]
    async fn unconfirmed_topic_deleted() {
        let refusals = std::sync::Mutex::new(vec![tonic::Status::failed_precondition(
            "DoPut not called for topic `run/lost`. At least one with an empty batch is required to finalize the topic.",
        )]);
        let (connection, mock) = crate::mock::serve(move |action, _| match action {
            "topic_create" => crate::mock::Reply::Refuse(tonic::Status::unavailable("reset")),
            "session_finalize" => match refusals.lock().unwrap().pop() {
                Some(status) => crate::mock::Reply::Refuse(status),
                None => crate::mock::Reply::Bodies(Vec::new()),
            },
            _ => crate::mock::Reply::Bodies(Vec::new()),
        })
        .await;
        let session = Session::offline_on(SessionLevelErrorPolicy::Report, connection);
        let lost = session
            .create_topic("/lost", "IMU", SerializationFormat::Default, None)
            .await
            .err()
            .unwrap();
        assert_eq!(lost.kind(), ErrorKind::Connection);
        session.finalize(&[]).await.unwrap();
        let expected = [
            "topic_create",
            "session_finalize",
            "topic_delete",
            "sequence_notification_create",
            "session_finalize",
        ];
        assert_eq!(mock.actions(), expected);
    }

    #[tokio::test]
    async fn finalize_waits_sent_end() {
        let (connection, mock) = crate::mock::serve(finalize_replies(vec![
            uploading("run/a"),
            uploading("run/a"),
        ]))
        .await;
        let topics = [TopicState::offline("/a", Some(true))];
        let session = Session::offline_on(SessionLevelErrorPolicy::Report, connection);
        let started = std::time::Instant::now();
        session.finalize(&topics).await.unwrap();
        assert!(started.elapsed() >= 2 * FINALIZE_WAIT);
        assert_eq!(mock.actions(), ["session_finalize"; 3]);
    }

    #[tokio::test]
    async fn finalize_wait_bounded() {
        let refusals = vec![uploading("run/a"); FINALIZE_WAITS as usize + 5];
        let (connection, mock) = crate::mock::serve(finalize_replies(refusals)).await;
        let topics = [TopicState::offline("/a", Some(true))];
        let session = Session::offline_on(SessionLevelErrorPolicy::Report, connection);
        let error = session.finalize(&topics).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::FailedPrecondition);
        let actions = mock.actions();
        assert_eq!(actions.len(), FINALIZE_WAITS as usize + 1);
        assert!(
            actions.iter().all(|a| a == "session_finalize"),
            "{actions:?}"
        );
    }

    #[tokio::test]
    async fn lost_finalize_answer() {
        let lost = || tonic::Status::unavailable("connection reset");
        let finalized = tonic::Status::failed_precondition("Session `run:1` already finalized.");
        for (replies, interrupted, sent, closed) in [
            (vec![lost(), lost()], false, 3, true),
            (vec![lost(), finalized], false, 2, true),
            (vec![lost()], true, 2, true),
            (vec![lost(), lost()], true, 2, false),
        ] {
            let (connection, mock) = crate::mock::serve(finalize_replies(replies)).await;
            let session = Session::offline_on(SessionLevelErrorPolicy::Report, connection);
            if interrupted {
                session.interrupter().interrupt();
            }
            let status = session.finalize(&[TopicState::offline("/a", None)]).await;
            assert_eq!(status.ok(), closed.then_some(SessionStatus::Finalized));
            assert_eq!(mock.actions(), vec!["session_finalize"; sent]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn wait_starts_when_lost() {
        let session = offline_session(SessionLevelErrorPolicy::Report);
        let calls = AtomicUsize::new(0);
        let lost_late = || async {
            if calls.fetch_add(1, Ordering::Relaxed) == 2 {
                return Ok(());
            }
            tokio::time::sleep(session.server_wait / 2).await;
            Err(Error::new(ErrorKind::Connection, "connection reset"))
        };
        session.until_answered(lost_late).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn interrupt_ends_wait() {
        let session = offline_session(SessionLevelErrorPolicy::Report);
        let calls = AtomicUsize::new(0);
        let lost = || async {
            if calls.fetch_add(1, Ordering::Relaxed) == 2 {
                session.interrupter().interrupt();
            }
            Err::<(), _>(Error::new(ErrorKind::Connection, "connection reset"))
        };
        session.until_answered(lost).await.unwrap_err();
        assert_eq!(calls.load(Ordering::Relaxed), 3);
    }

    #[tokio::test]
    async fn abort_waits_for_server() {
        let report = ["sequence_notification_create", "session_abort"];
        let delete = ["session_abort", "sequence_delete"];
        for (policy, steps, interrupted) in [
            (SessionLevelErrorPolicy::Report, report, false),
            (SessionLevelErrorPolicy::Delete, delete, false),
            (SessionLevelErrorPolicy::Report, report, true),
            (SessionLevelErrorPolicy::Delete, delete, true),
        ] {
            let restarting = AtomicBool::new(true);
            let (connection, mock) = crate::mock::serve(move |_, _| {
                if restarting.swap(false, Ordering::Relaxed) {
                    crate::mock::Reply::Refuse(tonic::Status::unavailable("restarting"))
                } else {
                    crate::mock::Reply::Bodies(Vec::new())
                }
            })
            .await;
            let session = Session::offline_on(policy, connection);
            if interrupted {
                session.interrupter().interrupt();
            }
            session.abort("boom", &[]).await.unwrap();
            assert_eq!(mock.actions(), [["info", "info"], steps].concat());
        }
    }

    #[tokio::test]
    async fn unreported_abort_closed() {
        use prost::Message as _;

        let (connection, mock) = crate::mock::serve(|action, _| match action {
            "sequence_notification_create" => {
                crate::mock::Reply::Refuse(tonic::Status::internal("no notifications"))
            }
            _ => crate::mock::Reply::Bodies(Vec::new()),
        })
        .await;
        let session = Session::offline_on(SessionLevelErrorPolicy::Report, connection);
        let error = session.abort("boom", &[]).await.unwrap_err();
        assert!(!error.left_open());
        assert!(
            error
                .to_string()
                .starts_with("the session was closed, but its error was not reported: ")
        );
        assert_eq!(
            mock.actions(),
            ["info", "sequence_notification_create", "session_abort"]
        );
        let (_, body) = mock.calls().pop().unwrap();
        let abort = proto::requests::SessionAbort::decode(body.as_slice()).unwrap();
        assert_eq!(
            abort.target,
            Some(proto::requests::session_abort::Target::SessionUuid(
                "uuid-1".to_owned()
            ))
        );
    }

    #[tokio::test]
    async fn failed_abort_left_open() {
        let (connection, _) =
            crate::mock::serve(|_, _| crate::mock::Reply::Refuse(tonic::Status::internal("boom")))
                .await;
        for policy in [
            SessionLevelErrorPolicy::Report,
            SessionLevelErrorPolicy::Delete,
        ] {
            let error = Session::offline_on(policy, connection.clone())
                .abort("boom", &[])
                .await
                .unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Server, "{policy:?}");
            assert!(error.left_open(), "{policy:?}");
            assert!(!error.left_open_uncertain(), "{policy:?}");
        }
    }

    #[tokio::test]
    async fn lost_abort_uncertain() {
        let (lost, mock) = crate::mock::serve(|_, _| {
            crate::mock::Reply::Refuse(tonic::Status::unavailable("connection reset"))
        })
        .await;
        for policy in [
            SessionLevelErrorPolicy::Report,
            SessionLevelErrorPolicy::Delete,
        ] {
            for connection in [Connection::offline(1 << 20), lost.clone()] {
                let error = Session::offline_on(policy, connection)
                    .abort("boom", &[])
                    .await
                    .unwrap_err();
                assert_eq!(error.kind(), ErrorKind::Connection, "{policy:?}");
                assert!(error.left_open(), "{policy:?}");
                assert!(error.left_open_uncertain(), "{policy:?}: {error}");
            }
        }
        assert!(mock.actions().iter().all(|action| action == "info"));
    }

    #[tokio::test]
    async fn cut_abort_uncertain() {
        for policy in [
            SessionLevelErrorPolicy::Report,
            SessionLevelErrorPolicy::Delete,
        ] {
            let (connection, mock) = crate::mock::serve(|action, _| match action {
                "info" => crate::mock::Reply::Bodies(Vec::new()),
                _ => crate::mock::Reply::Hang,
            })
            .await;
            let session = Session::offline_on(policy, connection.clone());
            let abort = tokio::spawn(async move { session.abort("boom", &[]).await });
            for _ in 0..100 {
                if mock.actions().len() > 1 {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            assert_eq!(mock.actions().len(), 2, "{policy:?}");
            connection.close();
            let error = abort.await.unwrap().unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Closed, "{policy:?}");
            assert!(error.left_open(), "{policy:?}");
            assert!(error.left_open_uncertain(), "{policy:?}");
        }
    }

    #[tokio::test]
    async fn gone_session_not_left_open() {
        let (connection, _) =
            crate::mock::serve(|_, _| crate::mock::Reply::Refuse(tonic::Status::not_found("gone")))
                .await;
        for policy in [
            SessionLevelErrorPolicy::Report,
            SessionLevelErrorPolicy::Delete,
        ] {
            let error = Session::offline_on(policy, connection.clone())
                .abort("boom", &[])
                .await
                .unwrap_err();
            assert_eq!(error.kind(), ErrorKind::NotFound, "{policy:?}");
            assert!(!error.left_open(), "{policy:?}");
        }
    }

    #[tokio::test]
    async fn sequence_left_after_delete() {
        for (session, sequence, uncertain) in [
            (None, tonic::Status::internal("boom"), false),
            (
                Some(tonic::Status::not_found("gone")),
                tonic::Status::internal("boom"),
                false,
            ),
            (None, tonic::Status::unavailable("boom"), true),
        ] {
            let (connection, _) = crate::mock::serve(move |action, _| match action {
                "session_abort" => match &session {
                    Some(status) => crate::mock::Reply::Refuse(status.clone()),
                    None => crate::mock::Reply::Bodies(Vec::new()),
                },
                "sequence_delete" => crate::mock::Reply::Refuse(sequence.clone()),
                _ => crate::mock::Reply::Bodies(Vec::new()),
            })
            .await;
            let error = Session::offline_on(SessionLevelErrorPolicy::Delete, connection)
                .abort("boom", &[])
                .await
                .unwrap_err();
            assert!(error.left_open(), "{error}");
            assert_eq!(error.left_open_uncertain(), uncertain, "{error}");
            let stays = if uncertain { "may stay" } else { "stays" };
            let failed =
                Error::new(ErrorKind::FailedPrecondition, "empty session").left_open_by(&error);
            assert_eq!(
                failed.to_string(),
                format!("empty session; the sequence {stays} on the server: {error}")
            );
        }
    }

    #[tokio::test]
    async fn create_cleanup_names_sequence() {
        let (connection, _) = crate::mock::serve(|action, _| match action {
            "sequence_create" => crate::mock::Reply::Bodies(Vec::new()),
            "session_create" => crate::mock::Reply::Refuse(tonic::Status::internal("no session")),
            _ => crate::mock::Reply::Refuse(tonic::Status::internal("no delete")),
        })
        .await;
        let error = Session::create(&connection, "run", None, SessionLevelErrorPolicy::Report)
            .await
            .err()
            .unwrap();
        assert!(error.left_open());
        assert_eq!(
            error.to_string(),
            "no session (Internal); the sequence stays on the server: no delete (Internal)"
        );
    }

    #[tokio::test]
    async fn duplicate_topic_named() {
        let (connection, _) = crate::mock::serve(|_, _| {
            crate::mock::Reply::Refuse(tonic::Status::already_exists(
                " already exists. (AlreadyExists)",
            ))
        })
        .await;
        let session = Session::offline_on(SessionLevelErrorPolicy::Report, connection);
        let error = session
            .create_topic("/imu", "IMU", SerializationFormat::Default, None)
            .await
            .err()
            .unwrap();
        assert_eq!(error.kind(), ErrorKind::AlreadyExists);
        assert_eq!(error.to_string(), "topic 'run/imu' already exists");
    }

    #[tokio::test]
    async fn create_cleanup_gone() {
        let (connection, _) = crate::mock::serve(|action, _| match action {
            "sequence_create" => crate::mock::Reply::Bodies(Vec::new()),
            _ => crate::mock::Reply::Refuse(tonic::Status::not_found("gone")),
        })
        .await;
        let error = Session::create(&connection, "run", None, SessionLevelErrorPolicy::Report)
            .await
            .err()
            .unwrap();
        assert_eq!(error.kind(), ErrorKind::NotFound);
        assert!(!error.left_open());
        assert!(!error.to_string().contains("stays open"), "{error}");
    }

    #[tokio::test]
    async fn duplicate_sequence_named() {
        let (connection, _) = crate::mock::serve(|_, _| {
            crate::mock::Reply::Refuse(tonic::Status::already_exists(
                " already exists. (AlreadyExists)",
            ))
        })
        .await;
        let error = Session::create(&connection, "run", None, SessionLevelErrorPolicy::Report)
            .await
            .err()
            .unwrap();
        assert_eq!(error.kind(), ErrorKind::AlreadyExists);
        assert_eq!(error.to_string(), "sequence 'run' already exists");
    }

    #[test]
    fn left_open_error_message() {
        let abort = Error::new(ErrorKind::Server, "internal error").session_left_open();
        let error = Error::new(ErrorKind::FailedPrecondition, "empty session").left_open_by(&abort);
        assert!(error.left_open());
        assert!(!error.left_open_uncertain());
        assert_eq!(error.kind(), ErrorKind::FailedPrecondition);
        assert_eq!(
            error.to_string(),
            "empty session; the session stays open on the server: internal error"
        );
        for (cause, text) in [
            (Error::closed("client"), "client closed"),
            (
                Error::new(ErrorKind::Connection, "connection reset"),
                "connection reset",
            ),
        ] {
            let cut = cause.session_left_open();
            assert!(cut.left_open() && cut.left_open_uncertain(), "{text}");
            let maybe =
                Error::new(ErrorKind::FailedPrecondition, "empty session").left_open_by(&cut);
            assert!(maybe.left_open() && maybe.left_open_uncertain(), "{text}");
            assert_eq!(
                maybe.to_string(),
                format!("empty session; the session may stay open on the server: {text}")
            );
        }
        let gone = Error::new(ErrorKind::NotFound, "gone").session_left_open();
        assert!(!gone.left_open() && !gone.left_open_uncertain());
        let same = Error::new(ErrorKind::FailedPrecondition, "empty session").left_open_by(
            &Error::new(ErrorKind::FailedPrecondition, "empty session").session_left_open(),
        );
        assert_eq!(
            same.to_string(),
            "empty session; the session stays open on the server"
        );
        assert!(!Error::new(ErrorKind::Server, "x").left_open());
    }

    #[tokio::test]
    async fn drop_closes_topics() {
        let session = offline_session(SessionLevelErrorPolicy::Report);
        let client = session.connection.clone();
        let topic = session.scope.token();
        drop(session);
        assert!(topic.is_closed());
        assert!(!client.scope().is_closed());
    }
}
