//! The entry point of the crate: [`MosaicoClient`] connects to the server, opens the handlers that
//! read data and the sessions that write it, runs queries, and lists or deletes what is stored.

use crate::comm::action::ActionKind;
use crate::comm::connection::{ConnectOptions, Connection, ServerInfo};
use crate::comm::proto;
use crate::error::{Error, ErrorKind, Result};
use crate::listing::{self, PageStart, SequenceNames, SequenceOrder, SequencePage};
use crate::locator::{self, sequence_name};
use crate::metadata::UserMetadata;
use crate::query::{Query, QueryResponse};
use crate::read::info::{Items, sequence_infos, take, topic_infos};
use crate::read::sequence::SequenceHandler;
use crate::read::topic::{TopicHandler, topic_in_sequence};
use crate::time::Timestamp;
use crate::write::sequence::SequenceWriter;
use crate::write::session::SessionLevelErrorPolicy;

/// The type of a [`Notification`].
///
/// The SDK writes notifications of type [`NotificationType::Error`]. A type that this version
/// of the SDK does not know is kept in [`NotificationType::Other`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum NotificationType {
    /// An error report, such as a failed write session or a failed topic upload.
    Error,
    /// A type that this version of the SDK does not know, with its name as the server sent it.
    Other(String),
}

impl NotificationType {
    /// Returns the name of the type as the server stores it, such as `"error"`.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Error => "error",
            Self::Other(kind) => kind,
        }
    }

    fn from_wire(kind: String) -> Self {
        match kind.as_str() {
            "error" => Self::Error,
            _ => Self::Other(kind),
        }
    }
}

/// A notification stored on the server for a sequence or for one of its topics.
///
/// Notifications report events such as a failed write session, a failed topic upload, or
/// records dropped because each is larger than [`ServerInfo::max_batch_size_bytes`]. The SDK
/// writes them when a write fails, for example under [`SessionLevelErrorPolicy::Report`]. Read
/// them with [`MosaicoClient::list_sequence_notifications`] and
/// [`MosaicoClient::list_topic_notifications`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Notification {
    /// The name of the sequence that the notification belongs to.
    pub sequence_name: String,
    /// The name of the topic, starting with `/`, when the notification is about one topic, or
    /// `None` when it is about the sequence.
    pub topic_name: Option<String>,
    /// The type of the notification.
    pub kind: NotificationType,
    /// The text of the notification, such as the cause of an error.
    pub message: String,
    /// When the server created the notification.
    ///
    /// Its precision is the one the server reports, which can be one minute.
    pub created_timestamp: Timestamp,
}

impl Notification {
    fn from_proto(item: proto::responses::NotificationItem) -> Result<Self> {
        let name = item.name.trim_matches('/');
        let (sequence_name, topic_name) = match name.split_once('/') {
            Some((sequence, topic)) => (sequence.to_owned(), Some(locator::topic_name(topic))),
            None => (name.to_owned(), None),
        };
        let created_timestamp = Timestamp::parse_utc(&item.created_datetime).ok_or_else(|| {
            Error::new(
                ErrorKind::Protocol,
                format!(
                    "notification of '{name}': invalid time '{}'",
                    item.created_datetime
                ),
            )
        })?;
        Ok(Self {
            sequence_name,
            topic_name,
            kind: NotificationType::from_wire(item.notification_type),
            message: item.msg,
            created_timestamp,
        })
    }
}

/// A connection to a Mosaico server, and the entry point of the SDK.
///
/// Connect with [`MosaicoClient::connect`]. The client opens the handlers that read sequences
/// and topics ([`Self::sequence_handler`], [`Self::topic_handler`]) and the writers that create
/// or update sequences ([`Self::sequence_create`], [`Self::sequence_update`]), and it runs
/// listings, queries, deletes and notification calls. Nothing is cached: each handler reads the
/// current metadata from the server when it is opened, and the user metadata when it is first
/// asked for.
///
/// Every method that talks to the server is `async` and must run inside a Tokio runtime.
/// Several calls can run at the same time, from any task. Cloning the client is cheap: the
/// clones share the same connections and the same closed state, so a clone can be moved to
/// another task or thread.
///
/// Besides the errors listed by each method, a call that reaches the server can fail with
/// [`ErrorKind::Connection`] when the connection fails, [`ErrorKind::PermissionDenied`] when the
/// API key lacks the permission that the call needs, and [`ErrorKind::Server`] when the server
/// fails the request. Once the client is closed, every request fails with
/// [`ErrorKind::Closed`].
///
/// # Closing
///
/// [`Self::close`] closes the client, its clones, and every handler, writer and streamer opened
/// from them. Dropping the client does not close it: the objects opened from it keep working,
/// and the connections are released when the last of them is dropped.
///
/// # Examples
///
/// ```rust,no_run
/// # async fn example() -> mosaico_core::Result<()> {
/// use mosaico_core::{ConnectOptions, MosaicoClient};
///
/// let client = MosaicoClient::connect(ConnectOptions::new("localhost", 6726)).await?;
/// for name in client.list_sequences().await? {
///     let sequence = client.sequence_handler(&name).await?;
///     println!("{name}: {} topics", sequence.topics().count());
/// }
/// client.close();
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct MosaicoClient {
    connection: Connection,
}

impl std::fmt::Debug for MosaicoClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MosaicoClient")
            .field("address", &self.connection.address())
            .field("closed", &self.connection.scope().is_closed())
            .finish_non_exhaustive()
    }
}

impl MosaicoClient {
    /// Connects to the Mosaico server described by `options`.
    ///
    /// The options are checked first. The client then connects and reads the version and the
    /// limits of the server (see [`Self::info`]). While the server cannot be reached, it retries
    /// until the [`connect_timeout`](field@ConnectOptions::connect_timeout) has passed.
    ///
    /// # Errors
    ///
    /// - [`ErrorKind::InvalidArgument`] when an option is not valid: a zero or too large
    ///   connect timeout, an API key with characters other than visible ASCII, a read window
    ///   size or a stream limit out of range, a host that is not only a host name or an IPv4
    ///   address, such as a URL, a [`tls_cert`](field@ConnectOptions::tls_cert) that holds a
    ///   malformed PEM block or no valid PEM certificate (such as a certificate in DER format;
    ///   the message says how to convert it), or other TLS settings that cannot be used. The
    ///   server also refuses a malformed API key, such as a mistyped one, with this kind.
    /// - [`ErrorKind::Connection`] when the server cannot be reached within the connect timeout,
    ///   or when its certificate is not trusted. The message gives the likely cause of a
    ///   certificate problem when it can tell.
    /// - [`ErrorKind::PermissionDenied`] or [`ErrorKind::Unauthenticated`] when the server
    ///   refuses a well-formed API key, for example an unknown or expired one, or needs a key
    ///   and none was given.
    /// - [`ErrorKind::Server`] when the server refuses the connection for another cause, for
    ///   example [`Compression::Gzip`](crate::Compression::Gzip) with a server that does not
    ///   accept it.
    /// - [`ErrorKind::Protocol`] when the answer of the server cannot be decoded.
    ///
    /// # Panics
    ///
    /// Panics when it is not called inside a Tokio runtime.
    pub async fn connect(options: ConnectOptions) -> Result<Self> {
        let connection = Connection::connect(options).await?;
        Ok(Self { connection })
    }

    /// Returns the version and the limits of the server.
    ///
    /// They are read once, when the client connects, so this call sends no request.
    pub fn info(&self) -> &ServerInfo {
        self.connection.info()
    }

    /// Closes the client and everything opened from it.
    ///
    /// Closing is permanent and applies to every clone of the client. The calls still waiting
    /// for the server end with [`ErrorKind::Closed`], also in other tasks, and so does every
    /// later call of the client and of the handlers, writers and streamers opened from it.
    /// Methods that only return what was already read, such as the name of a handler or the
    /// user metadata that it has already returned, keep working. A
    /// [`TopicWriter`](crate::TopicWriter) notices the close only when its background upload
    /// stops, so a push made just after the close can still return `Ok`, although its data is
    /// not uploaded.
    ///
    /// A write session that is still open stops its uploads and is left open on the server,
    /// because the client can no longer finalize or abort it. [`Self::sequence_delete`], from a
    /// new client, aborts it together with the rest of the sequence.
    ///
    /// Closing again does nothing. The call does not wait for the server.
    pub fn close(&self) {
        self.connection.close();
    }

    /// Opens a [`SequenceHandler`] to inspect and read a sequence.
    ///
    /// Two rounds of requests read the metadata of the sequence, then the metadata of all its
    /// topics, and the handler keeps them as they are at this call:
    /// [`SequenceHandler::reload`] reads them again. The user metadata is not read here:
    /// [`SequenceHandler::user_metadata`] and [`TopicHandler::user_metadata`] read it when they
    /// are first called. Slashes at the ends of the name are ignored, so `/run/` opens `run`. A
    /// topic whose metadata cannot be read, because it cannot be decoded or the topic was
    /// deleted meanwhile, does not fail the call: it is listed by
    /// [`SequenceHandler::skipped_topics`] instead.
    ///
    /// # Errors
    ///
    /// - [`ErrorKind::InvalidArgument`] when the name holds a `/` other than at its ends.
    /// - [`ErrorKind::NotFound`] when the sequence does not exist.
    /// - [`ErrorKind::Protocol`] when the metadata of the sequence cannot be decoded.
    pub async fn sequence_handler(&self, sequence_name: &str) -> Result<SequenceHandler> {
        SequenceHandler::open(&self.connection, sequence_name).await
    }

    /// Opens a [`TopicHandler`] to inspect and read one topic of a sequence.
    ///
    /// One request reads the metadata of the topic, and the handler keeps it as it is at this
    /// call. The user metadata is not read here: [`TopicHandler::user_metadata`] reads it when it
    /// is first called. Slashes at the ends of the sequence name are ignored, and the topic name
    /// is [normalized](crate#concepts), so `imu` and `/imu/` open the same topic.
    ///
    /// # Errors
    ///
    /// - [`ErrorKind::InvalidArgument`] when the sequence name holds a `/` other than at its
    ///   ends.
    /// - [`ErrorKind::NotFound`] when the topic or its sequence does not exist.
    /// - [`ErrorKind::Protocol`] when the metadata of the topic cannot be decoded.
    pub async fn topic_handler(
        &self,
        sequence_name: &str,
        topic_name: &str,
    ) -> Result<TopicHandler> {
        TopicHandler::open(&self.connection, sequence_name, topic_name).await
    }

    /// Creates a sequence and opens a write session to write its topics.
    ///
    /// The name is checked first. One request then creates the sequence with its `metadata`
    /// (`None` for no metadata), and a second one opens the write session; if the session
    /// cannot be opened, the call deletes the sequence it has just created. With an API key
    /// ([`ConnectOptions::api_key`]) this needs a key with the delete permission. If that delete
    /// fails too, for example because the key lacks that permission, the sequence can stay on
    /// the server, and [`Error::left_open`] returns `true` for the returned error. Create the
    /// topics with [`SequenceWriter::topic_create`], then end the session with
    /// [`SequenceWriter::finish`], [`SequenceWriter::complete`] or [`SequenceWriter::abort`].
    /// `on_error` chooses what happens to the session and to the new sequence when the writing
    /// fails: see [`SessionLevelErrorPolicy`].
    ///
    /// A valid sequence name is not empty, begins with an ASCII letter or digit, and holds only
    /// ASCII letters, digits, `-` and `_`.
    ///
    /// # Errors
    ///
    /// - [`ErrorKind::InvalidArgument`] when the name is not valid.
    /// - [`ErrorKind::AlreadyExists`] when a sequence with this name already exists.
    /// - The error of either request otherwise. When the sequence may be left on the server,
    ///   [`Error::left_open`] returns `true` and the message says so.
    pub async fn sequence_create(
        &self,
        sequence_name: &str,
        metadata: Option<&UserMetadata>,
        on_error: SessionLevelErrorPolicy,
    ) -> Result<SequenceWriter> {
        SequenceWriter::create(&self.connection, sequence_name, metadata, on_error).await
    }

    /// Opens a new write session on an existing sequence, to add topics to it.
    ///
    /// Slashes at the ends of the name are ignored. The topics already in the sequence stay as
    /// they are. Create the new topics with [`SequenceWriter::topic_create`], then end the
    /// session as for [`Self::sequence_create`]. `on_error` chooses what happens to the session
    /// when the writing fails: see [`SessionLevelErrorPolicy`]. The sequence itself is never
    /// deleted.
    ///
    /// # Errors
    ///
    /// - [`ErrorKind::InvalidArgument`] when the name holds a `/` other than at its ends.
    /// - [`ErrorKind::NotFound`] when the sequence does not exist.
    /// - When the request fails with [`ErrorKind::Connection`] or [`ErrorKind::Closed`], the
    ///   session may have been opened on the server anyway: [`Error::left_open_uncertain`] then
    ///   returns `true`.
    pub async fn sequence_update(
        &self,
        sequence_name: &str,
        on_error: SessionLevelErrorPolicy,
    ) -> Result<SequenceWriter> {
        SequenceWriter::update(&self.connection, sequence_name, on_error).await
    }

    /// Returns the names of all the sequences on the server, in order of creation.
    ///
    /// One request returns the whole list. To list in pages, use
    /// [`Self::list_sequences_page`] or [`Self::iter_sequences`].
    ///
    /// # Errors
    ///
    /// [`ErrorKind::Protocol`] when the listing cannot be decoded.
    pub async fn list_sequences(&self) -> Result<Vec<String>> {
        Ok(self
            .list_sequences_page(0, SequenceOrder::CreatedAt)
            .await?
            .names)
    }

    /// Returns one page of sequence names.
    ///
    /// `limit` is the largest number of names in the page, and `0` returns every remaining
    /// sequence. `start` is a [`SequenceOrder`] for the first page of a listing in that order,
    /// or the [`next_cursor`](SequencePage::next_cursor) of the previous page, which carries the
    /// order of its listing (see [`PageStart`]). Names are always in ascending order.
    ///
    /// Each page is a separate request, and the listing is live, not a snapshot: a sequence
    /// created between two requests appears in a later page if it sorts after the cursor.
    ///
    /// # Errors
    ///
    /// [`ErrorKind::Protocol`] when the listing cannot be decoded, for example when a full page
    /// comes without a cursor.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # async fn example(client: mosaico_core::MosaicoClient) -> mosaico_core::Result<()> {
    /// use mosaico_core::SequenceOrder;
    ///
    /// let mut page = client.list_sequences_page(20, SequenceOrder::Name).await?;
    /// loop {
    ///     for name in &page.names {
    ///         println!("{name}");
    ///     }
    ///     let Some(cursor) = page.next_cursor else {
    ///         break;
    ///     };
    ///     page = client.list_sequences_page(20, cursor).await?;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn list_sequences_page(
        &self,
        limit: u32,
        start: impl Into<PageStart>,
    ) -> Result<SequencePage> {
        let criteria = listing::criteria(limit, &start.into());
        let infos = self.connection.list_flights(criteria).await?;
        listing::page_from_infos(infos, limit)
    }

    /// Returns an async iterator over the names of all the sequences, fetched in pages.
    ///
    /// Nothing is sent until the first call to [`SequenceNames::next`]. Each page of
    /// `page_size` names is fetched once the previous one has been consumed, so stopping early
    /// skips the remaining requests, and `0` fetches every name in one request. Names are in
    /// ascending `order_by` order.
    pub fn iter_sequences(&self, page_size: u32, order_by: SequenceOrder) -> SequenceNames {
        SequenceNames::new(self.clone(), page_size, order_by)
    }

    /// Permanently deletes a sequence, with all its sessions, topics and data.
    ///
    /// The server deletes only a sequence that has no sessions, so the call first empties the
    /// sequence: it aborts every open session, which deletes the topics being uploaded, and
    /// deletes every topic of the finalized sessions, which removes each session together with
    /// its last topic. Then it deletes the sequence. These steps are not atomic: if one fails, or
    /// a session is opened meanwhile, the sequence is left partly emptied, and the call can be
    /// repeated. Emptying the sequence also needs the `read` permission, to list its sessions.
    ///
    /// Slashes at the ends of the name are ignored, so `/run/` deletes `run`. To delete a
    /// sequence only if it holds nothing, use [`Self::sequence_delete_if_empty`].
    ///
    /// # Errors
    ///
    /// - [`ErrorKind::InvalidArgument`] when the name holds a `/` other than at its ends.
    /// - [`ErrorKind::NotFound`] when the sequence does not exist.
    /// - [`ErrorKind::FailedPrecondition`] when a session was opened or finalized while the
    ///   sequence was being emptied.
    /// - [`ErrorKind::Protocol`] when the sessions of the sequence cannot be decoded.
    pub async fn sequence_delete(&self, sequence_name: &str) -> Result<()> {
        let request = sequence_locator(sequence_name)?;
        self.sequence_empty(&request.locator).await?;
        self.delete_empty(&request).await
    }

    /// Permanently deletes a sequence, only if it has no sessions.
    ///
    /// A sequence that still has sessions, open or finalized, is left as it is, and the call
    /// fails. Slashes at the ends of the name are ignored, as in [`Self::sequence_delete`].
    ///
    /// # Errors
    ///
    /// - [`ErrorKind::InvalidArgument`] when the name holds a `/` other than at its ends.
    /// - [`ErrorKind::NotFound`] when the sequence does not exist.
    /// - [`ErrorKind::FailedPrecondition`] when the sequence still has sessions.
    pub async fn sequence_delete_if_empty(&self, sequence_name: &str) -> Result<()> {
        self.delete_empty(&sequence_locator(sequence_name)?).await
    }

    async fn delete_empty(&self, request: &proto::requests::ResourceLocator) -> Result<()> {
        self.connection
            .action_empty(ActionKind::SequenceDelete, request)
            .await
            .map_err(|e| not_found(e, "sequence", request))
    }

    /// Permanently deletes a topic, with all its data.
    ///
    /// It works on the topics of open and finalized sessions. Deleting the last topic of a
    /// finalized session removes the session too. Slashes at the ends of the sequence name are
    /// ignored, and the topic name is [normalized](crate#concepts).
    ///
    /// # Errors
    ///
    /// - [`ErrorKind::InvalidArgument`] when the sequence name holds a `/` other than at its
    ///   ends.
    /// - [`ErrorKind::NotFound`] when the topic or its sequence does not exist.
    pub async fn topic_delete(&self, sequence_name: &str, topic_name: &str) -> Result<()> {
        let request = topic_locator(sequence_name, topic_name)?;
        self.connection
            .action_empty(ActionKind::TopicDelete, &request)
            .await
            .map_err(|e| not_found(e, "topic", &request))
    }

    async fn sequence_empty(&self, sequence_name: &str) -> Result<()> {
        let mut infos = sequence_infos(&self.connection, &[sequence_name.to_owned()]).await?;
        let info = match take(&mut infos, sequence_name) {
            Ok(info) => info,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
        };
        for session in info.sessions {
            if session.completed_at_ns.is_some() {
                for topic in &session.topics {
                    let topic = topic_in_sequence(topic, sequence_name)?;
                    already_removed(self.topic_delete(sequence_name, &topic).await)?;
                }
                continue;
            }
            let request = proto::requests::SessionAbort {
                target: Some(proto::requests::session_abort::Target::SessionLocator(
                    session.locator,
                )),
            };
            already_removed(
                self.connection
                    .action_empty(ActionKind::SessionAbort, &request)
                    .await,
            )?;
        }
        Ok(())
    }

    /// Runs a query and returns the matching sequences, each with its matching topics.
    ///
    /// The query is checked before any request. A query without conditions, because it has no
    /// parts or only parts without conditions, returns an empty [`QueryResponse`] without a
    /// request; it does not list every sequence. The items are sorted by sequence name. The
    /// call has no time limit of its own: to bound it, wrap it in `tokio::time::timeout`, since
    /// dropping the future cancels the request.
    ///
    /// # Errors
    ///
    /// - [`ErrorKind::InvalidArgument`] when the query is not valid.
    /// - [`ErrorKind::Protocol`] when the answer of the server cannot be decoded.
    pub async fn query(&self, query: &Query) -> Result<QueryResponse> {
        QueryResponse::run(&self.connection, query).await
    }

    /// Returns whether a sequence exists on the server.
    ///
    /// It sends one request, which checks only that the sequence exists: a sequence whose
    /// metadata cannot be decoded still exists. Slashes at the ends of the name are ignored.
    ///
    /// # Errors
    ///
    /// - [`ErrorKind::InvalidArgument`] when the name holds a `/` other than at its ends,
    ///   without a request, or when the server finds the name invalid.
    /// - Any other error of the server or the connection, for example
    ///   [`ErrorKind::PermissionDenied`].
    pub async fn sequence_exists(&self, sequence_name: &str) -> Result<bool> {
        let locator = locator::sequence_name(sequence_name)?;
        let items = sequence_infos(&self.connection, &[locator.to_owned()]).await?;
        exists(items, locator)
    }

    /// Returns whether a topic exists on the server.
    ///
    /// It sends one request, which checks only that the topic exists: a topic whose metadata
    /// cannot be decoded still exists. Slashes at the ends of the sequence name are ignored,
    /// and the topic name is [normalized](crate#concepts).
    ///
    /// # Errors
    ///
    /// - [`ErrorKind::InvalidArgument`] when the sequence name holds a `/` other than at its
    ///   ends, without a request, or when the server finds the name invalid.
    /// - Any other error of the server or the connection, for example
    ///   [`ErrorKind::PermissionDenied`].
    pub async fn topic_exists(&self, sequence_name: &str, topic_name: &str) -> Result<bool> {
        let locator = locator::topic_locator(sequence_name, topic_name)?;
        let items = topic_infos(&self.connection, std::slice::from_ref(&locator)).await?;
        exists(items, &locator)
    }

    /// Returns the notifications stored on the server for a sequence.
    ///
    /// The notifications of its topics are not included: see
    /// [`Self::list_topic_notifications`]. The server can answer with an empty list, rather
    /// than with an error, for a sequence that does not exist: use [`Self::sequence_exists`]
    /// when the difference matters.
    ///
    /// # Errors
    ///
    /// - [`ErrorKind::InvalidArgument`] when the name holds a `/` other than at its ends.
    /// - [`ErrorKind::NotFound`] when the server reports that the sequence does not exist.
    /// - [`ErrorKind::Protocol`] when a notification cannot be decoded.
    pub async fn list_sequence_notifications(
        &self,
        sequence_name: &str,
    ) -> Result<Vec<Notification>> {
        let request = sequence_locator(sequence_name)?;
        self.notifications(ActionKind::SequenceNotificationList, &request, "sequence")
            .await
    }

    /// Deletes the notifications of a sequence from the server.
    ///
    /// The notifications of its topics stay: see [`Self::clear_topic_notifications`]. For a
    /// sequence that does not exist, the server can do nothing rather than fail.
    ///
    /// # Errors
    ///
    /// - [`ErrorKind::InvalidArgument`] when the name holds a `/` other than at its ends.
    /// - [`ErrorKind::NotFound`] when the server reports that the sequence does not exist.
    pub async fn clear_sequence_notifications(&self, sequence_name: &str) -> Result<()> {
        let request = sequence_locator(sequence_name)?;
        self.purge(ActionKind::SequenceNotificationPurge, &request, "sequence")
            .await
    }

    /// Returns the notifications stored on the server for one topic of a sequence.
    ///
    /// The topic name is [normalized](crate#concepts). The server can answer with an empty list,
    /// rather than with an error, for a topic that does not exist: use [`Self::topic_exists`]
    /// when the difference matters.
    ///
    /// # Errors
    ///
    /// - [`ErrorKind::InvalidArgument`] when the sequence name holds a `/` other than at its
    ///   ends.
    /// - [`ErrorKind::NotFound`] when the server reports that the topic does not exist.
    /// - [`ErrorKind::Protocol`] when a notification cannot be decoded.
    pub async fn list_topic_notifications(
        &self,
        sequence_name: &str,
        topic_name: &str,
    ) -> Result<Vec<Notification>> {
        let request = topic_locator(sequence_name, topic_name)?;
        self.notifications(ActionKind::TopicNotificationList, &request, "topic")
            .await
    }

    /// Deletes the notifications of one topic of a sequence from the server.
    ///
    /// The topic name is [normalized](crate#concepts). For a topic that does not exist, the
    /// server can do nothing rather than fail.
    ///
    /// # Errors
    ///
    /// - [`ErrorKind::InvalidArgument`] when the sequence name holds a `/` other than at its
    ///   ends.
    /// - [`ErrorKind::NotFound`] when the server reports that the topic does not exist.
    pub async fn clear_topic_notifications(
        &self,
        sequence_name: &str,
        topic_name: &str,
    ) -> Result<()> {
        let request = topic_locator(sequence_name, topic_name)?;
        self.purge(ActionKind::TopicNotificationPurge, &request, "topic")
            .await
    }

    async fn notifications(
        &self,
        action: ActionKind,
        request: &proto::requests::ResourceLocator,
        kind: &str,
    ) -> Result<Vec<Notification>> {
        let list: proto::responses::NotificationList = self
            .connection
            .action(action, request)
            .await
            .map_err(|e| not_found(e, kind, request))?;
        list.notifications
            .into_iter()
            .map(Notification::from_proto)
            .collect()
    }

    async fn purge(
        &self,
        action: ActionKind,
        request: &proto::requests::ResourceLocator,
        kind: &str,
    ) -> Result<()> {
        self.connection
            .action_empty(action, request)
            .await
            .map_err(|e| not_found(e, kind, request))
    }
}

fn not_found(error: Error, kind: &str, request: &proto::requests::ResourceLocator) -> Error {
    error.or_not_found(|| format!("{kind} '{}' not found", request.locator))
}

fn already_removed(result: Result<()>) -> Result<()> {
    match result {
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

fn sequence_locator(name: &str) -> Result<proto::requests::ResourceLocator> {
    Ok(proto::requests::ResourceLocator {
        locator: sequence_name(name)?.to_owned(),
    })
}

fn topic_locator(sequence: &str, topic: &str) -> Result<proto::requests::ResourceLocator> {
    Ok(proto::requests::ResourceLocator {
        locator: locator::topic_locator(sequence, topic)?,
    })
}

fn exists<T>(mut items: Items<T>, locator: &str) -> Result<bool> {
    match take(&mut items, locator) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use prost::Message;
    use tonic::Status;

    use super::*;
    use crate::mock::{
        Reply, info_body, locators, sequence_infos, spawn_mock, stored, topic_infos,
    };

    fn item(name: &str, kind: &str, time: &str) -> proto::responses::NotificationItem {
        proto::responses::NotificationItem {
            name: name.to_owned(),
            notification_type: kind.to_owned(),
            msg: "failed".to_owned(),
            created_datetime: time.to_owned(),
        }
    }

    #[test]
    fn notification_typed() {
        let note =
            Notification::from_proto(item("/seq/imu", "error", "2026-11-30 13:56 UTC")).unwrap();
        assert_eq!(note.sequence_name, "seq");
        assert_eq!(note.topic_name.as_deref(), Some("/imu"));
        assert_eq!(note.kind, NotificationType::Error);
        assert_eq!(
            note.created_timestamp,
            Timestamp::from_ns(1_796_046_960_000_000_000)
        );
        let other =
            Notification::from_proto(item("seq", "warning", "2026-11-30 13:56 UTC")).unwrap();
        assert_eq!(other.kind, NotificationType::Other("warning".to_owned()));
        assert_eq!(other.kind.as_str(), "warning");
        let error = Notification::from_proto(item("seq", "error", "yesterday")).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Protocol);
        assert_eq!(
            error.to_string(),
            "notification of 'seq': invalid time 'yesterday'"
        );
    }

    #[tokio::test]
    async fn client_debug_hides_key() {
        let (port, _) = spawn_mock(|action, _| match action {
            "info" => Reply::Bodies(vec![info_body()]),
            _ => Reply::Refuse(Status::unimplemented("action")),
        })
        .await;
        let options = ConnectOptions::new("127.0.0.1", port).api_key("secret-key");
        let client = MosaicoClient::connect(options).await.unwrap();
        let text = format!("{client:?}");
        assert_eq!(
            text,
            format!("MosaicoClient {{ address: \"http://127.0.0.1:{port}/\", closed: false, .. }}")
        );
        client.close();
        assert!(format!("{client:?}").contains("closed: true"));
    }

    #[tokio::test]
    async fn exists_maps_item_errors() {
        let (port, mock) = spawn_mock(|action, body| match action {
            "info" => Reply::Bodies(vec![info_body()]),
            "sequence_info" if locators(body) == ["secret"] => {
                Reply::Refuse(Status::permission_denied("read permission required"))
            }
            "sequence_info" => match locators(body)[0].as_str() {
                "run" => sequence_infos(body, |_| Some(proto::responses::SequenceInfo::default())),
                "odd" => {
                    let item = proto::responses::SequenceInfoItem {
                        locator: "odd".to_owned(),
                        result: Some(proto::responses::sequence_info_item::Result::Error(
                            proto::responses::BatchItemError {
                                code: proto::responses::batch_item_error::Code::InvalidArgument
                                    .into(),
                                message: "not a sequence".to_owned(),
                            },
                        )),
                    };
                    Reply::Bodies(vec![
                        proto::responses::SequenceInfoList { items: vec![item] }.encode_to_vec(),
                    ])
                }
                _ => sequence_infos(body, |_| None),
            },
            "topic_info" => topic_infos(body, |locator| {
                (locator == "run/imu").then(|| stored(Some(2), 7))
            }),
            _ => Reply::Refuse(Status::unimplemented("action")),
        })
        .await;
        let client = MosaicoClient::connect(ConnectOptions::new("127.0.0.1", port))
            .await
            .unwrap();
        assert!(client.sequence_exists("/run/").await.unwrap());
        assert!(client.topic_exists("run", "imu").await.unwrap());
        assert!(!client.sequence_exists("other").await.unwrap());
        assert!(!client.topic_exists("run", "/none").await.unwrap());
        assert_eq!(mock.lookups().len(), 4);
        for error in [
            client.sequence_exists("a/b").await.unwrap_err(),
            client.topic_exists("a/b", "/imu").await.unwrap_err(),
        ] {
            assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        }
        assert_eq!(mock.lookups().len(), 4);
        let error = client.sequence_exists("odd").await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        assert_eq!(error.to_string(), "sequence 'odd': not a sequence");
        let error = client.sequence_exists("secret").await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::PermissionDenied);
    }

    #[tokio::test]
    async fn delete_errors_named() {
        let (port, _) = spawn_mock(|action, _| match action {
            "info" => Reply::Bodies(vec![info_body()]),
            _ => Reply::Refuse(Status::not_found(" not found. (NotFound)")),
        })
        .await;
        let client = MosaicoClient::connect(ConnectOptions::new("127.0.0.1", port))
            .await
            .unwrap();
        let error = client.sequence_delete_if_empty("/run").await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::NotFound);
        assert_eq!(error.to_string(), "sequence 'run' not found");
        let error = client.topic_delete("run", "imu").await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::NotFound);
        assert_eq!(error.to_string(), "topic 'run/imu' not found");
        let error = client.list_sequence_notifications("run").await.unwrap_err();
        assert_eq!(error.to_string(), "sequence 'run' not found");
        let error = client
            .clear_topic_notifications("run", "imu")
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "topic 'run/imu' not found");
    }

    fn sequence_with_sessions(body: &[u8]) -> Reply {
        let session = |locator: &str, completed_at_ns: Option<i64>, topics: &[&str]| {
            proto::responses::SessionInfo {
                locator: locator.to_owned(),
                created_at_ns: 1,
                completed_at_ns,
                topics: topics.iter().map(|topic| (*topic).to_owned()).collect(),
            }
        };
        sequence_infos(body, |locator| {
            (locator == "run").then(|| proto::responses::SequenceInfo {
                created_at_ns: 1,
                sessions: vec![
                    session("run:1", Some(2), &["run/a", "run/b"]),
                    session("run:2", None, &["run/c"]),
                ],
            })
        })
    }

    #[tokio::test]
    async fn sequence_delete_empties_first() {
        let (port, mock) = spawn_mock(|action, body| match action {
            "info" => Reply::Bodies(vec![info_body()]),
            "sequence_info" => sequence_with_sessions(body),
            _ => Reply::Bodies(Vec::new()),
        })
        .await;
        let client = MosaicoClient::connect(ConnectOptions::new("127.0.0.1", port))
            .await
            .unwrap();
        client.sequence_delete("/run/").await.unwrap();
        let calls: Vec<_> = mock
            .calls()
            .into_iter()
            .filter(|(action, _)| action != "info")
            .collect();
        let sent: Vec<_> = calls
            .iter()
            .map(|(action, body)| {
                if action.as_str() == "session_abort" {
                    let target = proto::requests::SessionAbort::decode(body.as_slice())
                        .unwrap()
                        .target;
                    let Some(proto::requests::session_abort::Target::SessionLocator(locator)) =
                        target
                    else {
                        panic!("session aborted without its locator: {target:?}");
                    };
                    (action.as_str(), locator)
                } else {
                    let request =
                        proto::requests::ResourceLocator::decode(body.as_slice()).unwrap();
                    (action.as_str(), request.locator)
                }
            })
            .collect();
        assert_eq!(
            sent,
            [
                ("topic_delete", "run/a".to_owned()),
                ("topic_delete", "run/b".to_owned()),
                ("session_abort", "run:2".to_owned()),
                ("sequence_delete", "run".to_owned()),
            ]
        );
        let lookups = mock.lookups();
        assert_eq!(
            lookups,
            [("sequence_info".to_owned(), vec!["run".to_owned()])]
        );
        client.sequence_delete_if_empty("run").await.unwrap();
        assert_eq!(mock.lookups(), lookups);
        assert_eq!(
            mock.actions().last().map(String::as_str),
            Some("sequence_delete")
        );
        client.sequence_delete("gone").await.unwrap();
        assert_eq!(
            mock.actions().last().map(String::as_str),
            Some("sequence_delete")
        );
    }

    #[tokio::test]
    async fn sequence_delete_skips_removed() {
        let denied = Arc::new(AtomicBool::new(false));
        let deny = denied.clone();
        let (port, mock) = spawn_mock(move |action, body| match action {
            "info" => Reply::Bodies(vec![info_body()]),
            "sequence_info" => sequence_with_sessions(body),
            "topic_delete" if deny.load(Ordering::SeqCst) => {
                Reply::Refuse(Status::permission_denied("delete permission required"))
            }
            "topic_delete"
                if proto::requests::ResourceLocator::decode(body)
                    .unwrap()
                    .locator
                    == "run/a" =>
            {
                Reply::Refuse(Status::not_found("not found"))
            }
            "session_abort" => Reply::Refuse(Status::not_found("not found")),
            _ => Reply::Bodies(Vec::new()),
        })
        .await;
        let client = MosaicoClient::connect(ConnectOptions::new("127.0.0.1", port))
            .await
            .unwrap();
        client.sequence_delete("run").await.unwrap();
        let sent: Vec<_> = mock
            .actions()
            .into_iter()
            .filter(|action| action != "info")
            .collect();
        assert_eq!(
            sent,
            [
                "topic_delete",
                "topic_delete",
                "session_abort",
                "sequence_delete"
            ]
        );
        denied.store(true, Ordering::SeqCst);
        let error = client.sequence_delete("run").await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::PermissionDenied);
        assert_eq!(
            mock.actions().last().map(String::as_str),
            Some("topic_delete")
        );
    }
}
