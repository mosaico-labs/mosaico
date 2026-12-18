//! The handler of a stored sequence: its metadata, its sessions and topics, and the reads of
//! several topics at once.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock};

use futures::future::try_join_all;
use futures::{StreamExt, TryFutureExt, TryStreamExt, stream};
use serde::de::DeserializeOwned;

use crate::comm::action::ActionKind;
use crate::comm::connection::Connection;
use crate::error::{Error, ErrorKind, Result};
use crate::locator::{self, sequence_name};
use crate::metadata::{StoredMetadata, UserMetadata};
use crate::read::info::{sequence_infos, take, topic_infos, user_metadata};
use crate::read::merge_reader::{WINDOW_ROWS, check_topic_count};
use crate::read::sequence_streamer::{SequenceDataStreamer, SequenceWindowStreamer};
use crate::read::streamer::TopicBatchStreamer;
use crate::read::topic::{INFO_CALLS, TopicHandler, endpoint_read, flight_info, topic_in_sequence};
use crate::scope::Scope;
use crate::time::{Timestamp, TimestampRange};

/// A write session of a sequence, as listed by [`SequenceHandler::sessions`].
///
/// A sequence is written in one or more sessions: the session that created it, and one for
/// each later update. Each session adds its own topics.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SessionInfo {
    /// The locator of the session on the server, in the form `sequence_name:session_id`.
    pub locator: String,
    /// When the session was created on the server.
    pub created_timestamp: Timestamp,
    /// When the session was finalized, or `None` if it was not finalized when the metadata was
    /// read.
    pub completed_timestamp: Option<Timestamp>,
    /// The names of the topics written in the session, such as `/imu`.
    pub topics: Vec<String>,
    /// Whether the session is locked: a session is locked once it is finalized, and its topics
    /// can no longer change.
    pub locked: bool,
}

/// A topic of a sequence whose metadata could not be read, as listed by
/// [`SequenceHandler::skipped_topics`].
#[derive(Debug)]
#[non_exhaustive]
pub struct SkippedTopic {
    /// The name of the topic, such as `/imu`.
    pub topic_name: String,
    /// Why the topic could not be read, for example because it was deleted while the handler was
    /// being opened.
    pub error: Error,
}

/// A handler for a sequence stored on the server: its metadata, its topics and their reads.
///
/// Get one with [`crate::MosaicoClient::sequence_handler`]. Opening the handler reads the
/// metadata of the sequence and of all its topics. The accessors return that snapshot without
/// further requests, until [`Self::reload`] reads it again. For a topic still
/// being written at that moment, the counts and sizes are those of the data stored by then.
///
/// The user metadata is not part of that snapshot: [`Self::user_metadata`] asks the server for
/// it when it is first called, and then keeps it. [`TopicHandler::user_metadata`] does the same
/// for each topic.
///
/// A topic whose metadata cannot be read is listed in [`Self::skipped_topics`] and left out of
/// [`Self::topics`], [`Self::total_size_bytes`], [`Self::timestamp_ns_min`] and
/// [`Self::timestamp_ns_max`]; the other topics stay readable.
///
/// The handler gives the [`TopicHandler`] of each topic with [`Self::topic_handler`], without
/// a request to the server. It reads several topics at once, merged in timestamp order, with
/// [`Self::get_data_streamer`] (one row at a time) or [`Self::get_window_streamer`] (windows
/// of Arrow batches). Reads take a time range with the start included and the end excluded:
/// `..` reads everything, and `t0..t1` reads from `t0` to just before `t1`, given as
/// [`Timestamp`]s or as `i64` nanoseconds. Streams are independent: several can be open at
/// the same time.
///
/// [`Self::close`] closes every stream opened from the handler, from its clones and from the
/// topic handlers they gave, and the handler stays usable for new reads. Closing the client
/// closes them too.
#[derive(Clone)]
pub struct SequenceHandler {
    connection: Connection,
    scope: Scope,
    name: String,
    created_timestamp: Timestamp,
    metadata: Arc<OnceLock<StoredMetadata>>,
    sessions: Vec<SessionInfo>,
    topics: Vec<TopicHandler>,
    skipped: Arc<[SkippedTopic]>,
}

impl std::fmt::Debug for SequenceHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let topics: Vec<&str> = self.topics.iter().map(TopicHandler::name).collect();
        f.debug_struct("SequenceHandler")
            .field("name", &self.name)
            .field("topics", &topics)
            .finish_non_exhaustive()
    }
}

impl SequenceHandler {
    pub(crate) async fn open(connection: &Connection, name: &str) -> Result<Self> {
        let name = sequence_name(name)?;
        Self::fetch(
            connection,
            connection.scope().child("sequence handler"),
            name,
        )
        .await
    }

    async fn fetch(connection: &Connection, scope: Scope, name: &str) -> Result<Self> {
        let mut infos = sequence_infos(connection, &[name.to_owned()]).await?;
        let info = take(&mut infos, name)
            .map_err(|e| e.or_not_found(|| format!("sequence '{name}' not found")))?;
        let mut seen = HashSet::new();
        let mut locators: Vec<String> = Vec::new();
        let mut sessions = Vec::with_capacity(info.sessions.len());
        for session in info.sessions {
            let topics = session
                .topics
                .iter()
                .map(|locator| topic_in_sequence(locator, name))
                .collect::<Result<_>>()?;
            locators.extend(
                session
                    .topics
                    .into_iter()
                    .filter(|locator| seen.insert(locator.clone())),
            );
            sessions.push(SessionInfo {
                locator: session.locator,
                created_timestamp: Timestamp::from_ns(session.created_at_ns),
                completed_timestamp: session.completed_at_ns.map(Timestamp::from_ns),
                topics,
                locked: session.completed_at_ns.is_some(),
            });
        }
        let mut infos = topic_infos(connection, &locators).await?;
        let mut topics = Vec::with_capacity(locators.len());
        let mut skipped = Vec::new();
        for locator in &locators {
            match TopicHandler::from_info(
                connection,
                scope.child("topic handler"),
                name,
                locator,
                take(&mut infos, locator),
            ) {
                Ok(topic) => topics.push(topic),
                Err(error) => skipped.push(SkippedTopic {
                    topic_name: topic_in_sequence(locator, name)?,
                    error,
                }),
            }
        }
        topics.sort_by(|a, b| a.name().cmp(b.name()));
        Ok(Self {
            connection: connection.clone(),
            scope,
            name: name.to_owned(),
            created_timestamp: Timestamp::from_ns(info.created_at_ns),
            metadata: Arc::default(),
            sessions,
            topics,
            skipped: skipped.into(),
        })
    }

    /// Returns the name of the sequence.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns when the sequence was created on the server.
    pub fn created_timestamp(&self) -> Timestamp {
        self.created_timestamp
    }

    /// Returns the user metadata of the sequence, given when it was created.
    ///
    /// The first call asks the server, and then the metadata is kept for this handler and all
    /// its clones, until [`Self::reload`]: it stays available after the client is closed. A
    /// request that fails is not kept, so the next call asks again. Returns `Ok(None)` when the
    /// sequence has no metadata.
    ///
    /// # Errors
    ///
    /// - [`ErrorKind::Closed`] if the server must be asked and the client is closed, or if this
    ///   handler is closed during the call.
    /// - [`ErrorKind::NotFound`] if the server must be asked and the sequence no longer exists.
    /// - [`ErrorKind::Protocol`] if the stored metadata is not a JSON object;
    ///   [`Self::user_metadata_json`] still returns it as stored.
    /// - Any error of the server or the connection, for example
    ///   [`ErrorKind::PermissionDenied`].
    pub async fn user_metadata(&self) -> Result<Option<&UserMetadata>> {
        self.stored_metadata()
            .await?
            .get(|| format!("sequence '{}'", self.name))
    }

    /// Deserializes the user metadata of the sequence into a `T`.
    ///
    /// The metadata is read as by [`Self::user_metadata`]. Returns `Ok(None)` when the sequence
    /// has no metadata.
    ///
    /// # Errors
    ///
    /// Fails as [`Self::user_metadata`] does, and with [`ErrorKind::Schema`] if the metadata does
    /// not match `T`.
    pub async fn user_metadata_as<T: DeserializeOwned>(&self) -> Result<Option<T>> {
        self.user_metadata()
            .await?
            .map(UserMetadata::deserialize_as)
            .transpose()
    }

    /// Returns the user metadata of the sequence as JSON text, as stored on the server.
    ///
    /// The metadata is read as by [`Self::user_metadata`], but the text is not parsed, so it is
    /// returned even when it is not a JSON object. Returns `Ok(None)` when the sequence has no
    /// metadata.
    ///
    /// # Errors
    ///
    /// Fails as [`Self::user_metadata`] does, except for metadata that is not a JSON object.
    pub async fn user_metadata_json(&self) -> Result<Option<&str>> {
        Ok(self.stored_metadata().await?.json())
    }

    async fn stored_metadata(&self) -> Result<&StoredMetadata> {
        if let Some(metadata) = self.metadata.get() {
            return Ok(metadata);
        }
        let read = user_metadata(&self.connection, ActionKind::SequenceMetadata, &self.name);
        let metadata = self.scope.token().run(read, "sequence handler").await?;
        Ok(self.metadata.get_or_init(|| metadata))
    }

    /// Returns the write sessions of the sequence: the one that created it and those of later
    /// updates.
    pub fn sessions(&self) -> &[SessionInfo] {
        &self.sessions
    }

    /// Returns the names of the topics of the sequence, sorted by name.
    ///
    /// The topics in [`Self::skipped_topics`] are not included.
    pub fn topics(&self) -> impl Iterator<Item = &str> {
        self.topics.iter().map(super::topic::TopicHandler::name)
    }

    /// Returns the topics whose metadata could not be read, with the reason.
    ///
    /// They are left out of [`Self::topics`], [`Self::total_size_bytes`],
    /// [`Self::timestamp_ns_min`] and [`Self::timestamp_ns_max`], and they cannot be read. The
    /// other topics are not affected.
    pub fn skipped_topics(&self) -> &[SkippedTopic] {
        &self.skipped
    }

    /// Returns the lowest timestamp across the topics of the sequence.
    ///
    /// Only the topics that had data and were finalized when the metadata was read count, as
    /// in [`TopicHandler::timestamp_ns_min`]. Returns `None` when no topic counts.
    pub fn timestamp_ns_min(&self) -> Option<Timestamp> {
        self.topics
            .iter()
            .filter_map(super::topic::TopicHandler::timestamp_ns_min)
            .min()
    }

    /// Returns the highest timestamp across the topics of the sequence.
    ///
    /// Only the topics that had data and were finalized when the metadata was read count, as
    /// in [`TopicHandler::timestamp_ns_max`]. Returns `None` when no topic counts.
    pub fn timestamp_ns_max(&self) -> Option<Timestamp> {
        self.topics
            .iter()
            .filter_map(super::topic::TopicHandler::timestamp_ns_max)
            .max()
    }

    /// Returns the size of the stored data of the sequence on the server, in bytes: the sum
    /// over its topics.
    pub fn total_size_bytes(&self) -> u64 {
        self.topics.iter().map(TopicHandler::total_size_bytes).sum()
    }

    /// Returns the handler of a topic of the sequence, without a request to the server.
    ///
    /// The name is normalized with [`crate::topic_name`], so `imu`, `/imu` and `/imu/` name the
    /// same topic. Every call for a topic returns a clone of the same handler, the one that the
    /// reads of this sequence handler use for that topic, so closing it also stops the reads of
    /// this sequence handler that include the topic: see [`TopicHandler::close`].
    ///
    /// # Errors
    ///
    /// - [`ErrorKind::Closed`] if the client is closed.
    /// - [`ErrorKind::NotFound`] if the sequence has no topic with that name, as of when the
    ///   metadata was read.
    /// - The error of the topic in [`Self::skipped_topics`], if the topic was skipped.
    pub fn topic_handler(&self, topic_name: &str) -> Result<TopicHandler> {
        self.connection.ensure_open()?;
        let topic = locator::topic_name(topic_name);
        self.topics
            .iter()
            .find(|t| t.name() == topic)
            .cloned()
            .ok_or_else(|| {
                if let Some(skipped) = self.skipped.iter().find(|s| s.topic_name == topic) {
                    return skipped.error.duplicate();
                }
                let known = self.topics().collect::<Vec<_>>().join(", ");
                Error::new(
                    ErrorKind::NotFound,
                    format!(
                        "topic '{}{topic}' not found; topics in the sequence: {known}",
                        self.name
                    ),
                )
            })
    }

    /// Opens a read of several topics of the sequence, merged into one stream of rows in
    /// timestamp order.
    ///
    /// `topics` names the topics to read, normalized as in [`Self::topic_handler`]; an empty
    /// slice reads every topic of [`Self::topics`]. `range` selects the rows by timestamp, the
    /// start included and the end excluded: `..` reads everything, `t0..t1` a window, `t0..`
    /// and `..t1` open-ended ones. Rows with equal timestamps follow the order of `topics`, or
    /// the order of [`Self::topics`] when `topics` is empty.
    ///
    /// A topic still being written is skipped: it gives no rows. If no selected topic has data
    /// in the range, the stream is empty. [`SequenceDataStreamer`] describes how the topics are
    /// read ahead and how the read is closed.
    ///
    /// # Errors
    ///
    /// - [`ErrorKind::NotFound`] if a name is not a topic of the sequence, or if a topic no
    ///   longer exists on the server.
    /// - [`ErrorKind::InvalidArgument`] if a topic is named twice, if more than 65,536 topics
    ///   would be read, or if the start of `range` is not before its end.
    /// - [`ErrorKind::Closed`] if the client is closed, or if this handler or the handler of a
    ///   selected topic is closed while the read opens.
    /// - The error of the topic in [`Self::skipped_topics`], if a skipped topic is named.
    /// - Any error of the server or the connection while the topics open. An error that
    ///   concerns a single topic names it.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # async fn example() -> mosaico_core::Result<()> {
    /// use mosaico_core::{ConnectOptions, MosaicoClient};
    ///
    /// let client = MosaicoClient::connect(ConnectOptions::new("localhost", 6726)).await?;
    /// let sequence = client.sequence_handler("mission_alpha").await?;
    /// let start = 1_738_508_778_000_000_000_i64;
    /// let end = start + 60_000_000_000;
    /// let mut rows = sequence.get_data_streamer(&["/gps", "/imu"], start..end).await?;
    /// while let Some(row) = rows.next().await? {
    ///     println!("{} at {} ns", row.topic().name(), row.timestamp_ns);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn get_data_streamer(
        &self,
        topics: &[&str],
        range: impl Into<TimestampRange>,
    ) -> Result<SequenceDataStreamer> {
        let windows = self.get_window_streamer(topics, range).await?;
        Ok(SequenceDataStreamer::from_windows(windows))
    }

    /// Opens a read of the given topic handlers, merged into one stream of rows in timestamp
    /// order.
    ///
    /// Works as [`Self::get_data_streamer`], with topic handlers in place of names: rows with
    /// equal timestamps follow the order of `topics`, and an empty `topics` reads every topic
    /// of [`Self::topics`]. The handlers must be topics of this sequence, opened by the same
    /// client or one of its clones, from a sequence handler or with
    /// [`crate::MosaicoClient::topic_handler`].
    ///
    /// # Errors
    ///
    /// Fails as [`Self::get_data_streamer`] does, and with [`ErrorKind::InvalidArgument`] if a
    /// handler is of another sequence or of another client, or if a topic is given twice.
    pub async fn get_data_streamer_for(
        &self,
        topics: Vec<TopicHandler>,
        range: impl Into<TimestampRange>,
    ) -> Result<SequenceDataStreamer> {
        let windows = self.get_window_streamer_for(topics, range).await?;
        Ok(SequenceDataStreamer::from_windows(windows))
    }

    /// Opens a read of several topics of the sequence, merged in timestamp order, as windows
    /// of Arrow batches.
    ///
    /// Works as [`Self::get_data_streamer`], but each call to
    /// [`SequenceWindowStreamer::next_window`] gives a [`crate::MergeWindow`]: the batches that
    /// arrived since the previous window and the timestamp order of the next rows. The order
    /// can point into batches given by earlier windows, so keep the latest batch of each topic,
    /// as the example does. The read builds no rows, which suits callers that work on columns.
    ///
    /// # Errors
    ///
    /// Fails as [`Self::get_data_streamer`] does.
    ///
    /// # Examples
    ///
    /// Walking the rows in timestamp order, with the latest batch of each topic and the index of
    /// its next row:
    ///
    /// ```rust,no_run
    /// # async fn example() -> mosaico_core::Result<()> {
    /// use mosaico_core::{ConnectOptions, MosaicoClient, WindowBatch};
    ///
    /// let client = MosaicoClient::connect(ConnectOptions::new("localhost", 6726)).await?;
    /// let sequence = client.sequence_handler("mission_alpha").await?;
    /// let mut windows = sequence.get_window_streamer(&[], ..).await?;
    /// let mut current: Vec<Option<(WindowBatch, usize)>> = vec![None; windows.topics().len()];
    /// while let Some(window) = windows.next_window().await? {
    ///     for batch in window.batches {
    ///         let topic = usize::from(batch.topic);
    ///         current[topic] = Some((batch, 0));
    ///     }
    ///     for topic in window.order {
    ///         let topic = usize::from(topic);
    ///         let (batch, row) = current[topic].as_mut().expect("the batch came first");
    ///         let name = windows.topics()[topic].name();
    ///         println!("{name} at {} ns", batch.timestamps.value(*row));
    ///         *row += 1;
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn get_window_streamer(
        &self,
        topics: &[&str],
        range: impl Into<TimestampRange>,
    ) -> Result<SequenceWindowStreamer> {
        let range = range.into();
        let topics = topics
            .iter()
            .map(|name| self.topic_handler(name))
            .collect::<Result<Vec<_>>>()?;
        self.window_streamer(topics, range).await
    }

    /// Opens a read of the given topic handlers, merged in timestamp order, as windows of
    /// Arrow batches.
    ///
    /// Works as [`Self::get_window_streamer`], with topic handlers in place of names, as in
    /// [`Self::get_data_streamer_for`].
    ///
    /// # Errors
    ///
    /// Fails as [`Self::get_data_streamer_for`] does.
    pub async fn get_window_streamer_for(
        &self,
        topics: Vec<TopicHandler>,
        range: impl Into<TimestampRange>,
    ) -> Result<SequenceWindowStreamer> {
        self.window_streamer(topics, range.into()).await
    }

    /// Opens one stream of Arrow record batches for each topic, to read each topic on its own
    /// instead of merged with the others.
    ///
    /// The streams come in the order of `topics`, or of [`Self::topics`] when `topics` is
    /// empty, and `range` works as in [`Self::get_data_streamer`]. They are opened together,
    /// as a merged read opens its topics: each one reads ahead by one batch and at most one read
    /// window of bytes, which shrinks as the number of topics grows (see [`TopicBatchStreamer`]).
    /// A topic with nothing to read, because it has no data, is still being written or has no
    /// rows in the range, gives a stream that ends at once and whose schema has no fields. The
    /// streams are independent: closing one does not close the others.
    ///
    /// # Errors
    ///
    /// Fails as [`Self::get_data_streamer`] does.
    pub async fn get_batch_streamers(
        &self,
        topics: &[&str],
        range: impl Into<TimestampRange>,
    ) -> Result<Vec<TopicBatchStreamer>> {
        let topics = topics
            .iter()
            .map(|name| self.topic_handler(name))
            .collect::<Result<Vec<_>>>()?;
        self.get_batch_streamers_for(topics, range).await
    }

    /// Opens one stream of Arrow record batches for each of the given topic handlers.
    ///
    /// Works as [`Self::get_batch_streamers`], with topic handlers in place of names, as in
    /// [`Self::get_data_streamer_for`]. Each stream closes when its topic handler is closed, as
    /// one opened by [`TopicHandler::get_batch_streamer`] does, and also when this handler or
    /// one of its clones is closed, even if the topic handler was opened with
    /// [`crate::MosaicoClient::topic_handler`].
    ///
    /// # Errors
    ///
    /// Fails as [`Self::get_data_streamer_for`] does.
    pub async fn get_batch_streamers_for(
        &self,
        topics: Vec<TopicHandler>,
        range: impl Into<TimestampRange>,
    ) -> Result<Vec<TopicBatchStreamer>> {
        self.connection.ensure_open()?;
        let range = range.into();
        range.check()?;
        let topics = self.check(topics)?;
        self.scope
            .token()
            .run(
                open_streams(
                    &self.connection,
                    &self.name,
                    &topics,
                    range,
                    Some(&self.scope),
                ),
                "sequence handler",
            )
            .await
    }

    async fn window_streamer(
        &self,
        topics: Vec<TopicHandler>,
        range: TimestampRange,
    ) -> Result<SequenceWindowStreamer> {
        self.connection.ensure_open()?;
        range.check()?;
        let topics = self.check(topics)?;
        let token = self.scope.token();
        let streams = token
            .run(
                open_streams(&self.connection, &self.name, &topics, range, None),
                "sequence handler",
            )
            .await?;
        SequenceWindowStreamer::new(topics, streams, WINDOW_ROWS, token)
    }

    /// Reads the metadata of the sequence and of its topics again from the server, as
    /// [`crate::MosaicoClient::sequence_handler`] does.
    ///
    /// Use it to see changes made after the handler was opened, such as the topics added by an
    /// update. The topics, sessions, metadata and skipped topics of this handler are replaced,
    /// and so are the topic handlers that [`Self::topic_handler`] gives. The user metadata is
    /// read again when it is next needed. Streams opened before keep running, and
    /// [`Self::close`] still closes them. Topic handlers taken before, and clones of this
    /// handler, keep their old values. On an error, the handler is unchanged.
    ///
    /// # Errors
    ///
    /// - [`ErrorKind::NotFound`] if the sequence no longer exists.
    /// - [`ErrorKind::Closed`] if the client is closed, or if this handler is closed during the
    ///   call.
    /// - [`ErrorKind::Protocol`] if the server sends metadata that the client cannot decode.
    /// - Any error of the server or the connection.
    pub async fn reload(&mut self) -> Result<()> {
        self.connection.ensure_open()?;
        let fresh = self
            .scope
            .token()
            .run(
                Self::fetch(&self.connection, self.scope.clone(), &self.name),
                "sequence handler",
            )
            .await?;
        *self = fresh;
        Ok(())
    }

    /// Closes every stream opened from this handler, from its clones and from the topic
    /// handlers they gave.
    ///
    /// The streams then fail with [`ErrorKind::Closed`], also in a call already waiting for
    /// data, and so do reads still opening. The handler stays usable: reads opened after the
    /// call work.
    pub fn close(&self) {
        self.scope.close();
    }

    fn check(&self, topics: Vec<TopicHandler>) -> Result<Vec<TopicHandler>> {
        if topics.is_empty() {
            check_topic_count(self.topics.len())?;
            return Ok(self.topics.clone());
        }
        check_topic_count(topics.len())?;
        let mut seen = HashSet::with_capacity(topics.len());
        for topic in &topics {
            if topic.sequence_name() != self.name {
                return Err(Error::new(
                    ErrorKind::InvalidArgument,
                    format!(
                        "topic '{}{}' is not in sequence '{}'",
                        topic.sequence_name(),
                        topic.name(),
                        self.name
                    ),
                ));
            }
            if !topic.same_client(&self.connection) {
                return Err(Error::new(
                    ErrorKind::InvalidArgument,
                    format!(
                        "topic '{}{}' was opened by another client",
                        topic.sequence_name(),
                        topic.name()
                    ),
                ));
            }
            if !seen.insert(topic.name()) {
                return Err(Error::new(
                    ErrorKind::InvalidArgument,
                    format!("topic '{}' given twice", topic.name()),
                ));
            }
        }
        Ok(topics)
    }
}

async fn open_streams(
    connection: &Connection,
    sequence: &str,
    topics: &[TopicHandler],
    range: TimestampRange,
    linked: Option<&Scope>,
) -> Result<Vec<TopicBatchStreamer>> {
    let tokens: Vec<_> = topics.iter().map(|t| t.read_token(linked)).collect();
    let ranged = !range.is_all();
    let lookups = Box::pin(async {
        let writing = writing_topics(connection, topics).await?;
        if !ranged {
            read_whole(connection, sequence, topics).await?;
        }
        Ok(writing)
    });
    let writing = Scope::closed_by_any(topics.iter().map(TopicHandler::scope), "topic handler")
        .run(lookups, "topic handler")
        .await?;
    let calls: Vec<_> = topics
        .iter()
        .zip(tokens)
        .zip(writing)
        .map(|((t, token), writing)| {
            t.read_plan(token, range, writing)
                .map_err(|e| from_topic(e, t))
        })
        .collect();
    let plans: Vec<_> = stream::iter(calls)
        .buffered(INFO_CALLS)
        .try_collect()
        .await?;
    let plans: Vec<_> = plans
        .into_iter()
        .map(|p| if ranged { p.skip_if_empty() } else { p })
        .collect();
    let groups = connection
        .readers(plans.iter().filter(|p| p.has_data()).count())
        .await;
    let mut slots = groups
        .iter()
        .flat_map(|group| std::iter::repeat_n(group, group.leased_streams()));
    let opens: Vec<_> = topics
        .iter()
        .zip(plans)
        .map(|(t, plan)| {
            let reader = if plan.has_data() {
                slots.next().unwrap_or(connection)
            } else {
                connection
            };
            t.open_plan(reader, plan).map_err(|e| from_topic(e, t))
        })
        .collect();
    try_join_all(opens).await
}

async fn writing_topics(connection: &Connection, topics: &[TopicHandler]) -> Result<Vec<bool>> {
    let unknown: Vec<String> = topics
        .iter()
        .filter(|t| !t.known_finalized())
        .map(TopicHandler::locator)
        .collect();
    let mut infos = topic_infos(connection, &unknown).await?;
    topics
        .iter()
        .map(|topic| {
            let locator = topic.locator();
            let Some(info) = infos.remove(&locator) else {
                return Ok(false);
            };
            let chunks = info.and_then(|info| topic.learned(&info)).map_err(|e| {
                from_topic(
                    e.or_not_found(|| format!("topic '{locator}' not found")),
                    topic,
                )
            })?;
            Ok(chunks.is_none())
        })
        .collect()
}

async fn read_whole(
    connection: &Connection,
    sequence: &str,
    topics: &[TopicHandler],
) -> Result<()> {
    let mut missing: HashMap<String, &TopicHandler> = topics
        .iter()
        .filter(|t| t.needs_whole_read())
        .map(|t| (t.locator(), t))
        .collect();
    if missing.len() < 2 {
        return Ok(());
    }
    let info = flight_info(connection, sequence, None)
        .await
        .map_err(|e| e.or_not_found(|| format!("sequence '{sequence}' not found")))?;
    for endpoint in &info.endpoint {
        if let Ok((locator, read)) = endpoint_read(endpoint)
            && let Some(topic) = missing.remove(&locator)
        {
            topic.keep_whole_read(read);
        }
    }
    Ok(())
}

fn from_topic(error: Error, topic: &TopicHandler) -> Error {
    if error.kind() == ErrorKind::NotFound {
        error
    } else {
        error.in_topic(&topic.locator())
    }
}

#[cfg(test)]
mod tests {
    use arrow_flight::FlightInfo;
    use prost::Message;
    use tonic::Status;

    use super::*;
    use crate::comm::proto;
    use crate::mock::{Reply, endpoint, serve, serve_stored, serve_topics, spawn_mock, stored};

    fn offline(names: &[&str]) -> SequenceHandler {
        offline_on(Connection::offline(1 << 20), names)
    }

    fn offline_on(connection: Connection, names: &[&str]) -> SequenceHandler {
        let scope = connection.scope().child("sequence handler");
        let topics = names
            .iter()
            .map(|n| {
                TopicHandler::offline(&connection, scope.child("topic handler"), "seq", n, "Value")
            })
            .collect();
        SequenceHandler {
            connection,
            scope,
            name: "seq".to_owned(),
            created_timestamp: Timestamp::default(),
            metadata: Arc::default(),
            sessions: Vec::new(),
            topics,
            skipped: Arc::default(),
        }
    }

    fn names(topics: &[TopicHandler]) -> Vec<&str> {
        topics
            .iter()
            .map(super::super::topic::TopicHandler::name)
            .collect()
    }

    impl SequenceHandler {
        fn select(&self, names: &[&str]) -> Result<Vec<TopicHandler>> {
            let topics = names
                .iter()
                .map(|n| self.topic_handler(n))
                .collect::<Result<Vec<_>>>()?;
            self.check(topics)
        }
    }

    #[tokio::test]
    async fn unfinalized_topics_skipped() {
        let (connection, mock) = serve_stored(None, 7).await;
        let seq = offline_on(connection, &["/a", "/b"]);
        for range in [
            TimestampRange::from(..),
            TimestampRange::new(Some(Timestamp::from_ns(1)), None),
        ] {
            let mut stream = seq.get_window_streamer(&[], range).await.unwrap();
            assert_eq!(stream.topics().len(), 2);
            assert_eq!(stream.msg_count(), 0);
            assert_eq!(stream.timestamp_ns_min(), None);
            assert!(stream.next_window().await.unwrap().is_none());
        }
        assert_eq!(mock.lookups().len(), 2);
        assert_eq!(mock.infos(), 0);
    }

    #[tokio::test]
    async fn ranged_open_capped() {
        let (connection, mock) = serve_stored(Some(2), 0).await;
        mock.slow_info(std::time::Duration::from_millis(50));
        let names: Vec<String> = (0..40).map(|i| format!("/t{i:02}")).collect();
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        let seq = offline_on(connection, &names);
        let range = TimestampRange::new(Some(Timestamp::from_ns(1)), None);
        let streams = seq
            .get_batch_streamers_for(Vec::new(), range)
            .await
            .unwrap();
        assert_eq!(streams.len(), 40);
        assert_eq!(mock.lookups().len(), 1);
        assert_eq!(mock.infos(), 40);
        let peak = mock.peak.load(std::sync::atomic::Ordering::SeqCst);
        assert!(
            peak <= crate::read::topic::INFO_CALLS,
            "{peak} calls at once"
        );
    }

    #[tokio::test]
    async fn late_topic_close_stops_open() {
        let (connection, mock) = serve_stored(Some(2), 0).await;
        mock.slow_info(std::time::Duration::from_millis(100));
        let names: Vec<String> = (0..40).map(|i| format!("/t{i:02}")).collect();
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        let seq = offline_on(connection, &names);
        let range = TimestampRange::new(Some(Timestamp::from_ns(1)), None);
        let opening = seq.get_batch_streamers_for(Vec::new(), range);
        let close = async {
            tokio::time::sleep(std::time::Duration::from_millis(30)).await;
            seq.topics[24].close();
        };
        let (opened, ()) = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            futures::future::join(opening, close),
        )
        .await
        .unwrap();
        let error = opened.err().unwrap();
        assert_eq!(error.kind(), ErrorKind::Closed);
        assert_eq!(error.to_string(), "topic handler closed");
    }

    #[tokio::test]
    async fn topic_close_stops_lookup() {
        let (port, _mock) = spawn_mock(|_, _| Reply::Hang).await;
        let seq = offline_on(Connection::offline_at(1 << 20, port), &["/a", "/b"]);
        let opening = seq.get_batch_streamers_for(Vec::new(), ..);
        let close = async {
            tokio::time::sleep(std::time::Duration::from_millis(30)).await;
            seq.topics[1].close();
        };
        let (opened, ()) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            futures::future::join(opening, close),
        )
        .await
        .unwrap();
        assert_eq!(opened.err().unwrap().to_string(), "topic handler closed");
    }

    #[tokio::test]
    async fn batch_streamers_share_window() {
        let (connection, _mock) = serve_stored(Some(2), 7).await;
        let seq = offline_on(
            connection.with_min_window(1 << 20),
            &["/a", "/b", "/c", "/d"],
        );
        let _ = seq.get_batch_streamers_for(Vec::new(), ..).await;
        assert_eq!(seq.connection.reader_windows(), [4 << 20]);
        let twice = vec![seq.topics[0].clone(), seq.topics[0].clone()];
        let error = seq.get_batch_streamers_for(twice, ..).await.err().unwrap();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    }

    #[tokio::test]
    async fn whole_read_asks_sequence() {
        let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = asked.clone();
        let (connection, _mock) = serve_topics(
            |_| Some(stored(Some(2), 7)),
            move |cmd| {
                let cmd = proto::flight::GetFlightInfoCmd::decode(cmd).unwrap();
                let locator = cmd.locator;
                seen.lock()
                    .unwrap()
                    .push((locator.clone(), cmd.timestamp_range.is_some()));
                let topics = match locator.as_str() {
                    "seq" => vec!["seq/a", "seq/b", "seq/c", "seq/d"],
                    topic => vec![topic],
                };
                Ok(topics.into_iter().fold(FlightInfo::new(), |info, topic| {
                    info.with_endpoint(endpoint(topic, 7))
                }))
            },
        )
        .await;
        let seq = offline_on(connection, &["/a", "/b", "/c"]);
        for _ in 0..2 {
            let _ = seq.get_batch_streamers_for(Vec::new(), ..).await;
        }
        let _ = seq.get_batch_streamers_for(Vec::new(), 1..5).await;
        let mut asked = asked.lock().unwrap().clone();
        asked.sort();
        let expected = [
            ("seq", false),
            ("seq/a", true),
            ("seq/b", true),
            ("seq/c", true),
        ]
        .map(|(locator, ranged)| (locator.to_owned(), ranged));
        assert_eq!(asked, expected);
    }

    #[tokio::test]
    async fn select_all_when_empty() {
        let seq = offline(&["/a", "/b", "/c"]);
        assert_eq!(names(&seq.select(&[]).unwrap()), ["/a", "/b", "/c"]);
    }

    #[tokio::test]
    async fn select_keeps_order() {
        let seq = offline(&["/a", "/b", "/c"]);
        assert_eq!(names(&seq.select(&["c", "/a"]).unwrap()), ["/c", "/a"]);
    }

    fn sequence_of(body: &[u8], topics: &[&str]) -> Reply {
        crate::mock::sequence_infos(body, |_| {
            Some(proto::responses::SequenceInfo {
                created_at_ns: 1,
                sessions: vec![proto::responses::SessionInfo {
                    locator: "seq:1".to_owned(),
                    created_at_ns: 1,
                    completed_at_ns: Some(2),
                    topics: topics.iter().map(|topic| (*topic).to_owned()).collect(),
                }],
            })
        })
    }

    #[tokio::test]
    async fn unreadable_topic_skipped() {
        let (connection, _mock) = serve(|action, body| match action {
            "sequence_info" => sequence_of(body, &["seq/b", "seq/gone", "seq/bare", "seq/a"]),
            "topic_info" => crate::mock::topic_infos(body, |locator| match locator {
                "seq/gone" => None,
                "seq/bare" => Some(proto::responses::TopicInfo::default()),
                _ => Some(stored(Some(2), 7)),
            }),
            _ => Reply::Refuse(Status::unimplemented(action.to_owned())),
        })
        .await;
        let seq = SequenceHandler::open(&connection, "seq").await.unwrap();
        assert_eq!(seq.topics().collect::<Vec<_>>(), ["/a", "/b"]);
        assert!(seq.sessions()[0].locked);
        assert_eq!(seq.sessions()[0].topics.len(), 4);
        let skipped: Vec<_> = seq
            .skipped_topics()
            .iter()
            .map(|s| (s.topic_name.as_str(), s.error.kind()))
            .collect();
        assert_eq!(
            skipped,
            [
                ("/gone", ErrorKind::NotFound),
                ("/bare", ErrorKind::Protocol)
            ]
        );
        assert_eq!(
            seq.skipped_topics()[0].error.to_string(),
            "topic 'seq/gone' not found"
        );
        let bare = "topic 'seq/bare': info without data_info";
        assert_eq!(seq.skipped_topics()[1].error.to_string(), bare);
        for name in ["bare", "/bare"] {
            let error = seq.topic_handler(name).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Protocol);
            assert_eq!(error.to_string(), bare);
        }
        let error = seq.select(&["/a", "/bare"]).err().unwrap();
        assert_eq!(error.kind(), ErrorKind::Protocol);
        assert_eq!(
            seq.topic_handler("/x").unwrap_err().kind(),
            ErrorKind::NotFound
        );
    }

    #[tokio::test]
    async fn metadata_read_on_demand() {
        let (connection, mock) = serve(|action, body| match action {
            "sequence_info" => sequence_of(body, &["seq/a", "seq/bin"]),
            "topic_info" => crate::mock::topic_infos(body, |_| Some(stored(Some(2), 7))),
            _ => crate::mock::user_metadata(body, |locator| match locator {
                "seq/bin" => Some(vec![0xff]),
                _ => Some(format!(r#"{{"of": "{locator}"}}"#).into_bytes()),
            }),
        })
        .await;
        let lookup = |action: &str, locators: &[&str]| {
            let locators = locators.iter().map(|l| (*l).to_owned()).collect();
            (action.to_owned(), locators)
        };
        let opened = [
            lookup("sequence_info", &["seq"]),
            lookup("topic_info", &["seq/a", "seq/bin"]),
        ];
        let mut seq = SequenceHandler::open(&connection, "seq").await.unwrap();
        assert_eq!(seq.topics().collect::<Vec<_>>(), ["/a", "/bin"]);
        assert!(seq.skipped_topics().is_empty());
        let topics = [seq.topic_handler("a"), seq.topic_handler("a")].map(Result::unwrap);
        assert_eq!(mock.lookups(), opened);
        for _ in 0..2 {
            let json = seq.user_metadata_json().await.unwrap();
            assert_eq!(json, Some(r#"{"of": "seq"}"#));
            for topic in &topics {
                let json = topic.user_metadata_json().await.unwrap();
                assert_eq!(json, Some(r#"{"of": "seq/a"}"#));
            }
        }
        let bin = seq.topic_handler("bin").unwrap();
        let error = bin.user_metadata().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Protocol);
        let read = [
            lookup("sequence_metadata", &["seq"]),
            lookup("topic_metadata", &["seq/a"]),
            lookup("topic_metadata", &["seq/bin"]),
        ];
        assert_eq!(mock.lookups()[2..], read);
        let before = seq.clone();
        seq.reload().await.unwrap();
        assert_eq!(mock.lookups()[5..], opened);
        assert!(seq.user_metadata().await.unwrap().is_some());
        assert_eq!(mock.lookups()[7..], read[..1]);
        let unread = seq.topic_handler("a").unwrap();
        connection.close();
        assert!(seq.user_metadata().await.unwrap().is_some());
        assert!(before.user_metadata().await.unwrap().is_some());
        let error = unread.user_metadata().await.unwrap_err();
        assert_eq!(error.to_string(), "client closed");
    }

    #[tokio::test]
    async fn metadata_errors_name_sequence() {
        let (connection, _mock) = serve(|action, body| match action {
            "sequence_info" => sequence_of(body, &[]),
            "topic_info" => crate::mock::topic_infos(body, |_| None),
            _ => crate::mock::user_metadata(body, |_| None),
        })
        .await;
        let seq = SequenceHandler::open(&connection, "seq").await.unwrap();
        let error = seq.user_metadata().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::NotFound);
        assert_eq!(error.to_string(), "sequence 'seq' not found");
    }

    #[tokio::test]
    async fn select_unknown_topic() {
        let seq = offline(&["/a", "/b"]);
        let error = seq.select(&["/a", "/x"]).err().unwrap();
        assert_eq!(error.kind(), ErrorKind::NotFound);
        assert!(error.to_string().contains("seq/x"));
        assert!(error.to_string().contains("/a, /b"));
    }

    #[tokio::test]
    async fn select_over_cap() {
        let names: Vec<String> = (0..=u16::MAX as usize + 1)
            .map(|i| format!("/t{i}"))
            .collect();
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        let seq = offline(&names);
        let error = seq.select(&[]).err().unwrap();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        let error = seq.check(seq.topics.clone()).err().unwrap();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        let fit = seq.topics[1..].to_vec();
        assert_eq!(seq.check(fit).unwrap().len(), names.len() - 1);
    }

    #[tokio::test]
    async fn select_twice_refused() {
        let seq = offline(&["/a", "/b"]);
        let error = seq.select(&["/a", "a"]).err().unwrap();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    }

    #[tokio::test]
    async fn other_sequence_refused() {
        let seq = offline(&["/a"]);
        let connection = Connection::offline(1 << 20);
        let other = TopicHandler::offline(
            &connection,
            connection.scope().child("topic handler"),
            "other",
            "/a",
            "Value",
        );
        let error = seq.check(vec![other]).err().unwrap();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    }

    #[tokio::test]
    async fn other_client_refused() {
        let seq = offline(&["/a"]);
        let connection = Connection::offline(1 << 20);
        let other = TopicHandler::offline(
            &connection,
            connection.scope().child("topic handler"),
            "seq",
            "/a",
            "Value",
        );
        let error = seq.check(vec![other]).err().unwrap();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        assert!(error.to_string().contains("another client"));
    }

    #[tokio::test]
    async fn data_streamer_for_handlers() {
        let seq = offline(&["/a"]);
        let other = offline(&["/b"]);
        let error = seq
            .get_data_streamer_for(other.topics.clone(), ..)
            .await
            .err()
            .unwrap();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        seq.connection.scope().close();
        let error = seq
            .get_data_streamer_for(seq.topics.clone(), ..)
            .await
            .err()
            .unwrap();
        assert_eq!(error.kind(), ErrorKind::Closed);
    }

    #[tokio::test]
    async fn closed_client_refused() {
        let seq = offline(&["/a"]);
        seq.connection.scope().close();
        let error = seq.get_data_streamer(&[], ..).await.err().unwrap();
        assert_eq!(error.kind(), ErrorKind::Closed);
    }

    #[tokio::test]
    async fn close_stops_open() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let _server = tokio::spawn(async move {
            let _socket = listener.accept().await;
            std::future::pending::<()>().await;
        });
        let seq = offline_on(Connection::offline_at(1 << 20, port), &[]);
        let connection = &seq.connection;
        let external = TopicHandler::offline(
            connection,
            connection.scope().child("topic handler"),
            "seq",
            "/a",
            "Value",
        );
        let opening = seq.get_window_streamer_for(vec![external], ..);
        let metadata = seq.user_metadata();
        let close = async {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            seq.close();
        };
        let (opened, metadata, ()) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            futures::future::join3(opening, metadata, close),
        )
        .await
        .unwrap();
        for error in [opened.err().unwrap(), metadata.unwrap_err()] {
            assert_eq!(error.kind(), ErrorKind::Closed);
            assert_eq!(error.to_string(), "sequence handler closed");
        }
    }

    async fn outside_topic() -> (SequenceHandler, TopicHandler) {
        let (connection, mock) = serve_stored(Some(2), 7).await;
        mock.stall_get();
        let seq = offline_on(connection, &[]);
        let connection = &seq.connection;
        let topic = TopicHandler::offline(
            connection,
            connection.scope().child("topic handler"),
            "seq",
            "/a",
            "Value",
        );
        (seq, topic)
    }

    #[tokio::test]
    async fn close_stops_outside_streams() {
        let (seq, topic) = outside_topic().await;
        let mut streams = seq.get_batch_streamers_for(vec![topic], ..).await.unwrap();
        let mut stream = streams.remove(0);
        let waiting = tokio::spawn(async move { stream.next_batch().await.map(|b| b.is_some()) });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert!(!waiting.is_finished());
        seq.clone().close();
        let error = tokio::time::timeout(std::time::Duration::from_secs(5), waiting)
            .await
            .expect("the close did not wake the read")
            .unwrap()
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Closed);
        assert_eq!(error.to_string(), "sequence handler closed");
    }

    #[tokio::test]
    async fn outside_topic_close_stops() {
        let (seq, topic) = outside_topic().await;
        seq.close();
        let mut streams = seq
            .get_batch_streamers_for(vec![topic.clone()], ..)
            .await
            .unwrap();
        assert!(!streams[0].close_handle().is_closed());
        topic.close();
        let error = streams[0].next_batch().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Closed);
        assert_eq!(error.to_string(), "topic handler closed");
        let mut streams = seq.get_batch_streamers_for(vec![topic], ..).await.unwrap();
        seq.connection.close();
        let error = streams[0].next_batch().await.unwrap_err();
        assert_eq!(error.to_string(), "client closed");
    }

    #[tokio::test]
    async fn open_error_names_topic() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let seq = offline_on(Connection::offline_at(1 << 20, port), &["/a"]);
        seq.topics[0].mark_finalized(1);
        let error = seq.get_data_streamer(&[], 1..5).await.err().unwrap();
        assert_eq!(error.kind(), ErrorKind::Connection);
        assert!(error.to_string().starts_with("topic 'seq/a': "), "{error}");
        assert_eq!(error.to_string().matches("seq/a").count(), 1, "{error}");
        let labelled = error.in_topic("seq/a");
        assert_eq!(labelled.to_string().matches("seq/a").count(), 1);
        let missing = Error::new(ErrorKind::NotFound, "topic 'seq/a' not found");
        assert_eq!(
            from_topic(missing, &seq.topics[0]).to_string(),
            "topic 'seq/a' not found"
        );
    }

    #[tokio::test]
    async fn bad_range_empty() {
        let seq = offline(&[]);
        let error = seq.get_data_streamer(&[], 5..5).await.err().unwrap();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        let error = seq
            .get_window_streamer_for(vec![], Timestamp::MAX..)
            .await
            .err()
            .unwrap();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    }

    #[tokio::test]
    async fn bad_range_offline() {
        let seq = offline(&["/a"]);
        let error = seq.get_data_streamer(&[], 5..5).await.err().unwrap();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        let topic = seq.topic_handler("/a").unwrap();
        let error = topic
            .get_batch_streamer(Timestamp::from_ns(9)..Timestamp::from_ns(1))
            .await
            .err()
            .unwrap();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        let error = seq
            .get_window_streamer_for(vec![topic], Timestamp::MAX..)
            .await
            .err()
            .unwrap();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    }
}
