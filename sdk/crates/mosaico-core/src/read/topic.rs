//! The handler of a stored topic: its metadata, and the reads of its data as Arrow batches or typed
//! messages.

use std::sync::{Arc, OnceLock};

use arrow_array::RecordBatch;
use arrow_flight::{FlightDescriptor, FlightEndpoint, FlightInfo, Ticket};
use arrow_schema::{Fields, SchemaRef};
use prost::Message;
use serde::de::DeserializeOwned;

use crate::comm::action::ActionKind;
use crate::comm::connection::Connection;
use crate::comm::proto;
use crate::error::{Error, ErrorKind, Result};
use crate::locator::{sequence_name, topic_locator};
use crate::metadata::{StoredMetadata, UserMetadata};
use crate::ontology::TIMESTAMP_COLUMN;
use crate::ontology::{Decode, SerializationFormat};
use crate::read::batch_reader::BatchReader;
use crate::read::data_streamer::TopicDataStreamer;
use crate::read::info::{take, topic_infos, user_metadata};
use crate::read::streamer::{ReadInfo, TopicBatchStreamer};
use crate::scope::{Scope, Token};
use crate::time::{Timestamp, TimestampRange};

/// A handler for a topic stored on the server: its metadata and its reads.
///
/// Get one with [`MosaicoClient::topic_handler`], which reads the metadata of the topic, or
/// with [`SequenceHandler::topic_handler`], which takes it from the metadata of the sequence.
/// The accessors return that snapshot without further requests. For a topic still being
/// written when its metadata was read, the counts and sizes are those of the data stored by
/// then, and the time bounds are `None`. To see newer values, take a new handler from
/// [`MosaicoClient::topic_handler`], or call [`SequenceHandler::reload`] before
/// [`SequenceHandler::topic_handler`].
///
/// The user metadata and the Arrow fields of the data are not part of that snapshot:
/// [`Self::user_metadata`] and [`Self::ontology_schema`] ask the server for them when they are
/// first called, and then keep them.
///
/// The handler opens the reads of the topic, each over a time range with the start included
/// and the end excluded:
///
/// - [`Self::get_batch_streamer`]: the Arrow record batches, as the server sends them.
/// - [`Self::get_data_streamer`]: one typed message per row, for a [`Decode`] type.
/// - [`Self::to_arrow`]: every batch of the range, read into memory.
///
/// Reads are independent: several can run at the same time on the same handler. A topic with
/// no data gives an empty read. A topic still being written cannot be read; a handler opened
/// before the topic was finalized asks the server again at each read, so it can read the
/// topic once it is finalized.
///
/// [`Self::close`] closes every stream opened from the handler or its clones, and the handler
/// stays usable for new reads. Closing the client closes them too, and so does closing the
/// sequence handler that gave the handler.
///
/// [`MosaicoClient::topic_handler`]: crate::MosaicoClient::topic_handler
/// [`SequenceHandler::topic_handler`]: crate::SequenceHandler::topic_handler
/// [`SequenceHandler::reload`]: crate::SequenceHandler::reload
#[derive(Clone)]
pub struct TopicHandler {
    connection: Connection,
    scope: Scope,
    sequence: String,
    name: String,
    ontology_tag: String,
    metadata: Arc<OnceLock<StoredMetadata>>,
    created_timestamp: Timestamp,
    completed_timestamp: Option<Timestamp>,
    serialization_format: i32,
    chunks_number: u64,
    total_size_bytes: u64,
    ontology_schema: Arc<OnceLock<Fields>>,
    info: ReadInfo,
    final_chunks: Arc<OnceLock<u64>>,
    whole_read: Arc<OnceLock<EndpointRead>>,
}

#[derive(Clone)]
pub(crate) struct EndpointRead {
    ticket: Option<Ticket>,
    info: ReadInfo,
}

impl std::fmt::Debug for TopicHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TopicHandler")
            .field("sequence_name", &self.sequence)
            .field("topic_name", &self.name)
            .field("ontology_tag", &self.ontology_tag)
            .finish_non_exhaustive()
    }
}

impl TopicHandler {
    pub(crate) async fn open(connection: &Connection, sequence: &str, name: &str) -> Result<Self> {
        let sequence = sequence_name(sequence)?;
        let locator = topic_locator(sequence, name)?;
        let mut infos = topic_infos(connection, std::slice::from_ref(&locator)).await?;
        Self::from_info(
            connection,
            connection.scope().child("topic handler"),
            sequence,
            &locator,
            take(&mut infos, &locator),
        )
    }

    pub(crate) fn from_info(
        connection: &Connection,
        scope: Scope,
        sequence: &str,
        locator: &str,
        info: Result<proto::responses::TopicInfo>,
    ) -> Result<Self> {
        let info = info.map_err(|e| e.or_not_found(|| format!("topic '{locator}' not found")))?;
        let name = topic_in_sequence(locator, sequence)?;
        let data = data_info(locator, info.data_info)?;
        let final_chunks = match info.completed_at_ns {
            Some(_) => OnceLock::from(data.chunk_count),
            None => OnceLock::new(),
        };
        Ok(Self {
            connection: connection.clone(),
            scope,
            sequence: sequence.to_owned(),
            name,
            ontology_tag: info.ontology_tag,
            metadata: Arc::default(),
            created_timestamp: Timestamp::from_ns(info.created_at_ns),
            completed_timestamp: info.completed_at_ns.map(Timestamp::from_ns),
            serialization_format: info.serialization_format,
            chunks_number: data.chunk_count,
            total_size_bytes: data.size_bytes,
            ontology_schema: Arc::default(),
            info: read_info(data.row_count, data.interval),
            final_chunks: Arc::new(final_chunks),
            whole_read: Arc::default(),
        })
    }

    pub(crate) fn with_scope(&self, scope: Scope) -> Self {
        Self {
            scope,
            ..self.clone()
        }
    }

    /// Returns the name of the sequence that holds the topic.
    pub fn sequence_name(&self) -> &str {
        &self.sequence
    }

    /// Returns the name of the topic in its sequence, such as `/front/imu`.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the ontology tag of the topic data, such as `IMU`.
    ///
    /// [`Self::get_data_streamer`] reads the topic only as a [`Decode`] type whose
    /// [`Ontology::TAG`](crate::Ontology::TAG) is the same string, compared exactly.
    pub fn ontology_tag(&self) -> &str {
        &self.ontology_tag
    }

    /// Returns the user metadata of the topic, given when it was created.
    ///
    /// The first call asks the server, and then the metadata is kept for this handler and all
    /// its clones: it stays available after the client is closed. A request that fails is not
    /// kept, so the next call asks again. Returns `Ok(None)` when the topic has no metadata.
    ///
    /// # Errors
    ///
    /// - [`ErrorKind::Closed`] if the server must be asked and the client is closed, or if this
    ///   handler is closed during the call.
    /// - [`ErrorKind::NotFound`] if the server must be asked and the topic no longer exists.
    /// - [`ErrorKind::Protocol`] if the stored metadata is not a JSON object;
    ///   [`Self::user_metadata_json`] still returns it as stored.
    /// - Any error of the server or the connection, for example
    ///   [`ErrorKind::PermissionDenied`].
    pub async fn user_metadata(&self) -> Result<Option<&UserMetadata>> {
        self.stored_metadata()
            .await?
            .get(|| format!("topic '{}'", self.locator()))
    }

    /// Deserializes the user metadata of the topic into a `T`.
    ///
    /// The metadata is read as by [`Self::user_metadata`]. Returns `Ok(None)` when the topic has
    /// no metadata.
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

    /// Returns the user metadata of the topic as JSON text, as stored on the server.
    ///
    /// The metadata is read as by [`Self::user_metadata`], but the text is not parsed, so it is
    /// returned even when it is not a JSON object. Returns `Ok(None)` when the topic has no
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
        let locator = self.locator();
        let read = user_metadata(&self.connection, ActionKind::TopicMetadata, &locator);
        let metadata = self.scope.token().run(read, "topic handler").await?;
        Ok(self.metadata.get_or_init(|| metadata))
    }

    /// Returns the lowest timestamp of the topic.
    ///
    /// Returns `None` if the topic had no data, or was still being written, when its metadata
    /// was read.
    pub fn timestamp_ns_min(&self) -> Option<Timestamp> {
        self.info.timestamp_ns_min
    }

    /// Returns the highest timestamp of the topic.
    ///
    /// Returns `None` if the topic had no data, or was still being written, when its metadata
    /// was read.
    pub fn timestamp_ns_max(&self) -> Option<Timestamp> {
        self.info.timestamp_ns_max
    }

    /// Returns the number of messages (rows) of the whole topic.
    ///
    /// The streams count the messages of their own time range: see
    /// [`TopicBatchStreamer::msg_count`].
    pub fn msg_count(&self) -> u64 {
        self.info.msg_count
    }

    /// Returns when the topic was created on the server.
    pub fn created_timestamp(&self) -> Timestamp {
        self.created_timestamp
    }

    /// Returns when the topic was finalized, or `None` if it was still being written when its
    /// metadata was read.
    pub fn completed_timestamp(&self) -> Option<Timestamp> {
        self.completed_timestamp
    }

    /// Returns whether the topic is locked on the server.
    ///
    /// A topic is locked once it is finalized: its data can no longer change.
    pub fn locked(&self) -> bool {
        self.completed_timestamp.is_some()
    }

    /// Returns the serialization format of the topic data.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Protocol`] if the server reports a format that this client does
    /// not know.
    pub fn serialization_format(&self) -> Result<SerializationFormat> {
        SerializationFormat::from_proto(self.serialization_format).ok_or_else(|| {
            protocol(
                &self.locator(),
                &format!("unknown serialization format {}", self.serialization_format),
            )
        })
    }

    /// Returns the number of data chunks stored for the topic.
    pub fn chunks_number(&self) -> u64 {
        self.chunks_number
    }

    /// Returns the size of the stored data of the topic on the server, in bytes.
    pub fn total_size_bytes(&self) -> u64 {
        self.total_size_bytes
    }

    /// Returns the Arrow fields of the topic data, without the `timestamp_ns` column.
    ///
    /// The first call asks the server, and then the result is kept. A topic with no data has no
    /// fields: that result is not kept, so the next call asks again.
    ///
    /// # Errors
    ///
    /// - [`ErrorKind::Closed`] if the server must be asked and the client is closed, or if this
    ///   handler is closed during the call.
    /// - [`ErrorKind::NotFound`] if the topic no longer exists.
    /// - Any error of the server or the connection.
    pub async fn ontology_schema(&self) -> Result<Fields> {
        if let Some(fields) = self.ontology_schema.get() {
            return Ok(fields.clone());
        }
        self.connection.ensure_open()?;
        let locator = self.locator();
        let cmd = proto::flight::GetSchemaCmd {
            locator: locator.clone(),
        };
        let descriptor = FlightDescriptor::new_cmd(cmd.encode_to_vec());
        let schema = self
            .scope
            .token()
            .run(self.connection.get_schema(descriptor), "topic handler")
            .await
            .map_err(|e| e.or_not_found(|| format!("topic '{locator}' not found")))?;
        let fields = payload_fields(schema.fields());
        if !fields.is_empty() {
            return Ok(self.ontology_schema.get_or_init(|| fields).clone());
        }
        Ok(fields)
    }

    /// Opens a stream of the Arrow record batches of the topic, over a time range.
    ///
    /// `range` selects the rows by timestamp, the start included and the end excluded: `..`
    /// reads the whole topic, `t0..t1` a window, `t0..` and `..t1` open-ended ones, given as
    /// [`Timestamp`]s or as `i64` nanoseconds. The batches come in timestamp order, as the
    /// server sends them. They hold the `timestamp_ns` column and the fields of the ontology,
    /// and are not checked against any [`Decode`] type. A topic with no data gives a stream
    /// that ends at once and whose schema has no fields.
    ///
    /// # Errors
    ///
    /// - [`ErrorKind::InvalidArgument`] if the start of `range` is not before its end, or if
    ///   the topic is still being written: it can be read once it is finalized.
    /// - [`ErrorKind::NotFound`] if the topic no longer exists.
    /// - [`ErrorKind::Closed`] if the client is closed, or if this handler is closed while the
    ///   stream opens.
    /// - Any error of the server or the connection.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # async fn example() -> mosaico_core::Result<()> {
    /// use mosaico_core::{ConnectOptions, MosaicoClient};
    ///
    /// let client = MosaicoClient::connect(ConnectOptions::new("localhost", 6726)).await?;
    /// let topic = client.topic_handler("mission_alpha", "/front/imu").await?;
    /// let mut batches = topic.get_batch_streamer(..).await?;
    /// while let Some(batch) = batches.next_batch().await? {
    ///     println!("{} rows, {} columns", batch.num_rows(), batch.num_columns());
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn get_batch_streamer(
        &self,
        range: impl Into<TimestampRange>,
    ) -> Result<TopicBatchStreamer> {
        let plan = self
            .read_plan(self.scope.token(), range.into(), false)
            .await?;
        if plan.writing {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                format!(
                    "topic '{}' is still being written: it can be read once finalized",
                    self.locator()
                ),
            ));
        }
        let reader = match plan.ticket {
            Some(_) => self.connection.reader().await,
            None => self.connection.clone(),
        };
        self.open_plan(&reader, plan).await
    }

    pub(crate) fn scope(&self) -> &Scope {
        &self.scope
    }

    pub(crate) async fn read_plan(
        &self,
        token: Arc<Token>,
        range: TimestampRange,
        writing: bool,
    ) -> Result<ReadPlan> {
        self.connection.ensure_open()?;
        range.check()?;
        let read = token
            .run(self.resolve(range.to_proto(), writing), "topic handler")
            .await
            .map_err(|e| self.read_error(e))?;
        Ok(match read {
            Some(read) => ReadPlan {
                token,
                ticket: read.ticket,
                info: read.info,
                writing: false,
            },
            None => ReadPlan {
                token,
                ticket: None,
                info: ReadInfo::default(),
                writing: true,
            },
        })
    }

    async fn resolve(
        &self,
        range: Option<proto::time::TimestampRange>,
        writing: bool,
    ) -> Result<Option<EndpointRead>> {
        if writing {
            return Ok(None);
        }
        let chunks = match self.final_chunks.get() {
            Some(chunks) => *chunks,
            None => match self.learn().await? {
                Some(chunks) => chunks,
                None => return Ok(None),
            },
        };
        if chunks == 0 {
            return Ok(Some(EndpointRead {
                ticket: None,
                info: ReadInfo::default(),
            }));
        }
        if range.is_none()
            && let Some(read) = self.whole_read.get()
        {
            return Ok(Some(read.clone()));
        }
        let locator = self.locator();
        let endpoint = topic_endpoint(&self.connection, &locator, range).await?;
        let (_, read) = endpoint_read(&endpoint)?;
        if range.is_none() {
            return Ok(Some(self.whole_read.get_or_init(|| read).clone()));
        }
        Ok(Some(read))
    }

    async fn learn(&self) -> Result<Option<u64>> {
        let locator = self.locator();
        let mut infos = topic_infos(&self.connection, std::slice::from_ref(&locator)).await?;
        self.learned(&take(&mut infos, &locator)?)
    }

    pub(crate) fn read_error(&self, error: Error) -> Error {
        let locator = self.locator();
        if error.kind() == ErrorKind::NotFound {
            error.or_not_found(|| format!("topic '{locator}' not found"))
        } else {
            error.in_topic(&locator)
        }
    }

    pub(crate) fn learned(&self, info: &proto::responses::TopicInfo) -> Result<Option<u64>> {
        if info.completed_at_ns.is_none() {
            return Ok(None);
        }
        let chunks = data_info(&self.locator(), info.data_info)?.chunk_count;
        Ok(Some(*self.final_chunks.get_or_init(|| chunks)))
    }

    pub(crate) fn known_finalized(&self) -> bool {
        self.final_chunks.get().is_some()
    }

    pub(crate) fn needs_whole_read(&self) -> bool {
        self.final_chunks.get().is_some_and(|chunks| *chunks > 0) && self.whole_read.get().is_none()
    }

    pub(crate) fn keep_whole_read(&self, read: EndpointRead) {
        self.whole_read.get_or_init(|| read);
    }

    pub(crate) async fn open_plan(
        &self,
        reader: &Connection,
        plan: ReadPlan,
    ) -> Result<TopicBatchStreamer> {
        let ReadPlan {
            token,
            ticket,
            info,
            writing: _,
        } = plan;
        let Some(ticket) = ticket else {
            return Ok(TopicBatchStreamer::empty(self.locator(), token));
        };
        let opened = token
            .run(
                BatchReader::open(reader, ticket, token.clone()),
                "topic handler",
            )
            .await
            .map_err(|e| self.read_error(e))?;
        Ok(TopicBatchStreamer::single(
            self.locator(),
            opened,
            info,
            token,
        ))
    }

    pub(crate) fn same_client(&self, connection: &Connection) -> bool {
        self.connection.same_client(connection)
    }

    /// Opens a stream of the messages of the topic, typed as `T`, over a time range.
    ///
    /// `T` is a [`Decode`] type whose [`Ontology::TAG`](crate::Ontology::TAG) equals
    /// [`Self::ontology_tag`], such as `mosaico_ontology::Imu` for an `IMU` topic. Each message
    /// holds the timestamp of its row and a view of the row as `T::View`; [`Message::to_model`]
    /// builds a `T` from it. `range` works as in [`Self::get_batch_streamer`]. The schema of
    /// the topic is checked against `T` when the stream opens. A topic with no data gives an
    /// empty stream.
    ///
    /// # Errors
    ///
    /// Fails as [`Self::get_batch_streamer`] does, and also with:
    ///
    /// - [`ErrorKind::InvalidArgument`] if the ontology tag of the topic is not `T::TAG`.
    /// - [`ErrorKind::Schema`] if the schema of the topic does not match `T`.
    ///
    /// # Examples
    ///
    /// A function that counts the messages of a topic, for any ontology type:
    ///
    /// ```rust
    /// use mosaico_core::{Decode, Result, TopicHandler};
    ///
    /// async fn count<T: Decode>(topic: &TopicHandler) -> Result<u64> {
    ///     let mut messages = topic.get_data_streamer::<T>(..).await?;
    ///     let mut count = 0;
    ///     while let Some(message) = messages.next().await? {
    ///         println!("message at {} ns", message.timestamp_ns);
    ///         count += 1;
    ///     }
    ///     Ok(count)
    /// }
    /// ```
    ///
    /// [`Message::to_model`]: crate::Message::to_model
    pub async fn get_data_streamer<T: Decode>(
        &self,
        range: impl Into<TimestampRange>,
    ) -> Result<TopicDataStreamer<T>> {
        self.data_streamer(range.into()).await
    }

    async fn data_streamer<T: Decode>(
        &self,
        range: TimestampRange,
    ) -> Result<TopicDataStreamer<T>> {
        self.connection.ensure_open()?;
        if self.ontology_tag != T::TAG {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                format!(
                    "topic '{}' has ontology '{}', not '{}'",
                    self.locator(),
                    self.ontology_tag,
                    T::TAG
                ),
            ));
        }
        let batches = self.get_batch_streamer(range).await?;
        TopicDataStreamer::new(batches)
    }

    /// Reads the topic, or a time range of it, into memory as Arrow record batches.
    ///
    /// Returns the schema of the batches and every batch of the range, in timestamp order.
    /// `range` works as in [`Self::get_batch_streamer`]. For a topic with no data, the schema
    /// has no fields and the list is empty. The whole range is held in memory: read a large
    /// topic in parts with [`Self::get_batch_streamer`].
    ///
    /// # Errors
    ///
    /// Fails as [`Self::get_batch_streamer`] does, and with any error met while reading. A
    /// close of the client or of this handler during the read fails with
    /// [`ErrorKind::Closed`].
    pub async fn to_arrow(
        &self,
        range: impl Into<TimestampRange>,
    ) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        self.arrow(range.into()).await
    }

    async fn arrow(&self, range: TimestampRange) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        let mut streamer = self.get_batch_streamer(range).await?;
        let schema = streamer.schema().clone();
        let mut batches = Vec::new();
        while let Some(batch) = streamer.next_batch().await? {
            batches.push(batch);
        }
        Ok((schema, batches))
    }

    /// Closes every stream opened from this handler or its clones.
    ///
    /// The streams then fail with [`ErrorKind::Closed`], also in a call already waiting for
    /// data, and so do reads still opening. Closing a handler that a merged read gives, such as
    /// the one of [`crate::RowRef::topic`], stops that read. The handler stays usable: reads
    /// opened after the call work.
    pub fn close(&self) {
        self.scope.close();
    }

    pub(crate) fn locator(&self) -> String {
        format!("{}{}", self.sequence, self.name)
    }
}

pub(crate) const INFO_CALLS: usize = 16;

pub(crate) fn topic_in_sequence(locator: &str, sequence: &str) -> Result<String> {
    locator
        .strip_prefix(sequence)
        .filter(|rest| rest.starts_with('/'))
        .map(str::to_owned)
        .ok_or_else(|| protocol(locator, &format!("not in sequence '{sequence}'")))
}

pub(crate) async fn flight_info(
    connection: &Connection,
    locator: &str,
    range: Option<proto::time::TimestampRange>,
) -> Result<FlightInfo> {
    let cmd = proto::flight::GetFlightInfoCmd {
        locator: locator.to_owned(),
        timestamp_range: range,
    };
    let descriptor = FlightDescriptor::new_cmd(cmd.encode_to_vec());
    connection.get_flight_info(descriptor).await
}

async fn topic_endpoint(
    connection: &Connection,
    locator: &str,
    range: Option<proto::time::TimestampRange>,
) -> Result<FlightEndpoint> {
    let info = flight_info(connection, locator, range).await?;
    let [endpoint] = <[FlightEndpoint; 1]>::try_from(info.endpoint).map_err(|endpoints| {
        protocol(
            locator,
            &format!("{} endpoints, expected 1", endpoints.len()),
        )
    })?;
    Ok(endpoint)
}

pub(crate) fn endpoint_read(endpoint: &FlightEndpoint) -> Result<(String, EndpointRead)> {
    let meta = proto::flight::TopicEndpointAppMetadata::decode(endpoint.app_metadata.clone())
        .map_err(|e| Error::new(ErrorKind::Protocol, "invalid topic endpoint").with_source(e))?;
    let window = meta
        .time_window
        .ok_or_else(|| protocol(&meta.locator, "endpoint without time_window"))?;
    let read = EndpointRead {
        ticket: endpoint.ticket.clone(),
        info: read_info(window.row_count, window.interval),
    };
    Ok((meta.locator, read))
}

fn data_info(
    locator: &str,
    data_info: Option<proto::responses::TopicDataInfo>,
) -> Result<proto::responses::TopicDataInfo> {
    data_info.ok_or_else(|| protocol(locator, "info without data_info"))
}

fn read_info(msg_count: u64, interval: Option<proto::time::TimestampRange>) -> ReadInfo {
    let interval = interval.unwrap_or_default();
    ReadInfo {
        msg_count,
        timestamp_ns_min: interval.start_ns.map(Timestamp::from_ns),
        timestamp_ns_max: interval.end_ns.map(Timestamp::from_ns),
    }
}

pub(crate) struct ReadPlan {
    token: Arc<Token>,
    ticket: Option<Ticket>,
    info: ReadInfo,
    writing: bool,
}

impl ReadPlan {
    pub(crate) fn has_data(&self) -> bool {
        self.ticket.is_some() && self.info.msg_count > 0
    }

    pub(crate) fn skip_if_empty(mut self) -> Self {
        if self.info.msg_count == 0 {
            self.ticket = None;
        }
        self
    }
}

fn payload_fields(fields: &Fields) -> Fields {
    fields
        .iter()
        .filter(|f| f.name() != TIMESTAMP_COLUMN)
        .cloned()
        .collect()
}

fn protocol(locator: &str, problem: &str) -> Error {
    Error::new(ErrorKind::Protocol, format!("topic '{locator}': {problem}"))
}

#[cfg(test)]
impl TopicHandler {
    pub(crate) fn offline(
        connection: &Connection,
        scope: Scope,
        sequence: &str,
        name: &str,
        ontology_tag: &str,
    ) -> Self {
        Self {
            connection: connection.clone(),
            scope,
            sequence: sequence.to_owned(),
            name: name.to_owned(),
            ontology_tag: ontology_tag.to_owned(),
            metadata: Arc::default(),
            created_timestamp: Timestamp::from_ns(0),
            completed_timestamp: None,
            serialization_format: SerializationFormat::Default.to_proto(),
            chunks_number: 0,
            total_size_bytes: 0,
            ontology_schema: Arc::default(),
            info: ReadInfo::default(),
            final_chunks: Arc::default(),
            whole_read: Arc::default(),
        }
    }

    pub(crate) fn token(&self) -> Arc<Token> {
        self.scope.token()
    }

    pub(crate) fn mark_finalized(&self, chunks: u64) {
        self.final_chunks.get_or_init(|| chunks);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow_schema::{DataType, Field};
    use futures::FutureExt;
    use prost::Message;
    use tonic::Status;

    use super::*;
    use crate::mock::{
        Mock, Reply, serve, serve_stored, serve_topics, stored, topic_infos, user_metadata,
    };

    fn info(format: i32, completed: Option<i64>) -> proto::responses::TopicInfo {
        proto::responses::TopicInfo {
            created_at_ns: 11,
            completed_at_ns: completed,
            session_locator: "seq:1".to_owned(),
            ontology_tag: "IMU".to_owned(),
            serialization_format: format,
            data_info: Some(proto::responses::TopicDataInfo {
                interval: Some(proto::time::TimestampRange {
                    start_ns: Some(5),
                    end_ns: Some(9),
                }),
                row_count: 7,
                size_bytes: 4096,
                chunk_count: 2,
            }),
        }
    }

    fn from_info(connection: &Connection, info: proto::responses::TopicInfo) -> TopicHandler {
        TopicHandler::from_info(
            connection,
            connection.scope().child("topic handler"),
            "seq",
            "seq/imu",
            Ok(info),
        )
        .unwrap()
    }

    async fn serve_metadata(
        metadata: impl Fn(usize, &[u8]) -> Reply + Send + Sync + 'static,
    ) -> (TopicHandler, Arc<Mock>) {
        let asked = AtomicUsize::new(0);
        let (connection, mock) = serve(move |action, body| match action {
            "topic_info" => topic_infos(body, |_| Some(stored(Some(13), 7))),
            _ => metadata(asked.fetch_add(1, Ordering::SeqCst), body),
        })
        .await;
        let topic = TopicHandler::open(&connection, "seq", "imu").await.unwrap();
        (topic, mock)
    }

    fn metadata_lookups(mock: &Mock) -> usize {
        let lookups = mock.lookups();
        lookups
            .iter()
            .filter(|(action, locators)| action == "topic_metadata" && *locators == ["seq/imu"])
            .count()
    }

    #[tokio::test]
    async fn info_at_open() {
        let connection = Connection::offline(1 << 20);
        let format = proto::core::Format::Image as i32;
        let topic = from_info(&connection, info(format, Some(13)));
        assert_eq!(topic.name(), "/imu");
        assert_eq!(topic.created_timestamp(), Timestamp::from_ns(11));
        assert_eq!(topic.completed_timestamp(), Some(Timestamp::from_ns(13)));
        assert!(topic.locked());
        assert_eq!(
            topic.serialization_format().unwrap(),
            SerializationFormat::Image
        );
        assert_eq!(topic.chunks_number(), 2);
        assert_eq!(topic.total_size_bytes(), 4096);
        assert_eq!(topic.msg_count(), 7);
        assert_eq!(topic.timestamp_ns_min(), Some(Timestamp::from_ns(5)));
        assert_eq!(topic.timestamp_ns_max(), Some(Timestamp::from_ns(9)));
        let open = from_info(&connection, info(1, None));
        assert_eq!(open.completed_timestamp(), None);
        assert!(!open.locked());
        assert_eq!(
            open.serialization_format().unwrap(),
            SerializationFormat::Default
        );
    }

    #[tokio::test]
    async fn finalized_known_at_open() {
        let connection = Connection::offline(1 << 20);
        let finalized = from_info(&connection, info(1, Some(13)));
        assert_eq!(finalized.final_chunks.get(), Some(&2));
        let open = from_info(&connection, info(1, None));
        assert_eq!(open.final_chunks.get(), None);
        assert_eq!(open.msg_count(), 7);
    }

    #[tokio::test]
    async fn unfinalized_read_refused() {
        let (connection, mock) = serve_stored(None, 7).await;
        let topic = TopicHandler::offline(
            &connection,
            connection.scope().child("topic handler"),
            "seq",
            "/imu",
            "IMU",
        );
        let ranges = [
            TimestampRange::from(..),
            TimestampRange::new(Some(Timestamp::from_ns(1)), None),
        ];
        for range in ranges {
            let error = topic.get_batch_streamer(range).await.err().unwrap();
            assert_eq!(error.kind(), ErrorKind::InvalidArgument);
            assert_eq!(
                error.to_string(),
                "topic 'seq/imu' is still being written: it can be read once finalized"
            );
        }
        assert_eq!(mock.lookups().len(), 2);
        assert_eq!(mock.infos(), 0);
    }

    #[tokio::test]
    async fn ranged_checks_finalized() {
        let cases = [
            (None, None, vec!["topic_info"]),
            (None, Some(13), vec!["topic_info", "ranged"]),
            (Some(13), Some(13), vec!["ranged"]),
        ];
        for (at_open, now, expected) in cases {
            let sent = Arc::new(Mutex::new(Vec::new()));
            let (asked, seen) = (sent.clone(), sent.clone());
            let (connection, _mock) = serve_topics(
                move |_| {
                    asked.lock().unwrap().push("topic_info");
                    Some(stored(now, 7))
                },
                move |cmd| {
                    let ranged = proto::flight::GetFlightInfoCmd::decode(cmd)
                        .unwrap()
                        .timestamp_range
                        .is_some();
                    seen.lock()
                        .unwrap()
                        .push(if ranged { "ranged" } else { "whole" });
                    Ok(crate::mock::flight_info(cmd, 7))
                },
            )
            .await;
            let topic = from_info(&connection, info(1, at_open));
            let range = TimestampRange::new(Some(Timestamp::from_ns(1)), None);
            let plan = topic.read_plan(topic.token(), range, false).await.unwrap();
            assert_eq!(plan.writing, now.is_none());
            assert_eq!(*sent.lock().unwrap(), expected, "{at_open:?} {now:?}");
        }
    }

    #[tokio::test]
    async fn open_normalizes_names() {
        let (connection, mock) = serve_stored(Some(13), 7).await;
        let topic = TopicHandler::open(&connection, "/seq/", "imu")
            .await
            .unwrap();
        assert_eq!(topic.sequence_name(), "seq");
        assert_eq!(topic.locator(), "seq/imu");
        assert_eq!(
            mock.lookups(),
            [("topic_info".to_owned(), vec!["seq/imu".to_owned()])]
        );
        assert_eq!(mock.infos(), 0);
    }

    #[tokio::test]
    async fn metadata_read_once() {
        let json = r#"{"rate": 100}"#;
        let (topic, mock) =
            serve_metadata(move |_, body| user_metadata(body, |_| Some(json.into()))).await;
        assert_eq!(metadata_lookups(&mock), 0);
        let clone = topic.clone();
        for handler in [&topic, &clone, &topic] {
            let metadata = handler.user_metadata().await.unwrap().unwrap();
            assert_eq!(metadata.get("rate"), Some(&serde_json::json!(100)));
            let text = handler.user_metadata_json().await.unwrap();
            assert_eq!(text, Some(json));
        }
        assert_eq!(metadata_lookups(&mock), 1);
        let unread = TopicHandler::open(&topic.connection, "seq", "imu")
            .await
            .unwrap();
        topic.connection.close();
        assert_eq!(clone.user_metadata_json().await.unwrap(), Some(json));
        let error = unread.user_metadata().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Closed);
        assert_eq!(error.to_string(), "client closed");
        assert_eq!(metadata_lookups(&mock), 1);
    }

    #[tokio::test]
    async fn paused_read_blocks_none() {
        let (topic, _mock) = serve_metadata(|_, body| user_metadata(body, |_| None)).await;
        let mut paused = std::pin::pin!(topic.user_metadata());
        assert!(paused.as_mut().now_or_never().is_none());
        let wait = std::time::Duration::from_secs(5);
        let other = tokio::time::timeout(wait, topic.user_metadata()).await;
        assert_eq!(other.unwrap().unwrap_err().kind(), ErrorKind::NotFound);
        assert_eq!(paused.await.unwrap_err().kind(), ErrorKind::NotFound);
    }

    #[tokio::test]
    async fn metadata_error_not_kept() {
        let (topic, mock) = serve_metadata(|asked, body| match asked {
            0 => Reply::Refuse(Status::permission_denied("read permission required")),
            1 => user_metadata(body, |_| None),
            2 => user_metadata(body, |_| Some(vec![0xff])),
            3 => user_metadata(body, |_| Some(b"[1]".to_vec())),
            _ => unreachable!(),
        })
        .await;
        let error = topic.user_metadata().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::PermissionDenied);
        let error = topic.user_metadata_json().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::NotFound);
        assert_eq!(error.to_string(), "topic 'seq/imu' not found");
        let error = topic.user_metadata().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Protocol);
        let utf8 = "topic 'seq/imu': user metadata is not UTF-8";
        assert!(error.to_string().starts_with(utf8), "{error}");
        for _ in 0..2 {
            let error = topic.user_metadata().await.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Protocol);
            assert!(error.to_string().contains("not a JSON object"), "{error}");
        }
        assert_eq!(topic.user_metadata_json().await.unwrap(), Some("[1]"));
        assert_eq!(metadata_lookups(&mock), 4);
    }

    #[tokio::test]
    async fn missing_topic_not_found() {
        let (connection, _mock) = serve_topics(|_| None, |_| unreachable!()).await;
        let error = TopicHandler::open(&connection, "seq", "/gone")
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::NotFound);
        assert_eq!(error.to_string(), "topic 'seq/gone' not found");
    }

    #[tokio::test]
    async fn open_errors_named() {
        for (rows, expected) in [(0, "disk failed (Internal)"), (7, "do_get (Unimplemented)")] {
            let (connection, _mock) = serve_topics(
                |_| unreachable!(),
                move |cmd| match rows {
                    0 => Err(Status::internal("disk failed")),
                    _ => Ok(crate::mock::flight_info(cmd, rows)),
                },
            )
            .await;
            let topic = from_info(&connection, info(1, Some(13)));
            let error = topic.get_batch_streamer(..).await.unwrap_err();
            assert_eq!(error.to_string(), format!("topic 'seq/imu': {expected}"));
        }
    }

    #[tokio::test]
    async fn finalized_reads_cached() {
        let (connection, mock) = serve_stored(Some(13), 7).await;
        let topic = from_info(&connection, info(1, None));
        let ranged = TimestampRange::new(Some(Timestamp::from_ns(1)), None);
        for range in [TimestampRange::from(..), TimestampRange::from(..), ranged] {
            assert!(
                topic
                    .read_plan(topic.token(), range, false)
                    .await
                    .unwrap()
                    .has_data()
            );
        }
        assert_eq!(mock.lookups().len(), 1);
        assert_eq!(mock.infos(), 2);
        let mut empty = info(1, Some(13));
        let data = empty.data_info.as_mut().unwrap();
        data.chunk_count = 0;
        data.row_count = 0;
        let topic = from_info(&connection, empty);
        for range in [TimestampRange::from(..), ranged] {
            assert!(
                !topic
                    .read_plan(topic.token(), range, false)
                    .await
                    .unwrap()
                    .has_data()
            );
        }
        assert_eq!(mock.lookups().len(), 1);
        assert_eq!(mock.infos(), 2);
    }

    #[tokio::test]
    async fn unknown_format_opens() {
        let connection = Connection::offline(1 << 20);
        for format in [0, 99] {
            let topic = from_info(&connection, info(format, None));
            assert_eq!(topic.msg_count(), 7);
            let error = topic.serialization_format().unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Protocol);
        }
    }

    #[test]
    fn schema_drops_timestamp() {
        let fields = Fields::from(vec![
            Field::new(TIMESTAMP_COLUMN, DataType::Int64, false),
            Field::new("x", DataType::Float64, true),
        ]);
        let payload = payload_fields(&fields);
        assert_eq!(payload.len(), 1);
        assert_eq!(payload[0].name(), "x");
    }

    #[tokio::test]
    async fn schema_after_close() {
        let connection = Connection::offline(1 << 20);
        let topic = TopicHandler::offline(&connection, Scope::root(), "seq", "/imu", "IMU");
        connection.close();
        let error = topic.ontology_schema().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Closed);
    }

    #[tokio::test]
    async fn close_names_handler() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let _server = tokio::spawn(async move {
            let _socket = listener.accept().await;
            std::future::pending::<()>().await;
        });
        let connection = Connection::offline_at(1 << 20, port);
        let topic = TopicHandler::offline(
            &connection,
            connection.scope().child("topic handler"),
            "seq",
            "/imu",
            "IMU",
        );
        let close = async {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            topic.close();
        };
        let schema = topic.ontology_schema();
        let metadata = topic.user_metadata();
        let range = TimestampRange::new(Some(Timestamp::from_ns(1)), None);
        let plan = topic.read_plan(topic.token(), range, false);
        let (schema, metadata, plan, ()) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            futures::future::join4(schema, metadata, plan, close),
        )
        .await
        .unwrap();
        assert_eq!(schema.unwrap_err().to_string(), "topic handler closed");
        assert_eq!(metadata.unwrap_err().to_string(), "topic handler closed");
        assert_eq!(plan.err().unwrap().to_string(), "topic handler closed");
    }
}
