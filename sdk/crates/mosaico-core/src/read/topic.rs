use std::sync::{Arc, OnceLock};

use arrow_array::RecordBatch;
use arrow_flight::{FlightDescriptor, FlightEndpoint, FlightInfo, Ticket};
use arrow_schema::{Fields, SchemaRef};
use prost::Message;
use serde::de::DeserializeOwned;

use crate::comm::connection::Connection;
use crate::comm::proto;
use crate::error::{Error, ErrorKind, Result};
use crate::locator::{sequence_name, topic_locator};
use crate::metadata::{StoredMetadata, UserMetadata};
use crate::ontology::TIMESTAMP_COLUMN;
use crate::ontology::{Format, Ontology};
use crate::read::batch_reader::BatchReader;
use crate::read::data_streamer::TopicDataStreamer;
use crate::read::streamer::{ReadInfo, TopicBatchStreamer};
use crate::scope::{Scope, Token};
use crate::time::{Timestamp, TimestampRange};

/// A handler for a topic stored on the server: its metadata and its reads.
///
/// Get one with [`MosaicoClient::topic_handler`], which reads the metadata of the topic, or
/// with [`SequenceHandler::topic_handler`], which takes it from the metadata of the sequence.
/// The accessors return that snapshot without further requests. For a topic still being
/// written when its metadata was read, the counts and sizes are those of the data stored by
/// then, and the time bounds are `None`; take a new handler to see newer values.
///
/// The handler opens the reads of the topic, each over a time range with the start included
/// and the end excluded:
///
/// - [`Self::get_batch_streamer`]: the Arrow record batches, as the server sends them.
/// - [`Self::get_data_streamer`]: one typed message per row, for an [`Ontology`] type.
/// - [`Self::to_arrow`]: every batch of the range, read into memory.
///
/// Reads are independent: several can run at the same time on the same handler. A topic with
/// no data gives an empty read. A topic still being written cannot be read; a handler opened
/// before the topic was finalized asks the server again at each read, so it can read the
/// topic once it is finalized.
///
/// [`Self::close`] closes every stream opened from the handler or its clones, and the handler
/// stays usable for new reads. Closing the client closes them too, and so does closing the
/// sequence handler that gave the handler, or the one whose
/// [`SequenceHandler::get_batch_streamers_for`] opened the stream.
///
/// [`MosaicoClient::topic_handler`]: crate::MosaicoClient::topic_handler
/// [`SequenceHandler::topic_handler`]: crate::SequenceHandler::topic_handler
/// [`SequenceHandler::get_batch_streamers_for`]: crate::SequenceHandler::get_batch_streamers_for
#[derive(Clone)]
pub struct TopicHandler {
    connection: Connection,
    scope: Scope,
    sequence: String,
    name: String,
    ontology_tag: String,
    metadata: Arc<StoredMetadata>,
    created_timestamp: Timestamp,
    completed_timestamp: Option<Timestamp>,
    locked: bool,
    serialization_format: i32,
    chunks_number: u64,
    total_size_bytes: u64,
    ontology_schema: Arc<OnceLock<Fields>>,
    info: ReadInfo,
    finalized: Arc<OnceLock<Finalized>>,
}

#[derive(Clone)]
struct Finalized {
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
        let endpoint = topic_endpoint(connection, &locator, None).await?;
        Self::from_endpoint(
            connection,
            connection.scope().child("topic handler"),
            sequence,
            &endpoint,
        )
    }

    pub(crate) fn from_endpoint(
        connection: &Connection,
        scope: Scope,
        sequence: &str,
        endpoint: &FlightEndpoint,
    ) -> Result<Self> {
        let (meta, data_info) = decode(endpoint)?;
        let metadata = StoredMetadata::from_wire(meta.user_metadata)
            .map_err(|e| protocol(&meta.locator, "user metadata is not UTF-8").with_source(e))?;
        let name = topic_in_sequence(&meta.locator, sequence)?;
        let info = read_info(data_info.total_row_count, data_info.interval);
        let finalized = OnceLock::new();
        if meta.completed_at_ns.is_some() {
            let _ = finalized.set(Finalized {
                ticket: ticket(endpoint, &data_info),
                info,
            });
        }
        Ok(Self {
            connection: connection.clone(),
            scope,
            sequence: sequence.to_owned(),
            name,
            ontology_tag: meta.ontology_tag,
            metadata: Arc::new(metadata),
            created_timestamp: Timestamp::from_ns(meta.created_at_ns),
            completed_timestamp: meta.completed_at_ns.map(Timestamp::from_ns),
            locked: meta.locked,
            serialization_format: meta.serialization_format,
            chunks_number: data_info.total_chunks_count,
            total_size_bytes: data_info.total_bytes,
            ontology_schema: Arc::default(),
            info,
            finalized: Arc::new(finalized),
        })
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
    /// [`Self::get_data_streamer`] reads the topic only as an [`Ontology`] type whose
    /// [`Ontology::TAG`] is the same string, compared exactly.
    pub fn ontology_tag(&self) -> &str {
        &self.ontology_tag
    }

    /// Returns the user metadata of the topic, given when it was created.
    ///
    /// The metadata is parsed at the first call and kept. Returns `Ok(None)` when the topic
    /// has no metadata.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Protocol`] if the stored metadata is not a JSON object;
    /// [`Self::user_metadata_json`] still returns it as stored.
    pub fn user_metadata(&self) -> Result<Option<&UserMetadata>> {
        self.metadata.get(|| format!("topic '{}'", self.locator()))
    }

    /// Deserializes the user metadata of the topic into a `T`.
    ///
    /// Returns `Ok(None)` when the topic has no metadata.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Protocol`] as [`Self::user_metadata`] does, and with
    /// [`ErrorKind::Schema`] if the metadata does not match `T`.
    pub fn user_metadata_as<T: DeserializeOwned>(&self) -> Result<Option<T>> {
        self.user_metadata()?
            .map(UserMetadata::deserialize_as)
            .transpose()
    }

    /// Returns the user metadata of the topic as JSON text, as stored on the server.
    ///
    /// Returns `None` when the topic has no metadata. The text is not parsed, so it is
    /// available even when [`Self::user_metadata`] fails.
    pub fn user_metadata_json(&self) -> Option<&str> {
        self.metadata.json()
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
        self.locked
    }

    /// Returns the serialization format of the topic data.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Protocol`] if the server reports a format that this client does
    /// not know.
    pub fn serialization_format(&self) -> Result<Format> {
        Format::from_proto(self.serialization_format).ok_or_else(|| {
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
    /// Unlike the other accessors, it asks the server at the first call, and then keeps the
    /// result. A topic with no data has no fields: that result is not kept, so the next call
    /// asks again.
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
    /// server sends them: `timestamp_ns` first, then the fields of the ontology. They are not
    /// checked against any [`Ontology`] type. A topic with no data gives a stream that ends at
    /// once and whose schema has no fields.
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
        let plan = self.read_plan(range.into(), None).await?;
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

    pub(crate) fn read_plan(
        &self,
        range: TimestampRange,
        linked: Option<&Scope>,
    ) -> impl Future<Output = Result<ReadPlan>> + Send + '_ {
        let token = match linked {
            Some(linked) => self.scope.linked_token(linked),
            None => self.scope.token(),
        };
        async move {
            self.connection.ensure_open()?;
            range.check()?;
            let range = range.to_proto();
            let (ticket, info, writing) = token.run(self.resolve(range), "topic handler").await?;
            Ok(ReadPlan {
                token,
                ticket,
                info,
                writing,
            })
        }
    }

    async fn resolve(
        &self,
        range: Option<proto::time::TimestampRange>,
    ) -> Result<(Option<Ticket>, ReadInfo, bool)> {
        let locator = self.locator();
        let known = match self.finalized.get() {
            Some(known) => known.clone(),
            None => match self.learn(&locator).await? {
                Some(known) => known,
                None => return Ok((None, ReadInfo::default(), true)),
            },
        };
        if range.is_none() || known.ticket.is_none() {
            return Ok((known.ticket, known.info, false));
        }
        let endpoint = topic_endpoint(&self.connection, &locator, range).await?;
        let (meta, data_info) = decode(&endpoint)?;
        let info = match meta.time_window_info {
            Some(window) => read_info(window.row_count, window.interval),
            None => read_info(data_info.total_row_count, data_info.interval),
        };
        Ok((ticket(&endpoint, &data_info), info, false))
    }

    async fn learn(&self, locator: &str) -> Result<Option<Finalized>> {
        let endpoint = topic_endpoint(&self.connection, locator, None).await?;
        let (meta, data_info) = decode(&endpoint)?;
        if meta.completed_at_ns.is_none() {
            return Ok(None);
        }
        let known = Finalized {
            ticket: ticket(&endpoint, &data_info),
            info: read_info(data_info.total_row_count, data_info.interval),
        };
        Ok(Some(self.finalized.get_or_init(|| known).clone()))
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
            return Ok(TopicBatchStreamer::empty(token));
        };
        let opened = token
            .run(
                BatchReader::open(reader, ticket, token.clone()),
                "topic handler",
            )
            .await
            .map_err(|e| e.or_not_found(|| format!("topic '{}' not found", self.locator())))?;
        Ok(TopicBatchStreamer::single(opened, info, token))
    }

    pub(crate) fn same_client(&self, connection: &Connection) -> bool {
        self.connection.same_client(connection)
    }

    /// Opens a stream of the messages of the topic, typed as `T`, over a time range.
    ///
    /// `T` is an [`Ontology`] type whose [`Ontology::TAG`] equals [`Self::ontology_tag`], such
    /// as `mosaico_ontology::Imu` for an `IMU` topic. Each message holds the timestamp of its
    /// row and a view of the row as `T::View`; [`Message::to_model`] builds a `T` from it.
    /// `range` works as in [`Self::get_batch_streamer`]. The schema of the topic is checked
    /// against `T` when the stream opens. A topic with no data gives an empty stream.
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
    /// use mosaico_core::{Ontology, Result, TopicHandler};
    ///
    /// async fn count<T: Ontology>(topic: &TopicHandler) -> Result<u64> {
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
    pub async fn get_data_streamer<T: Ontology>(
        &self,
        range: impl Into<TimestampRange>,
    ) -> Result<TopicDataStreamer<T>> {
        self.data_streamer(range.into()).await
    }

    async fn data_streamer<T: Ontology>(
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
    /// data, and so do reads still opening. A merged read of a sequence that reads the topic
    /// through this handler, or through a clone, stops as a whole. The handler stays usable:
    /// reads opened after the call work.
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

pub(crate) fn endpoint_topic_name(endpoint: &FlightEndpoint, sequence: &str) -> Option<String> {
    let (meta, _) = decode(endpoint).ok()?;
    topic_in_sequence(&meta.locator, sequence).ok()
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

pub(crate) async fn finalized(connection: &Connection, locator: &str) -> Result<bool> {
    let (meta, _) = decode(&topic_endpoint(connection, locator, None).await?)?;
    Ok(meta.completed_at_ns.is_some())
}

async fn topic_endpoint(
    connection: &Connection,
    locator: &str,
    range: Option<proto::time::TimestampRange>,
) -> Result<FlightEndpoint> {
    let info = flight_info(connection, locator, range)
        .await
        .map_err(|e| e.or_not_found(|| format!("topic '{locator}' not found")))?;
    let [endpoint] = <[FlightEndpoint; 1]>::try_from(info.endpoint).map_err(|endpoints| {
        protocol(
            locator,
            &format!("{} endpoints, expected 1", endpoints.len()),
        )
    })?;
    Ok(endpoint)
}

fn decode(
    endpoint: &FlightEndpoint,
) -> Result<(
    proto::flight::TopicAppMetadata,
    proto::flight::TopicAppMetadataDataInfo,
)> {
    let mut meta = proto::flight::TopicAppMetadata::decode(endpoint.app_metadata.clone())
        .map_err(|e| Error::new(ErrorKind::Protocol, "invalid topic metadata").with_source(e))?;
    let data_info = meta
        .data_info
        .take()
        .ok_or_else(|| protocol(&meta.locator, "metadata without data_info"))?;
    Ok((meta, data_info))
}

fn read_info(msg_count: u64, interval: Option<proto::time::TimestampRange>) -> ReadInfo {
    let interval = interval.unwrap_or_default();
    ReadInfo {
        msg_count,
        timestamp_ns_min: interval.start_ns.map(Timestamp::from_ns),
        timestamp_ns_max: interval.end_ns.map(Timestamp::from_ns),
    }
}

fn ticket(
    endpoint: &FlightEndpoint,
    data_info: &proto::flight::TopicAppMetadataDataInfo,
) -> Option<Ticket> {
    endpoint
        .ticket
        .clone()
        .filter(|_| data_info.total_chunks_count > 0)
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
            locked: false,
            serialization_format: Format::Default.to_proto(),
            chunks_number: 0,
            total_size_bytes: 0,
            ontology_schema: Arc::default(),
            info: ReadInfo::default(),
            finalized: Arc::default(),
        }
    }

    pub(crate) fn token(&self) -> Arc<Token> {
        self.scope.token()
    }
}

#[cfg(test)]
mod tests {
    use arrow_flight::FlightEndpoint;
    use arrow_schema::{DataType, Field};
    use prost::Message;

    use super::*;

    fn endpoint(format: i32, completed: Option<i64>) -> FlightEndpoint {
        let meta = proto::flight::TopicAppMetadata {
            created_at_ns: 11,
            completed_at_ns: completed,
            locked: completed.is_some(),
            locator: "seq/imu".to_owned(),
            ontology_tag: "IMU".to_owned(),
            serialization_format: format,
            user_metadata: Vec::new(),
            data_info: Some(proto::flight::TopicAppMetadataDataInfo {
                interval: Some(proto::time::TimestampRange {
                    start_ns: Some(5),
                    end_ns: Some(9),
                }),
                total_row_count: 7,
                total_bytes: 4096,
                total_chunks_count: 2,
            }),
            time_window_info: None,
            session_locator: String::new(),
        };
        FlightEndpoint::new()
            .with_ticket(Ticket::new("t"))
            .with_app_metadata(meta.encode_to_vec())
    }

    #[tokio::test]
    async fn metadata_at_open() {
        let connection = Connection::offline(1 << 20);
        let format = proto::core::Format::Image as i32;
        let topic = TopicHandler::from_endpoint(
            &connection,
            Scope::root(),
            "seq",
            &endpoint(format, Some(13)),
        )
        .unwrap();
        assert_eq!(topic.name(), "/imu");
        assert_eq!(topic.created_timestamp(), Timestamp::from_ns(11));
        assert_eq!(topic.completed_timestamp(), Some(Timestamp::from_ns(13)));
        assert!(topic.locked());
        assert_eq!(topic.serialization_format().unwrap(), Format::Image);
        assert_eq!(topic.chunks_number(), 2);
        assert_eq!(topic.total_size_bytes(), 4096);
        assert_eq!(topic.msg_count(), 7);
        assert_eq!(topic.timestamp_ns_min(), Some(Timestamp::from_ns(5)));
        assert_eq!(topic.timestamp_ns_max(), Some(Timestamp::from_ns(9)));
        let open =
            TopicHandler::from_endpoint(&connection, Scope::root(), "seq", &endpoint(1, None))
                .unwrap();
        assert_eq!(open.completed_timestamp(), None);
        assert!(!open.locked());
        assert_eq!(open.serialization_format().unwrap(), Format::Default);
    }

    #[tokio::test]
    async fn ticket_kept_if_finalized() {
        let connection = Connection::offline(1 << 20);
        let open = |completed| {
            TopicHandler::from_endpoint(&connection, Scope::root(), "seq", &endpoint(1, completed))
                .unwrap()
        };
        let ticket = |topic: TopicHandler| topic.finalized.get().map(|f| f.ticket.is_some());
        assert_eq!(ticket(open(Some(13))), Some(true));
        assert_eq!(ticket(open(None)), None);
        assert_eq!(open(None).msg_count(), 7);
    }

    #[tokio::test]
    async fn unfinalized_read_refused() {
        let (connection, mock) =
            crate::mock::serve_info(|_| Ok(crate::mock::topic_info("seq/imu", None, 7))).await;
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
        assert_eq!(mock.infos(), 2);
    }

    #[tokio::test]
    async fn ranged_checks_finalized() {
        let cases = [
            (None, None, vec![false]),
            (None, Some(13), vec![false, true]),
            (Some(13), Some(13), vec![true]),
        ];
        for (at_open, now, expected) in cases {
            let sent = Arc::new(std::sync::Mutex::new(Vec::new()));
            let seen = sent.clone();
            let (connection, _mock) = crate::mock::serve_info(move |cmd| {
                let cmd = proto::flight::GetFlightInfoCmd::decode(cmd).unwrap();
                seen.lock().unwrap().push(cmd.timestamp_range.is_some());
                Ok(crate::mock::topic_info("seq/imu", now, 7))
            })
            .await;
            let topic = TopicHandler::from_endpoint(
                &connection,
                connection.scope().child("topic handler"),
                "seq",
                &endpoint(1, at_open),
            )
            .unwrap();
            let range = TimestampRange::new(Some(Timestamp::from_ns(1)), None);
            let plan = topic.read_plan(range, None).await.unwrap();
            assert_eq!(plan.writing, now.is_none());
            assert_eq!(*sent.lock().unwrap(), expected, "{at_open:?} {now:?}");
        }
    }

    #[tokio::test]
    async fn open_normalizes_names() {
        let (connection, _mock) = crate::mock::serve_info(|cmd| {
            let cmd = proto::flight::GetFlightInfoCmd::decode(cmd).unwrap();
            assert_eq!(cmd.locator, "seq/imu");
            Ok(crate::mock::topic_info("seq/imu", Some(13), 7))
        })
        .await;
        let topic = TopicHandler::open(&connection, "/seq/", "imu")
            .await
            .unwrap();
        assert_eq!(topic.sequence_name(), "seq");
        assert_eq!(topic.locator(), "seq/imu");
    }

    #[tokio::test]
    async fn finalized_reads_cached() {
        let (connection, mock) =
            crate::mock::serve_info(|_| Ok(crate::mock::topic_info("seq/imu", Some(13), 7))).await;
        let topic = TopicHandler::from_endpoint(
            &connection,
            connection.scope().child("topic handler"),
            "seq",
            &endpoint(1, None),
        )
        .unwrap();
        let ranged = TimestampRange::new(Some(Timestamp::from_ns(1)), None);
        for range in [TimestampRange::from(..), TimestampRange::from(..), ranged] {
            assert!(topic.read_plan(range, None).await.unwrap().has_data());
        }
        assert_eq!(mock.infos(), 2);
        let mut empty = endpoint(1, Some(13));
        let mut meta = proto::flight::TopicAppMetadata::decode(&*empty.app_metadata).unwrap();
        meta.data_info.as_mut().unwrap().total_chunks_count = 0;
        meta.data_info.as_mut().unwrap().total_row_count = 0;
        empty.app_metadata = meta.encode_to_vec().into();
        let topic = TopicHandler::from_endpoint(
            &connection,
            connection.scope().child("topic handler"),
            "seq",
            &empty,
        )
        .unwrap();
        for range in [TimestampRange::from(..), ranged] {
            assert!(!topic.read_plan(range, None).await.unwrap().has_data());
        }
        assert_eq!(mock.infos(), 2);
    }

    #[tokio::test]
    async fn unknown_format_opens() {
        let connection = Connection::offline(1 << 20);
        for format in [0, 99] {
            let topic = TopicHandler::from_endpoint(
                &connection,
                Scope::root(),
                "seq",
                &endpoint(format, None),
            )
            .unwrap();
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
            std::future::pending::<()>().await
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
        let plan = topic.read_plan(TimestampRange::new(Some(Timestamp::from_ns(1)), None), None);
        let (schema, plan, ()) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            futures::future::join3(schema, plan, close),
        )
        .await
        .unwrap();
        assert_eq!(schema.unwrap_err().to_string(), "topic handler closed");
        assert_eq!(plan.err().unwrap().to_string(), "topic handler closed");
    }
}
