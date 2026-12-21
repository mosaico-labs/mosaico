//! Client for Mosaico, the data platform for robotics and Physical AI.
//!
//! This crate connects to a Mosaico server (`mosaicod`) over Apache Arrow Flight and lets a Rust
//! program write, read and query recorded data. The Python package is built on it.
//!
//! # Concepts
//!
//! - A **sequence** is one recording, such as a robot run. It has a unique name, optional user
//!   metadata and a set of topics.
//! - A **topic** is one stream of timestamped messages in a sequence, such as `/imu`. Its
//!   ontology tag names the data type of its messages (e.g. `IMU`). Its data are Apache Arrow
//!   record batches with a `timestamp_ns` column followed by the fields of that type. Every
//!   method that takes a topic name normalizes it first: the normalized form starts with one `/`
//!   and has no empty segment, no `.` segment and no trailing `/`, so `imu`, `/imu/` and `./imu`
//!   all name the topic `/imu`. `..` segments are kept as they are.
//! - A **session** is one round of writing to a sequence, in which new topics are created and
//!   written: [`MosaicoClient::sequence_create`] creates the sequence and opens its first
//!   session, and [`MosaicoClient::sequence_update`] opens a new session on an existing
//!   sequence to add topics to it. Once a session is finalized, its topics can no longer change.
//! - An **ontology type** implements [`Ontology`], which gives its tag, [`Decode`] to read
//!   messages as typed views and [`Encode`] to write them. The `mosaico-ontology` crate
//!   provides them for the standard data types (`Imu`, `Image`, `CompressedImage`, ...).
//!
//! # Getting started
//!
//! [`MosaicoClient::connect`] opens a connection with the given [`ConnectOptions`]. Then:
//!
//! - To write, [`MosaicoClient::sequence_create`] returns a [`SequenceWriter`], which creates
//!   topics and returns a writer for each: a [`TopicDataWriter`], which takes typed values, or
//!   a [`TopicWriter`], which takes record batches. End the session with
//!   [`SequenceWriter::finish`], which sends the remaining data and finalizes the session so
//!   that its data can be read, or with [`SequenceWriter::complete`], which finishes the
//!   session if your code succeeded and applies the session's [`SessionLevelErrorPolicy`] if it
//!   failed. A [`SequenceWriter`] dropped without being ended, for example by a `?` that
//!   returns early, cancels its uploads and leaves the session open on the server.
//! - To read, [`MosaicoClient::sequence_handler`] returns a [`SequenceHandler`], and its
//!   [`SequenceHandler::topic_handler`] a [`TopicHandler`]. Handlers give the metadata and open
//!   streamers: a [`TopicBatchStreamer`] yields record batches, a [`TopicDataStreamer`] typed
//!   messages, and a [`SequenceDataStreamer`] the messages of several topics merged in
//!   timestamp order.
//! - To search, [`MosaicoClient::query`] runs a [`Query`] and returns the sequences and topics
//!   that match it.
//!
//! This example reads every topic of every sequence as record batches. It skips the topics
//! still being written, which can be read only once finalized:
//!
//! ```no_run
//! use mosaico_core::{ConnectOptions, MosaicoClient};
//!
//! # async fn example() -> mosaico_core::Result<()> {
//! let client = MosaicoClient::connect(ConnectOptions::new("localhost", 6726)).await?;
//! for name in client.list_sequences().await? {
//!     let sequence = client.sequence_handler(&name).await?;
//!     for topic_name in sequence.topics() {
//!         let topic = sequence.topic_handler(topic_name)?;
//!         if topic.completed_timestamp().is_none() {
//!             continue;
//!         }
//!         let mut streamer = topic.get_batch_streamer(..).await?;
//!         while let Some(batch) = streamer.next_batch().await? {
//!             println!("{name} {topic_name}: {} rows", batch.num_rows());
//!         }
//!     }
//! }
//! client.close();
//! # Ok(())
//! # }
//! ```
//!
//! The documentation of the `mosaico-ontology` crate shows how to write and read typed messages.
//!
//! # Arrow
//!
//! Record batches, arrays and schemas are types of the `arrow-array` and `arrow-schema` crates.
//! Import them from [`arrow_array`] and [`arrow_schema`] of this crate, to use the same version
//! as the methods that take and return them.
//!
//! # Runtime
//!
//! The API is async and has no blocking variant. Call it from a Tokio runtime with I/O and time
//! enabled, such as the one `#[tokio::main]` creates.
//!
//! # Time
//!
//! Times are [`Timestamp`]s: nanoseconds since the Unix epoch. Reads take a time range, a
//! [`TimestampRange`] or a standard range over [`Timestamp`] or `i64`: `..` reads everything and
//! `t0..t1` a window, with the start included and the end excluded.
//!
//! # Errors
//!
//! Every call that can fail returns a [`Result`]. Its [`Error`] has an [`ErrorKind`], such as
//! [`ErrorKind::NotFound`] or [`ErrorKind::InvalidArgument`], and a message that names the
//! sequence or topic involved when there is one. [`Error::other`] turns an error of your own
//! code into an [`Error`], for the calls that take one: [`SequenceWriter::complete`] and
//! [`TopicWriter::handle_error`].
//!
//! # Closing
//!
//! [`MosaicoClient::close`] closes the client and everything opened from it: their calls then
//! fail with [`ErrorKind::Closed`], except those that only return what was already read. A
//! [`TopicWriter`] notices the close only when its background upload stops, so a push made just
//! after the close can still return `Ok`, although its data is not uploaded.
//! Closing a [`SequenceHandler`] or a [`TopicHandler`] closes the streamers opened from it,
//! whose calls fail the same way, but the handler itself stays usable for new reads.
//!
//! # PNG images
//!
//! [`encode_png`] and [`decode_png`] convert a raw image buffer, given as [`Pixels`], to a PNG
//! and back on the calling thread. Their column and batch variants, such as
//! [`encode_png_batch`], convert many images in parallel. The `Image` ontology type stores its
//! pixels this way when its format is `png`.
//!
//! # Differences from the Python package
//!
//! The two share their concepts and names, with these differences:
//!
//! - Errors are values of [`Result`] instead of exceptions.
//! - The fields of a view are methods that return a [`Result`], since a required field can be
//!   null in the stored data. The owned copy of a message is [`Message::to_model`], where the
//!   Python package has `get_data()`.
//! - A topic created for a type has a [`TopicDataWriter`] that takes only values of that type,
//!   where the Python `TopicWriter` checks the type of each value when it is pushed.
//! - [`MosaicoClient::sequence_delete_if_empty`] is the `sequence_delete` of the Python client
//!   with `only_if_empty=True`.
//! - Connection settings are methods of [`ConnectOptions`], and the TLS certificate is given as
//!   PEM bytes instead of a file path.
//! - The `match` query condition is `match_`, since `match` is a Rust keyword.
//! - [`TopicCluster::range`] gives the time span of a cluster with the end excluded, ready for a
//!   read, where the Python class gives a time range that includes both ends.

#![warn(missing_docs)]
#![cfg_attr(
    test,
    allow(
        clippy::cast_possible_truncation,
        clippy::cast_possible_wrap,
        clippy::cast_precision_loss,
        reason = "the tests build sample values from small loop counters"
    )
)]

mod client;
mod comm;
mod error;
mod listing;
mod locator;
mod metadata;
#[cfg(test)]
mod mock;
mod ontology;
mod png;
mod query;
mod read;
mod scope;
mod time;
mod write;

pub use arrow_array;
pub use arrow_schema;
pub use client::{MosaicoClient, Notification, NotificationType};
pub use comm::connection::{Compression, ConnectOptions, SemVerItem, ServerConfig, ServerInfo};
pub use error::{Error, ErrorKind, Result};
pub use listing::{PageStart, SequenceCursor, SequenceNames, SequenceOrder, SequencePage};
pub use locator::{check_sequence_name, topic_name};
pub use metadata::UserMetadata;
pub use ontology::{Decode, Encode, Message, Ontology, RecordBuilder, SerializationFormat};
#[doc(hidden)]
pub use ontology::{at, build, columns};
pub use png::{
    Pixels, decode_png, decode_png_batch, decode_png_batches, decode_png_column, encode_png,
    encode_png_batch, encode_png_column,
};
pub use query::{
    AggregatedField, Aggregator, ClusterOptions, Condition, IntersectOptions, Operator, Query,
    QueryExpression, QueryOntologyCatalog, QueryPart, QueryResponse, QueryResponseItem,
    QueryResponseItemTopic, QueryScalar, QuerySequence, QueryTopic, QueryValue, QueryableField,
    TopicCluster, clusterize_topics, intersect_topics,
};
pub use read::data_streamer::TopicDataStreamer;
pub use read::merge_reader::{MergeWindow, WindowBatch};
pub use read::sequence::{SequenceHandler, Session, SkippedTopic};
pub use read::sequence_streamer::{RowRef, SequenceDataStreamer, SequenceWindowStreamer};
pub use read::streamer::{CloseHandle, TopicBatchStreamer};
pub use read::topic::TopicHandler;
pub use time::{Timestamp, TimestampRange};
#[doc(hidden)]
pub use write::batch_writer::estimate;
pub use write::data_writer::TopicDataWriter;
#[doc(hidden)]
pub use write::rows::RowEncoder;
pub use write::rows::record_schema;
pub use write::sequence::SequenceWriter;
pub use write::session::{Interrupter, SessionLevelErrorPolicy, SessionStatus};
pub use write::topic::{FlushPolicy, TopicLevelErrorPolicy, TopicWriter, TopicWriterStatus};
#[doc(hidden)]
pub use write::values::{Row, RowValue};
