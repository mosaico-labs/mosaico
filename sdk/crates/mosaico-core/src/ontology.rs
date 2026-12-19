//! The traits that a data type implements to be read from topics ([`Decode`]) and written to them
//! ([`Encode`]), and the messages that typed reads return.

use std::fmt::Display;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::Fields;

use crate::comm::proto;
use crate::error::{Error, ErrorKind, Result};
use crate::time::Timestamp;
use crate::write::batch_writer::slice_bytes;

#[doc(hidden)]
pub mod build;
#[doc(hidden)]
pub mod columns;

pub(crate) const TIMESTAMP_COLUMN: &str = "timestamp_ns";

/// The serialization format of a topic, which tells the server how to store its data.
///
/// A topic created with [`crate::SequenceWriter::topic_create_for`] gets the format of its
/// type ([`Encode::SERIALIZATION_FORMAT`]); one created from a raw schema with
/// [`crate::SequenceWriter::topic_create`] gets the format given there. Readers get it back
/// with [`crate::TopicHandler::serialization_format`]. The format affects only how the server
/// stores the data, not the data that is written or read.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum SerializationFormat {
    /// Records with a fixed set of fields, such as IMU samples. This is the default.
    #[default]
    Default,
    /// Records with variable-length lists, such as point clouds or lists of detections.
    Ragged,
    /// Images and dense multi-dimensional arrays.
    Image,
}

impl SerializationFormat {
    pub(crate) fn to_proto(self) -> i32 {
        let format = match self {
            Self::Default => proto::core::Format::Default,
            Self::Ragged => proto::core::Format::Ragged,
            Self::Image => proto::core::Format::Image,
        };
        format as i32
    }

    pub(crate) fn from_proto(value: i32) -> Option<Self> {
        match proto::core::Format::try_from(value).ok()? {
            proto::core::Format::Default => Some(Self::Default),
            proto::core::Format::Ragged => Some(Self::Ragged),
            proto::core::Format::Image => Some(Self::Image),
            proto::core::Format::Unspecified => None,
        }
    }
}

/// A data type that describes the records of a topic, such as `Imu` of the `mosaico-ontology`
/// crate.
///
/// A type also implements [`Decode`] to be read from topics, [`Encode`] to be written to them, or
/// both: the documentation of [`Encode`] has an example that implements all three.
pub trait Ontology: Sized + Send + Sync + 'static {
    /// The ontology tag: the name of the type stored with every topic of this type, such as
    /// `"IMU"`.
    ///
    /// A typed read compares it with the tag of the topic exactly, case included: a type
    /// reads only the topics written with the same tag.
    const TAG: &'static str;
}

/// A data type that can be read from topics: the read side of an ontology.
///
/// Reading is column-oriented: [`Self::columns`] looks up and checks the columns of the type
/// once per batch, [`Self::view`] gives a cheap view of one row of those columns, and
/// [`Self::from_view`] copies a view into an owned value.
///
/// [`crate::TopicHandler::get_data_streamer`] reads a topic as [`Message`]s of a type, and
/// [`crate::RowRef::message`] reads the rows of a multi-topic read. Both read a topic as a type
/// only if the topic's ontology tag is the type's [`Ontology::TAG`]. The write side is
/// [`Encode`], whose documentation has an example that implements both.
pub trait Decode: Ontology {
    /// The columns of the type in one batch, looked up and checked by [`Self::columns`].
    type Columns: Send + Sync;
    /// A view of one row, which reads its values from [`Self::Columns`] without copying the
    /// row.
    ///
    /// It is `Send` and `Sync`, so that a task can keep a [`Message`] across an `await`.
    type View<'a>: Send + Sync
    where
        Self: 'a;

    /// Looks up and checks the columns of the type in a batch read from a topic.
    ///
    /// The batch has the columns of the topic as stored: `timestamp_ns` and the fields of the
    /// type. It is called once per batch, and may also be called with an empty batch of the
    /// topic schema, to check the schema before any data is read. Top-level string and binary
    /// columns may arrive as `Utf8View` and `BinaryView` columns.
    ///
    /// # Errors
    ///
    /// Returns an error, by convention of kind [`crate::ErrorKind::Schema`], if a column of
    /// the type is missing or has another type.
    fn columns(batch: &RecordBatch) -> Result<Self::Columns>;
    /// Returns a view of the row at index `row` of `columns`.
    ///
    /// `row` is lower than the number of rows of the batch the columns come from. This call
    /// cannot fail: the view reports the problems of its row, such as a null in a required
    /// field, when its values are read.
    fn view(columns: &Self::Columns, row: usize) -> Self::View<'_>;
    /// Builds an owned value from a view.
    ///
    /// # Errors
    ///
    /// Returns an error if the row cannot be read, by convention of kind
    /// [`crate::ErrorKind::Schema`], for example when a required field is null.
    fn from_view(view: &Self::View<'_>) -> Result<Self>;
}

/// A data type that can be written to topics: the write side of an ontology.
///
/// [`crate::SequenceWriter::topic_create_for`] creates a topic for the type, with its
/// [`Ontology::TAG`], its [`Self::SERIALIZATION_FORMAT`] and the schema of
/// [`crate::record_schema`]; [`crate::TopicDataWriter::push`] then adds values to it. The
/// writer checks each value with [`Self::check`], weighs it with [`Self::size`] and appends it
/// to a [`Self::Builder`], which turns the buffered values into Arrow columns when they are
/// sent.
///
/// # Examples
///
/// A temperature reading with one `Float64` field, which can be written and read:
///
/// ```
/// use std::sync::Arc;
///
/// use mosaico_core::arrow_array::cast::AsArray;
/// use mosaico_core::arrow_array::types::Float64Type;
/// use mosaico_core::arrow_array::{ArrayRef, Float64Array, RecordBatch};
/// use mosaico_core::arrow_schema::{DataType, Field, Fields};
/// use mosaico_core::{Decode, Encode, Error, Ontology, RecordBuilder, Result};
///
/// pub struct Temperature {
///     pub celsius: f64,
/// }
///
/// impl Ontology for Temperature {
///     const TAG: &'static str = "Temperature";
/// }
///
/// impl Decode for Temperature {
///     type Columns = Float64Array;
///     type View<'a> = f64;
///
///     fn columns(batch: &RecordBatch) -> Result<Float64Array> {
///         batch
///             .column_by_name("celsius")
///             .and_then(|column| column.as_primitive_opt::<Float64Type>())
///             .cloned()
///             .ok_or_else(|| Error::schema("missing Float64 column 'celsius'"))
///     }
///
///     fn view(columns: &Float64Array, row: usize) -> f64 {
///         columns.value(row)
///     }
///
///     fn from_view(view: &f64) -> Result<Self> {
///         Ok(Self { celsius: *view })
///     }
/// }
///
/// #[derive(Default)]
/// pub struct TemperatureBuilder(Vec<f64>);
///
/// impl RecordBuilder<Temperature> for TemperatureBuilder {
///     fn append(&mut self, value: &Temperature) {
///         self.0.push(value.celsius);
///     }
///
///     fn finish(&mut self) -> Vec<(&'static str, ArrayRef)> {
///         let celsius = Float64Array::from(std::mem::take(&mut self.0));
///         vec![("celsius", Arc::new(celsius))]
///     }
/// }
///
/// impl Encode for Temperature {
///     type Builder = TemperatureBuilder;
///
///     fn fields() -> Fields {
///         Fields::from(vec![Field::new("celsius", DataType::Float64, false)])
///     }
///
///     fn check(&self) -> Result<()> {
///         if self.celsius.is_finite() {
///             Ok(())
///         } else {
///             Err(Error::invalid_argument("field 'celsius' must be finite"))
///         }
///     }
/// }
///
/// let schema = mosaico_core::record_schema::<Temperature>();
/// assert_eq!(schema.field(0).name(), "timestamp_ns");
/// assert_eq!(schema.field(1).name(), "celsius");
/// ```
pub trait Encode: Ontology {
    /// The serialization format of the topics of this type, sent to the server when a topic is
    /// created. The default is [`SerializationFormat::Default`].
    const SERIALIZATION_FORMAT: SerializationFormat = SerializationFormat::Default;
    /// The builder that turns the pushed values into Arrow columns.
    type Builder: RecordBuilder<Self>;

    /// Returns the Arrow fields of the type, without the `timestamp_ns` column.
    ///
    /// [`crate::record_schema`] puts them after the `timestamp_ns` column to make the schema
    /// of a topic of this type. Field names may contain only ASCII letters, digits and `_`,
    /// and sibling fields need distinct names: [`crate::SequenceWriter::topic_create_for`]
    /// refuses other schemas.
    fn fields() -> Fields;
    /// Returns the approximate size of the value in its Arrow columns, in bytes.
    ///
    /// The writer uses it for the byte limit of its [`crate::FlushPolicy`], and to refuse a
    /// value that cannot be sent: if the size is larger than
    /// [`crate::ServerInfo::max_batch_size_bytes`], [`crate::TopicDataWriter::push`] drops the
    /// value and fails with [`crate::ErrorKind::InvalidArgument`]. See
    /// [Records too large](crate::TopicWriter#records-too-large).
    ///
    /// The default builds the columns of this value alone, with a new [`Self::Builder`], and
    /// measures them. It does so at every push, so a type that is pushed often can override it
    /// with a faster computation, for example from the lengths of its fields. Such a computation
    /// should also count the fields that have no value: a null number takes as much space in its
    /// column as any other number, and a missing string or list takes four bytes.
    fn size(&self) -> usize {
        let mut builder = Self::Builder::default();
        builder.append(self);
        let columns = builder.finish();
        columns.iter().map(|(_, column)| slice_bytes(column)).sum()
    }

    /// Checks the value before it is pushed.
    ///
    /// The default accepts every value. A type refuses here the values that readers could not
    /// read back, such as a field out of its range.
    ///
    /// # Errors
    ///
    /// Returns an error, by convention of kind [`crate::ErrorKind::InvalidArgument`] and
    /// naming the field, if the value cannot be written. [`crate::TopicDataWriter::push`] then
    /// returns this error and adds nothing.
    fn check(&self) -> Result<()> {
        Ok(())
    }
}

/// Appends values of `T` to Arrow columns: the builder of an [`Encode`] type.
///
/// A topic writer keeps one builder per topic: it appends each pushed value with
/// [`Self::append`], and calls [`Self::finish`] each time it sends the buffered values, then
/// reuses the builder. It also calls [`Self::finish`] once before the first value, to check the
/// columns of the builder. See [`Encode`] for an example.
pub trait RecordBuilder<T>: Default + Send + 'static {
    /// Appends one value as a new row.
    fn append(&mut self, value: &T);
    /// Returns the columns of the rows appended since the last call, and empties the builder.
    ///
    /// The result has one column for each field of [`Encode::fields`], as the name of the field
    /// and an array with its type and nullability, in any order. Each array has one row for each
    /// appended value, and no rows if no value was appended.
    ///
    /// A missing, unknown or repeated name, or an array of another type, makes the first
    /// [`crate::TopicDataWriter::push`] fail with [`crate::ErrorKind::Schema`]. An array that
    /// breaks these rules only later, for example with a null in a field that cannot have one,
    /// makes the call that sends it fail with the same error, and its rows are dropped.
    fn finish(&mut self) -> Vec<(&'static str, ArrayRef)>;
}

/// One message read from a topic: its timestamp and a view of its data.
///
/// [`crate::TopicDataStreamer::next`] returns one message per row. The view borrows the
/// streamer, so a message must be dropped before the next call to `next`; [`Self::to_model`]
/// copies its data into an owned value.
#[non_exhaustive]
pub struct Message<'a, T: Decode + 'a> {
    /// The timestamp of the message, in nanoseconds.
    pub timestamp_ns: Timestamp,
    /// The data of the message, as a view of its row.
    pub data: T::View<'a>,
}

impl<'a, T: Decode + 'a> std::fmt::Debug for Message<'a, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Message")
            .field("timestamp_ns", &self.timestamp_ns)
            .field("ontology_tag", &T::TAG)
            .finish_non_exhaustive()
    }
}

impl<'a, T: Decode + 'a> Message<'a, T> {
    /// Returns the data of the message as an owned value, built with [`Decode::from_view`].
    ///
    /// # Errors
    ///
    /// Returns the error of [`Decode::from_view`]; the types of the `mosaico-ontology` crate
    /// return a [`crate::ErrorKind::Schema`] error when a required field is null.
    pub fn to_model(&self) -> Result<T> {
        T::from_view(&self.data)
    }
}

#[doc(hidden)]
pub fn at(name: impl Display, result: Result<()>) -> Result<()> {
    result.map_err(|error| {
        if error.kind() != ErrorKind::InvalidArgument {
            return error;
        }
        let message = error.to_string();
        Error::invalid_argument(match message.strip_prefix("field '") {
            Some(rest) => format!("field '{name}.{rest}"),
            None => format!("field '{name}': {message}"),
        })
    })
}
