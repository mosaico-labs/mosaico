use std::sync::Arc;

use arrow_array::builder::{StringBuilder, UInt64Builder};
use arrow_array::types::UInt64Type;
use arrow_array::{ArrayRef, StructArray};
use arrow_schema::{DataType, Field, Fields};
use mosaico_core::Result;
use mosaico_core::at;
use mosaico_core::build::{Nested, StructBuilder, struct_field};
use mosaico_core::columns::{Optional, OptionalString, OptionalStruct};

use crate::types::data::time::{Time, TimeBuilder, TimeColumns, TimeView};

/// Metadata of a measurement: when it was taken, in which reference frame, and its sample
/// number.
///
/// Every field is optional, and `Header::default()` leaves them all unset. Most data types
/// carry an optional header, and so do the values nested in them, such as the vectors of an
/// [`Imu`]. The header timestamp is stored as a field of the data. Messages are ordered by the
/// timestamp given to [`TopicWriter::push`], which reads return as [`Message::timestamp_ns`],
/// and time ranges select messages by that timestamp, not by the header timestamp.
///
/// [`Imu`]: crate::Imu
/// [`TopicWriter::push`]: mosaico_core::TopicWriter::push
/// [`Message::timestamp_ns`]: mosaico_core::Message::timestamp_ns
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Header {
    /// When the data was measured, counted from the Unix epoch or from another origin such as
    /// the start of the process, or `None` if not available.
    pub timestamp: Option<Time>,
    /// Name of the reference frame of the measurement, or `None` if not available.
    pub frame_id: Option<String>,
    /// Number of samples elapsed since the start of the process, or `None` if not available.
    ///
    /// It is expected to increase monotonically; the SDK does not check it.
    pub sample_counter: Option<u64>,
}

pub(crate) struct HeaderColumns {
    timestamp: OptionalStruct<TimeColumns>,
    frame_id: OptionalString,
    sample_counter: Optional<UInt64Type>,
}

impl HeaderColumns {
    pub(crate) fn new(array: &StructArray, path: &str) -> Result<Self> {
        Ok(Self {
            timestamp: OptionalStruct::new(array, path, "timestamp", TimeColumns::new)?,
            frame_id: OptionalString::new(array, path, "frame_id")?,
            sample_counter: Optional::new(array, path, "sample_counter")?,
        })
    }
}

/// A read-only view of one [`Header`] inside an Arrow record batch.
///
/// The view reads the values in place, without copying them; [`to_model`](Self::to_model)
/// copies them into an owned [`Header`]. Get one from the `header` accessor of another view,
/// such as [`ImuView::header`].
///
/// Column types are checked once per record batch when the batch is read. Each accessor
/// returns `None` when its value is null or its column is missing from the batch. Only
/// [`to_model`](Self::to_model) can fail: it returns an error of kind [`ErrorKind::Schema`]
/// when the timestamp is set but its `seconds` or `nanoseconds` is null.
///
/// [`ImuView::header`]: crate::ImuView::header
/// [`ErrorKind::Schema`]: mosaico_core::ErrorKind::Schema
#[derive(Clone, Copy)]
pub struct HeaderView<'a> {
    columns: &'a HeaderColumns,
    row: usize,
}

impl<'a> HeaderView<'a> {
    pub(crate) fn new(columns: &'a HeaderColumns, row: usize) -> Self {
        Self { columns, row }
    }

    /// Returns when the data was measured, or `None` if it is not set.
    #[must_use]
    pub fn timestamp(&self) -> Option<TimeView<'a>> {
        let columns = self.columns.timestamp.get(self.row)?;
        Some(TimeView::new(columns, self.row))
    }

    /// Returns the name of the reference frame, or `None` if it is not set.
    #[must_use]
    pub fn frame_id(&self) -> Option<&'a str> {
        self.columns.frame_id.get(self.row)
    }

    /// Returns the sample counter, or `None` if it is not set.
    #[must_use]
    pub fn sample_counter(&self) -> Option<u64> {
        self.columns.sample_counter.get(self.row)
    }

    /// Copies the header into an owned [`Header`].
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the timestamp is set
    /// but its `seconds` or `nanoseconds` is null.
    pub fn to_model(&self) -> Result<Header> {
        Ok(Header {
            timestamp: self.timestamp().map(|t| t.to_model()).transpose()?,
            frame_id: self.frame_id().map(str::to_owned),
            sample_counter: self.sample_counter(),
        })
    }
}

impl Header {
    pub(crate) fn size(&self) -> usize {
        16 + self.frame_id.as_ref().map_or(0, String::len)
    }

    pub(crate) fn check(&self) -> Result<()> {
        self.timestamp
            .as_ref()
            .map_or(Ok(()), |time| at("timestamp", time.check()))
    }
}

#[derive(Default)]
pub(crate) struct HeaderBuilder {
    timestamp: Nested<Time, TimeBuilder>,
    frame_id: StringBuilder,
    sample_counter: UInt64Builder,
}

impl StructBuilder<Header> for HeaderBuilder {
    fn fields() -> Fields {
        Fields::from(vec![
            struct_field::<Time, TimeBuilder>("timestamp", true),
            Field::new("frame_id", DataType::Utf8, true),
            Field::new("sample_counter", DataType::UInt64, true),
        ])
    }

    fn append(&mut self, value: Option<&Header>) {
        self.timestamp
            .append(value.and_then(|header| header.timestamp.as_ref()));
        self.frame_id
            .append_option(value.and_then(|header| header.frame_id.as_deref()));
        self.sample_counter
            .append_option(value.and_then(|header| header.sample_counter));
    }

    fn finish(&mut self) -> Vec<ArrayRef> {
        vec![
            self.timestamp.finish(),
            Arc::new(self.frame_id.finish()),
            Arc::new(self.sample_counter.finish()),
        ]
    }
}

pub(crate) type OptionalHeader = Nested<Header, HeaderBuilder>;

pub(crate) fn header_field() -> Field {
    struct_field::<Header, HeaderBuilder>("header", true)
}

pub(crate) fn header_size(header: Option<&Header>) -> usize {
    header.map_or(0, Header::size)
}

pub(crate) fn check_header(header: Option<&Header>) -> Result<()> {
    header.map_or(Ok(()), |header| at("header", header.check()))
}
