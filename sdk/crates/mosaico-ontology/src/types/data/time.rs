use std::sync::Arc;

use arrow_array::builder::{Int32Builder, UInt32Builder};
use arrow_array::types::{Int32Type, UInt32Type};
use arrow_array::{ArrayRef, StructArray};
use arrow_schema::{DataType, Field, Fields};
use mosaico_core::build::StructBuilder;
use mosaico_core::columns::Required;
use mosaico_core::{Error, Result};

/// A point in time, as whole seconds and nanoseconds.
///
/// The time is `seconds + nanoseconds / 1e9`, counted from the Unix epoch or from another
/// origin, such as the start of the process. Before the epoch `seconds` is negative and
/// `nanoseconds` still counts forward, so -0.5 s is `seconds: -1, nanoseconds: 500_000_000`.
/// Because `seconds` is an `i32`, a Unix time can represent dates from 1901-12-13 to 2038-01-19.
/// [`Time::from_nanoseconds`], [`Time::to_nanoseconds`], [`Time::now`] and the other `from_`
/// and `to_` methods convert from and to other representations.
///
/// A `Time` is the timestamp of a [`Header`]. When a value is pushed with
/// [`TopicDataWriter::push`], every header timestamp in it must have `nanoseconds` below
/// 1,000,000,000, otherwise the push fails with [`ErrorKind::InvalidArgument`].
///
/// [`Header`]: crate::Header
/// [`TopicDataWriter::push`]: mosaico_core::TopicDataWriter::push
/// [`ErrorKind::InvalidArgument`]: mosaico_core::ErrorKind::InvalidArgument
#[derive(Debug, Clone, PartialEq)]
pub struct Time {
    /// Whole seconds since the Unix epoch, or since another origin such as the start of the
    /// process.
    pub seconds: i32,
    /// Nanoseconds within the current second, from 0 to 999,999,999.
    pub nanoseconds: u32,
}

impl Time {
    pub(crate) fn check(&self) -> Result<()> {
        if self.nanoseconds < 1_000_000_000 {
            Ok(())
        } else {
            Err(Error::invalid_argument(format!(
                "field 'nanoseconds' must be in [0, 1e9), got {}",
                self.nanoseconds
            )))
        }
    }
}

pub(crate) struct TimeColumns {
    seconds: Required<Int32Type>,
    nanoseconds: Required<UInt32Type>,
}

impl TimeColumns {
    pub(crate) fn new(array: &StructArray, path: &str) -> Result<Self> {
        Ok(Self {
            seconds: Required::new(array, path, "seconds")?,
            nanoseconds: Required::new(array, path, "nanoseconds")?,
        })
    }
}

/// A read-only view of one [`Time`] inside an Arrow record batch.
///
/// The view reads the values in place, without copying them; [`to_model`](Self::to_model)
/// copies them into an owned [`Time`]. Get one from [`HeaderView::timestamp`].
///
/// Column types, and the presence of required columns, are checked once per record batch when
/// the batch is read, so the accessors fail only on the values of this row: they return an
/// error of kind [`ErrorKind::Schema`] when `seconds` or `nanoseconds` is null, and
/// [`to_model`](Self::to_model) fails in the same cases.
///
/// [`HeaderView::timestamp`]: crate::HeaderView::timestamp
/// [`ErrorKind::Schema`]: mosaico_core::ErrorKind::Schema
#[derive(Clone, Copy)]
pub struct TimeView<'a> {
    columns: &'a TimeColumns,
    row: usize,
}

impl<'a> TimeView<'a> {
    pub(crate) fn new(columns: &'a TimeColumns, row: usize) -> Self {
        Self { columns, row }
    }

    /// Returns the whole seconds.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the seconds are null in
    /// this row.
    pub fn seconds(&self) -> Result<i32> {
        self.columns.seconds.get(self.row)
    }

    /// Returns the nanoseconds within the current second.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the nanoseconds are
    /// null in this row.
    pub fn nanoseconds(&self) -> Result<u32> {
        self.columns.nanoseconds.get(self.row)
    }

    /// Copies the time into an owned [`Time`].
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the seconds or the
    /// nanoseconds are null in this row.
    pub fn to_model(&self) -> Result<Time> {
        Ok(Time {
            seconds: self.seconds()?,
            nanoseconds: self.nanoseconds()?,
        })
    }
}

#[derive(Default)]
pub(crate) struct TimeBuilder {
    seconds: Int32Builder,
    nanoseconds: UInt32Builder,
}

impl StructBuilder<Time> for TimeBuilder {
    fn fields() -> Fields {
        Fields::from(vec![
            Field::new("seconds", DataType::Int32, false),
            Field::new("nanoseconds", DataType::UInt32, false),
        ])
    }

    fn append(&mut self, value: Option<&Time>) {
        self.seconds
            .append_value(value.map_or(0, |time| time.seconds));
        self.nanoseconds
            .append_value(value.map_or(0, |time| time.nanoseconds));
    }

    fn finish(&mut self) -> Vec<ArrayRef> {
        vec![
            Arc::new(self.seconds.finish()),
            Arc::new(self.nanoseconds.finish()),
        ]
    }
}
