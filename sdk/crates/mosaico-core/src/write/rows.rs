//! The buffers of the records pushed one at a time, as typed values, lists of values or one-row
//! batches, which turn them into Arrow batches.

use std::any::Any;
use std::sync::Arc;
use std::time::Instant;

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};

use crate::error::{Error, Result};
use crate::ontology::TIMESTAMP_COLUMN;
use crate::ontology::{Encode, RecordBuilder};
use crate::write::batch_writer::plain_schema;
use crate::write::topic::FlushPolicy;
use crate::write::values::{Row, RowColumns};

const CHUNK_BYTES: usize = 1 << 20;
const TIMESTAMP_BYTES: usize = 8;

/// Returns the Arrow schema of a topic that stores the type `T`.
///
/// The schema has a non-nullable Int64 `timestamp_ns` column first, then the fields of
/// [`Encode::fields`]. [`crate::SequenceWriter::topic_create_for`] creates topics with it, and
/// it is the schema that the batches of [`crate::TopicWriter::push_batch`] need on such a
/// topic.
#[must_use]
pub fn record_schema<T: Encode>() -> SchemaRef {
    let timestamp = Arc::new(Field::new(TIMESTAMP_COLUMN, DataType::Int64, false));
    let fields: Vec<_> = std::iter::once(timestamp)
        .chain(T::fields().iter().cloned())
        .collect();
    Arc::new(Schema::new(fields))
}

pub(super) struct Chunk {
    pub(super) batch: RecordBatch,
    pub(super) since: Option<Instant>,
    pub(super) urgent: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Ready {
    No,
    Chunk,
    Policy,
}

pub(super) trait Rows: Send {
    fn as_any(&mut self) -> &mut dyn Any;
    fn ready(&self, policy: &FlushPolicy, target: usize) -> Ready;
    fn take(&mut self, urgent: bool) -> Result<Option<Chunk>>;
}

#[derive(Default)]
struct Fill {
    rows: usize,
    bytes: usize,
    since: Option<Instant>,
}

impl Fill {
    fn add(&mut self, rows: usize, bytes: usize) {
        self.since.get_or_insert_with(Instant::now);
        self.rows += rows;
        self.bytes += bytes;
    }

    fn ready(&self, policy: &FlushPolicy, target: usize) -> Ready {
        if self.rows == 0 {
            return Ready::No;
        }
        let by_policy = policy
            .max_bytes
            .is_some_and(|bytes| self.bytes >= bytes.min(target))
            || policy.max_rows.is_some_and(|rows| self.rows >= rows)
            || policy
                .max_age
                .zip(self.since)
                .is_some_and(|(age, since)| since.elapsed() >= age);
        if by_policy {
            Ready::Policy
        } else if self.bytes >= CHUNK_BYTES.min(target) {
            Ready::Chunk
        } else {
            Ready::No
        }
    }

    fn reset(&mut self) -> Option<Instant> {
        self.rows = 0;
        self.bytes = 0;
        self.since.take()
    }
}

pub(super) struct RowBuffer<T: Encode> {
    schema: SchemaRef,
    builder: T::Builder,
    timestamps: Vec<i64>,
    fill: Fill,
}

impl<T: Encode> RowBuffer<T> {
    pub(super) fn new() -> Self {
        Self {
            schema: record_schema::<T>(),
            builder: T::Builder::default(),
            timestamps: Vec::new(),
            fill: Fill::default(),
        }
    }

    pub(super) fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub(super) fn append(&mut self, timestamp_ns: i64, value: &T, size: usize) {
        self.timestamps.push(timestamp_ns);
        self.builder.append(value);
        self.fill.add(1, size + TIMESTAMP_BYTES);
    }
}

impl<T: Encode> Rows for RowBuffer<T> {
    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn ready(&self, policy: &FlushPolicy, target: usize) -> Ready {
        self.fill.ready(policy, target)
    }

    fn take(&mut self, urgent: bool) -> Result<Option<Chunk>> {
        if self.timestamps.is_empty() {
            return Ok(None);
        }
        let since = self.fill.reset();
        let timestamps: ArrayRef = Arc::new(Int64Array::from(std::mem::take(&mut self.timestamps)));
        let columns = std::iter::once(timestamps)
            .chain(self.builder.finish())
            .collect();
        let batch = RecordBatch::try_new(self.schema.clone(), columns).map_err(|e| {
            Error::schema(format!("cannot build '{}' records", T::TAG)).with_source(e)
        })?;
        Ok(Some(Chunk {
            batch,
            since,
            urgent,
        }))
    }
}

pub(super) struct ValueRows {
    schema: SchemaRef,
    at: usize,
    columns: RowColumns,
    timestamps: Vec<i64>,
    fill: Fill,
}

impl ValueRows {
    pub(super) fn new(schema: SchemaRef) -> Result<Self> {
        let at = schema
            .fields()
            .iter()
            .position(|f| f.name() == TIMESTAMP_COLUMN && *f.data_type() == DataType::Int64)
            .ok_or_else(|| {
                Error::schema(format!(
                    "topic schema has no '{TIMESTAMP_COLUMN}' Int64 column"
                ))
            })?;
        let payload: Fields = schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != at)
            .map(|(_, f)| f.clone())
            .collect();
        Ok(Self {
            columns: RowColumns::new(&payload)?,
            schema,
            at,
            timestamps: Vec::new(),
            fill: Fill::default(),
        })
    }

    pub(super) fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub(super) fn check(&self, row: &Row) -> Result<usize> {
        self.columns.check(row)
    }

    pub(super) fn append(&mut self, timestamp_ns: i64, row: &Row, size: usize) {
        self.timestamps.push(timestamp_ns);
        self.columns.append(row);
        self.fill.add(1, size + TIMESTAMP_BYTES);
    }
}

impl Rows for ValueRows {
    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn ready(&self, policy: &FlushPolicy, target: usize) -> Ready {
        self.fill.ready(policy, target)
    }

    fn take(&mut self, urgent: bool) -> Result<Option<Chunk>> {
        if self.timestamps.is_empty() {
            return Ok(None);
        }
        let since = self.fill.reset();
        let timestamps: ArrayRef = Arc::new(Int64Array::from(std::mem::take(&mut self.timestamps)));
        let mut columns = self
            .columns
            .finish()
            .map_err(|e| Error::schema("cannot build the pushed records").with_source(e))?;
        columns.insert(self.at, timestamps);
        let batch = RecordBatch::try_new(self.schema.clone(), columns)
            .map_err(|e| Error::schema("cannot build the pushed records").with_source(e))?;
        Ok(Some(Chunk {
            batch,
            since,
            urgent,
        }))
    }
}

#[doc(hidden)]
pub struct RowEncoder {
    buffer: ValueRows,
}

impl RowEncoder {
    /// Makes an encoder for rows of `schema`.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](crate::ErrorKind::Schema) if `schema` has no Int64
    /// `timestamp_ns` column, and with
    /// [`ErrorKind::InvalidArgument`](crate::ErrorKind::InvalidArgument) if one of its fields has a
    /// type that rows cannot hold.
    pub fn new(schema: &Schema) -> Result<Self> {
        Ok(Self {
            buffer: ValueRows::new(plain_schema(schema))?,
        })
    }

    /// Adds one row, with its timestamp in nanoseconds since the Unix epoch.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::InvalidArgument`](crate::ErrorKind::InvalidArgument) if the row does
    /// not match the schema; the row is then not added.
    pub fn push(&mut self, timestamp_ns: i64, row: &Row) -> Result<()> {
        let size = self.buffer.check(row)?;
        self.buffer.append(timestamp_ns, row, size);
        Ok(())
    }

    /// Returns the rows added so far as one record batch.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](crate::ErrorKind::Schema) if the record batch cannot be
    /// built from the rows.
    pub fn finish(mut self) -> Result<RecordBatch> {
        match self.buffer.take(false)? {
            Some(chunk) => Ok(chunk.batch),
            None => Ok(RecordBatch::new_empty(self.buffer.schema.clone())),
        }
    }
}

const COMPACT_ROWS: usize = 256;

pub(super) struct BatchRows {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    loose: usize,
    fill: Fill,
}

impl BatchRows {
    pub(super) fn new(schema: SchemaRef) -> Self {
        Self {
            schema,
            batches: Vec::new(),
            loose: 0,
            fill: Fill::default(),
        }
    }

    pub(super) fn accepts(&self, schema: &SchemaRef) -> bool {
        Arc::ptr_eq(&self.schema, schema) || self.schema == *schema
    }

    pub(super) fn append(&mut self, batch: RecordBatch, size: usize) {
        self.fill.add(batch.num_rows(), size);
        self.batches.push(batch);
        self.loose += 1;
        if self.loose < COMPACT_ROWS {
            return;
        }
        let start = self.batches.len() - self.loose;
        if let Ok(joined) =
            arrow_select::concat::concat_batches(&self.schema, &self.batches[start..])
        {
            self.batches.truncate(start);
            self.batches.push(joined);
        }
        self.loose = 0;
    }
}

impl Rows for BatchRows {
    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn ready(&self, policy: &FlushPolicy, target: usize) -> Ready {
        self.fill.ready(policy, target)
    }

    fn take(&mut self, urgent: bool) -> Result<Option<Chunk>> {
        if self.batches.is_empty() {
            return Ok(None);
        }
        let since = self.fill.reset();
        self.loose = 0;
        let batches = std::mem::take(&mut self.batches);
        let batch = arrow_select::concat::concat_batches(&self.schema, &batches)
            .map_err(|e| Error::schema("cannot join the pushed records").with_source(e))?;
        Ok(Some(Chunk {
            batch,
            since,
            urgent,
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn row(timestamp_ns: i64) -> RecordBatch {
        let column: ArrayRef = Arc::new(Int64Array::from(vec![timestamp_ns]));
        RecordBatch::try_from_iter([(TIMESTAMP_COLUMN, column)]).unwrap()
    }

    #[test]
    fn rows_join_in_order() {
        let first = row(1);
        let mut rows = BatchRows::new(first.schema());
        rows.append(first, 10);
        rows.append(row(2), 10);
        assert_eq!(rows.ready(&FlushPolicy::default(), 1 << 30), Ready::No);
        let chunk = rows.take(false).unwrap().unwrap();
        let timestamps = chunk
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(timestamps.values(), &[1, 2]);
        assert!(chunk.since.is_some());
        assert!(rows.take(false).unwrap().is_none());
    }

    #[test]
    fn rows_follow_flush_policy() {
        let first = row(1);
        let mut rows = BatchRows::new(first.schema());
        rows.append(first, 10);
        let by_rows = FlushPolicy {
            max_rows: Some(1),
            ..FlushPolicy::default()
        };
        assert_eq!(rows.ready(&by_rows, 1 << 30), Ready::Policy);
        let by_bytes = FlushPolicy {
            max_bytes: Some(1000),
            ..FlushPolicy::default()
        };
        assert_eq!(rows.ready(&by_bytes, 1 << 30), Ready::No);
        assert_eq!(rows.ready(&by_bytes, 10), Ready::Policy);
        assert_eq!(rows.ready(&FlushPolicy::default(), 10), Ready::Chunk);
        let by_age = FlushPolicy {
            max_age: Some(Duration::ZERO),
            ..FlushPolicy::default()
        };
        assert_eq!(rows.ready(&by_age, 1 << 30), Ready::Policy);
    }

    #[test]
    fn many_rows_compacted() {
        let first = row(0);
        let mut rows = BatchRows::new(first.schema());
        rows.append(first, 8);
        for t in 1..1000 {
            rows.append(row(t), 8);
        }
        assert!(
            rows.batches.len() < 300,
            "{} batches held",
            rows.batches.len()
        );
        let chunk = rows.take(false).unwrap().unwrap();
        let timestamps = chunk
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert!(timestamps.values().iter().copied().eq(0..1000));
        rows.append(row(5), 8);
        assert_eq!(rows.batches.len(), 1);
    }

    #[test]
    fn other_schema_not_joined() {
        let first = row(1);
        let rows = BatchRows::new(first.schema());
        assert!(rows.accepts(&row(2).schema()));
        let other: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        let other = RecordBatch::try_from_iter([("other", other)]).unwrap();
        assert!(!rows.accepts(&other.schema()));
    }
}
