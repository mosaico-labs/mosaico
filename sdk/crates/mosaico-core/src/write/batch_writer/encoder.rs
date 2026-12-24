//! Encodes batches as messages within the size limit of the server: it splits the batches that are
//! too large, drops a single row that exceeds the limit, and fills the messages that are too short.

use std::collections::VecDeque;

use arrow_array::cast::AsArray;
use arrow_array::{Array, OffsetSizeTrait, RecordBatch};
use arrow_buffer::ArrowNativeType;
use arrow_data::ByteView;
use arrow_flight::FlightData;
use arrow_ipc::writer::{CompressionContext, DictionaryTracker, IpcDataGenerator, IpcWriteOptions};
use arrow_schema::{DataType, SchemaRef};

use super::ipc;
use crate::error::{Error, ErrorKind, Result};

/// Shorter messages travel in HTTP/2 frames so small that a busy server can close the connection.
const MIN_BODY: usize = 512;

pub(super) struct Encoder {
    pub(super) schema: SchemaRef,
    pub(super) options: IpcWriteOptions,
    pub(super) compressed: bool,
    pub(super) limit: usize,
}

impl Encoder {
    pub(super) fn encode_all(
        &self,
        batches: Vec<RecordBatch>,
    ) -> Result<(Vec<(FlightData, u64)>, Dropped)> {
        let batch = match <[RecordBatch; 1]>::try_from(batches) {
            Ok([batch]) => batch,
            Err(batches) => arrow_select::concat::concat_batches(&self.schema, &batches)
                .map_err(|e| Error::new(ErrorKind::Stream, "cannot join batches").with_source(e))?,
        };
        self.encode(batch)
    }

    fn encode(&self, batch: RecordBatch) -> Result<(Vec<(FlightData, u64)>, Dropped)> {
        let generator = IpcDataGenerator::default();
        let mut compression = CompressionContext::default();
        let mut pending = VecDeque::from([batch]);
        let mut out = Vec::new();
        let mut dropped = Dropped::default();
        while let Some(batch) = pending.pop_front() {
            let plain = if self.compressed {
                None
            } else {
                ipc::encode(&batch)
            };
            let size = match plain {
                Some(encoded) if encoded.size() <= self.limit => {
                    out.push((encoded.into_flight(), batch.num_rows() as u64));
                    continue;
                }
                Some(encoded) => encoded.size(),
                None => {
                    let mut tracker = DictionaryTracker::new(false);
                    let (dictionaries, data) = generator
                        .encode(&batch, &mut tracker, &self.options, &mut compression)
                        .map_err(|e| {
                            Error::new(ErrorKind::Stream, "cannot encode batch").with_source(e)
                        })?;
                    let size = std::iter::once(&data)
                        .chain(&dictionaries)
                        .map(|d| d.ipc_message.len() + d.arrow_data.len())
                        .max()
                        .unwrap_or(0);
                    if size <= self.limit {
                        out.extend(dictionaries.into_iter().map(|d| (FlightData::from(d), 0)));
                        out.push((FlightData::from(data), batch.num_rows() as u64));
                        continue;
                    }
                    size
                }
            };
            if batch.num_rows() <= 1 {
                dropped.count += 1;
                dropped.largest = dropped.largest.max(size);
            } else {
                let half = batch.num_rows() / 2;
                pending.push_front(batch.slice(half, batch.num_rows() - half));
                pending.push_front(batch.slice(0, half));
            }
        }
        for (message, _) in &mut out {
            if message.data_body.len() < MIN_BODY {
                let mut body = message.data_body.to_vec();
                body.resize(MIN_BODY, 0);
                message.data_body = body.into();
            }
        }
        Ok((out, dropped))
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Dropped {
    pub(super) count: u64,
    pub(super) largest: usize,
}

pub(super) fn split(batch: RecordBatch, target: usize) -> Vec<(RecordBatch, usize)> {
    let rows = batch.num_rows();
    let bytes = estimate(&batch);
    if bytes <= target || rows <= 1 {
        return vec![(batch, bytes)];
    }
    let step = (rows * target / bytes).max(1);
    (0..rows)
        .step_by(step)
        .map(|start| {
            let slice = batch.slice(start, step.min(rows - start));
            let bytes = estimate(&slice);
            (slice, bytes)
        })
        .collect()
}

#[doc(hidden)]
#[must_use]
pub fn estimate(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .map(|column| slice_bytes(column.as_ref()))
        .sum()
}

pub(crate) fn slice_bytes(array: &dyn Array) -> usize {
    let nulls = array.nulls().map_or(0, |nulls| nulls.len().div_ceil(8));
    match array.data_type() {
        DataType::Struct(_) => {
            nulls
                + array
                    .as_struct()
                    .columns()
                    .iter()
                    .map(|column| slice_bytes(column.as_ref()))
                    .sum::<usize>()
        }
        DataType::List(_) => nulls + list_bytes(array.as_list::<i32>()),
        DataType::LargeList(_) => nulls + list_bytes(array.as_list::<i64>()),
        DataType::Map(_, _) => {
            let map = array.as_map();
            let offsets = map.value_offsets();
            let first = offsets[0].as_usize();
            let last = offsets[offsets.len() - 1].as_usize();
            nulls
                + std::mem::size_of_val(offsets)
                + slice_bytes(&map.entries().slice(first, last - first))
        }
        DataType::FixedSizeList(_, _) => {
            nulls + slice_bytes(array.as_fixed_size_list().values().as_ref())
        }
        DataType::BinaryView => nulls + view_bytes(array, array.as_binary_view().views()),
        DataType::Utf8View => nulls + view_bytes(array, array.as_string_view().views()),
        _ => array
            .to_data()
            .get_slice_memory_size()
            .unwrap_or_else(|_| array.get_array_memory_size()),
    }
}

fn view_bytes(array: &dyn Array, views: &[u128]) -> usize {
    views
        .iter()
        .enumerate()
        .map(|(i, view)| match ByteView::from(*view).length as usize {
            length if length > 12 && array.is_valid(i) => 16 + length,
            _ => 16,
        })
        .sum()
}

fn list_bytes<O: OffsetSizeTrait>(list: &arrow_array::GenericListArray<O>) -> usize {
    let offsets = list.value_offsets();
    let first = offsets[0].as_usize();
    let last = offsets[offsets.len() - 1].as_usize();
    std::mem::size_of_val(offsets) + slice_bytes(list.values().slice(first, last - first).as_ref())
}

#[cfg(test)]
mod tests {

    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow_array::{
        ArrayRef, BinaryViewArray, Float64Array, ListArray, StringViewArray, StructArray,
    };
    use arrow_buffer::OffsetBuffer;
    use arrow_flight::utils::flight_data_to_arrow_batch;
    use arrow_ipc::CompressionType;
    use arrow_schema::{DataType, Field};

    use super::*;

    #[test]
    fn oversized_row_dropped() {
        let schema = Arc::new(arrow_schema::Schema::new(vec![Field::new(
            "data",
            DataType::Binary,
            false,
        )]));
        let rows: Vec<Vec<u8>> = [10, 5000, 20, 3000].map(|size| vec![1; size]).to_vec();
        let column: ArrayRef = Arc::new(arrow_array::BinaryArray::from_iter_values(&rows));
        let batch = RecordBatch::try_new(schema.clone(), vec![column]).unwrap();
        for compressed in [false, true] {
            let encoder = Encoder {
                schema: schema.clone(),
                options: IpcWriteOptions::default(),
                compressed,
                limit: 1024,
            };
            let (flights, dropped) = encoder.encode_all(vec![batch.clone()]).unwrap();
            assert_eq!(dropped.count, 2);
            assert!((5000..6000).contains(&dropped.largest), "{dropped:?}");
            assert_eq!(flights.len(), 2);
            assert_eq!(flights.iter().map(|(_, rows)| rows).sum::<u64>(), 2);
        }
    }

    #[test]
    fn short_body_filled() {
        let column: ArrayRef = Arc::new(Float64Array::from(vec![1.5; 20]));
        let batch = RecordBatch::try_from_iter([("value", column)]).unwrap();
        for codec in [None, Some(CompressionType::LZ4_FRAME)] {
            let encoder = Encoder {
                schema: batch.schema(),
                options: IpcWriteOptions::default()
                    .try_with_compression(codec)
                    .unwrap(),
                compressed: codec.is_some(),
                limit: 1 << 20,
            };
            let (flights, _) = encoder.encode_all(vec![batch.clone()]).unwrap();
            let (message, rows) = &flights[0];
            assert_eq!((flights.len(), *rows), (1, 20));
            assert_eq!(message.data_body.len(), MIN_BODY);
            let read = flight_data_to_arrow_batch(message, batch.schema(), &HashMap::new());
            assert_eq!(read.unwrap(), batch);
        }
    }

    #[test]
    fn pieces_fit_limit() {
        let limit = 1 << 20;
        let rows = 200_000;
        let batch = RecordBatch::try_from_iter([
            (
                "timestamp_ns",
                Arc::new(arrow_array::Int64Array::from_iter_values(0..rows)) as ArrayRef,
            ),
            (
                "value",
                Arc::new(Float64Array::from_iter_values((0..rows).map(|v| v as f64))) as ArrayRef,
            ),
        ])
        .unwrap();
        let encoder = Encoder {
            schema: batch.schema(),
            options: IpcWriteOptions::default(),
            compressed: false,
            limit,
        };
        let pieces = split(batch, crate::comm::budget::target(limit));
        assert!(pieces.len() > 1);
        for (piece, _) in pieces {
            let rows = piece.num_rows() as u64;
            let (flights, dropped) = encoder.encode_all(vec![piece]).unwrap();
            assert_eq!(flights.len(), 1);
            assert_eq!(flights[0].1, rows);
            assert_eq!(dropped, Dropped::default());
        }
    }

    #[test]
    fn view_data_counted() {
        let big = vec![1u8; 1 << 20];
        let values = [big.as_slice(), b"tiny", big.as_slice()];
        let view: ArrayRef = Arc::new(BinaryViewArray::from_iter_values(values));
        let text: ArrayRef = Arc::new(StringViewArray::from_iter_values(["a", "b"]));
        let batch = RecordBatch::try_from_iter([("data", view)]).unwrap();
        assert_eq!(estimate(&batch.slice(1, 1)), 16);
        assert_eq!(estimate(&batch.slice(2, 1)), 16 + (1 << 20));
        assert!(estimate(&batch) > 2 << 20);
        let batch = RecordBatch::try_from_iter([("text", text)]).unwrap();
        assert_eq!(estimate(&batch), 32);
        let full = BinaryViewArray::from_iter_values([big.as_slice(), big.as_slice()]);
        let nulls = arrow_buffer::NullBuffer::from(vec![true, false]);
        let (views, buffers, _) = full.into_parts();
        let nulled: ArrayRef = Arc::new(BinaryViewArray::new(views, buffers, Some(nulls)));
        let batch = RecordBatch::try_from_iter([("data", nulled)]).unwrap();
        assert_eq!(estimate(&batch.slice(1, 1)), 16 + 1);
    }

    #[test]
    fn estimate_slice() {
        let rows = 1000;
        let values = Float64Array::from_iter_values((0..rows * 9).map(|v| v as f64));
        let item = Arc::new(Field::new_list_field(DataType::Float64, true));
        let offsets = OffsetBuffer::from_lengths(vec![9; rows]);
        let list = ListArray::new(item, offsets, Arc::new(values), None);
        let field = Arc::new(Field::new("covariance", list.data_type().clone(), true));
        let inner = StructArray::from(vec![(field, Arc::new(list) as ArrayRef)]);
        let batch = RecordBatch::try_from_iter([("pose", Arc::new(inner) as ArrayRef)]).unwrap();
        let whole = estimate(&batch);
        let slice = estimate(&batch.slice(500, 10));
        assert!(slice * 50 < whole, "slice {slice}, whole {whole}");
        assert!(slice >= 10 * 9 * 8, "slice {slice}");
    }
}
