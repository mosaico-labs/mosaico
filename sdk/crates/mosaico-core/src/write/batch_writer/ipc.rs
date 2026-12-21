//! Encodes a batch as an uncompressed Arrow IPC message, whose size is known before its data is
//! copied. The types that it does not support are left to `arrow-ipc`.

use arrow_array::{OffsetSizeTrait, RecordBatch};
use arrow_buffer::{ArrowNativeType, Buffer};
use arrow_data::{ArrayData, BufferSpec, layout};
use arrow_flight::FlightData;
use arrow_ipc::{FieldNode, MessageBuilder, MessageHeader, MetadataVersion, RecordBatchBuilder};
use arrow_schema::DataType;
use flatbuffers::FlatBufferBuilder;

const ALIGNMENT: usize = 64;
const PADDING: [u8; ALIGNMENT] = [0; ALIGNMENT];

pub(super) struct IpcBatch {
    header: Vec<u8>,
    buffers: Vec<Buffer>,
    body_len: usize,
}

impl IpcBatch {
    pub(super) fn size(&self) -> usize {
        self.header.len() + self.body_len
    }

    pub(super) fn into_flight(self) -> FlightData {
        let mut body = Vec::with_capacity(self.body_len);
        for buffer in &self.buffers {
            body.extend_from_slice(buffer.as_slice());
            body.extend_from_slice(&PADDING[..padding(buffer.len())]);
        }
        FlightData {
            data_header: self.header.into(),
            data_body: body.into(),
            ..Default::default()
        }
    }
}

pub(super) fn encode(batch: &RecordBatch) -> Option<IpcBatch> {
    let mut layout = Layout::default();
    for column in batch.columns() {
        let data = column.to_data();
        layout.array(&data, column.len(), column.null_count())?;
        variadic_counts(&mut layout.variadic, &data);
    }
    Some(layout.finish(batch.num_rows()))
}

#[derive(Default)]
struct Layout {
    nodes: Vec<FieldNode>,
    spans: Vec<arrow_ipc::Buffer>,
    buffers: Vec<Buffer>,
    variadic: Vec<i64>,
    offset: usize,
}

#[allow(
    clippy::cast_possible_wrap,
    reason = "the IPC format stores lengths, offsets and counts as i64, and in-memory sizes never exceed i64::MAX"
)]
impl Layout {
    fn push(&mut self, buffer: Buffer) {
        let len = buffer.len();
        self.spans
            .push(arrow_ipc::Buffer::new(self.offset as i64, len as i64));
        self.offset += len + padding(len);
        self.buffers.push(buffer);
    }

    fn array(&mut self, data: &ArrayData, rows: usize, null_count: usize) -> Option<()> {
        match data.data_type() {
            DataType::Null => {
                self.nodes.push(FieldNode::new(rows as i64, rows as i64));
                return Some(());
            }
            DataType::Dictionary(_, _)
            | DataType::Union(_, _)
            | DataType::RunEndEncoded(_, _)
            | DataType::ListView(_)
            | DataType::LargeListView(_) => return None,
            _ => {}
        }
        self.nodes
            .push(FieldNode::new(rows as i64, null_count as i64));
        let nulls = match data.nulls() {
            Some(nulls) if null_count > 0 => nulls.inner().sliced(),
            _ => Buffer::from_vec(Vec::<u8>::new()),
        };
        self.push(nulls);
        match data.data_type() {
            DataType::Binary | DataType::Utf8 => self.values::<i32>(data),
            DataType::LargeBinary | DataType::LargeUtf8 => self.values::<i64>(data),
            DataType::BinaryView | DataType::Utf8View => {
                self.push(fixed_width(data));
                for buffer in &data.buffers()[1..] {
                    self.push(buffer.clone());
                }
            }
            DataType::Boolean => {
                self.push(data.buffers()[0].bit_slice(data.offset(), data.len()));
            }
            DataType::List(_) | DataType::Map(_, _) => return self.list::<i32>(data),
            DataType::LargeList(_) => return self.list::<i64>(data),
            DataType::FixedSizeList(_, size) => {
                let size = size.as_usize();
                let child = data.child_data()[0].slice(data.offset() * size, data.len() * size);
                return self.array(&child, child.len(), child.null_count());
            }
            DataType::Struct(_) => {}
            other
                if other.is_numeric()
                    || other.is_temporal()
                    || matches!(other, DataType::FixedSizeBinary(_)) =>
            {
                self.push(fixed_width(data));
            }
            _ => return None,
        }
        for child in data.child_data() {
            self.array(child, child.len(), child.null_count())?;
        }
        Some(())
    }

    fn values<O: OffsetSizeTrait>(&mut self, data: &ArrayData) {
        if data.is_empty() {
            self.push(Buffer::from_vec(vec![O::usize_as(0)]));
            self.push(Buffer::from_vec(Vec::<u8>::new()));
            return;
        }
        let (offsets, first, len) = rebase::<O>(data);
        self.push(offsets);
        self.push(data.buffers()[1].slice_with_length(first, len));
    }

    fn list<O: OffsetSizeTrait>(&mut self, data: &ArrayData) -> Option<()> {
        let (offsets, first, len) = if data.is_empty() {
            (Buffer::from_vec(vec![O::usize_as(0)]), 0, 0)
        } else {
            rebase::<O>(data)
        };
        self.push(offsets);
        let child = data.child_data()[0].slice(first, len);
        self.array(&child, child.len(), child.null_count())
    }

    fn finish(self, rows: usize) -> IpcBatch {
        let mut fbb = FlatBufferBuilder::new();
        let spans = fbb.create_vector(&self.spans);
        let nodes = fbb.create_vector(&self.nodes);
        let variadic = if self.variadic.is_empty() {
            None
        } else {
            Some(fbb.create_vector(&self.variadic))
        };
        let root = {
            let mut batch = RecordBatchBuilder::new(&mut fbb);
            batch.add_length(rows as i64);
            batch.add_nodes(nodes);
            batch.add_buffers(spans);
            if let Some(counts) = variadic {
                batch.add_variadicBufferCounts(counts);
            }
            batch.finish().as_union_value()
        };
        let mut message = MessageBuilder::new(&mut fbb);
        message.add_version(MetadataVersion::V5);
        message.add_header_type(MessageHeader::RecordBatch);
        message.add_bodyLength(self.offset as i64);
        message.add_header(root);
        let root = message.finish();
        fbb.finish(root, None);
        IpcBatch {
            header: fbb.finished_data().to_vec(),
            buffers: self.buffers,
            body_len: self.offset,
        }
    }
}

fn padding(len: usize) -> usize {
    len.next_multiple_of(ALIGNMENT) - len
}

fn rebase<O: OffsetSizeTrait>(data: &ArrayData) -> (Buffer, usize, usize) {
    let width = std::mem::size_of::<O>();
    let all = data.buffers()[0].typed_data::<O>();
    let offsets = &all[data.offset()..=data.offset() + data.len()];
    let first = offsets[0];
    let last = offsets[data.len()];
    let rebased = match first.as_usize() {
        0 => data.buffers()[0].slice_with_length(data.offset() * width, (data.len() + 1) * width),
        _ => offsets.iter().map(|offset| *offset - first).collect(),
    };
    (rebased, first.as_usize(), (last - first).as_usize())
}

fn fixed_width(data: &ArrayData) -> Buffer {
    let buffer = &data.buffers()[0];
    let width = match layout(data.data_type()).buffers[0] {
        BufferSpec::FixedWidth { byte_width, .. } => byte_width,
        _ => 0,
    };
    let len = data.len() * width;
    if data.offset() != 0 || len < buffer.len() {
        let start = data.offset() * width;
        buffer.slice_with_length(start, len.min(buffer.len() - start))
    } else {
        buffer.clone()
    }
}

#[allow(
    clippy::cast_possible_wrap,
    reason = "the number of buffers of an array never exceeds i64::MAX"
)]
fn variadic_counts(counts: &mut Vec<i64>, data: &ArrayData) {
    match data.data_type() {
        DataType::BinaryView | DataType::Utf8View => counts.push(data.buffers().len() as i64 - 1),
        DataType::Dictionary(_, _) => {}
        _ => {
            for child in data.child_data() {
                variadic_counts(counts, child);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::builder::{Int32Builder, MapBuilder, StringBuilder};
    use arrow_array::types::Int32Type;
    use arrow_array::{
        ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Decimal128Array,
        DictionaryArray, FixedSizeBinaryArray, FixedSizeListArray, Float64Array, Int16Array,
        Int32Array, LargeListArray, LargeStringArray, ListArray, NullArray, StringArray,
        StringViewArray, StructArray, TimestampNanosecondArray,
    };
    use arrow_buffer::{NullBuffer, OffsetBuffer};
    use arrow_ipc::writer::{
        CompressionContext, DictionaryTracker, IpcDataGenerator, IpcWriteOptions,
    };
    use arrow_schema::Field;

    use super::*;

    const ROWS: usize = 19;

    fn mask(seed: usize) -> Vec<bool> {
        (0..ROWS)
            .map(|i| !(i * 7 + seed).is_multiple_of(5))
            .collect()
    }

    fn word(i: usize) -> String {
        "w".repeat(i % 4) + &"long text beyond twelve bytes ".repeat(i % 3)
    }

    fn sample() -> RecordBatch {
        let ints = Int32Array::from_iter(
            mask(1)
                .iter()
                .enumerate()
                .map(|(i, v)| v.then_some(i as i32)),
        );
        let floats = Float64Array::from_iter_values((0..ROWS).map(|i| i as f64 / 3.0));
        let bools = BooleanArray::from_iter(
            mask(2)
                .iter()
                .enumerate()
                .map(|(i, v)| v.then_some(i % 3 == 0)),
        );
        let strings =
            StringArray::from_iter(mask(3).iter().enumerate().map(|(i, v)| v.then(|| word(i))));
        let large = LargeStringArray::from_iter_values((0..ROWS).map(word));
        let binary = BinaryArray::from_iter_values((0..ROWS).map(|i| word(i).into_bytes()));
        let views =
            StringViewArray::from_iter(mask(4).iter().enumerate().map(|(i, v)| v.then(|| word(i))));
        let binary_views =
            BinaryViewArray::from_iter_values((0..ROWS).map(|i| word(i + 1).into_bytes()));
        let values = Float64Array::from_iter_values((0..ROWS * 3).map(|i| i as f64));
        let item = Arc::new(Field::new_list_field(DataType::Float64, true));
        let lengths = (0..ROWS).map(|i| [0, 1, 2, 6][i % 4]).collect::<Vec<_>>();
        let used = lengths.iter().sum::<usize>();
        let list = ListArray::new(
            item.clone(),
            OffsetBuffer::from_lengths(lengths.clone()),
            Arc::new(values.slice(0, used)),
            Some(NullBuffer::from(mask(5))),
        );
        let large_list = LargeListArray::new(
            item,
            OffsetBuffer::from_lengths(lengths),
            Arc::new(values.slice(1, used)),
            None,
        );
        let fixed_item = Arc::new(Field::new_list_field(DataType::Int32, true));
        let fixed_list = FixedSizeListArray::new(
            fixed_item,
            3,
            Arc::new(Int32Array::from_iter_values(0..(ROWS * 3) as i32)),
            Some(NullBuffer::from(mask(6))),
        );
        let names: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(
            (0..ROWS).map(|i| Some((0..i % 3).map(|j| Some(j as i32)).collect::<Vec<_>>())),
        ));
        let small: ArrayRef = Arc::new(Int16Array::from_iter_values((0..ROWS).map(|i| i as i16)));
        let structs = StructArray::new(
            vec![
                Field::new("names", names.data_type().clone(), true),
                Field::new("small", DataType::Int16, false),
            ]
            .into(),
            vec![names, small],
            Some(NullBuffer::from(mask(7))),
        );
        let mut map = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
        for i in 0..ROWS {
            for j in 0..i % 3 {
                map.keys().append_value(format!("k{j}"));
                map.values().append_value((i * j) as i32);
            }
            map.append(i % 4 != 1).unwrap();
        }
        let fixed_binary =
            FixedSizeBinaryArray::try_from_iter((0..ROWS).map(|i| [i as u8; 4])).unwrap();
        let decimals = Decimal128Array::from_iter_values((0..ROWS).map(|i| i as i128 * 1000))
            .with_precision_and_scale(20, 3)
            .unwrap();
        let stamps = TimestampNanosecondArray::from_iter_values((0..ROWS).map(|i| i as i64 * 10))
            .with_timezone("UTC");
        let dates = Date32Array::from_iter(
            mask(8)
                .iter()
                .enumerate()
                .map(|(i, v)| v.then_some(i as i32)),
        );
        RecordBatch::try_from_iter([
            ("ints", Arc::new(ints) as ArrayRef),
            ("floats", Arc::new(floats)),
            ("bools", Arc::new(bools)),
            ("strings", Arc::new(strings)),
            ("large", Arc::new(large)),
            ("binary", Arc::new(binary)),
            ("views", Arc::new(views)),
            ("binary_views", Arc::new(binary_views)),
            ("list", Arc::new(list)),
            ("large_list", Arc::new(large_list)),
            ("fixed_list", Arc::new(fixed_list)),
            ("structs", Arc::new(structs)),
            ("map", Arc::new(map.finish())),
            ("fixed_binary", Arc::new(fixed_binary)),
            ("decimals", Arc::new(decimals)),
            ("stamps", Arc::new(stamps)),
            ("dates", Arc::new(dates)),
            ("nothing", Arc::new(NullArray::new(ROWS))),
        ])
        .unwrap()
    }

    fn arrow_ipc(batch: &RecordBatch) -> (usize, FlightData) {
        let (dictionaries, data) = IpcDataGenerator::default()
            .encode(
                batch,
                &mut DictionaryTracker::new(false),
                &IpcWriteOptions::default(),
                &mut CompressionContext::default(),
            )
            .unwrap();
        assert!(dictionaries.is_empty());
        let size = data.ipc_message.len() + data.arrow_data.len();
        (size, FlightData::from(data))
    }

    fn ours(batch: &RecordBatch) -> (usize, FlightData) {
        let encoded = encode(batch).unwrap();
        (encoded.size(), encoded.into_flight())
    }

    #[test]
    fn same_bytes() {
        let batch = sample();
        assert_eq!(ours(&batch), arrow_ipc(&batch));
        for start in 0..ROWS {
            for len in [0, 1, 3, 8, 9, ROWS - start] {
                let slice = batch.slice(start, len.min(ROWS - start));
                assert_eq!(ours(&slice), arrow_ipc(&slice), "slice {start} {len}");
            }
        }
    }

    #[test]
    fn single_columns() {
        let batch = sample();
        for (index, field) in batch.schema().fields().iter().enumerate() {
            let column = batch.slice(3, 11).column(index).clone();
            let single = RecordBatch::try_from_iter([(field.name().as_str(), column)]).unwrap();
            assert_eq!(ours(&single), arrow_ipc(&single), "{}", field.name());
        }
    }

    #[test]
    fn dictionary_left_out() {
        let keys = DictionaryArray::<Int32Type>::from_iter(["a", "b", "a"]);
        let batch = RecordBatch::try_from_iter([("tags", Arc::new(keys) as ArrayRef)]).unwrap();
        assert!(encode(&batch).is_none());
    }
}
