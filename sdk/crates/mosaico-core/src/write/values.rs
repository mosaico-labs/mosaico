//! Records given as lists of values, when their type is known only at run time, and the Arrow
//! columns built from them.

use std::ops::Range;
use std::slice::Iter;
use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Float16Builder, Float32Builder, Float64Builder, Int8Builder,
    Int16Builder, Int32Builder, Int64Builder, StringBuilder, UInt8Builder, UInt16Builder,
    UInt32Builder, UInt64Builder,
};
use arrow_array::cast::AsArray;
use arrow_array::types::{
    Float16Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type,
    UInt16Type, UInt32Type, UInt64Type,
};
use arrow_array::{Array, ArrayRef, FixedSizeListArray, ListArray, StructArray};
use arrow_buffer::{ArrowNativeType, NullBufferBuilder, OffsetBuffer, ScalarBuffer};
use arrow_schema::{ArrowError, DataType, FieldRef, Fields};

use crate::error::{Error, Result};

#[doc(hidden)]
#[derive(Debug, Clone, PartialEq)]
pub enum RowValue {
    Null,
    Present,
    Len(usize),
    Items(ArrayRef),
    Bool(bool),
    Int(i64),
    UInt(u64),
    Float(f64),
    Str(Range<usize>),
    Bytes(Range<usize>),
    OwnedStr(Box<str>),
    OwnedBytes(Box<[u8]>),
}

const SPAN_MAX: usize = 1 << 10;
const KEPT_BYTES: usize = 1 << 16;
const KEPT_VALUES: usize = 1 << 12;

#[doc(hidden)]
#[derive(Debug, Default)]
pub struct Row {
    values: Vec<RowValue>,
    text: String,
    bytes: Vec<u8>,
}

impl Row {
    pub fn clear(&mut self) {
        if self.values.capacity() > KEPT_VALUES {
            self.values = Vec::new();
        } else {
            self.values.clear();
        }
        if self.text.capacity() > KEPT_BYTES {
            self.text = String::new();
        } else {
            self.text.clear();
        }
        if self.bytes.capacity() > KEPT_BYTES {
            self.bytes = Vec::new();
        } else {
            self.bytes.clear();
        }
    }

    pub fn push(&mut self, value: RowValue) {
        self.values.push(value);
    }

    pub fn push_str(&mut self, text: &str) {
        if text.len() > SPAN_MAX {
            self.values.push(RowValue::OwnedStr(text.into()));
            return;
        }
        let start = self.text.len();
        self.text.push_str(text);
        self.values.push(RowValue::Str(start..self.text.len()));
    }

    pub fn push_string(&mut self, text: String) {
        self.values.push(RowValue::OwnedStr(text.into_boxed_str()));
    }

    pub fn push_bytes(&mut self, bytes: &[u8]) {
        if bytes.len() > SPAN_MAX {
            self.values.push(RowValue::OwnedBytes(bytes.into()));
            return;
        }
        let start = self.bytes.len();
        self.bytes.extend_from_slice(bytes);
        self.values.push(RowValue::Bytes(start..self.bytes.len()));
    }

    pub fn push_vec(&mut self, bytes: Vec<u8>) {
        self.values
            .push(RowValue::OwnedBytes(bytes.into_boxed_slice()));
    }

    pub fn set(&mut self, at: usize, value: RowValue) {
        self.values[at] = value;
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.values.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }
}

pub(crate) struct RowColumns {
    slots: Vec<Slot>,
}

struct Slot {
    name: String,
    nullable: bool,
    null_size: usize,
    col: Col,
}

struct StructCol {
    fields: Fields,
    slots: Vec<Slot>,
    nulls: NullBufferBuilder,
}

struct ListCol {
    item: FieldRef,
    slot: Slot,
    offsets: Vec<i32>,
    overflow: bool,
    nulls: NullBufferBuilder,
}

struct FixedCol {
    item: FieldRef,
    size: usize,
    slot: Slot,
    nulls: NullBufferBuilder,
}

enum Col {
    Bool(BooleanBuilder),
    I8(Int8Builder),
    I16(Int16Builder),
    I32(Int32Builder),
    I64(Int64Builder),
    U8(UInt8Builder),
    U16(UInt16Builder),
    U32(UInt32Builder),
    U64(UInt64Builder),
    F16(Float16Builder),
    F32(Float32Builder),
    F64(Float64Builder),
    Utf8(StringBuilder),
    Binary(BinaryBuilder),
    Struct(Box<StructCol>),
    List(Box<ListCol>),
    Fixed(Box<FixedCol>),
}

struct Mismatch {
    path: Vec<String>,
    problem: String,
}

impl Mismatch {
    fn new(problem: impl Into<String>) -> Self {
        Self {
            path: Vec::new(),
            problem: problem.into(),
        }
    }

    fn within(mut self, name: &str) -> Self {
        self.path.push(name.to_owned());
        self
    }

    fn into_error(self) -> Error {
        if self.path.is_empty() {
            return Error::invalid_argument(format!("record {}", self.problem));
        }
        let path: Vec<&str> = self.path.iter().rev().map(String::as_str).collect();
        Error::invalid_argument(format!("field '{}' {}", path.join("."), self.problem))
    }
}

type Checked = std::result::Result<usize, Mismatch>;

impl RowColumns {
    pub(crate) fn new(fields: &Fields) -> Result<Self> {
        Ok(Self {
            slots: slots(fields)?,
        })
    }

    pub(crate) fn check(&self, row: &Row) -> Result<usize> {
        let mut it = row.values.iter();
        let size = check_slots(&self.slots, &mut it, row).map_err(Mismatch::into_error)?;
        if it.next().is_some() {
            return Err(Mismatch::new("has more values than the topic schema").into_error());
        }
        Ok(size)
    }

    pub(crate) fn append(&mut self, row: &Row) {
        let mut it = row.values.iter();
        for slot in &mut self.slots {
            slot.col.append(&mut it, row);
        }
    }

    pub(crate) fn finish(&mut self) -> std::result::Result<Vec<ArrayRef>, ArrowError> {
        finish_slots(&mut self.slots)
    }
}

fn finish_slots(slots: &mut [Slot]) -> std::result::Result<Vec<ArrayRef>, ArrowError> {
    let finished: Vec<_> = slots.iter_mut().map(|slot| slot.col.finish()).collect();
    finished.into_iter().collect()
}

fn slots(fields: &Fields) -> Result<Vec<Slot>> {
    fields.iter().map(slot).collect()
}

fn slot(field: &FieldRef) -> Result<Slot> {
    let col = col(field.data_type())
        .map_err(|e| Error::invalid_argument(format!("field '{}': {e}", field.name())))?;
    Ok(Slot {
        name: field.name().clone(),
        nullable: field.is_nullable(),
        null_size: col.null_size(),
        col,
    })
}

fn col(data_type: &DataType) -> std::result::Result<Col, String> {
    let nested = |item: &FieldRef| slot(item).map_err(|e| e.to_string());
    Ok(match data_type {
        DataType::Boolean => Col::Bool(BooleanBuilder::new()),
        DataType::Int8 => Col::I8(Int8Builder::new()),
        DataType::Int16 => Col::I16(Int16Builder::new()),
        DataType::Int32 => Col::I32(Int32Builder::new()),
        DataType::Int64 => Col::I64(Int64Builder::new()),
        DataType::UInt8 => Col::U8(UInt8Builder::new()),
        DataType::UInt16 => Col::U16(UInt16Builder::new()),
        DataType::UInt32 => Col::U32(UInt32Builder::new()),
        DataType::UInt64 => Col::U64(UInt64Builder::new()),
        DataType::Float16 => Col::F16(Float16Builder::new()),
        DataType::Float32 => Col::F32(Float32Builder::new()),
        DataType::Float64 => Col::F64(Float64Builder::new()),
        DataType::Utf8 => Col::Utf8(StringBuilder::new()),
        DataType::Binary => Col::Binary(BinaryBuilder::new()),
        DataType::Struct(fields) => Col::Struct(Box::new(StructCol {
            fields: fields.clone(),
            slots: slots(fields).map_err(|e| e.to_string())?,
            nulls: NullBufferBuilder::new(0),
        })),
        DataType::List(item) => Col::List(Box::new(ListCol {
            item: item.clone(),
            slot: nested(item)?,
            offsets: vec![0],
            overflow: false,
            nulls: NullBufferBuilder::new(0),
        })),
        DataType::FixedSizeList(item, size) => Col::Fixed(Box::new(FixedCol {
            item: item.clone(),
            size: usize::try_from(*size).map_err(|_| format!("negative list size {size}"))?,
            slot: nested(item)?,
            nulls: NullBufferBuilder::new(0),
        })),
        other => return Err(format!("type {other} is not supported for rows")),
    })
}

fn check_slots(slots: &[Slot], it: &mut Iter<'_, RowValue>, row: &Row) -> Checked {
    let mut size = 0;
    for slot in slots {
        size += slot.check(it, row).map_err(|e| e.within(&slot.name))?;
    }
    Ok(size)
}

fn fits<T: TryFrom<V>, V: Copy + std::fmt::Display>(value: V, width: usize, kind: &str) -> Checked {
    T::try_from(value)
        .map(|_| width)
        .map_err(|_| Mismatch::new(format!("value {value} does not fit {kind}")))
}

fn data_len(offsets: &[i32]) -> usize {
    (offsets[offsets.len() - 1] - offsets[0]).as_usize()
}

impl Slot {
    fn check(&self, it: &mut Iter<'_, RowValue>, row: &Row) -> Checked {
        let value = it
            .next()
            .ok_or_else(|| Mismatch::new("is missing from the record"))?;
        if matches!(value, RowValue::Null) {
            return if self.nullable {
                Ok(self.null_size)
            } else {
                Err(Mismatch::new("is required"))
            };
        }
        self.col.check(value, it, row)
    }

    fn check_items(&self, items: &ArrayRef) -> Checked {
        let size = self.col.items_size(items).ok_or_else(|| {
            Mismatch::new(format!(
                "cannot hold items of type {}, it is {}",
                items.data_type(),
                self.col.kind()
            ))
        })?;
        if !self.nullable && items.null_count() > 0 {
            return Err(Mismatch::new("is required"));
        }
        Ok(size)
    }
}

impl Col {
    fn null_size(&self) -> usize {
        match self {
            Col::Bool(_) | Col::I8(_) | Col::U8(_) => 1,
            Col::I16(_) | Col::U16(_) | Col::F16(_) => 2,
            Col::I32(_)
            | Col::U32(_)
            | Col::F32(_)
            | Col::Utf8(_)
            | Col::Binary(_)
            | Col::List(_) => 4,
            Col::I64(_) | Col::U64(_) | Col::F64(_) => 8,
            Col::Struct(s) => s
                .slots
                .iter()
                .fold(0, |size, slot| size.saturating_add(slot.null_size)),
            Col::Fixed(f) => f.size.saturating_mul(f.slot.null_size),
        }
    }

    fn check(&self, value: &RowValue, it: &mut Iter<'_, RowValue>, row: &Row) -> Checked {
        match (self, value) {
            (Col::Bool(_), RowValue::Bool(_)) => Ok(1),
            (Col::I8(_), RowValue::Int(v)) => fits::<i8, _>(*v, 1, "int8"),
            (Col::I16(_), RowValue::Int(v)) => fits::<i16, _>(*v, 2, "int16"),
            (Col::I32(_), RowValue::Int(v)) => fits::<i32, _>(*v, 4, "int32"),
            (Col::I64(_), RowValue::Int(_))
            | (Col::U64(_), RowValue::UInt(_))
            | (Col::F64(_), RowValue::Float(_)) => Ok(8),
            (Col::U8(_), RowValue::UInt(v)) => fits::<u8, _>(*v, 1, "uint8"),
            (Col::U16(_), RowValue::UInt(v)) => fits::<u16, _>(*v, 2, "uint16"),
            (Col::U32(_), RowValue::UInt(v)) => fits::<u32, _>(*v, 4, "uint32"),
            (Col::F16(_), RowValue::Float(_)) => Ok(2),
            (Col::F32(_), RowValue::Float(_)) => Ok(4),
            (Col::Utf8(_), RowValue::Str(range)) => row
                .text
                .get(range.clone())
                .map(|text| text.len() + 4)
                .ok_or_else(|| Mismatch::new("has a string that is not in the row")),
            (Col::Binary(_), RowValue::Bytes(range)) => row
                .bytes
                .get(range.clone())
                .map(|bytes| bytes.len() + 4)
                .ok_or_else(|| Mismatch::new("has bytes that are not in the row")),
            (Col::Utf8(_), RowValue::OwnedStr(text)) => Ok(text.len() + 4),
            (Col::Binary(_), RowValue::OwnedBytes(bytes)) => Ok(bytes.len() + 4),
            (Col::Struct(s), RowValue::Present) => check_slots(&s.slots, it, row),
            (Col::List(l), RowValue::Len(n)) => {
                i32::try_from(*n)
                    .map_err(|_| Mismatch::new(format!("has too many values ({n})")))?;
                let mut size = 4;
                for _ in 0..*n {
                    size += l.slot.check(it, row)?;
                }
                Ok(size)
            }
            (Col::Fixed(f), RowValue::Len(n)) => {
                if *n != f.size {
                    return Err(Mismatch::new(format!(
                        "has {n} values, expected {}",
                        f.size
                    )));
                }
                let mut size = 0;
                for _ in 0..*n {
                    size += f.slot.check(it, row)?;
                }
                Ok(size)
            }
            (Col::List(l), RowValue::Items(items)) => {
                i32::try_from(items.len())
                    .map_err(|_| Mismatch::new(format!("has too many values ({})", items.len())))?;
                Ok(4 + l.slot.check_items(items)?)
            }
            (Col::Fixed(f), RowValue::Items(items)) => {
                if items.len() != f.size {
                    return Err(Mismatch::new(format!(
                        "has {} values, expected {}",
                        items.len(),
                        f.size
                    )));
                }
                f.slot.check_items(items)
            }
            (col, value) => Err(Mismatch::new(format!(
                "cannot hold {}, it is {}",
                value.kind(),
                col.kind()
            ))),
        }
    }

    fn items_size(&self, items: &ArrayRef) -> Option<usize> {
        let width = match (self, items.data_type()) {
            (Col::Bool(_), DataType::Boolean)
            | (Col::I8(_), DataType::Int8)
            | (Col::U8(_), DataType::UInt8) => 1,
            (Col::I16(_), DataType::Int16)
            | (Col::U16(_), DataType::UInt16)
            | (Col::F16(_), DataType::Float16) => 2,
            (Col::I32(_), DataType::Int32)
            | (Col::U32(_), DataType::UInt32)
            | (Col::F32(_), DataType::Float32) => 4,
            (Col::I64(_), DataType::Int64)
            | (Col::U64(_), DataType::UInt64)
            | (Col::F64(_), DataType::Float64) => 8,
            (Col::Utf8(_), DataType::Utf8) => {
                return Some(data_len(items.as_string::<i32>().value_offsets()) + 4 * items.len());
            }
            (Col::Binary(_), DataType::Binary) => {
                return Some(data_len(items.as_binary::<i32>().value_offsets()) + 4 * items.len());
            }
            _ => return None,
        };
        Some(width * items.len())
    }

    fn extend(&mut self, items: &ArrayRef) {
        match self {
            Col::Bool(b) => b.append_array(items.as_boolean()),
            Col::I8(b) => b.append_array(items.as_primitive::<Int8Type>()),
            Col::I16(b) => b.append_array(items.as_primitive::<Int16Type>()),
            Col::I32(b) => b.append_array(items.as_primitive::<Int32Type>()),
            Col::I64(b) => b.append_array(items.as_primitive::<Int64Type>()),
            Col::U8(b) => b.append_array(items.as_primitive::<UInt8Type>()),
            Col::U16(b) => b.append_array(items.as_primitive::<UInt16Type>()),
            Col::U32(b) => b.append_array(items.as_primitive::<UInt32Type>()),
            Col::U64(b) => b.append_array(items.as_primitive::<UInt64Type>()),
            Col::F16(b) => b.append_array(items.as_primitive::<Float16Type>()),
            Col::F32(b) => b.append_array(items.as_primitive::<Float32Type>()),
            Col::F64(b) => b.append_array(items.as_primitive::<Float64Type>()),
            Col::Utf8(b) => b
                .append_array(items.as_string::<i32>())
                .expect("byte array offset overflow"),
            Col::Binary(b) => b
                .append_array(items.as_binary::<i32>())
                .expect("byte array offset overflow"),
            _ => unreachable!("items are checked before they are appended"),
        }
    }

    fn kind(&self) -> &'static str {
        match self {
            Col::Bool(_) => "a bool",
            Col::I8(_) | Col::I16(_) | Col::I32(_) | Col::I64(_) => "an integer",
            Col::U8(_) | Col::U16(_) | Col::U32(_) | Col::U64(_) => "an unsigned integer",
            Col::F16(_) | Col::F32(_) | Col::F64(_) => "a float",
            Col::Utf8(_) => "a string",
            Col::Binary(_) => "bytes",
            Col::Struct(_) => "a struct",
            Col::List(_) | Col::Fixed(_) => "a list",
        }
    }

    fn append_null(&mut self) {
        match self {
            Col::Bool(b) => b.append_null(),
            Col::I8(b) => b.append_null(),
            Col::I16(b) => b.append_null(),
            Col::I32(b) => b.append_null(),
            Col::I64(b) => b.append_null(),
            Col::U8(b) => b.append_null(),
            Col::U16(b) => b.append_null(),
            Col::U32(b) => b.append_null(),
            Col::U64(b) => b.append_null(),
            Col::F16(b) => b.append_null(),
            Col::F32(b) => b.append_null(),
            Col::F64(b) => b.append_null(),
            Col::Utf8(b) => b.append_null(),
            Col::Binary(b) => b.append_null(),
            Col::Struct(s) => {
                s.nulls.append_null();
                for slot in &mut s.slots {
                    slot.col.append_null();
                }
            }
            Col::List(l) => {
                l.nulls.append_null();
                let last = l.offsets.last().copied().unwrap_or(0);
                l.offsets.push(last);
            }
            Col::Fixed(f) => {
                f.nulls.append_null();
                for _ in 0..f.size {
                    f.slot.col.append_null();
                }
            }
        }
    }

    #[allow(
        clippy::cast_possible_truncation,
        reason = "check has verified that every integer fits its column, and a float is narrowed to float32 on purpose"
    )]
    fn append(&mut self, it: &mut Iter<'_, RowValue>, row: &Row) {
        let Some(value) = it.next() else {
            return;
        };
        match (self, value) {
            (col, RowValue::Null) => col.append_null(),
            (Col::Bool(b), RowValue::Bool(v)) => b.append_value(*v),
            (Col::I8(b), RowValue::Int(v)) => b.append_value(*v as i8),
            (Col::I16(b), RowValue::Int(v)) => b.append_value(*v as i16),
            (Col::I32(b), RowValue::Int(v)) => b.append_value(*v as i32),
            (Col::I64(b), RowValue::Int(v)) => b.append_value(*v),
            (Col::U8(b), RowValue::UInt(v)) => b.append_value(*v as u8),
            (Col::U16(b), RowValue::UInt(v)) => b.append_value(*v as u16),
            (Col::U32(b), RowValue::UInt(v)) => b.append_value(*v as u32),
            (Col::U64(b), RowValue::UInt(v)) => b.append_value(*v),
            (Col::F16(b), RowValue::Float(v)) => b.append_value(half::f16::from_f64(*v)),
            (Col::F32(b), RowValue::Float(v)) => b.append_value(*v as f32),
            (Col::F64(b), RowValue::Float(v)) => b.append_value(*v),
            (Col::Utf8(b), RowValue::Str(range)) => b.append_value(&row.text[range.clone()]),
            (Col::Binary(b), RowValue::Bytes(range)) => b.append_value(&row.bytes[range.clone()]),
            (Col::Utf8(b), RowValue::OwnedStr(text)) => b.append_value(text),
            (Col::Binary(b), RowValue::OwnedBytes(bytes)) => b.append_value(bytes),
            (Col::Struct(s), RowValue::Present) => {
                s.nulls.append_non_null();
                for slot in &mut s.slots {
                    slot.col.append(it, row);
                }
            }
            (Col::List(l), RowValue::Len(n)) => {
                for _ in 0..*n {
                    l.slot.col.append(it, row);
                }
                l.push_offset(*n);
            }
            (Col::Fixed(f), RowValue::Len(n)) => {
                for _ in 0..*n {
                    f.slot.col.append(it, row);
                }
                f.nulls.append_non_null();
            }
            (Col::List(l), RowValue::Items(items)) => {
                l.slot.col.extend(items);
                l.push_offset(items.len());
            }
            (Col::Fixed(f), RowValue::Items(items)) => {
                f.slot.col.extend(items);
                f.nulls.append_non_null();
            }
            _ => unreachable!("rows are checked before they are appended"),
        }
    }

    fn finish(&mut self) -> std::result::Result<ArrayRef, ArrowError> {
        Ok(match self {
            Col::Bool(b) => Arc::new(b.finish()),
            Col::I8(b) => Arc::new(b.finish()),
            Col::I16(b) => Arc::new(b.finish()),
            Col::I32(b) => Arc::new(b.finish()),
            Col::I64(b) => Arc::new(b.finish()),
            Col::U8(b) => Arc::new(b.finish()),
            Col::U16(b) => Arc::new(b.finish()),
            Col::U32(b) => Arc::new(b.finish()),
            Col::U64(b) => Arc::new(b.finish()),
            Col::F16(b) => Arc::new(b.finish()),
            Col::F32(b) => Arc::new(b.finish()),
            Col::F64(b) => Arc::new(b.finish()),
            Col::Utf8(b) => Arc::new(b.finish()),
            Col::Binary(b) => Arc::new(b.finish()),
            Col::Struct(s) => {
                let len = s.nulls.len();
                let nulls = s.nulls.finish();
                let columns = finish_slots(&mut s.slots)?;
                Arc::new(StructArray::try_new_with_length(
                    s.fields.clone(),
                    columns,
                    nulls,
                    len,
                )?)
            }
            Col::List(l) => {
                let nulls = l.nulls.finish();
                let offsets = std::mem::replace(&mut l.offsets, vec![0]);
                let overflow = std::mem::take(&mut l.overflow);
                let values = l.slot.col.finish()?;
                if overflow {
                    return Err(ArrowError::InvalidArgumentError(format!(
                        "list '{}' holds more than {} values",
                        l.item.name(),
                        i32::MAX
                    )));
                }
                let offsets = OffsetBuffer::new(ScalarBuffer::from(offsets));
                Arc::new(ListArray::try_new(l.item.clone(), offsets, values, nulls)?)
            }
            Col::Fixed(f) => {
                let len = f.nulls.len();
                let nulls = f.nulls.finish();
                let values = f.slot.col.finish()?;
                let size = i32::try_from(f.size)
                    .map_err(|_| ArrowError::InvalidArgumentError("list size".into()))?;
                Arc::new(FixedSizeListArray::try_new_with_length(
                    f.item.clone(),
                    size,
                    values,
                    nulls,
                    len,
                )?)
            }
        })
    }
}

impl ListCol {
    fn push_offset(&mut self, n: usize) {
        let last = self.offsets.last().copied().unwrap_or(0);
        let next = i32::try_from(n).ok().and_then(|n| last.checked_add(n));
        self.overflow |= next.is_none();
        self.offsets.push(next.unwrap_or(last));
        self.nulls.append_non_null();
    }
}

impl RowValue {
    fn kind(&self) -> &'static str {
        match self {
            RowValue::Null => "a null",
            RowValue::Present => "a struct",
            RowValue::Len(_) | RowValue::Items(_) => "a list",
            RowValue::Bool(_) => "a bool",
            RowValue::Int(_) => "an integer",
            RowValue::UInt(_) => "an unsigned integer",
            RowValue::Float(_) => "a float",
            RowValue::Str(_) | RowValue::OwnedStr(_) => "a string",
            RowValue::Bytes(_) | RowValue::OwnedBytes(_) => "bytes",
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::RecordBatch;
    use arrow_schema::{Field, Schema};

    use super::*;

    fn point() -> DataType {
        DataType::Struct(Fields::from(vec![
            Field::new("x", DataType::Float64, false),
            Field::new("label", DataType::Utf8, true),
        ]))
    }

    fn fields() -> Fields {
        Fields::from(vec![
            Field::new("count", DataType::Int16, false),
            Field::new("point", point(), true),
            Field::new_list("tags", Field::new("item", DataType::Utf8, false), true),
            Field::new(
                "fixed",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float64, true)), 2),
                true,
            ),
        ])
    }

    fn row(count: i64, point: Option<(f64, &str)>) -> Row {
        let mut row = Row::default();
        row.push(RowValue::Int(count));
        match point {
            Some((x, label)) => {
                row.push(RowValue::Present);
                row.push(RowValue::Float(x));
                row.push_str(label);
            }
            None => row.push(RowValue::Null),
        }
        row.push(RowValue::Len(1));
        row.push_str("a");
        row.push(RowValue::Len(2));
        row.push(RowValue::Float(1.0));
        row.push(RowValue::Null);
        row
    }

    fn of(values: Vec<RowValue>) -> Row {
        Row {
            values,
            ..Row::default()
        }
    }

    fn batch(columns: &mut RowColumns) -> RecordBatch {
        let schema = Arc::new(Schema::new(fields()));
        RecordBatch::try_new(schema, columns.finish().unwrap()).unwrap()
    }

    #[test]
    fn rows_build_columns() {
        let mut columns = RowColumns::new(&fields()).unwrap();
        for values in [row(3, Some((1.5, "p"))), row(4, None)] {
            assert!(columns.check(&values).unwrap() > 0);
            columns.append(&values);
        }
        let batch = batch(&mut columns);
        batch.column(1).to_data().validate_full().unwrap();
        assert_eq!(
            batch.column(0).as_primitive::<Int16Type>().values(),
            &[3, 4]
        );
        let point = batch.column(1).as_struct();
        assert!(point.is_valid(0) && point.is_null(1));
        assert_eq!(point.column(0).as_primitive::<Float64Type>().value(0), 1.5);
        assert_eq!(batch.column(2).as_list::<i32>().value_length(1), 1);
        assert_eq!(
            batch.column(3).as_fixed_size_list().values().null_count(),
            2
        );
    }

    #[test]
    fn rows_checked_first() {
        let columns = RowColumns::new(&fields()).unwrap();
        let mut required = row(1, None);
        required.values[0] = RowValue::Null;
        let message = columns.check(&required).unwrap_err().to_string();
        assert!(message.contains("field 'count' is required"), "{message}");
        let mut nested = row(1, Some((1.0, "p")));
        nested.values[2] = RowValue::Null;
        let message = columns.check(&nested).unwrap_err().to_string();
        assert!(message.contains("field 'point.x' is required"), "{message}");
        let message = columns.check(&row(70_000, None)).unwrap_err().to_string();
        assert!(message.contains("does not fit int16"), "{message}");
        let mut short = row(1, None);
        short.values.pop();
        assert!(columns.check(&short).is_err());
        let mut long = row(1, None);
        long.push(RowValue::Null);
        assert!(columns.check(&long).is_err());
    }

    #[test]
    fn rows_take_items() {
        let fields = Fields::from(vec![
            Field::new_list("xs", Field::new("item", DataType::Float64, false), true),
            Field::new(
                "pair",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Int16, true)), 2),
                true,
            ),
        ]);
        let mut columns = RowColumns::new(&fields).unwrap();
        let xs: ArrayRef = Arc::new(arrow_array::Float64Array::from(vec![1.0, 2.0, 3.0]));
        let pair: ArrayRef = Arc::new(arrow_array::Int16Array::from(vec![Some(4), None]));
        let values = of(vec![RowValue::Items(xs), RowValue::Items(pair.clone())]);
        assert_eq!(columns.check(&values).unwrap(), 4 + 24 + 4);
        columns.append(&values);
        let mixed = of(vec![RowValue::Len(1), RowValue::Float(9.0), RowValue::Null]);
        columns.check(&mixed).unwrap();
        columns.append(&mixed);
        let arrays = columns.finish().unwrap();
        let xs = arrays[0].as_list::<i32>();
        assert_eq!(xs.value_offsets(), &[0, 3, 4]);
        assert_eq!(
            xs.values().as_primitive::<Float64Type>().values(),
            &[1.0, 2.0, 3.0, 9.0]
        );
        assert_eq!(arrays[1].as_fixed_size_list().values().null_count(), 3);
        let wrong: ArrayRef = Arc::new(arrow_array::Float32Array::from(vec![1.0]));
        let message = columns
            .check(&of(vec![RowValue::Items(wrong), RowValue::Null]))
            .unwrap_err()
            .to_string();
        assert!(
            message.contains("cannot hold items of type Float32"),
            "{message}"
        );
        let nulls: ArrayRef = Arc::new(arrow_array::Float64Array::from(vec![None]));
        assert!(
            columns
                .check(&of(vec![RowValue::Items(nulls), RowValue::Null]))
                .is_err()
        );
        let short = of(vec![RowValue::Null, RowValue::Items(pair.slice(0, 1))]);
        assert!(columns.check(&short).is_err());
        let tags = Fields::from(vec![Field::new_list(
            "tags",
            Field::new("item", DataType::Utf8, true),
            false,
        )]);
        let mut columns = RowColumns::new(&tags).unwrap();
        let items: ArrayRef = Arc::new(arrow_array::StringArray::from(vec![Some("ab"), None]));
        let values = of(vec![RowValue::Items(items)]);
        assert_eq!(columns.check(&values).unwrap(), 4 + 2 + 8);
        columns.append(&values);
        let arrays = columns.finish().unwrap();
        let tags = arrays[0].as_list::<i32>().values().as_string::<i32>();
        assert_eq!(tags.iter().collect::<Vec<_>>(), vec![Some("ab"), None]);
    }

    #[test]
    fn sliced_items_sized() {
        let fields = Fields::from(vec![
            Field::new_list("tags", Field::new("item", DataType::Utf8, false), false),
            Field::new_list("blobs", Field::new("item", DataType::Binary, false), false),
        ]);
        let mut columns = RowColumns::new(&fields).unwrap();
        let long = "x".repeat(1000);
        let tags: ArrayRef = Arc::new(arrow_array::StringArray::from(vec![
            long.as_str(),
            "ab",
            "c",
        ]));
        let blobs: ArrayRef = Arc::new(arrow_array::BinaryArray::from(vec![
            b"de".as_slice(),
            b"f".as_slice(),
            long.as_bytes(),
        ]));
        let values = of(vec![
            RowValue::Items(tags.slice(1, 2)),
            RowValue::Items(blobs.slice(0, 2)),
        ]);
        assert_eq!(columns.check(&values).unwrap(), (4 + 3 + 8) + (4 + 3 + 8));
        columns.append(&values);
        let arrays = columns.finish().unwrap();
        let tags = arrays[0].as_list::<i32>().values().as_string::<i32>();
        assert_eq!(tags.iter().collect::<Vec<_>>(), vec![Some("ab"), Some("c")]);
        let blobs = arrays[1].as_list::<i32>().values().as_binary::<i32>();
        assert_eq!(
            blobs.iter().collect::<Vec<_>>(),
            vec![Some(b"de".as_slice()), Some(b"f".as_slice())]
        );
    }

    #[test]
    fn zero_size_columns() {
        let item = Arc::new(Field::new("item", DataType::Int64, true));
        let fields = Fields::from(vec![
            Field::new("e", DataType::FixedSizeList(item.clone(), 0), false),
            Field::new("n", DataType::FixedSizeList(item, 0), true),
            Field::new("s", DataType::Struct(Fields::empty()), true),
        ]);
        let mut columns = RowColumns::new(&fields).unwrap();
        for values in [
            vec![RowValue::Len(0), RowValue::Null, RowValue::Present],
            vec![RowValue::Len(0), RowValue::Len(0), RowValue::Null],
            vec![RowValue::Len(0), RowValue::Len(0), RowValue::Present],
        ] {
            let values = of(values);
            columns.check(&values).unwrap();
            columns.append(&values);
        }
        let arrays = columns.finish().unwrap();
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();
        assert_eq!(batch.num_rows(), 3);
        assert_eq!(batch.column(1).null_count(), 1);
        assert_eq!(batch.column(2).null_count(), 1);
    }

    #[test]
    fn null_sizes_counted() {
        let fields = Fields::from(vec![
            Field::new("x", DataType::Float64, true),
            Field::new(
                "fixed",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 3),
                true,
            ),
            Field::new("point", point(), true),
            Field::new_list("tags", Field::new("item", DataType::Utf8, true), true),
            Field::new("flag", DataType::Boolean, true),
        ]);
        let columns = RowColumns::new(&fields).unwrap();
        let size = columns.check(&of(vec![RowValue::Null; 5])).unwrap();
        assert_eq!(size, 8 + 12 + 12 + 4 + 1);
    }

    #[test]
    fn reused_row_encodes() {
        let mut columns = RowColumns::new(&fields()).unwrap();
        let mut row = Row::default();
        for (count, label) in [(1, "first label"), (2, "é"), (3, "")] {
            row.clear();
            row.push(RowValue::Int(count));
            row.push(RowValue::Present);
            row.push(RowValue::Float(0.5));
            row.push_str(label);
            row.push(RowValue::Len(2));
            row.push_str("t");
            row.push_str(label);
            row.push(RowValue::Null);
            columns.check(&row).unwrap();
            columns.append(&row);
        }
        let batch = batch(&mut columns);
        let labels = batch.column(1).as_struct().column(1).as_string::<i32>();
        assert_eq!(
            labels.iter().collect::<Vec<_>>(),
            vec![Some("first label"), Some("é"), Some("")]
        );
        let tags = batch.column(2).as_list::<i32>();
        let tags = tags.values().as_string::<i32>();
        assert_eq!(
            tags.iter().collect::<Vec<_>>(),
            vec![
                Some("t"),
                Some("first label"),
                Some("t"),
                Some("é"),
                Some("t"),
                Some("")
            ]
        );
    }

    #[test]
    fn row_spans_checked() {
        let fields = Fields::from(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("b", DataType::Binary, false),
        ]);
        let columns = RowColumns::new(&fields).unwrap();
        let mut row = Row::default();
        row.push_str("é");
        row.push_bytes(b"ab");
        assert_eq!(columns.check(&row).unwrap(), 2 + 4 + 2 + 4);
        row.values[0] = RowValue::Str(0..1);
        let message = columns.check(&row).unwrap_err().to_string();
        assert!(message.contains("field 's' has a string"), "{message}");
        row.values[0] = RowValue::Str(0..2);
        row.values[1] = RowValue::Bytes(1..3);
        let message = columns.check(&row).unwrap_err().to_string();
        assert!(message.contains("field 'b' has bytes"), "{message}");
    }

    #[test]
    fn large_values_owned() {
        let fields = Fields::from(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("b", DataType::Binary, false),
            Field::new("t", DataType::Utf8, false),
            Field::new("v", DataType::Binary, false),
        ]);
        let mut columns = RowColumns::new(&fields).unwrap();
        let text = "é".repeat(SPAN_MAX);
        let bytes = vec![7; SPAN_MAX + 1];
        let mut row = Row::default();
        row.push_str(&text);
        row.push_bytes(&bytes);
        row.push_string("t".to_owned());
        row.push_vec(b"v".to_vec());
        assert!(matches!(row.values[0], RowValue::OwnedStr(_)));
        assert!(matches!(row.values[1], RowValue::OwnedBytes(_)));
        assert_eq!((row.text.capacity(), row.bytes.capacity()), (0, 0));
        let size = columns.check(&row).unwrap();
        assert_eq!(size, text.len() + bytes.len() + 1 + 1 + 16);
        columns.append(&row);
        let arrays = columns.finish().unwrap();
        assert_eq!(arrays[0].as_string::<i32>().value(0), text);
        assert_eq!(arrays[1].as_binary::<i32>().value(0), bytes);
        assert_eq!(arrays[2].as_string::<i32>().value(0), "t");
        assert_eq!(arrays[3].as_binary::<i32>().value(0), b"v");
    }

    #[test]
    fn row_clear_frees_large() {
        let mut row = Row::default();
        row.push_str("small");
        row.push_bytes(&[0; 16]);
        row.clear();
        assert!(row.is_empty());
        assert!(row.text.capacity() >= 5 && row.bytes.capacity() >= 16);
        for _ in 0..=KEPT_BYTES / SPAN_MAX {
            row.push_str(&"x".repeat(SPAN_MAX));
            row.push_bytes(&[0; SPAN_MAX]);
        }
        for _ in 0..=KEPT_VALUES {
            row.push(RowValue::Null);
        }
        row.clear();
        assert_eq!(
            (
                row.text.capacity(),
                row.bytes.capacity(),
                row.values.capacity()
            ),
            (0, 0, 0)
        );
    }

    #[test]
    fn unsupported_type_refused() {
        let fields = Fields::from(vec![Field::new("t", DataType::Date32, true)]);
        assert!(RowColumns::new(&fields).is_err());
    }
}
