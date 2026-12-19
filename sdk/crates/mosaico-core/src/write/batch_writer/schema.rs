//! Adapts the types of the pushed columns to the schema of the topic, and finds the nulls in the
//! fields that cannot have them.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, OffsetSizeTrait};
use arrow_buffer::{BooleanBufferBuilder, NullBuffer, OffsetBuffer};
use arrow_data::ArrayData;
use arrow_schema::{DataType, Field, FieldRef, Schema, SchemaRef};

use crate::error::{Error, Result};

pub(super) fn unmasked_nulls(
    array: &dyn Array,
    field: &Field,
    mask: Option<&NullBuffer>,
) -> Option<String> {
    let path = |child: String| format!("{}.{child}", field.name());
    let nulls = array.logical_nulls();
    if !field.is_nullable()
        && let Some(nulls) = &nulls
    {
        let masked = mask.map_or(0, NullBuffer::null_count);
        let combined = NullBuffer::union(mask, Some(nulls)).map_or(0, |n| n.null_count());
        if combined > masked {
            return Some(field.name().clone());
        }
    }
    if !has_required(field.data_type()) {
        return None;
    }
    let mask = NullBuffer::union(mask, nulls.as_ref());
    let mask = mask.as_ref();
    match field.data_type() {
        DataType::Struct(fields) => fields
            .iter()
            .zip(array.as_struct().columns())
            .find_map(|(field, column)| unmasked_nulls(column.as_ref(), field, mask))
            .map(path),
        DataType::List(item) => {
            let list = array.as_list::<i32>();
            let values = list.values();
            let mask = spread(list.offsets(), mask, values.len());
            unmasked_nulls(values.as_ref(), item, Some(&mask)).map(path)
        }
        DataType::LargeList(item) => {
            let list = array.as_list::<i64>();
            let values = list.values();
            let mask = spread(list.offsets(), mask, values.len());
            unmasked_nulls(values.as_ref(), item, Some(&mask)).map(path)
        }
        DataType::Map(entries, _) => {
            let map = array.as_map();
            let values = map.entries();
            let mask = spread(map.offsets(), mask, values.len());
            unmasked_nulls(values, entries, Some(&mask)).map(path)
        }
        DataType::FixedSizeList(item, size) => {
            let values = array.as_fixed_size_list().values();
            let size = usize::try_from(*size).unwrap_or(0);
            let mask = mask.map(|mask| mask.expand(size));
            unmasked_nulls(values.as_ref(), item, mask.as_ref()).map(path)
        }
        _ => None,
    }
}

fn spread<O: OffsetSizeTrait>(
    offsets: &OffsetBuffer<O>,
    mask: Option<&NullBuffer>,
    len: usize,
) -> NullBuffer {
    let mut valid = BooleanBufferBuilder::new(len);
    valid.append_n(offsets[0].as_usize(), false);
    for (row, range) in offsets.windows(2).enumerate() {
        let valid_row = mask.is_none_or(|mask| mask.is_valid(row));
        valid.append_n(range[1].as_usize() - range[0].as_usize(), valid_row);
    }
    valid.append_n(len.saturating_sub(valid.len()), false);
    NullBuffer::new(valid.finish())
}

fn has_required(data_type: &DataType) -> bool {
    let required = |field: &FieldRef| !field.is_nullable() || has_required(field.data_type());
    match data_type {
        DataType::Struct(fields) => fields.iter().any(required),
        DataType::List(item)
        | DataType::LargeList(item)
        | DataType::FixedSizeList(item, _)
        | DataType::Map(item, _) => required(item),
        _ => false,
    }
}

pub(crate) fn plain_schema(schema: &Schema) -> SchemaRef {
    let fields: Vec<FieldRef> = schema.fields().iter().map(plain_field).collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

fn plain_field(field: &FieldRef) -> FieldRef {
    Arc::new(Field::clone(field).with_data_type(plain_type(field.data_type())))
}

fn plain_type(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Utf8View => DataType::Utf8,
        DataType::BinaryView => DataType::Binary,
        DataType::List(field) => DataType::List(plain_field(field)),
        DataType::LargeList(field) => DataType::LargeList(plain_field(field)),
        DataType::FixedSizeList(field, size) => DataType::FixedSizeList(plain_field(field), *size),
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(plain_field).collect()),
        DataType::Map(field, sorted) => DataType::Map(plain_field(field), *sorted),
        DataType::Dictionary(key, value) => {
            DataType::Dictionary(key.clone(), Box::new(plain_type(value)))
        }
        other => other.clone(),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Conversion {
    None,
    Relabel,
    Cast,
}

pub(crate) struct Layout {
    schema: SchemaRef,
    shapes: Vec<DataType>,
}

impl Layout {
    pub(super) fn new(schema: &Schema) -> Self {
        let schema = plain_schema(schema);
        let shapes = schema
            .fields()
            .iter()
            .map(|field| shape(field.data_type()))
            .collect();
        Self { schema, shapes }
    }

    pub(crate) fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub(crate) fn check(&self, schema: &Schema) -> Result<Conversion> {
        let fields = self.schema.fields();
        if schema.fields().len() != fields.len() {
            return Err(Error::schema(format!(
                "got {} columns, the topic schema has {}",
                schema.fields().len(),
                fields.len()
            )));
        }
        let mut conversion = Conversion::None;
        for ((actual, expected), expected_shape) in
            schema.fields().iter().zip(fields).zip(&self.shapes)
        {
            if actual.name() != expected.name() || shape(actual.data_type()) != *expected_shape {
                return Err(Error::schema(format!(
                    "column '{}' ({}) does not match topic column '{}' ({})",
                    actual.name(),
                    actual.data_type(),
                    expected.name(),
                    expected.data_type()
                )));
            }
            if actual.data_type() == expected.data_type() {
                continue;
            }
            if shape_of(actual.data_type(), false) == shape_of(expected.data_type(), false) {
                conversion = conversion.max(Conversion::Relabel);
            } else {
                conversion = Conversion::Cast;
            }
        }
        Ok(conversion)
    }
}

pub(super) fn relabel(data: ArrayData, expected: &DataType) -> Option<ArrayData> {
    if !data.data_type().equals_datatype(expected) {
        return None;
    }
    let children: Option<Vec<_>> = match expected {
        DataType::Struct(fields) => data
            .child_data()
            .iter()
            .zip(fields)
            .map(|(child, field)| relabel(child.clone(), field.data_type()))
            .collect(),
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => data
            .child_data()
            .iter()
            .map(|child| relabel(child.clone(), field.data_type()))
            .collect(),
        DataType::Dictionary(_, value) => data
            .child_data()
            .iter()
            .map(|child| relabel(child.clone(), value))
            .collect(),
        _ => return (data.data_type() == expected).then_some(data),
    };
    let data = data
        .into_builder()
        .data_type(expected.clone())
        .child_data(children?);
    // SAFETY: the two types differ only in metadata and field names, so they have the same layout
    // and the same nullable fields, and every child now has the type that `expected` gives it.
    Some(unsafe { data.build_unchecked() })
}

fn shape(data_type: &DataType) -> DataType {
    shape_of(data_type, true)
}

fn shape_of(data_type: &DataType, plain_views: bool) -> DataType {
    let item = |field: &FieldRef| {
        Arc::new(Field::new(
            "item",
            shape_of(field.data_type(), plain_views),
            field.is_nullable(),
        ))
    };
    let named = |field: &FieldRef| {
        Arc::new(Field::new(
            field.name(),
            shape_of(field.data_type(), plain_views),
            field.is_nullable(),
        ))
    };
    match data_type {
        DataType::Utf8View if plain_views => DataType::Utf8,
        DataType::BinaryView if plain_views => DataType::Binary,
        DataType::List(field) => DataType::List(item(field)),
        DataType::LargeList(field) => DataType::LargeList(item(field)),
        DataType::FixedSizeList(field, size) => DataType::FixedSizeList(item(field), *size),
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(named).collect()),
        DataType::Map(field, sorted) => DataType::Map(named(field), *sorted),
        DataType::Dictionary(key, value) => {
            DataType::Dictionary(key.clone(), Box::new(shape_of(value, plain_views)))
        }
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {

    use arrow_array::{
        ArrayRef, FixedSizeListArray, Float64Array, Int64Array, ListArray, RecordBatch,
        StructArray, new_null_array,
    };
    use arrow_schema::{DataType, Field, Fields};

    use super::*;

    #[test]
    fn relabel_without_copy() {
        let plain = Field::new("x", DataType::Float64, true);
        let described = plain.clone().with_metadata(
            [("description".to_owned(), "x".to_owned())]
                .into_iter()
                .collect(),
        );
        let actual = DataType::Struct(Fields::from(vec![plain]));
        let expected = DataType::Struct(Fields::from(vec![described]));
        assert_ne!(actual, expected);
        assert_eq!(shape_of(&actual, false), shape_of(&expected, false));
        let values = Float64Array::from(vec![1.0, 2.0]);
        let data = StructArray::new(
            match &actual {
                DataType::Struct(fields) => fields.clone(),
                _ => unreachable!(),
            },
            vec![Arc::new(values) as ArrayRef],
            None,
        )
        .into_data();
        let pointer = data.child_data()[0].buffers()[0].as_ptr();
        let relabelled = relabel(data, &expected).unwrap();
        assert_eq!(relabelled.data_type(), &expected);
        assert_eq!(relabelled.child_data()[0].buffers()[0].as_ptr(), pointer);
        let views = DataType::Utf8View;
        assert_ne!(shape_of(&views, false), shape_of(&DataType::Utf8, false));
    }

    #[test]
    fn relabel_checks_children() {
        let schema = |nullable| {
            let x = Field::new("x", DataType::Float64, nullable);
            let pose = DataType::Struct(Fields::from(vec![x]));
            Arc::new(Schema::new(vec![Field::new("pose", pose, true)]))
        };
        let column = new_null_array(schema(false).field(0).data_type(), 1);
        let batch = RecordBatch::try_new(schema(false), vec![column]).unwrap();
        let array = StructArray::from(batch.with_schema(schema(true)).unwrap());
        let expected = array.data_type().clone();
        assert!(relabel(array.into_data(), &expected).is_none());
    }

    fn pose(x: Vec<Option<f64>>, valid: Option<Vec<bool>>) -> (StructArray, Field) {
        let fields = |nullable| Fields::from(vec![Field::new("x", DataType::Float64, nullable)]);
        let x: ArrayRef = Arc::new(Float64Array::from(x));
        let array = StructArray::new(fields(true), vec![x], valid.map(NullBuffer::from));
        (
            array,
            Field::new("pose", DataType::Struct(fields(false)), true),
        )
    }

    #[test]
    fn null_in_required_child() {
        let (array, field) = pose(vec![Some(1.0), None], None);
        assert_eq!(
            unmasked_nulls(&array, &field, None),
            Some("pose.x".to_owned())
        );
    }

    #[test]
    fn null_under_null_parent() {
        let (array, field) = pose(vec![Some(1.0), None], Some(vec![true, false]));
        assert_eq!(unmasked_nulls(&array, &field, None), None);
    }

    fn items(valid: Option<Vec<bool>>) -> (ArrayRef, Field) {
        let item = |nullable| Arc::new(Field::new("item", DataType::Int64, nullable));
        let values = Arc::new(Int64Array::from(vec![Some(1), Some(2), None]));
        let offsets = OffsetBuffer::from_lengths([2, 1]);
        let array = ListArray::new(item(true), offsets, values, valid.map(NullBuffer::from));
        (
            Arc::new(array),
            Field::new("list", DataType::List(item(false)), true),
        )
    }

    #[test]
    fn null_item_in_list() {
        let (array, field) = items(None);
        assert_eq!(
            unmasked_nulls(array.as_ref(), &field, None),
            Some("list.item".to_owned())
        );
        assert_eq!(
            unmasked_nulls(array.slice(0, 1).as_ref(), &field, None),
            None
        );
    }

    #[test]
    fn null_item_in_null_list() {
        let (array, field) = items(Some(vec![true, false]));
        assert_eq!(unmasked_nulls(array.as_ref(), &field, None), None);
    }

    fn fixed(valid: Option<Vec<bool>>) -> (ArrayRef, Field) {
        let item = |nullable| Arc::new(Field::new("item", DataType::Int64, nullable));
        let values = Int64Array::from(vec![Some(1), Some(2), None, Some(4), Some(5), Some(6)]);
        let nulls = valid.map(NullBuffer::from);
        let array = FixedSizeListArray::new(item(true), 2, Arc::new(values), nulls);
        (
            Arc::new(array),
            Field::new("fixed", DataType::FixedSizeList(item(false), 2), true),
        )
    }

    #[test]
    fn null_item_in_fixed_list() {
        let (array, field) = fixed(None);
        let found = |array: ArrayRef| unmasked_nulls(array.as_ref(), &field, None);
        assert_eq!(found(array.clone()), Some("fixed.item".to_owned()));
        assert_eq!(found(array.slice(0, 1)), None);
        assert_eq!(found(array.slice(1, 2)), Some("fixed.item".to_owned()));
        assert_eq!(found(array.slice(2, 1)), None);
        let (array, field) = fixed(Some(vec![true, false, true]));
        assert_eq!(unmasked_nulls(array.as_ref(), &field, None), None);
        let (array, field) = fixed(Some(vec![false, true, true]));
        assert_eq!(
            unmasked_nulls(array.slice(1, 2).as_ref(), &field, None),
            Some("fixed.item".to_owned())
        );
    }

    #[test]
    fn nulls_in_required_column() {
        let array = Int64Array::from(vec![Some(1), None]);
        let field = Field::new("v", DataType::Int64, false);
        assert_eq!(unmasked_nulls(&array, &field, None), Some("v".to_owned()));
        let field = Field::new("v", DataType::Int64, true);
        assert_eq!(unmasked_nulls(&array, &field, None), None);
    }
}
