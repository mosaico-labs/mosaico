//! Readers of Arrow columns, used by the types of the `mosaico-ontology` crate: each checks the
//! type of its column once, and then gives the value of a row.

use std::ops::Range;

use arrow_array::cast::AsArray;
use arrow_array::types::{ArrowPrimitiveType, Float64Type};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, FixedSizeListArray,
    GenericListArray, PrimitiveArray, StringArray, StringViewArray, StructArray,
};
use arrow_buffer::{ArrowNativeType, NullBuffer};
use arrow_schema::DataType;

use crate::error::{Error, Result};

fn child_path(path: &str, name: &str) -> String {
    if path.is_empty() {
        name.to_owned()
    } else {
        format!("{path}.{name}")
    }
}

fn required_column<'a>(parent: &'a StructArray, name: &str, path: &str) -> Result<&'a ArrayRef> {
    parent
        .column_by_name(name)
        .ok_or_else(|| Error::schema(format!("missing field {path}")))
}

fn wrong_type(path: &str, expected: impl std::fmt::Display, found: &DataType) -> Error {
    Error::schema(format!(
        "field {path} has an unexpected type: expected {expected}, found {found}"
    ))
}

fn null_in(path: &str) -> Error {
    Error::schema(format!("null in required field {path}"))
}

pub struct Required<T: ArrowPrimitiveType> {
    array: PrimitiveArray<T>,
    path: String,
}

impl<T: ArrowPrimitiveType> Required<T> {
    pub fn new(parent: &StructArray, path: &str, name: &str) -> Result<Self> {
        let path = child_path(path, name);
        let column = required_column(parent, name, &path)?;
        let array = column
            .as_primitive_opt::<T>()
            .ok_or_else(|| wrong_type(&path, T::DATA_TYPE, column.data_type()))?
            .clone();
        Ok(Self { array, path })
    }

    pub fn get(&self, row: usize) -> Result<T::Native> {
        if self.array.is_null(row) {
            return Err(null_in(&self.path));
        }
        Ok(self.array.value(row))
    }
}

pub struct Optional<T: ArrowPrimitiveType> {
    array: Option<PrimitiveArray<T>>,
}

impl<T: ArrowPrimitiveType> Optional<T> {
    pub fn new(parent: &StructArray, path: &str, name: &str) -> Result<Self> {
        let array = match parent.column_by_name(name) {
            None => None,
            Some(column) => Some(
                column
                    .as_primitive_opt::<T>()
                    .ok_or_else(|| {
                        wrong_type(&child_path(path, name), T::DATA_TYPE, column.data_type())
                    })?
                    .clone(),
            ),
        };
        Ok(Self { array })
    }

    #[must_use]
    pub fn get(&self, row: usize) -> Option<T::Native> {
        let array = self.array.as_ref()?;
        array.is_valid(row).then(|| array.value(row))
    }
}

enum Strings {
    Utf8(StringArray),
    Utf8View(StringViewArray),
}

impl Strings {
    fn new(column: &ArrayRef, path: &str) -> Result<Self> {
        if let Some(array) = column.as_string_opt::<i32>() {
            Ok(Self::Utf8(array.clone()))
        } else if let Some(array) = column.as_string_view_opt() {
            Ok(Self::Utf8View(array.clone()))
        } else {
            Err(wrong_type(path, "Utf8 or Utf8View", column.data_type()))
        }
    }

    fn get(&self, row: usize) -> Option<&str> {
        match self {
            Self::Utf8(array) => array.is_valid(row).then(|| array.value(row)),
            Self::Utf8View(array) => array.is_valid(row).then(|| array.value(row)),
        }
    }
}

pub struct RequiredString {
    array: Strings,
    path: String,
}

impl RequiredString {
    pub fn new(parent: &StructArray, path: &str, name: &str) -> Result<Self> {
        let path = child_path(path, name);
        let array = Strings::new(required_column(parent, name, &path)?, &path)?;
        Ok(Self { array, path })
    }

    pub fn get(&self, row: usize) -> Result<&str> {
        self.array.get(row).ok_or_else(|| null_in(&self.path))
    }
}

pub struct OptionalString {
    array: Option<Strings>,
}

impl OptionalString {
    pub fn new(parent: &StructArray, path: &str, name: &str) -> Result<Self> {
        let array = match parent.column_by_name(name) {
            None => None,
            Some(column) => Some(Strings::new(column, &child_path(path, name))?),
        };
        Ok(Self { array })
    }

    #[must_use]
    pub fn get(&self, row: usize) -> Option<&str> {
        self.array.as_ref()?.get(row)
    }
}

enum Binaries {
    Binary(BinaryArray),
    BinaryView(BinaryViewArray),
}

pub struct RequiredBinary {
    array: Binaries,
    path: String,
}

impl RequiredBinary {
    pub fn new(parent: &StructArray, path: &str, name: &str) -> Result<Self> {
        let path = child_path(path, name);
        let column = required_column(parent, name, &path)?;
        let array = if let Some(array) = column.as_binary_opt::<i32>() {
            Binaries::Binary(array.clone())
        } else if let Some(array) = column.as_binary_view_opt() {
            Binaries::BinaryView(array.clone())
        } else {
            return Err(wrong_type(
                &path,
                "Binary or BinaryView",
                column.data_type(),
            ));
        };
        Ok(Self { array, path })
    }

    pub fn get(&self, row: usize) -> Result<&[u8]> {
        let value = match &self.array {
            Binaries::Binary(array) => array.is_valid(row).then(|| array.value(row)),
            Binaries::BinaryView(array) => array.is_valid(row).then(|| array.value(row)),
        };
        value.ok_or_else(|| null_in(&self.path))
    }
}

pub struct OptionalBool {
    array: Option<BooleanArray>,
}

impl OptionalBool {
    pub fn new(parent: &StructArray, path: &str, name: &str) -> Result<Self> {
        let array = match parent.column_by_name(name) {
            None => None,
            Some(column) => Some(
                column
                    .as_boolean_opt()
                    .ok_or_else(|| {
                        wrong_type(
                            &child_path(path, name),
                            DataType::Boolean,
                            column.data_type(),
                        )
                    })?
                    .clone(),
            ),
        };
        Ok(Self { array })
    }

    #[must_use]
    pub fn get(&self, row: usize) -> Option<bool> {
        let array = self.array.as_ref()?;
        array.is_valid(row).then(|| array.value(row))
    }
}

fn no_null_items(nulls: Option<&NullBuffer>, start: usize, end: usize, path: &str) -> Result<()> {
    if nulls.is_some_and(|n| n.slice(start, end - start).null_count() > 0) {
        return Err(Error::schema(format!("null item in field {path}")));
    }
    Ok(())
}

fn offsets(list: &GenericListArray<i32>, row: usize) -> Range<usize> {
    let offsets = list.value_offsets();
    offsets[row].as_usize()..offsets[row + 1].as_usize()
}

struct PrimitiveList<T: ArrowPrimitiveType> {
    list: GenericListArray<i32>,
    values: PrimitiveArray<T>,
}

impl<T: ArrowPrimitiveType> PrimitiveList<T> {
    fn new(column: &ArrayRef, path: &str) -> Result<Self> {
        let expected = || wrong_type(path, format!("List({})", T::DATA_TYPE), column.data_type());
        let list = column.as_list_opt::<i32>().ok_or_else(expected)?;
        let values = list.values().as_primitive_opt::<T>().ok_or_else(expected)?;
        Ok(Self {
            list: list.clone(),
            values: values.clone(),
        })
    }

    fn get(&self, row: usize, path: &str) -> Result<Option<&[T::Native]>> {
        if self.list.is_null(row) {
            return Ok(None);
        }
        let range = offsets(&self.list, row);
        no_null_items(self.values.nulls(), range.start, range.end, path)?;
        Ok(Some(&self.values.values()[range]))
    }
}

pub struct OptionalList<T: ArrowPrimitiveType> {
    list: Option<PrimitiveList<T>>,
    path: String,
}

impl<T: ArrowPrimitiveType> OptionalList<T> {
    pub fn new(parent: &StructArray, path: &str, name: &str) -> Result<Self> {
        let path = child_path(path, name);
        let list = match parent.column_by_name(name) {
            None => None,
            Some(column) => Some(PrimitiveList::new(column, &path)?),
        };
        Ok(Self { list, path })
    }

    pub fn get(&self, row: usize) -> Result<Option<&[T::Native]>> {
        match &self.list {
            None => Ok(None),
            Some(list) => list.get(row, &self.path),
        }
    }
}

pub type OptionalF64List = OptionalList<Float64Type>;

pub struct RequiredList<T: ArrowPrimitiveType> {
    list: PrimitiveList<T>,
    path: String,
}

impl<T: ArrowPrimitiveType> RequiredList<T> {
    pub fn new(parent: &StructArray, path: &str, name: &str) -> Result<Self> {
        let path = child_path(path, name);
        let list = PrimitiveList::new(required_column(parent, name, &path)?, &path)?;
        Ok(Self { list, path })
    }

    pub fn get(&self, row: usize) -> Result<&[T::Native]> {
        self.list
            .get(row, &self.path)?
            .ok_or_else(|| null_in(&self.path))
    }
}

pub struct RequiredFixedList<T: ArrowPrimitiveType, const N: usize> {
    list: FixedSizeListArray,
    values: PrimitiveArray<T>,
    path: String,
}

impl<T: ArrowPrimitiveType, const N: usize> RequiredFixedList<T, N> {
    pub fn new(parent: &StructArray, path: &str, name: &str) -> Result<Self> {
        let path = child_path(path, name);
        let column = required_column(parent, name, &path)?;
        let expected = || {
            wrong_type(
                &path,
                format!("FixedSizeList({N} x {})", T::DATA_TYPE),
                column.data_type(),
            )
        };
        let list = column
            .as_fixed_size_list_opt()
            .filter(|list| list.value_length().as_usize() == N)
            .ok_or_else(expected)?;
        let values = list.values().as_primitive_opt::<T>().ok_or_else(expected)?;
        Ok(Self {
            list: list.clone(),
            values: values.clone(),
            path,
        })
    }

    pub fn get(&self, row: usize) -> Result<&[T::Native; N]> {
        if self.list.is_null(row) {
            return Err(null_in(&self.path));
        }
        let start = self.list.value_offset(row).as_usize();
        no_null_items(self.values.nulls(), start, start + N, &self.path)?;
        Ok(self.values.values()[start..start + N]
            .try_into()
            .expect("a row of a fixed size list has N values"))
    }
}

pub struct RequiredStringList {
    list: GenericListArray<i32>,
    values: Strings,
    path: String,
}

impl RequiredStringList {
    pub fn new(parent: &StructArray, path: &str, name: &str) -> Result<Self> {
        let path = child_path(path, name);
        let column = required_column(parent, name, &path)?;
        let expected = || wrong_type(&path, "List(Utf8 or Utf8View)", column.data_type());
        let list = column.as_list_opt::<i32>().ok_or_else(expected)?;
        let values = Strings::new(list.values(), &path).map_err(|_| expected())?;
        Ok(Self {
            list: list.clone(),
            values,
            path,
        })
    }

    pub fn get(&self, row: usize) -> Result<impl ExactSizeIterator<Item = &str> + Clone + '_> {
        if self.list.is_null(row) {
            return Err(null_in(&self.path));
        }
        let range = offsets(&self.list, row);
        if range.clone().any(|i| self.values.get(i).is_none()) {
            return Err(Error::schema(format!("null item in field {}", self.path)));
        }
        Ok(range.map(|i| self.values.get(i).unwrap_or_default()))
    }
}

pub struct RequiredBool {
    array: BooleanArray,
    path: String,
}

impl RequiredBool {
    pub fn new(parent: &StructArray, path: &str, name: &str) -> Result<Self> {
        let path = child_path(path, name);
        let column = required_column(parent, name, &path)?;
        let array = column
            .as_boolean_opt()
            .ok_or_else(|| wrong_type(&path, DataType::Boolean, column.data_type()))?
            .clone();
        Ok(Self { array, path })
    }

    pub fn get(&self, row: usize) -> Result<bool> {
        if self.array.is_null(row) {
            return Err(null_in(&self.path));
        }
        Ok(self.array.value(row))
    }
}

pub struct RequiredStructList<C> {
    list: GenericListArray<i32>,
    items: Option<NullBuffer>,
    columns: C,
    path: String,
}

impl<C> RequiredStructList<C> {
    pub fn new(
        parent: &StructArray,
        path: &str,
        name: &str,
        columns: impl FnOnce(&StructArray, &str) -> Result<C>,
    ) -> Result<Self> {
        let path = child_path(path, name);
        let column = required_column(parent, name, &path)?;
        let expected = || wrong_type(&path, "List(Struct)", column.data_type());
        let list = column.as_list_opt::<i32>().ok_or_else(expected)?;
        let items = list.values().as_struct_opt().ok_or_else(expected)?;
        Ok(Self {
            items: items.nulls().cloned(),
            columns: columns(items, &path)?,
            list: list.clone(),
            path,
        })
    }

    pub fn get(&self, row: usize) -> Result<(&C, Range<usize>)> {
        if self.list.is_null(row) {
            return Err(null_in(&self.path));
        }
        let range = offsets(&self.list, row);
        no_null_items(self.items.as_ref(), range.start, range.end, &self.path)?;
        Ok((&self.columns, range))
    }
}

pub struct RequiredStruct<C> {
    nulls: Option<NullBuffer>,
    columns: C,
    path: String,
}

impl<C> RequiredStruct<C> {
    pub fn new(
        parent: &StructArray,
        path: &str,
        name: &str,
        columns: impl FnOnce(&StructArray, &str) -> Result<C>,
    ) -> Result<Self> {
        let path = child_path(path, name);
        let column = required_column(parent, name, &path)?;
        let array = column
            .as_struct_opt()
            .ok_or_else(|| wrong_type(&path, "Struct", column.data_type()))?;
        Ok(Self {
            nulls: array.nulls().cloned(),
            columns: columns(array, &path)?,
            path,
        })
    }

    pub fn get(&self, row: usize) -> Result<&C> {
        if self.nulls.as_ref().is_some_and(|n| n.is_null(row)) {
            return Err(null_in(&self.path));
        }
        Ok(&self.columns)
    }
}

pub struct OptionalStruct<C> {
    inner: Option<(Option<NullBuffer>, C)>,
}

impl<C> OptionalStruct<C> {
    pub fn new(
        parent: &StructArray,
        path: &str,
        name: &str,
        columns: impl FnOnce(&StructArray, &str) -> Result<C>,
    ) -> Result<Self> {
        let inner = match parent.column_by_name(name) {
            None => None,
            Some(column) => {
                let path = child_path(path, name);
                let array = column
                    .as_struct_opt()
                    .ok_or_else(|| wrong_type(&path, "Struct", column.data_type()))?;
                Some((array.nulls().cloned(), columns(array, &path)?))
            }
        };
        Ok(Self { inner })
    }

    pub fn get(&self, row: usize) -> Option<&C> {
        let (nulls, columns) = self.inner.as_ref()?;
        if nulls.as_ref().is_some_and(|n| n.is_null(row)) {
            return None;
        }
        Some(columns)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Float64Array, Int64Array, ListArray};
    use arrow_buffer::{NullBuffer, OffsetBuffer};
    use arrow_schema::{DataType, Field};

    use super::*;
    use crate::error::ErrorKind;

    fn parent(columns: Vec<(&str, ArrayRef)>) -> StructArray {
        let (fields, arrays): (Vec<_>, Vec<_>) = columns
            .into_iter()
            .map(|(name, array)| {
                (
                    Arc::new(Field::new(name, array.data_type().clone(), true)),
                    array,
                )
            })
            .unzip();
        StructArray::new(fields.into(), arrays, None)
    }

    fn schema_error<T>(result: Result<T>, text: &str) {
        let Err(error) = result else {
            panic!("expected an error with {text}");
        };
        assert_eq!(error.kind(), ErrorKind::Schema);
        assert!(error.to_string().contains(text), "{error}");
    }

    #[test]
    fn required_null_and_missing() {
        let values: ArrayRef = Arc::new(Float64Array::from(vec![Some(1.0), None]));
        let a = parent(vec![("x", values)]);
        let x = Required::<Float64Type>::new(&a, "acceleration", "x").unwrap();
        assert_eq!(x.get(0).unwrap(), 1.0);
        schema_error(x.get(1), "null in required field acceleration.x");
        schema_error(
            Required::<Float64Type>::new(&a, "acceleration", "y"),
            "missing field acceleration.y",
        );
    }

    #[test]
    fn wrong_column_type() {
        let ints: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        let a = parent(vec![("x", ints.clone()), ("s", ints)]);
        schema_error(
            Required::<Float64Type>::new(&a, "a", "x"),
            "field a.x has an unexpected type",
        );
        schema_error(Optional::<Float64Type>::new(&a, "a", "x"), "a.x");
        schema_error(RequiredString::new(&a, "", "s"), "field s");
        schema_error(OptionalBool::new(&a, "", "x"), "field x");
    }

    #[test]
    fn type_errors_name_types() {
        let ints: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        let item = Arc::new(Field::new("item", DataType::Float64, true));
        let eight: ArrayRef = Arc::new(FixedSizeListArray::new(
            item,
            8,
            Arc::new(Float64Array::from(vec![0.0; 8])),
            None,
        ));
        let a = parent(vec![("x", ints), ("k", eight)]);
        let message = |result: Result<()>| result.unwrap_err().to_string();
        assert_eq!(
            message(Required::<Float64Type>::new(&a, "a", "x").map(drop)),
            "field a.x has an unexpected type: expected Float64, found Int64"
        );
        assert_eq!(
            message(RequiredString::new(&a, "", "x").map(drop)),
            "field x has an unexpected type: expected Utf8 or Utf8View, found Int64"
        );
        assert_eq!(
            message(RequiredFixedList::<Float64Type, 9>::new(&a, "", "k").map(drop)),
            "field k has an unexpected type: expected FixedSizeList(9 x Float64), found FixedSizeList(8 x Float64)"
        );
        assert_eq!(
            message(OptionalF64List::new(&a, "", "x").map(drop)),
            "field x has an unexpected type: expected List(Float64), found Int64"
        );
        assert_eq!(
            message(RequiredStruct::new(&a, "", "x", |_, _| Ok(())).map(drop)),
            "field x has an unexpected type: expected Struct, found Int64"
        );
    }

    #[test]
    fn strings_and_views() {
        let utf8: ArrayRef = Arc::new(StringArray::from(vec![Some("a"), None]));
        let view: ArrayRef = Arc::new(StringViewArray::from(vec![Some("b"), None]));
        let a = parent(vec![("u", utf8), ("v", view)]);
        for (name, first) in [("u", "a"), ("v", "b")] {
            let required = RequiredString::new(&a, "h", name).unwrap();
            assert_eq!(required.get(0).unwrap(), first);
            schema_error(required.get(1), "null in required field h.");
            let optional = OptionalString::new(&a, "h", name).unwrap();
            assert_eq!(optional.get(1), None);
        }
        assert_eq!(OptionalString::new(&a, "h", "w").unwrap().get(0), None);
    }

    #[test]
    fn list_null_item() {
        let values = Float64Array::from(vec![Some(1.0), Some(2.0), None, Some(4.0)]);
        let field = Arc::new(Field::new("item", DataType::Float64, true));
        let list = ListArray::new(
            field,
            OffsetBuffer::new(vec![0, 2, 4, 4].into()),
            Arc::new(values),
            Some(NullBuffer::from(vec![true, true, false])),
        );
        let a = parent(vec![("covariance", Arc::new(list.clone()))]);
        let covariance = OptionalF64List::new(&a, "acceleration", "covariance").unwrap();
        assert_eq!(covariance.get(0).unwrap(), Some(&[1.0, 2.0][..]));
        schema_error(
            covariance.get(1),
            "null item in field acceleration.covariance",
        );
        assert_eq!(covariance.get(2).unwrap(), None);
        let sliced = parent(vec![("covariance", Arc::new(list.slice(1, 2)))]);
        let covariance = OptionalF64List::new(&sliced, "", "covariance").unwrap();
        schema_error(covariance.get(0), "null item");
        assert_eq!(covariance.get(1).unwrap(), None);
    }

    #[test]
    fn null_items_refused() {
        let item = Arc::new(Field::new("item", DataType::Float64, true));
        let fixed = FixedSizeListArray::new(
            item,
            3,
            Arc::new(Float64Array::from(vec![
                Some(1.0),
                Some(2.0),
                Some(3.0),
                Some(4.0),
                None,
                Some(6.0),
            ])),
            None,
        );
        let names = ListArray::new(
            Arc::new(Field::new("item", DataType::Utf8, true)),
            OffsetBuffer::new(vec![0, 1, 3].into()),
            Arc::new(StringArray::from(vec![Some("a"), Some("b"), None])),
            None,
        );
        let x = Field::new("x", DataType::Float64, false);
        let points = StructArray::new(
            vec![x.clone()].into(),
            vec![Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0])) as ArrayRef],
            Some(NullBuffer::from(vec![true, false, true])),
        );
        let transforms = ListArray::new(
            Arc::new(Field::new("item", DataType::Struct(vec![x].into()), true)),
            OffsetBuffer::new(vec![0, 1, 3].into()),
            Arc::new(points),
            None,
        );
        let a = parent(vec![
            ("k", Arc::new(fixed)),
            ("names", Arc::new(names)),
            ("transforms", Arc::new(transforms)),
        ]);
        let k = RequiredFixedList::<Float64Type, 3>::new(&a, "", "k").unwrap();
        assert_eq!(k.get(0).unwrap(), &[1.0, 2.0, 3.0]);
        schema_error(k.get(1), "null item in field k");
        let names = RequiredStringList::new(&a, "", "names").unwrap();
        assert_eq!(names.get(0).unwrap().collect::<Vec<_>>(), ["a"]);
        schema_error(
            names.get(1).map(Iterator::count),
            "null item in field names",
        );
        let transforms = RequiredStructList::new(&a, "", "transforms", |_, _| Ok(())).unwrap();
        assert_eq!(transforms.get(0).unwrap().1, 0..1);
        schema_error(transforms.get(1), "null item in field transforms");
    }

    #[test]
    fn struct_nulls() {
        let inner = StructArray::new(
            vec![Arc::new(Field::new("x", DataType::Float64, true))].into(),
            vec![Arc::new(Float64Array::from(vec![1.0, 2.0]))],
            Some(NullBuffer::from(vec![true, false])),
        );
        let a = parent(vec![("orientation", Arc::new(inner))]);
        let required = RequiredStruct::new(&a, "", "orientation", |_, _| Ok(())).unwrap();
        assert!(required.get(0).is_ok());
        schema_error(required.get(1), "null in required field orientation");
        let optional = OptionalStruct::new(&a, "", "orientation", |_, _| Ok(())).unwrap();
        assert!(optional.get(0).is_some());
        assert!(optional.get(1).is_none());
        let missing = OptionalStruct::new(&a, "", "header", |_, _| Ok(())).unwrap();
        assert!(missing.get(0).is_none());
        schema_error(
            RequiredStruct::new(&a, "", "acceleration", |_, _| Ok(())),
            "missing field acceleration",
        );
    }
}
