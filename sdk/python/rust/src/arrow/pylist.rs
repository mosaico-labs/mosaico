//! Converts Arrow data to Python objects, a whole column as a list or one row at a time.

use std::collections::HashSet;
use std::ffi::c_char;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr;

use arrow_array::cast::AsArray;
use arrow_array::ffi::{FFI_ArrowArray, from_ffi_and_data_type};
use arrow_array::types::{
    Float16Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type,
    UInt16Type, UInt32Type, UInt64Type,
};
use arrow_array::{Array, ArrayRef, MapArray, OffsetSizeTrait, StructArray, make_array};
use arrow_data::ArrayData;
use arrow_schema::ffi::FFI_ArrowSchema;
use arrow_schema::{ArrowError, DataType, Field};
use pyo3::exceptions::{PyIndexError, PyKeyError};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{PyCapsule, PyCapsuleMethods};

use crate::arrow::ffi::flatten_offsets;
use crate::errors::invalid;

type Obj = *mut ffi::PyObject;

struct Objs {
    items: Vec<Obj>,
    failed: Vec<(usize, PyErr)>,
}

impl Objs {
    fn new(len: usize) -> Self {
        Self {
            items: Vec::with_capacity(len),
            failed: Vec::new(),
        }
    }

    fn push(&mut self, py: Python<'_>, obj: Obj) {
        if obj.is_null() {
            self.fail(PyErr::fetch(py));
        } else {
            self.items.push(obj);
        }
    }

    fn fail(&mut self, error: PyErr) {
        self.failed.push((self.items.len(), error));
        self.items.push(none());
    }

    fn failure(&self, py: Python<'_>, i: usize) -> Option<PyErr> {
        if self.failed.is_empty() {
            return None;
        }
        self.failed
            .binary_search_by_key(&i, |(k, _)| *k)
            .ok()
            .map(|at| self.failed[at].1.clone_ref(py))
    }

    fn first_failure(&self, py: Python<'_>, lo: usize, hi: usize) -> Option<PyErr> {
        if self.failed.is_empty() {
            return None;
        }
        let at = self.failed.partition_point(|(k, _)| *k < lo);
        self.failed
            .get(at)
            .filter(|(k, _)| *k < hi)
            .map(|(_, e)| e.clone_ref(py))
    }

    fn take(&mut self, i: usize) -> Obj {
        std::mem::replace(&mut self.items[i], ptr::null_mut())
    }

    fn is_none(&self, i: usize) -> bool {
        // SAFETY: `None` always exists.
        self.items[i] == unsafe { ffi::Py_None() }
    }
}

impl Drop for Objs {
    fn drop(&mut self) {
        for &obj in &self.items {
            if !obj.is_null() {
                // SAFETY: `Objs` owns a reference to `obj`, and exists only while the thread is
                // attached to the interpreter.
                unsafe { ffi::Py_DECREF(obj) };
            }
        }
    }
}

struct Owned(Obj);

impl Owned {
    fn into_raw(self) -> Obj {
        let obj = self.0;
        std::mem::forget(self);
        obj
    }
}

impl Drop for Owned {
    fn drop(&mut self) {
        // SAFETY: `Owned` owns this reference, and exists only while the thread is attached to the
        // interpreter.
        unsafe { ffi::Py_DECREF(self.0) };
    }
}

enum Plan {
    Leaf,
    List(Box<Plan>),
    Struct(Fields),
    Map(Box<Plan>, Box<Plan>),
}

struct Fields {
    keys: Vec<Py<PyAny>>,
    plans: Vec<Plan>,
}

fn plan(py: Python<'_>, data_type: &DataType) -> PyResult<Plan> {
    Ok(match data_type {
        DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _) => {
            Plan::List(Box::new(plan(py, item.data_type())?))
        }
        DataType::Struct(fields) => {
            let mut keys = Vec::with_capacity(fields.len());
            let mut plans = Vec::with_capacity(fields.len());
            for field in fields {
                let key = text(field.name());
                if key.is_null() {
                    return Err(PyErr::fetch(py));
                }
                // SAFETY: `key` is a new reference, and it is not null.
                keys.push(unsafe { Bound::from_owned_ptr(py, key) }.unbind());
                plans.push(plan(py, field.data_type())?);
            }
            Plan::Struct(Fields { keys, plans })
        }
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(pair) if pair.len() == 2 => Plan::Map(
                Box::new(plan(py, pair[0].data_type())?),
                Box::new(plan(py, pair[1].data_type())?),
            ),
            other => return Err(invalid(format!("unexpected map entries {other}"))),
        },
        _ => Plan::Leaf,
    })
}

fn none() -> Obj {
    // SAFETY: `None` always exists, and the callers are attached to the interpreter.
    unsafe {
        let obj = ffi::Py_None();
        ffi::Py_INCREF(obj);
        obj
    }
}

fn boolean(value: bool) -> Obj {
    // SAFETY: `True` and `False` always exist, and the callers are attached to the interpreter.
    unsafe {
        let obj = if value {
            ffi::Py_True()
        } else {
            ffi::Py_False()
        };
        ffi::Py_INCREF(obj);
        obj
    }
}

fn int(value: i64) -> Obj {
    // SAFETY: the callers are attached to the interpreter.
    unsafe { ffi::PyLong_FromLongLong(value) }
}

fn uint(value: u64) -> Obj {
    // SAFETY: the callers are attached to the interpreter.
    unsafe { ffi::PyLong_FromUnsignedLongLong(value) }
}

fn float(value: f64) -> Obj {
    // SAFETY: the callers are attached to the interpreter.
    unsafe { ffi::PyFloat_FromDouble(value) }
}

fn text(value: &str) -> Obj {
    // SAFETY: the pointer and the length are those of `value`, and the callers are attached to the
    // interpreter.
    unsafe { ffi::PyUnicode_FromStringAndSize(value.as_ptr().cast::<c_char>(), ssize(value.len())) }
}

fn bytes(value: &[u8]) -> Obj {
    // SAFETY: the pointer and the length are those of `value`, and the callers are attached to the
    // interpreter.
    unsafe { ffi::PyBytes_FromStringAndSize(value.as_ptr().cast::<c_char>(), ssize(value.len())) }
}

#[allow(
    clippy::cast_possible_wrap,
    reason = "a Rust length or index is at most isize::MAX, so it fits a Py_ssize_t"
)]
fn ssize(n: usize) -> ffi::Py_ssize_t {
    n as ffi::Py_ssize_t
}

type Half = <Float16Type as arrow_array::ArrowPrimitiveType>::Native;

macro_rules! primitive {
    ($py:expr, $array:expr, $kind:ty, $start:expr, $len:expr, $make:expr) => {{
        let array = $array.as_primitive::<$kind>();
        let values = &array.values()[$start..$start + $len];
        let make = $make;
        let mut out = Objs::new($len);
        match array.nulls() {
            None => {
                for &v in values {
                    out.push($py, make(v));
                }
            }
            Some(nulls) => {
                for (k, &v) in values.iter().enumerate() {
                    let obj = if nulls.is_valid($start + k) {
                        make(v)
                    } else {
                        none()
                    };
                    out.push($py, obj);
                }
            }
        }
        Ok(out)
    }};
}

macro_rules! each {
    ($py:expr, $array:expr, $start:expr, $len:expr, $make:expr) => {{
        let array = $array;
        let mut out = Objs::new($len);
        for k in $start..$start + $len {
            let obj = if array.is_null(k) {
                none()
            } else {
                $make(array.value(k))
            };
            out.push($py, obj);
        }
        Ok(out)
    }};
}

fn convert(
    py: Python<'_>,
    array: &dyn Array,
    plan: &Plan,
    start: usize,
    len: usize,
    fix: bool,
) -> PyResult<Objs> {
    match (array.data_type(), plan) {
        (DataType::Null, _) => {
            let mut out = Objs::new(len);
            for _ in 0..len {
                out.push(py, none());
            }
            Ok(out)
        }
        (DataType::Boolean, _) => each!(py, array.as_boolean(), start, len, boolean),
        (DataType::Int8, _) => primitive!(py, array, Int8Type, start, len, |v: i8| int(v.into())),
        (DataType::Int16, _) => {
            primitive!(py, array, Int16Type, start, len, |v: i16| int(v.into()))
        }
        (DataType::Int32, _) => {
            primitive!(py, array, Int32Type, start, len, |v: i32| int(v.into()))
        }
        (DataType::Int64, _) => primitive!(py, array, Int64Type, start, len, int),
        (DataType::UInt8, _) => {
            primitive!(py, array, UInt8Type, start, len, |v: u8| uint(v.into()))
        }
        (DataType::UInt16, _) => {
            primitive!(py, array, UInt16Type, start, len, |v: u16| uint(v.into()))
        }
        (DataType::UInt32, _) => {
            primitive!(py, array, UInt32Type, start, len, |v: u32| uint(v.into()))
        }
        (DataType::UInt64, _) => primitive!(py, array, UInt64Type, start, len, uint),
        (DataType::Float16, _) => {
            let array = array.as_primitive::<Float16Type>();
            each!(py, array, start, len, |v: Half| float(f64::from(v)))
        }
        (DataType::Float32, _) => {
            primitive!(py, array, Float32Type, start, len, |v: f32| float(v.into()))
        }
        (DataType::Float64, _) => primitive!(py, array, Float64Type, start, len, float),
        (DataType::Utf8, _) => each!(py, array.as_string::<i32>(), start, len, text),
        (DataType::LargeUtf8, _) => each!(py, array.as_string::<i64>(), start, len, text),
        (DataType::Utf8View, _) => each!(py, array.as_string_view(), start, len, text),
        (DataType::Binary, _) => each!(py, array.as_binary::<i32>(), start, len, bytes),
        (DataType::LargeBinary, _) => each!(py, array.as_binary::<i64>(), start, len, bytes),
        (DataType::BinaryView, _) => each!(py, array.as_binary_view(), start, len, bytes),
        (DataType::FixedSizeBinary(_), _) => {
            each!(py, array.as_fixed_size_binary(), start, len, bytes)
        }
        (DataType::List(_), Plan::List(item)) => list::<i32>(py, array, item, start, len),
        (DataType::LargeList(_), Plan::List(item)) => list::<i64>(py, array, item, start, len),
        (DataType::FixedSizeList(_, _), Plan::List(item)) => {
            fixed_list(py, array, item, start, len)
        }
        (DataType::Struct(_), Plan::Struct(fields)) => {
            structs(py, array.as_struct(), fields, start, len, fix, fix)
        }
        (DataType::Map(_, _), Plan::Map(key, value)) => {
            map(py, array.as_map(), (key, value), start, len, fix)
        }
        (other, _) => Err(invalid(format!("cannot convert Arrow type {other}"))),
    }
}

fn leaf(py: Python<'_>, array: &dyn Array, i: usize) -> PyResult<Obj> {
    let obj = match array.data_type() {
        DataType::Boolean => boolean(array.as_boolean().value(i)),
        DataType::Int8 => int(array.as_primitive::<Int8Type>().value(i).into()),
        DataType::Int16 => int(array.as_primitive::<Int16Type>().value(i).into()),
        DataType::Int32 => int(array.as_primitive::<Int32Type>().value(i).into()),
        DataType::Int64 => int(array.as_primitive::<Int64Type>().value(i)),
        DataType::UInt8 => uint(array.as_primitive::<UInt8Type>().value(i).into()),
        DataType::UInt16 => uint(array.as_primitive::<UInt16Type>().value(i).into()),
        DataType::UInt32 => uint(array.as_primitive::<UInt32Type>().value(i).into()),
        DataType::UInt64 => uint(array.as_primitive::<UInt64Type>().value(i)),
        DataType::Float16 => float(f64::from(array.as_primitive::<Float16Type>().value(i))),
        DataType::Float32 => float(array.as_primitive::<Float32Type>().value(i).into()),
        DataType::Float64 => float(array.as_primitive::<Float64Type>().value(i)),
        DataType::Utf8 => text(array.as_string::<i32>().value(i)),
        DataType::LargeUtf8 => text(array.as_string::<i64>().value(i)),
        DataType::Utf8View => text(array.as_string_view().value(i)),
        DataType::Binary => bytes(array.as_binary::<i32>().value(i)),
        DataType::LargeBinary => bytes(array.as_binary::<i64>().value(i)),
        DataType::BinaryView => bytes(array.as_binary_view().value(i)),
        DataType::FixedSizeBinary(_) => bytes(array.as_fixed_size_binary().value(i)),
        other => return Err(invalid(format!("cannot convert Arrow type {other}"))),
    };
    if obj.is_null() {
        return Err(PyErr::fetch(py));
    }
    Ok(obj)
}

fn one(py: Python<'_>, array: &dyn Array, plan: &Plan, i: usize, fix: bool) -> PyResult<Obj> {
    if matches!(array.data_type(), DataType::Null) || array.is_null(i) {
        return Ok(none());
    }
    match plan {
        Plan::Leaf => leaf(py, array, i),
        Plan::Struct(fields) => record(py, array.as_struct(), fields, i, fix, fix),
        Plan::List(_) | Plan::Map(_, _) => {
            let mut objs = convert(py, array, plan, i, 1, fix)?;
            if let Some(error) = objs.failure(py, 0) {
                return Err(error);
            }
            Ok(objs.take(0))
        }
    }
}

fn record(
    py: Python<'_>,
    array: &StructArray,
    fields: &Fields,
    i: usize,
    collapse: bool,
    fix: bool,
) -> PyResult<Obj> {
    // SAFETY: `py` proves that the thread is attached to the interpreter.
    let dict = unsafe { ffi::PyDict_New() };
    if dict.is_null() {
        return Err(PyErr::fetch(py));
    }
    let dict = Owned(dict);
    let mut empty = true;
    for ((key, plan), column) in fields.keys.iter().zip(&fields.plans).zip(array.columns()) {
        let value = one(py, column.as_ref(), plan, i, fix)?;
        // SAFETY: `None` always exists.
        empty &= value == unsafe { ffi::Py_None() };
        // SAFETY: `dict`, `key` and `value` are live objects.
        let status = unsafe { ffi::PyDict_SetItem(dict.0, key.as_ptr(), value) };
        // SAFETY: `value` is still owned here, because `PyDict_SetItem` does not take it over.
        unsafe { ffi::Py_DECREF(value) };
        if status < 0 {
            return Err(PyErr::fetch(py));
        }
    }
    if collapse && empty {
        return Ok(none());
    }
    Ok(dict.into_raw())
}

fn pylist(items: &mut Objs, lo: usize, hi: usize) -> Obj {
    // SAFETY: the callers are attached to the interpreter, and never pass an item twice, so `take`
    // moves a reference, never null, into each of the `hi - lo` slots of the new list.
    unsafe {
        let list = ffi::PyList_New(ssize(hi - lo));
        if !list.is_null() {
            for (j, i) in (lo..hi).enumerate() {
                ffi::PyList_SET_ITEM(list, ssize(j), items.take(i));
            }
        }
        list
    }
}

fn spans<O: OffsetSizeTrait>(
    offsets: &[O],
    start: usize,
    len: usize,
    children: usize,
) -> PyResult<Vec<usize>> {
    let spans: Vec<usize> = offsets[start..=start + len]
        .iter()
        .map(|o| o.as_usize())
        .collect();
    if spans.windows(2).any(|w| w[0] > w[1]) || spans.last().is_some_and(|&e| e > children) {
        return Err(invalid("invalid offsets in a list or map array"));
    }
    Ok(spans)
}

fn list<O: OffsetSizeTrait>(
    py: Python<'_>,
    array: &dyn Array,
    item: &Plan,
    start: usize,
    len: usize,
) -> PyResult<Objs> {
    let array = array.as_list::<O>();
    let offsets = spans(array.value_offsets(), start, len, array.values().len())?;
    let first = offsets[0];
    let count = offsets[len] - first;
    let mut items = convert(py, array.values().as_ref(), item, first, count, false)?;
    let mut out = Objs::new(len);
    for k in 0..len {
        if array.is_null(start + k) {
            out.push(py, none());
            continue;
        }
        let lo = offsets[k] - first;
        let hi = offsets[k + 1] - first;
        match items.first_failure(py, lo, hi) {
            Some(error) => out.fail(error),
            None => out.push(py, pylist(&mut items, lo, hi)),
        }
    }
    Ok(out)
}

fn fixed_list(
    py: Python<'_>,
    array: &dyn Array,
    item: &Plan,
    start: usize,
    len: usize,
) -> PyResult<Objs> {
    let array = array.as_fixed_size_list();
    let size = usize::try_from(array.value_length()).unwrap_or(0);
    if (start + len) * size > array.values().len() {
        return Err(invalid("invalid fixed size list array"));
    }
    let mut items = convert(
        py,
        array.values().as_ref(),
        item,
        start * size,
        len * size,
        false,
    )?;
    let mut out = Objs::new(len);
    for k in 0..len {
        if array.is_null(start + k) {
            out.push(py, none());
            continue;
        }
        match items.first_failure(py, k * size, (k + 1) * size) {
            Some(error) => out.fail(error),
            None => out.push(py, pylist(&mut items, k * size, (k + 1) * size)),
        }
    }
    Ok(out)
}

fn structs(
    py: Python<'_>,
    array: &StructArray,
    fields: &Fields,
    start: usize,
    len: usize,
    collapse: bool,
    fix: bool,
) -> PyResult<Objs> {
    let mut children = Vec::with_capacity(fields.keys.len());
    for (column, plan) in array.columns().iter().zip(&fields.plans) {
        children.push(convert(py, column.as_ref(), plan, start, len, fix)?);
    }
    let mut out = Objs::new(len);
    'rows: for k in 0..len {
        if array.is_null(start + k) {
            out.push(py, none());
            continue;
        }
        for child in &children {
            if let Some(error) = child.failure(py, k) {
                out.fail(error);
                continue 'rows;
            }
        }
        if collapse && children.iter().all(|c| c.is_none(k)) {
            out.push(py, none());
            continue;
        }
        // SAFETY: `py` proves that the thread is attached to the interpreter.
        let dict = unsafe { ffi::PyDict_New() };
        if dict.is_null() {
            out.push(py, dict);
            continue;
        }
        let dict = Owned(dict);
        let mut error = None;
        for (key, child) in fields.keys.iter().zip(children.iter_mut()) {
            let value = child.take(k);
            // SAFETY: `dict`, `key` and `value` are live objects.
            let status = unsafe { ffi::PyDict_SetItem(dict.0, key.as_ptr(), value) };
            // SAFETY: `value` is still owned here, because `PyDict_SetItem` does not take it over.
            unsafe { ffi::Py_DECREF(value) };
            if status < 0 {
                error = Some(PyErr::fetch(py));
                break;
            }
        }
        match error {
            Some(error) => out.fail(error),
            None => out.items.push(dict.into_raw()),
        }
    }
    Ok(out)
}

fn map(
    py: Python<'_>,
    array: &MapArray,
    (key, value): (&Plan, &Plan),
    start: usize,
    len: usize,
    fix: bool,
) -> PyResult<Objs> {
    let offsets = spans(array.value_offsets(), start, len, array.entries().len())?;
    let first = offsets[0];
    let count = offsets[len] - first;
    let keys = convert(py, array.keys().as_ref(), key, first, count, false)?;
    let mut values = convert(py, array.values().as_ref(), value, first, count, fix)?;
    let mut out = Objs::new(len);
    for k in 0..len {
        if array.is_null(start + k) {
            out.push(py, none());
            continue;
        }
        // SAFETY: `py` proves that the thread is attached to the interpreter.
        let dict = unsafe { ffi::PyDict_New() };
        if dict.is_null() {
            out.push(py, dict);
            continue;
        }
        let dict = Owned(dict);
        let mut error = None;
        for i in offsets[k] - first..offsets[k + 1] - first {
            if let Some(failed) = keys.failure(py, i).or_else(|| values.failure(py, i)) {
                error = Some(failed);
                break;
            }
            let key = keys.items[i];
            // SAFETY: `dict` is a live dict.
            let before = unsafe { ffi::PyDict_Size(dict.0) };
            let value = values.take(i);
            // SAFETY: `dict`, `key` and `value` are live objects.
            let status = unsafe { ffi::PyDict_SetItem(dict.0, key, value) };
            // SAFETY: `value` is still owned here, because `PyDict_SetItem` does not take it over.
            unsafe { ffi::Py_DECREF(value) };
            if status < 0 {
                error = Some(PyErr::fetch(py));
                break;
            }
            // SAFETY: `dict` is a live dict.
            if unsafe { ffi::PyDict_Size(dict.0) } == before {
                error = Some(duplicate(py, key));
                break;
            }
        }
        match error {
            Some(error) => out.fail(error),
            None => out.items.push(dict.into_raw()),
        }
    }
    Ok(out)
}

fn duplicate(py: Python<'_>, key: Obj) -> PyErr {
    // SAFETY: `map`, the only caller, owns a reference to `key`.
    let key = unsafe { Bound::from_borrowed_ptr(py, key) };
    match key.str() {
        Ok(name) => PyKeyError::new_err(format!(
            "Converting to Python dictionary is not supported in strict mode when duplicate keys are present (duplicate key was '{}').",
            name.to_string_lossy()
        )),
        Err(e) => e,
    }
}

fn supported(field: &Field) -> bool {
    if field.metadata().contains_key("ARROW:extension:name") {
        return false;
    }
    match field.data_type() {
        DataType::Null
        | DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => true,
        DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _) => {
            supported(item)
        }
        DataType::Struct(fields) => {
            let mut names = HashSet::new();
            fields
                .iter()
                .all(|f| names.insert(f.name().as_str()) && supported(f))
        }
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(pair) if pair.len() == 2 => supported(&pair[0]) && supported(&pair[1]),
            _ => false,
        },
        _ => false,
    }
}

fn import(values: &Bound<'_, PyAny>) -> PyResult<Option<ArrayRef>> {
    let pair = values.call_method0("__arrow_c_array__")?;
    let (schema, array) = pair.extract::<(Bound<'_, PyAny>, Bound<'_, PyAny>)>()?;
    let schema = schema.cast::<PyCapsule>()?;
    let array = array.cast::<PyCapsule>()?;
    let schema = schema.pointer_checked(Some(c"arrow_schema"))?;
    let array = array.pointer_checked(Some(c"arrow_array"))?;
    // SAFETY: in the Arrow PyCapsule interface, a capsule named `arrow_schema` holds an
    // `ArrowSchema`. The capsule is alive until the end of the function.
    let schema = unsafe { schema.cast::<FFI_ArrowSchema>().as_ref() };
    if schema.release.is_none() {
        return Err(invalid("the Arrow schema was already consumed"));
    }
    // SAFETY: in the Arrow PyCapsule interface, a capsule named `arrow_array` holds an
    // `ArrowArray`. The empty array left in its place makes this function the only owner.
    let array = unsafe {
        ptr::replace(
            array.cast::<FFI_ArrowArray>().as_ptr(),
            FFI_ArrowArray::empty(),
        )
    };
    if array.is_released() {
        return Err(invalid("the Arrow array was already consumed"));
    }
    catch_unwind(AssertUnwindSafe(|| decode(array, schema)))
        .map_err(|_| invalid("cannot import the array: inconsistent Arrow data"))?
        .map_err(invalid)
}

fn decode(array: FFI_ArrowArray, schema: &FFI_ArrowSchema) -> Result<Option<ArrayRef>, String> {
    let field = Field::try_from(schema).map_err(|e| e.to_string())?;
    if !supported(&field) {
        return Ok(None);
    }
    if array.is_empty() {
        return Ok(Some(make_array(ArrayData::new_empty(field.data_type()))));
    }
    // SAFETY: the array comes from the Arrow C data interface, and its schema describes this type.
    // `arrow-array` 58 also needs aligned offsets and lengths: the arrays the SDK passes have them.
    let data = unsafe { from_ffi_and_data_type(array, field.data_type().clone()) }
        .map_err(|e| e.to_string())?;
    let mut data = flatten_offsets(&data, 0, data.len());
    data.align_buffers();
    check(&data).map_err(|e| e.to_string())?;
    Ok(Some(make_array(data)))
}

fn check(data: &ArrayData) -> Result<(), ArrowError> {
    data.validate()?;
    data.validate_values()?;
    data.child_data().iter().try_for_each(check)
}

fn into_list(py: Python<'_>, mut objs: Objs) -> PyResult<Py<PyAny>> {
    if let Some((_, error)) = objs.failed.first() {
        return Err(error.clone_ref(py));
    }
    let len = objs.items.len();
    // SAFETY: `py` proves that the thread is attached to the interpreter.
    let list = unsafe { ffi::PyList_New(ssize(len)) };
    if list.is_null() {
        return Err(PyErr::fetch(py));
    }
    for i in 0..len {
        // SAFETY: `list` is new and has `len` slots, and each one is filled once, with a reference
        // that `take` moves out of `objs`.
        unsafe { ffi::PyList_SET_ITEM(list, ssize(i), objs.take(i)) };
    }
    // SAFETY: `list` is a new reference, and it is not null.
    Ok(unsafe { Bound::from_owned_ptr(py, list) }.unbind())
}

#[pyfunction]
pub(crate) fn to_pylist(py: Python<'_>, values: &Bound<'_, PyAny>) -> PyResult<Option<Py<PyAny>>> {
    let Some(array) = import(values)? else {
        return Ok(None);
    };
    let plan = plan(py, array.data_type())?;
    let objs = convert(py, array.as_ref(), &plan, 0, array.len(), false)?;
    into_list(py, objs).map(Some)
}

#[pyclass(frozen, module = "mosaicolabs._core")]
pub(crate) struct Rows {
    array: ArrayRef,
    fields: Fields,
}

#[pymethods]
impl Rows {
    fn row(&self, py: Python<'_>, row: usize) -> PyResult<Py<PyAny>> {
        if row >= self.array.len() {
            return Err(PyIndexError::new_err("row out of range"));
        }
        let array = self.array.as_struct();
        let obj = if array.is_null(row) {
            none()
        } else {
            record(py, array, &self.fields, row, false, true)?
        };
        // SAFETY: `obj` is an owned reference, and it is not null.
        Ok(unsafe { Bound::from_owned_ptr(py, obj) }.unbind())
    }
}

#[pyfunction]
pub(crate) fn rows(py: Python<'_>, values: &Bound<'_, PyAny>) -> PyResult<Option<Rows>> {
    let Some(array) = import(values)? else {
        return Ok(None);
    };
    let Plan::Struct(fields) = plan(py, array.data_type())? else {
        return Ok(None);
    };
    Ok(Some(Rows { array, fields }))
}
