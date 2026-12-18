//! Converts Python values, such as dicts, lists and models, to the rows of a topic, and checks each
//! value against the type of its field.

use std::borrow::Cow;
use std::cell::Cell;
use std::ffi::CStr;
use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Float16Builder, Float32Builder, Float64Builder, Int8Builder,
    Int16Builder, Int32Builder, Int64Builder, StringBuilder, UInt8Builder, UInt16Builder,
    UInt32Builder, UInt64Builder,
};
use arrow_array::types::Float16Type;
use arrow_array::{
    ArrayRef, ArrowPrimitiveType, BooleanArray, Float16Array, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
use arrow_buffer::{Buffer, ScalarBuffer};
use arrow_schema::{DataType, FieldRef, Schema};
use mosaico_core::{Row, RowEncoder, RowValue};
use pyo3::buffer::{Element, PyBuffer};
use pyo3::exceptions::{PyException, PyOverflowError};
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{
    PyBool, PyByteArray, PyBytes, PyDict, PyDictValues, PyFloat, PyFrozenSet, PyInt, PyList,
    PyMemoryView, PySet, PyString, PyTuple, PyType,
};

use crate::arrow::ffi::{RawBatch, import_schema};
use crate::errors::{invalid, to_py};

const TIMESTAMP_COLUMN: &str = "timestamp_ns";
const BLOCK_MIN: usize = 32;

type F16 = <Float16Type as ArrowPrimitiveType>::Native;

pub(crate) struct Stager {
    members: Vec<Member>,
}

thread_local! {
    static SPARE: Cell<Option<Row>> = const { Cell::new(None) };
}

pub(crate) fn take_row() -> Row {
    SPARE.with(Cell::take).unwrap_or_default()
}

pub(crate) fn put_row(mut row: Row) {
    row.clear();
    SPARE.with(|spare| spare.set(Some(row)));
}

struct Member {
    name: Py<PyString>,
    bytes_name: Py<PyBytes>,
    nullable: bool,
    kind: Kind,
    block: Option<Block>,
}

#[derive(Clone, Copy)]
enum Block {
    Bool,
    Str,
    Bytes,
    I8,
    I16,
    I32,
    I64,
    U8,
    U16,
    U32,
    U64,
    F16,
    F32,
    F64,
}

#[derive(Clone, Copy)]
#[repr(transparent)]
struct Flag(u8);

#[derive(Clone, Copy)]
#[repr(transparent)]
struct Half(u16);

// SAFETY: a `Flag` is a plain byte, so it can hold any element of a buffer with the format `?`.
unsafe impl Element for Flag {
    fn is_compatible_format(format: &CStr) -> bool {
        type_char(format) == Some(b'?')
    }
}

// SAFETY: a `Half` is a plain `u16`, so it can hold any element of a buffer with the format `e`.
unsafe impl Element for Half {
    fn is_compatible_format(format: &CStr) -> bool {
        type_char(format) == Some(b'e')
    }
}

fn type_char(format: &CStr) -> Option<u8> {
    match format.to_bytes() {
        [c] | [b'@' | b'=' | b'<' | b'>' | b'!', c] => Some(*c),
        _ => None,
    }
}

fn native(format: &CStr) -> bool {
    match format.to_bytes().first() {
        Some(b'<') => cfg!(target_endian = "little"),
        Some(b'>' | b'!') => cfg!(target_endian = "big"),
        _ => true,
    }
}

enum Kind {
    Bool,
    Int(&'static str, i128, i128),
    UInt(&'static str, u64),
    Float(Width),
    Str,
    Bytes,
    Struct(Vec<Member>),
    List(Box<Member>),
    Fixed(usize, Box<Member>),
}

#[derive(Clone, Copy)]
enum Width {
    Half,
    Single,
    Double,
}

struct Numpy {
    ndarray: Py<PyType>,
    floating: Py<PyType>,
    integer: Py<PyType>,
    half: Py<PyType>,
}

static NUMPY: PyOnceLock<Numpy> = PyOnceLock::new();

fn numpy(py: Python<'_>) -> Option<&'static Numpy> {
    if let Some(numpy) = NUMPY.get(py) {
        return Some(numpy);
    }
    let module = py
        .import("sys")
        .and_then(|sys| sys.getattr("modules"))
        .and_then(|modules| modules.get_item("numpy"))
        .ok()?;
    let kind = |name: &str| {
        module
            .getattr(name)
            .ok()
            .and_then(|kind| kind.cast_into::<PyType>().ok())
            .map(Bound::unbind)
    };
    let found = Numpy {
        ndarray: kind("ndarray")?,
        floating: kind("floating")?,
        integer: kind("integer")?,
        half: kind("float16")?,
    };
    Some(NUMPY.get_or_init(py, || found))
}

fn is_a(value: &Bound<'_, PyAny>, kind: &Py<PyType>) -> bool {
    value.is_instance(kind.bind(value.py())).unwrap_or(false)
}

type Models = Option<&'static Py<PyType>>;

static BASE_MODEL: PyOnceLock<Py<PyType>> = PyOnceLock::new();

fn base_model(py: Python<'_>) -> Models {
    if let Some(base) = BASE_MODEL.get(py) {
        return Some(base);
    }
    let base = py
        .import("sys")
        .and_then(|sys| sys.getattr("modules"))
        .and_then(|modules| modules.get_item("pydantic"))
        .and_then(|pydantic| pydantic.getattr("BaseModel"))
        .ok()?
        .cast_into::<PyType>()
        .ok()?
        .unbind();
    Some(BASE_MODEL.get_or_init(py, || base))
}

fn is_model(value: &Bound<'_, PyAny>, models: Models) -> bool {
    // SAFETY: `base` and the type of `value` are live type objects.
    models.is_some_and(|base| unsafe {
        pyo3::ffi::PyType_IsSubtype(value.get_type_ptr(), base.as_ptr().cast()) != 0
    })
}

pub(crate) fn model_dict<'py>(value: &Bound<'py, PyAny>) -> Option<Bound<'py, PyDict>> {
    if !is_model(value, base_model(value.py())) {
        return None;
    }
    model_fields(value).ok()
}

fn model_fields<'py>(value: &Bound<'py, PyAny>) -> Result<Bound<'py, PyDict>, Problem> {
    let py = value.py();
    // SAFETY: `value` is a live object. `PyObject_GenericGetDict` accepts a null context, and
    // returns a new reference, or null with an exception set.
    unsafe {
        Bound::from_owned_ptr_or_err(
            py,
            pyo3::ffi::PyObject_GenericGetDict(value.as_ptr(), std::ptr::null_mut()),
        )
    }
    .map_err(|e| Problem::failed(py, e))?
    .cast_into::<PyDict>()
    .map_err(|_| Problem::new(format!("{} has no field dict", type_name(value))))
}

pub(crate) struct Problem {
    path: Vec<String>,
    text: Text,
}

enum Text {
    Required,
    NullItem,
    Indirect,
    Other(String),
    Raised(PyErr),
}

impl Problem {
    fn new(text: impl Into<String>) -> Self {
        Self::of(Text::Other(text.into()))
    }

    fn of(text: Text) -> Self {
        Self {
            path: Vec::new(),
            text,
        }
    }

    fn failed(py: Python<'_>, error: PyErr) -> Self {
        Self::or_raised(py, error, |error| text(py, error))
    }

    fn or_raised(py: Python<'_>, error: PyErr, message: impl FnOnce(&PyErr) -> String) -> Self {
        if error.is_instance_of::<PyException>(py) {
            Self::new(message(&error))
        } else {
            Self::of(Text::Raised(error))
        }
    }

    fn within(mut self, name: &Bound<'_, PyString>) -> Self {
        self.path.push(name.to_string());
        self
    }

    pub(crate) fn is_indirect(&self) -> bool {
        matches!(self.text, Text::Indirect)
    }

    pub(crate) fn into_message(self) -> PyResult<String> {
        let path: Vec<&str> = self.path.iter().rev().map(String::as_str).collect();
        let path = path.join(".");
        Ok(match self.text {
            Text::Raised(error) => return Err(error),
            Text::Required => format!("field '{path}' is required"),
            Text::NullItem => format!("field '{path}' has a null item"),
            Text::Indirect => format!("field '{path}' cannot be read field by field"),
            Text::Other(text) if path.is_empty() => format!("cannot convert the message: {text}"),
            Text::Other(text) => format!("field '{path}': {text}"),
        })
    }
}

type Staged = Result<(), Problem>;

impl Stager {
    pub(crate) fn new(py: Python<'_>, schema: &Schema) -> Option<Self> {
        let at = schema
            .fields()
            .iter()
            .position(|f| f.name() == TIMESTAMP_COLUMN && *f.data_type() == DataType::Int64)?;
        let members = schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != at)
            .map(|(_, f)| member(py, f))
            .collect::<Option<Vec<_>>>()?;
        Some(Self { members })
    }

    pub(crate) fn stage(&self, value: &Bound<'_, PyAny>, row: &mut Row) -> Staged {
        row.clear();
        if let Ok(dict) = value.cast::<PyDict>() {
            return stage_dict(&self.members, dict, false, None, row);
        }
        let models = base_model(value.py());
        if is_model(value, models) {
            return stage_dict(&self.members, &model_fields(value)?, false, models, row);
        }
        Err(Problem::new(format!(
            "expected a dict, got {}",
            type_name(value)
        )))
    }
}

fn member(py: Python<'_>, field: &FieldRef) -> Option<Member> {
    let block = match field.data_type() {
        DataType::Boolean => Some(Block::Bool),
        DataType::Utf8 | DataType::Utf8View => Some(Block::Str),
        DataType::Binary | DataType::BinaryView => Some(Block::Bytes),
        DataType::Int8 => Some(Block::I8),
        DataType::Int16 => Some(Block::I16),
        DataType::Int32 => Some(Block::I32),
        DataType::Int64 => Some(Block::I64),
        DataType::UInt8 => Some(Block::U8),
        DataType::UInt16 => Some(Block::U16),
        DataType::UInt32 => Some(Block::U32),
        DataType::UInt64 => Some(Block::U64),
        DataType::Float16 => Some(Block::F16),
        DataType::Float32 => Some(Block::F32),
        DataType::Float64 => Some(Block::F64),
        _ => None,
    };
    Some(Member {
        name: PyString::intern(py, field.name()).unbind(),
        bytes_name: PyBytes::new(py, field.name().as_bytes()).unbind(),
        nullable: field.is_nullable(),
        kind: kind(py, field.data_type())?,
        block,
    })
}

fn block(
    value: &Bound<'_, PyAny>,
    item: &Member,
    flatten: bool,
) -> Result<Option<ArrayRef>, Problem> {
    let Some(kind) = item.block else {
        return Ok(None);
    };
    if let Ok(list) = value.cast::<PyList>() {
        if list.len() < BLOCK_MIN {
            return Ok(None);
        }
        return items(list.iter(), list.len(), item, kind).map(Some);
    }
    if let Ok(tuple) = value.cast::<PyTuple>() {
        if tuple.len() < BLOCK_MIN {
            return Ok(None);
        }
        return items(tuple.iter(), tuple.len(), item, kind).map(Some);
    }
    Ok(array(value, kind, flatten))
}

#[allow(
    clippy::cast_possible_truncation,
    reason = "every integer is checked against the range of its column first, and a float is narrowed to float32 on purpose"
)]
fn items<'py>(
    values: impl Iterator<Item = Bound<'py, PyAny>>,
    len: usize,
    item: &Member,
    kind: Block,
) -> Result<ArrayRef, Problem> {
    macro_rules! build {
        ($builder:expr, |$v:ident| $convert:expr) => {{
            let mut builder = $builder;
            for $v in values {
                if $v.is_none() {
                    if !item.nullable {
                        return Err(Problem::of(Text::NullItem));
                    }
                    builder.append_null();
                } else {
                    builder.append_value($convert);
                }
            }
            Arc::new(builder.finish()) as ArrayRef
        }};
    }
    macro_rules! ints {
        ($builder:ty, $kind:ty, $name:literal, $min:expr) => {
            build!(
                <$builder>::with_capacity(len),
                |v| int_in(&v, $name, $min, <$kind>::MAX.into())? as $kind
            )
        };
    }
    macro_rules! uints {
        ($builder:ty, $kind:ty, $name:literal) => {
            build!(
                <$builder>::with_capacity(len),
                |v| uint_in(&v, $name, <$kind>::MAX.into())? as $kind
            )
        };
    }
    Ok(match kind {
        Block::Bool => build!(BooleanBuilder::with_capacity(len), |v| as_bool(&v)?),
        Block::Str => {
            let mut builder = StringBuilder::with_capacity(len, len * 8);
            for v in values {
                if let Ok(text) = v.cast::<PyString>() {
                    builder.append_value(text.to_str().map_err(|e| Problem::failed(v.py(), e))?);
                } else if v.is_none() {
                    if !item.nullable {
                        return Err(Problem::of(Text::NullItem));
                    }
                    builder.append_null();
                } else {
                    builder.append_value(str_of(&v)?);
                }
            }
            Arc::new(builder.finish())
        }
        Block::Bytes => {
            let mut builder = BinaryBuilder::with_capacity(len, len * 8);
            for v in values {
                if let Ok(bytes) = v.cast::<PyBytes>() {
                    builder.append_value(bytes.as_bytes());
                } else if v.is_none() {
                    if !item.nullable {
                        return Err(Problem::of(Text::NullItem));
                    }
                    builder.append_null();
                } else {
                    builder.append_value(bytes_of(&v)?);
                }
            }
            Arc::new(builder.finish())
        }
        Block::I8 => ints!(Int8Builder, i8, "int8", i8::MIN.into()),
        Block::I16 => ints!(Int16Builder, i16, "int16", i16::MIN.into()),
        Block::I32 => ints!(Int32Builder, i32, "int32", i32::MIN.into()),
        Block::I64 => ints!(Int64Builder, i64, "int64", i64::MIN.into()),
        Block::U8 => uints!(UInt8Builder, u8, "uint8"),
        Block::U16 => uints!(UInt16Builder, u16, "uint16"),
        Block::U32 => uints!(UInt32Builder, u32, "uint32"),
        Block::U64 => uints!(UInt64Builder, u64, "uint64"),
        Block::F16 => build!(Float16Builder::with_capacity(len), |v| F16::from_f64(
            as_float(&v, Width::Half)?
        )),
        Block::F32 => build!(
            Float32Builder::with_capacity(len),
            |v| as_float(&v, Width::Single)? as f32
        ),
        Block::F64 => build!(Float64Builder::with_capacity(len), |v| as_float(
            &v,
            Width::Double
        )?),
    })
}

fn array(value: &Bound<'_, PyAny>, kind: Block, flatten: bool) -> Option<ArrayRef> {
    fn read<T: Element>(value: &Bound<'_, PyAny>) -> Option<Vec<T>> {
        let buffer = PyBuffer::<T>::get(value).ok()?;
        if !native(buffer.format()) {
            return None;
        }
        buffer.to_vec(value.py()).ok()
    }
    if matches!(kind, Block::Str | Block::Bytes) {
        return None;
    }
    if !numpy(value.py()).is_some_and(|numpy| is_a(value, &numpy.ndarray)) {
        return None;
    }
    if !flatten && value.getattr("ndim").ok()?.extract::<usize>().ok()? != 1 {
        return None;
    }
    Some(match kind {
        Block::Str | Block::Bytes => return None,
        Block::Bool => {
            let flags: Vec<bool> = read::<Flag>(value)?.iter().map(|f| f.0 != 0).collect();
            Arc::new(BooleanArray::from(flags))
        }
        Block::F16 => {
            let bits: Vec<u16> = read::<Half>(value)?.into_iter().map(|h| h.0).collect();
            let len = bits.len();
            Arc::new(Float16Array::new(
                ScalarBuffer::new(Buffer::from_vec(bits), 0, len),
                None,
            ))
        }
        Block::I8 => Arc::new(Int8Array::from(read::<i8>(value)?)),
        Block::I16 => Arc::new(Int16Array::from(read::<i16>(value)?)),
        Block::I32 => Arc::new(Int32Array::from(read::<i32>(value)?)),
        Block::I64 => Arc::new(Int64Array::from(read::<i64>(value)?)),
        Block::U8 => Arc::new(UInt8Array::from(read::<u8>(value)?)),
        Block::U16 => Arc::new(UInt16Array::from(read::<u16>(value)?)),
        Block::U32 => Arc::new(UInt32Array::from(read::<u32>(value)?)),
        Block::U64 => Arc::new(UInt64Array::from(read::<u64>(value)?)),
        Block::F32 => Arc::new(Float32Array::from(read::<f32>(value)?)),
        Block::F64 => Arc::new(Float64Array::from(read::<f64>(value)?)),
    })
}

fn kind(py: Python<'_>, data_type: &DataType) -> Option<Kind> {
    Some(match data_type {
        DataType::Boolean => Kind::Bool,
        DataType::Int8 => Kind::Int("int8", i8::MIN.into(), i8::MAX.into()),
        DataType::Int16 => Kind::Int("int16", i16::MIN.into(), i16::MAX.into()),
        DataType::Int32 => Kind::Int("int32", i32::MIN.into(), i32::MAX.into()),
        DataType::Int64 => Kind::Int("int64", i64::MIN.into(), i64::MAX.into()),
        DataType::UInt8 => Kind::UInt("uint8", u8::MAX.into()),
        DataType::UInt16 => Kind::UInt("uint16", u16::MAX.into()),
        DataType::UInt32 => Kind::UInt("uint32", u32::MAX.into()),
        DataType::UInt64 => Kind::UInt("uint64", u64::MAX),
        DataType::Float16 => Kind::Float(Width::Half),
        DataType::Float32 => Kind::Float(Width::Single),
        DataType::Float64 => Kind::Float(Width::Double),
        DataType::Utf8 | DataType::Utf8View => Kind::Str,
        DataType::Binary | DataType::BinaryView => Kind::Bytes,
        DataType::Struct(fields) => Kind::Struct(
            fields
                .iter()
                .map(|f| member(py, f))
                .collect::<Option<Vec<_>>>()?,
        ),
        DataType::List(item) => Kind::List(Box::new(member(py, item)?)),
        DataType::FixedSizeList(item, size) => {
            Kind::Fixed(usize::try_from(*size).ok()?, Box::new(member(py, item)?))
        }
        _ => return None,
    })
}

fn stage_dict(
    members: &[Member],
    dict: &Bound<'_, PyDict>,
    nested: bool,
    models: Models,
    out: &mut Row,
) -> Staged {
    let py = dict.py();
    let failed = |e: PyErr, name: &Bound<'_, PyString>| Problem::failed(py, e).within(name);
    for m in members {
        let name = m.name.bind(py);
        let mut item = dict.get_item(name).map_err(|e| failed(e, name))?;
        if item.is_none() && nested {
            item = dict
                .get_item(m.bytes_name.bind(py))
                .map_err(|e| failed(e, name))?;
        }
        match item {
            Some(item) => m.stage(&item, models, out),
            None => m.stage(&py.None().into_bound(py), models, out),
        }
        .map_err(|e| e.within(name))?;
    }
    Ok(())
}

fn stage_struct(
    members: &[Member],
    value: &Bound<'_, PyAny>,
    models: Models,
    out: &mut Row,
) -> Staged {
    if models.is_some() {
        if !is_model(value, models) {
            return Err(Problem::of(Text::Indirect));
        }
        return stage_dict(members, &model_fields(value)?, false, models, out);
    }
    if let Ok(dict) = value.cast::<PyDict>() {
        return stage_dict(members, dict, true, models, out);
    }
    if !value.is_instance_of::<PyTuple>() && is_sequence(value) {
        return stage_pairs(members, value, models, out);
    }
    let Ok(tuple) = value.cast::<PyTuple>() else {
        return Err(Problem::new(format!(
            "expected a dict, got {}",
            type_name(value)
        )));
    };
    if tuple.len() != members.len() {
        return Err(Problem::new(format!(
            "expected {} values, got a tuple of {}",
            members.len(),
            tuple.len()
        )));
    }
    let py = value.py();
    for (m, item) in members.iter().zip(tuple.iter()) {
        m.stage(&item, models, out)
            .map_err(|e| e.within(m.name.bind(py)))?;
    }
    Ok(())
}

fn stage_pairs(
    members: &[Member],
    value: &Bound<'_, PyAny>,
    models: Models,
    out: &mut Row,
) -> Staged {
    let py = value.py();
    let items = value
        .try_iter()
        .and_then(std::iter::Iterator::collect::<PyResult<Vec<_>>>)
        .map_err(|e| Problem::failed(py, e))?;
    let mut bytes = None;
    for item in &items {
        let (key, _) = pair(item)?;
        if key.is_instance_of::<PyString>() || key.is_instance_of::<PyBytes>() {
            bytes = Some(key.is_instance_of::<PyBytes>());
            break;
        }
    }
    let none = py.None().into_bound(py);
    for (i, m) in members.iter().enumerate() {
        let name = m.name.bind(py);
        let item = match (bytes, items.get(i)) {
            (Some(bytes), Some(item)) => {
                let (key, item) = pair(item)?;
                let expected = if bytes {
                    m.bytes_name.bind(py).as_any()
                } else {
                    name.as_any()
                };
                if key.ne(expected).map_err(|e| Problem::failed(py, e))? {
                    return Err(Problem::new(format!(
                        "expected the name {}, got {}",
                        repr(expected),
                        repr(&key)
                    )));
                }
                item
            }
            _ => none.clone(),
        };
        m.stage(&item, models, out).map_err(|e| e.within(name))?;
    }
    Ok(())
}

type Pair<'py> = (Bound<'py, PyAny>, Bound<'py, PyAny>);

fn pair<'py>(item: &Bound<'py, PyAny>) -> Result<Pair<'py>, Problem> {
    item.extract::<Pair<'py>>().map_err(|_| {
        Problem::new(format!(
            "expected a (name, value) pair, got {}",
            type_name(item)
        ))
    })
}

impl Member {
    #[allow(
        clippy::cast_possible_truncation,
        reason = "int_in has checked the integer against the range of its column, which fits an i64"
    )]
    fn stage(&self, value: &Bound<'_, PyAny>, models: Models, out: &mut Row) -> Staged {
        if value.is_none() {
            if !self.nullable {
                return Err(Problem::of(Text::Required));
            }
            out.push(RowValue::Null);
            return Ok(());
        }
        let staged = match &self.kind {
            Kind::Bool => RowValue::Bool(as_bool(value)?),
            Kind::Int(name, min, max) => RowValue::Int(int_in(value, name, *min, *max)? as i64),
            Kind::UInt(name, max) => RowValue::UInt(uint_in(value, name, *max)?),
            Kind::Float(width) => RowValue::Float(as_float(value, *width)?),
            Kind::Str => {
                match str_of(value)? {
                    Cow::Borrowed(text) => out.push_str(text),
                    Cow::Owned(text) => out.push_string(text),
                }
                return Ok(());
            }
            Kind::Bytes => {
                match bytes_of(value)? {
                    Cow::Borrowed(bytes) => out.push_bytes(bytes),
                    Cow::Owned(bytes) => out.push_vec(bytes),
                }
                return Ok(());
            }
            Kind::Struct(members) => {
                out.push(RowValue::Present);
                return stage_struct(members, value, models, out);
            }
            Kind::List(member) => {
                if models.is_some() && !value.is_instance_of::<PyList>() {
                    return Err(Problem::of(Text::Indirect));
                }
                if let Some(items) = block(value, member, false)? {
                    out.push(RowValue::Items(items));
                    return Ok(());
                }
                let at = out.len();
                out.push(RowValue::Len(0));
                let n = each(value, false, |v| member.stage(v, models, out).map_err(item))?;
                out.set(at, RowValue::Len(n));
                return Ok(());
            }
            Kind::Fixed(size, member) => {
                if models.is_some() && !value.is_instance_of::<PyList>() {
                    return Err(Problem::of(Text::Indirect));
                }
                if let Some(items) = block(value, member, true)? {
                    if items.len() != *size {
                        return Err(Problem::new(format!(
                            "expected {size} values, got {}",
                            items.len()
                        )));
                    }
                    out.push(RowValue::Items(items));
                    return Ok(());
                }
                let at = out.len();
                out.push(RowValue::Len(0));
                let n = each(value, true, |v| member.stage(v, models, out).map_err(item))?;
                if n != *size {
                    return Err(Problem::new(format!("expected {size} values, got {n}")));
                }
                out.set(at, RowValue::Len(n));
                return Ok(());
            }
        };
        out.push(staged);
        Ok(())
    }
}

fn each(
    value: &Bound<'_, PyAny>,
    flatten: bool,
    mut stage: impl FnMut(&Bound<'_, PyAny>) -> Staged,
) -> Result<usize, Problem> {
    let py = value.py();
    let mut n = 0;
    let mut one = |item: &Bound<'_, PyAny>| {
        n += 1;
        stage(item)
    };
    let failed = |e: PyErr| Problem::failed(py, e);
    if let Ok(list) = value.cast::<PyList>() {
        for item in list.iter() {
            one(&item)?;
        }
    } else if let Ok(tuple) = value.cast::<PyTuple>() {
        for item in tuple.iter() {
            one(&item)?;
        }
    } else if numpy(py).is_some_and(|numpy| is_a(value, &numpy.ndarray)) {
        let ndim: usize = value
            .getattr("ndim")
            .and_then(|ndim| ndim.extract())
            .map_err(failed)?;
        let flat = if ndim == 1 {
            value.clone()
        } else if flatten {
            value.call_method0("ravel").map_err(failed)?
        } else {
            return Err(Problem::new(format!(
                "expected a 1-dimensional array, got {ndim} dimensions"
            )));
        };
        for item in flat.try_iter().map_err(failed)? {
            one(&item.map_err(failed)?)?;
        }
    } else if value.is_instance_of::<PySet>()
        || value.is_instance_of::<PyDictValues>()
        || is_sequence(value)
    {
        for item in value.try_iter().map_err(failed)? {
            one(&item.map_err(failed)?)?;
        }
    } else {
        return Err(Problem::new(format!(
            "expected a list, got {}",
            type_name(value)
        )));
    }
    Ok(n)
}

fn is_sequence(value: &Bound<'_, PyAny>) -> bool {
    if value.is_instance_of::<PyDict>() || value.is_instance_of::<PyFrozenSet>() {
        return false;
    }
    // SAFETY: `value` is a live object.
    unsafe { pyo3::ffi::PySequence_Check(value.as_ptr()) == 1 }
}

fn as_bool(value: &Bound<'_, PyAny>) -> Result<bool, Problem> {
    if let Ok(flag) = value.cast::<PyBool>() {
        return Ok(flag.is_true());
    }
    value
        .extract::<bool>()
        .map_err(|_| Problem::new(format!("expected a bool, got {}", type_name(value))))
}

fn int_in(value: &Bound<'_, PyAny>, name: &str, min: i128, max: i128) -> Result<i128, Problem> {
    let n = as_int(value)?;
    if n < min || n > max {
        return Err(Problem::new(format!("value {n} does not fit {name}")));
    }
    Ok(n)
}

fn small_int(value: &Bound<'_, PyAny>) -> Option<i128> {
    if !value.is_exact_instance_of::<PyInt>() {
        return None;
    }
    let mut overflow = 0;
    // SAFETY: `value` is a live `int`, and `overflow` is valid for writes.
    let n = unsafe { pyo3::ffi::PyLong_AsLongLongAndOverflow(value.as_ptr(), &raw mut overflow) };
    (overflow == 0).then_some(n.into())
}

#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "int_in has checked that the integer is between 0 and max"
)]
fn uint_in(value: &Bound<'_, PyAny>, name: &str, max: u64) -> Result<u64, Problem> {
    if value.is_exact_instance_of::<PyInt>() {
        // SAFETY: `value` is a live `int`.
        let n = unsafe { pyo3::ffi::PyLong_AsUnsignedLongLong(value.as_ptr()) };
        // SAFETY: `value` is a `Bound`, so the thread is attached to the interpreter.
        if n != u64::MAX || unsafe { pyo3::ffi::PyErr_Occurred().is_null() } {
            if n > max {
                return Err(Problem::new(format!("value {n} does not fit {name}")));
            }
            return Ok(n);
        }
        // SAFETY: `value` is a `Bound`, so the thread is attached to the interpreter.
        unsafe { pyo3::ffi::PyErr_Clear() };
    }
    Ok(int_in(value, name, 0, max.into())? as u64)
}

fn as_int(value: &Bound<'_, PyAny>) -> Result<i128, Problem> {
    if let Some(n) = small_int(value) {
        return Ok(n);
    }
    let py = value.py();
    if value.is_instance_of::<PyBool>() {
        return Err(Problem::new("expected an integer, got bool"));
    }
    let error = match value.extract::<i128>() {
        Ok(n) => return Ok(n),
        Err(error) => error,
    };
    if !error.is_instance_of::<PyException>(py) {
        return Err(Problem::of(Text::Raised(error)));
    }
    if value.is_instance_of::<PyInt>() || error.is_instance_of::<PyOverflowError>(py) {
        return Err(Problem::new(format!("value {value} is too large")));
    }
    let not_int = || Problem::new(format!("expected an integer, got {}", type_name(value)));
    // SAFETY: the pointer is the type of `value`, which is a live object.
    let slot =
        unsafe { pyo3::ffi::PyType_GetSlot(value.get_type().as_type_ptr(), pyo3::ffi::Py_nb_int) };
    if slot.is_null() {
        return Err(not_int());
    }
    // SAFETY: the slot is not null, and `nb_int` is always a `unaryfunc`.
    let convert: pyo3::ffi::unaryfunc = unsafe { std::mem::transmute(slot) };
    // SAFETY: `convert` belongs to the type of `value`, and returns a new reference, or null with
    // an exception set.
    let number =
        unsafe { Bound::from_owned_ptr_or_err(py, convert(value.as_ptr())) }.map_err(|e| {
            Problem::or_raised(py, e, |_| {
                format!("expected an integer, got {} {value}", type_name(value))
            })
        })?;
    let number = number.cast_into::<PyInt>().map_err(|_| not_int())?;
    number
        .extract::<i128>()
        .map_err(|_| Problem::new(format!("value {number} is too large")))
}

#[inline]
fn as_float(value: &Bound<'_, PyAny>, width: Width) -> Result<f64, Problem> {
    match value.cast::<PyFloat>() {
        Ok(float) => Ok(float.value()),
        Err(_) => other_float(value, width),
    }
}

#[cold]
fn other_float(value: &Bound<'_, PyAny>, width: Width) -> Result<f64, Problem> {
    if value.is_instance_of::<PyInt>() {
        return int_float(value, width);
    }
    if let Some(numpy) = numpy(value.py()) {
        if is_a(value, &numpy.floating) {
            if matches!(width, Width::Half) && !is_a(value, &numpy.half) {
                return Err(Problem::new(format!(
                    "expected a float or numpy.float16, got {}",
                    type_name(value)
                )));
            }
            return value
                .extract::<f64>()
                .map_err(|e| Problem::failed(value.py(), e));
        }
        if is_a(value, &numpy.integer) {
            return int_float(value, width);
        }
    }
    Err(Problem::new(format!(
        "expected a float, got {}",
        type_name(value)
    )))
}

#[allow(
    clippy::cast_precision_loss,
    reason = "the check above keeps the integer within those a float holds exactly"
)]
fn int_float(value: &Bound<'_, PyAny>, width: Width) -> Result<f64, Problem> {
    let n = match small_int(value) {
        Some(n) => n,
        None => value
            .extract::<i128>()
            .map_err(|_| Problem::new(format!("value {value} is too large")))?,
    };
    let (bits, limit) = match width {
        Width::Single => (32, 1_i128 << 24),
        Width::Half | Width::Double => (64, 1_i128 << 53),
    };
    if n.abs() > limit {
        return Err(Problem::new(format!(
            "value {n} is outside the range a float{bits} holds exactly"
        )));
    }
    Ok(n as f64)
}

fn str_of<'a>(value: &'a Bound<'_, PyAny>) -> Result<Cow<'a, str>, Problem> {
    if let Ok(text) = value.cast::<PyString>() {
        return text
            .to_str()
            .map(Cow::Borrowed)
            .map_err(|e| Problem::failed(value.py(), e));
    }
    let not_utf8 = || Problem::new("bytes are not a UTF-8 string");
    if let Ok(bytes) = value.cast::<PyBytes>() {
        return std::str::from_utf8(bytes.as_bytes())
            .map(Cow::Borrowed)
            .map_err(|_| not_utf8());
    }
    if let Ok(bytes) = value.cast::<PyByteArray>() {
        return String::from_utf8(bytes.to_vec())
            .map(Cow::Owned)
            .map_err(|_| not_utf8());
    }
    let bytes = if value.is_instance_of::<PyMemoryView>() {
        view_bytes(value)?
    } else {
        return Err(Problem::new(format!(
            "expected a string, got {}",
            type_name(value)
        )));
    };
    String::from_utf8(bytes)
        .map(Cow::Owned)
        .map_err(|_| not_utf8())
}

fn view_bytes(value: &Bound<'_, PyAny>) -> Result<Vec<u8>, Problem> {
    let py = value.py();
    if let Ok(buffer) = PyBuffer::<u8>::get(value) {
        return buffer.to_vec(py).map_err(|e| Problem::failed(py, e));
    }
    value
        .call_method0("tobytes")
        .and_then(|bytes| Ok(bytes.cast_into::<PyBytes>()?.as_bytes().to_vec()))
        .map_err(|e| Problem::failed(py, e))
}

fn bytes_of<'a>(value: &'a Bound<'_, PyAny>) -> Result<Cow<'a, [u8]>, Problem> {
    if let Ok(bytes) = value.cast::<PyBytes>() {
        return Ok(Cow::Borrowed(bytes.as_bytes()));
    }
    if let Ok(text) = value.cast::<PyString>() {
        return text
            .to_str()
            .map(|s| Cow::Borrowed(s.as_bytes()))
            .map_err(|e| Problem::failed(value.py(), e));
    }
    if let Ok(bytes) = value.cast::<PyByteArray>() {
        return Ok(Cow::Owned(bytes.to_vec()));
    }
    if value.is_instance_of::<PyMemoryView>() {
        return view_bytes(value).map(Cow::Owned);
    }
    Err(Problem::new(format!(
        "expected bytes, got {}",
        type_name(value)
    )))
}

fn type_name(value: &Bound<'_, PyAny>) -> String {
    value
        .get_type()
        .name()
        .map_or_else(|_| "an object".to_owned(), |name| name.to_string())
}

fn repr(value: &Bound<'_, PyAny>) -> String {
    value
        .repr()
        .map_or_else(|_| type_name(value), |text| text.to_string())
}

fn text(py: Python<'_>, error: &PyErr) -> String {
    error
        .value(py)
        .str()
        .map_or_else(|_| error.to_string(), |text| text.to_string())
}

fn item(problem: Problem) -> Problem {
    if problem.path.is_empty() && matches!(problem.text, Text::Required) {
        Problem::of(Text::NullItem)
    } else {
        problem
    }
}

#[pyfunction]
pub(crate) fn encode_rows(
    py: Python<'_>,
    schema: &Bound<'_, PyAny>,
    timestamps: Vec<i64>,
    rows: &Bound<'_, PyList>,
) -> PyResult<RawBatch> {
    let schema = import_schema(schema)?;
    let stager = Stager::new(py, &schema)
        .ok_or_else(|| invalid("the schema has types that rows of values do not support"))?;
    if timestamps.len() != rows.len() {
        return Err(invalid(format!(
            "{} timestamps for {} rows",
            timestamps.len(),
            rows.len()
        )));
    }
    let mut encoder = RowEncoder::new(&schema).map_err(to_py)?;
    let mut values = take_row();
    let staged = rows
        .iter()
        .zip(timestamps)
        .try_for_each(|(row, timestamp_ns)| {
            let staged = match stager.stage(&row, &mut values) {
                Err(problem) if problem.is_indirect() => {
                    match row.call_method0(pyo3::intern!(py, "_encode")) {
                        Ok(encoded) => stager.stage(&encoded, &mut values),
                        Err(error) => Err(Problem::failed(py, error)),
                    }
                }
                staged => staged,
            };
            staged.map_err(|problem| match problem.into_message() {
                Ok(message) => invalid(message),
                Err(error) => error,
            })?;
            encoder.push(timestamp_ns, &values).map_err(to_py)
        });
    put_row(values);
    staged?;
    Ok(RawBatch::new(encoder.finish().map_err(to_py)?))
}
