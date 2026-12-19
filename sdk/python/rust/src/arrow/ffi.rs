//! Passes schemas, batches and streams between Rust and Python through the Arrow C data interface.

use std::cell::RefCell;
use std::ffi::{CStr, c_char, c_int, c_void};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::pin;
use std::ptr;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Instant;

use arrow_array::ffi::{FFI_ArrowArray, from_ffi_and_data_type};
use arrow_array::ffi_stream::FFI_ArrowArrayStream;
use arrow_array::{Array, RecordBatch, RecordBatchReader, StructArray, make_array};
use arrow_data::ArrayData;
use arrow_schema::ffi::FFI_ArrowSchema;
use arrow_schema::{ArrowError, DataType, Schema, SchemaRef, UnionMode};
use pyo3::exceptions::PyException;
use pyo3::prelude::*;
use pyo3::types::{PyCapsule, PyCapsuleMethods, PyTuple};

use crate::errors::invalid;
use crate::runtime::{ProcessBound, SIGNAL_CHECK_INTERVAL, block_on, on_main_thread, runtime};

#[pyclass(frozen, module = "mosaicolabs._core")]
pub(crate) struct SchemaHolder(pub(crate) SchemaRef);

#[pymethods]
impl SchemaHolder {
    fn __arrow_c_schema__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyCapsule>> {
        schema_capsule(py, &self.0)
    }
}

#[pyclass(frozen, module = "mosaicolabs._core")]
pub(crate) struct RawBatch {
    batch: RecordBatch,
    exported: OnceLock<Exported>,
}

struct Exported(*mut FFI_ArrowArray);

// SAFETY: the pointer owns the array, as a `Box` would, and `FFI_ArrowArray` is `Send`.
unsafe impl Send for Exported {}
// SAFETY: a shared `Exported` is only used to read the address of the array.
unsafe impl Sync for Exported {}

impl Drop for Exported {
    fn drop(&mut self) {
        // SAFETY: the pointer comes from `Box::into_raw`, and the box is freed only here.
        drop(unsafe { Box::from_raw(self.0) });
    }
}

impl RawBatch {
    pub(crate) fn new(batch: RecordBatch) -> Self {
        Self {
            batch,
            exported: OnceLock::new(),
        }
    }
}

#[pymethods]
impl RawBatch {
    fn array_address(&self) -> usize {
        let exported = self.exported.get_or_init(|| {
            let data = StructArray::from(self.batch.clone()).into_data();
            Exported(Box::into_raw(Box::new(FFI_ArrowArray::new(&data))))
        });
        exported.0 as usize
    }

    #[pyo3(signature = (requested_schema = None))]
    fn __arrow_c_array__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyTuple>> {
        let _ = requested_schema;
        let schema = schema_capsule(py, &self.batch.schema())?;
        let data = StructArray::from(self.batch.clone()).into_data();
        let array = PyCapsule::new_with_value(py, FFI_ArrowArray::new(&data), c"arrow_array")?;
        PyTuple::new(py, [schema.into_any(), array.into_any()])
    }
}

pub(crate) fn schema_capsule<'py>(
    py: Python<'py>,
    schema: &Schema,
) -> PyResult<Bound<'py, PyCapsule>> {
    let ffi = FFI_ArrowSchema::try_from(schema).map_err(arrow_error)?;
    PyCapsule::new_with_value(py, ffi, c"arrow_schema")
}

struct SharedStream {
    handle: ProcessBound<mosaico_core::CloseHandle>,
    stream: Mutex<FFI_ArrowArrayStream>,
}

pub(crate) fn stream_capsule(
    py: Python<'_>,
    reader: BlockingReader,
) -> PyResult<Bound<'_, PyCapsule>> {
    let shared = Arc::new(SharedStream {
        handle: ProcessBound::new(reader.streamer.get()?.close_handle()),
        stream: Mutex::new(FFI_ArrowArrayStream::new(Box::new(reader))),
    });
    let stream = FFI_ArrowArrayStream {
        get_schema: Some(get_schema),
        get_next: Some(get_next),
        get_last_error: Some(get_last_error),
        release: Some(release),
        private_data: Arc::into_raw(shared).cast_mut().cast(),
    };
    PyCapsule::new_with_value(py, stream, c"arrow_array_stream")
}

/// # Safety
///
/// `stream` must point to a stream made by `stream_capsule`, released or not. No other thread may
/// release it until `call` starts.
unsafe fn with_stream<T>(
    stream: *mut FFI_ArrowArrayStream,
    call: impl FnOnce(&mut FFI_ArrowArrayStream) -> Option<T>,
) -> Result<T, &'static CStr> {
    const IN_USE: &CStr = c"the stream is in use by another call";

    // SAFETY: the caller passes a valid stream.
    let shared = unsafe { (*stream).private_data }
        .cast_const()
        .cast::<SharedStream>();
    if shared.is_null() {
        return Err(c"the stream is closed");
    }
    // SAFETY: the pointer comes from `Arc::into_raw`, and `release` clears it when it gives the
    // reference back. The new reference keeps the data alive if the stream is released during
    // `call`.
    let shared = unsafe {
        Arc::increment_strong_count(shared);
        Arc::from_raw(shared)
    };
    let mut stream = shared.stream.try_lock().map_err(|_| IN_USE)?;
    call(&mut stream).ok_or(IN_USE)
}

/// # Safety
///
/// `stream` must be a stream made by `stream_capsule`, used as the Arrow C stream interface
/// requires, and `out` must be valid for writes.
unsafe extern "C" fn get_schema(
    stream: *mut FFI_ArrowArrayStream,
    out: *mut FFI_ArrowSchema,
) -> c_int {
    // SAFETY: the pointers are valid, and the interface does not allow concurrent calls. `inner` is
    // the stream that owns this callback.
    unsafe { with_stream(stream, |inner| Some(inner.get_schema?(inner, out))) }
        .unwrap_or(libc::EBUSY)
}

/// # Safety
///
/// `stream` must be a stream made by `stream_capsule`, used as the Arrow C stream interface
/// requires, and `out` must be valid for writes.
unsafe extern "C" fn get_next(
    stream: *mut FFI_ArrowArrayStream,
    out: *mut FFI_ArrowArray,
) -> c_int {
    // SAFETY: the pointers are valid, and the interface does not allow concurrent calls. `inner` is
    // the stream that owns this callback.
    unsafe { with_stream(stream, |inner| Some(inner.get_next?(inner, out))) }.unwrap_or(libc::EBUSY)
}

/// # Safety
///
/// `stream` must be a stream made by `stream_capsule`, used as the Arrow C stream interface
/// requires. It may already be released.
unsafe extern "C" fn get_last_error(stream: *mut FFI_ArrowArrayStream) -> *const c_char {
    // SAFETY: the pointer is valid, and the interface does not allow concurrent calls. `inner` is
    // the stream that owns this callback.
    let message = unsafe {
        with_stream(stream, |inner| {
            let message = inner.get_last_error?(inner);
            (!message.is_null()).then_some(message)
        })
    };
    message.unwrap_or_else(CStr::as_ptr)
}

/// # Safety
///
/// `stream` must be a stream made by `stream_capsule` and not released yet.
unsafe extern "C" fn release(stream: *mut FFI_ArrowArrayStream) {
    // SAFETY: the stream is not released yet, so it still owns the reference of `Arc::into_raw`.
    let shared: Arc<SharedStream> = unsafe {
        (*stream).release = None;
        Arc::from_raw(ptr::replace(&raw mut (*stream).private_data, ptr::null_mut()).cast())
    };
    let in_use = Arc::strong_count(&shared) > 1;
    if in_use && let Some(handle) = shared.handle.here() {
        handle.close();
    }
}

pub(crate) fn import_schema(object: &Bound<'_, PyAny>) -> PyResult<SchemaRef> {
    let capsule = object.call_method0("__arrow_c_schema__")?;
    let capsule = capsule.cast::<PyCapsule>()?;
    let pointer = capsule.pointer_checked(Some(c"arrow_schema"))?;
    // SAFETY: in the Arrow PyCapsule interface, a capsule named `arrow_schema` holds an
    // `ArrowSchema`. The capsule is alive until the end of the function.
    let ffi = unsafe { pointer.cast::<FFI_ArrowSchema>().as_ref() };
    if ffi.release.is_none() {
        return Err(invalid("the Arrow schema was already consumed"));
    }
    let schema = catch_unwind(AssertUnwindSafe(|| Schema::try_from(ffi)))
        .map_err(|_| invalid("cannot import the schema: inconsistent Arrow data"))?
        .map_err(arrow_error)?;
    Ok(Arc::new(schema))
}

pub(crate) struct KnownSchema {
    description: Vec<u8>,
    data_type: DataType,
    schema: SchemaRef,
}

impl KnownSchema {
    fn parse(ffi: &FFI_ArrowSchema, description: Vec<u8>) -> Result<Self, String> {
        let data_type = DataType::try_from(ffi).map_err(|e| e.to_string())?;
        let DataType::Struct(fields) = &data_type else {
            return Err(format!(
                "expected a record batch, got an array of {data_type}"
            ));
        };
        let metadata = ffi.metadata().map_err(|e| e.to_string())?;
        let schema = Arc::new(Schema::new_with_metadata(fields.clone(), metadata));
        Ok(Self {
            description,
            data_type,
            schema,
        })
    }
}

pub(crate) struct Imported {
    known: Arc<KnownSchema>,
    data: ArrayData,
}

impl Imported {
    pub(crate) fn known(&self) -> &Arc<KnownSchema> {
        &self.known
    }

    pub(crate) fn batch(self) -> Result<RecordBatch, String> {
        RecordBatch::from(StructArray::from(self.data))
            .with_schema(self.known.schema.clone())
            .map_err(|e| e.to_string())
    }

    pub(crate) fn owned(self) -> Result<RecordBatch, String> {
        catch_unwind(AssertUnwindSafe(move || {
            let rows = self.data.len();
            let columns = self
                .data
                .child_data()
                .iter()
                .map(|child| make_array(crate::arrow::copy::copy(child)))
                .collect();
            // SAFETY: `import_struct` makes sure that `data` has one child for each field of the
            // schema, of the same type and with `rows` rows. `copy` keeps the type and the length.
            unsafe { RecordBatch::new_unchecked(self.known.schema.clone(), columns, rows) }
        }))
        .map_err(|_| "cannot copy the record batch: inconsistent Arrow data".to_owned())
    }
}

pub(crate) fn import_batch(
    object: &Bound<'_, PyAny>,
    known: Option<Arc<KnownSchema>>,
) -> PyResult<Result<Imported, String>> {
    let pair = match object.call_method0("__arrow_c_array__") {
        Ok(pair) => pair,
        Err(e) if !e.is_instance_of::<PyException>(object.py()) => return Err(e),
        Err(e) => {
            let kind = object.get_type().name().map(|n| n.to_string());
            return Ok(Err(format!(
                "expected an Arrow record batch, got {}: {e}",
                kind.unwrap_or_default()
            )));
        }
    };
    Ok(import_pair(&pair, known))
}

fn import_pair(
    pair: &Bound<'_, PyAny>,
    known: Option<Arc<KnownSchema>>,
) -> Result<Imported, String> {
    let (schema, array) = pair
        .extract::<(Bound<'_, PyAny>, Bound<'_, PyAny>)>()
        .map_err(|e: PyErr| e.to_string())?;
    let schema = schema.cast::<PyCapsule>().map_err(|e| e.to_string())?;
    let array = array.cast::<PyCapsule>().map_err(|e| e.to_string())?;
    let schema = schema
        .pointer_checked(Some(c"arrow_schema"))
        .map_err(|e| e.to_string())?;
    let array = array
        .pointer_checked(Some(c"arrow_array"))
        .map_err(|e| e.to_string())?;
    // SAFETY: in the Arrow PyCapsule interface, a capsule named `arrow_schema` holds an
    // `ArrowSchema`. The capsule is alive until the end of the function.
    let schema = unsafe { schema.cast::<FFI_ArrowSchema>().as_ref() };
    if schema.release.is_none() {
        return Err("the Arrow schema was already consumed".to_owned());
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
        return Err("the Arrow array was already consumed".to_owned());
    }
    catch_unwind(AssertUnwindSafe(|| import_struct(array, schema, known))).unwrap_or_else(|_| {
        Err("cannot import the record batch: inconsistent Arrow data".to_owned())
    })
}

fn import_struct(
    array: FFI_ArrowArray,
    schema: &FFI_ArrowSchema,
    known: Option<Arc<KnownSchema>>,
) -> Result<Imported, String> {
    let description = describe(schema);
    let known = match known {
        Some(known) if known.description == description => known,
        _ => Arc::new(KnownSchema::parse(schema, description)?),
    };
    // SAFETY: the array comes from the Arrow C data interface, and its schema describes this type.
    // `arrow-array` 58 also needs aligned offsets and lengths, which the interface only recommends.
    let data = unsafe { from_ffi_and_data_type(array, known.data_type.clone()) }
        .map_err(|e| e.to_string())?;
    let data = flatten_offsets(&data, 0, data.len());
    data.validate().map_err(|e| e.to_string())?;
    if data.null_count() > 0 {
        return Err("a record batch cannot have null rows".to_owned());
    }
    Ok(Imported { known, data })
}

#[repr(C)]
struct CSchema {
    format: *const c_char,
    name: *const c_char,
    metadata: *const c_char,
    flags: i64,
    n_children: i64,
    children: *const *const CSchema,
    dictionary: *const CSchema,
    release: *const c_void,
    private_data: *const c_void,
}

const ABSENT: u32 = u32::MAX;

fn describe(schema: &FFI_ArrowSchema) -> Vec<u8> {
    let mut out = Vec::with_capacity(1024);
    // SAFETY: `schema` is valid, because `import_pair` refuses a released one, and `CSchema` has
    // the same layout as `FFI_ArrowSchema`.
    unsafe { describe_node(ptr::from_ref(schema).cast::<CSchema>(), &mut out) };
    out
}

/// # Safety
///
/// `node` must point to a valid `ArrowSchema` of the Arrow C data interface, not released yet.
unsafe fn describe_node(node: *const CSchema, out: &mut Vec<u8>) {
    // SAFETY: the caller passes a valid `ArrowSchema`.
    let node = unsafe { &*node };
    // SAFETY: the format of a valid `ArrowSchema` is a C string.
    push_bytes(out, unsafe { c_string(node.format) });
    // SAFETY: the name of a valid `ArrowSchema` is null or a C string.
    push_bytes(out, unsafe { c_string(node.name) });
    // SAFETY: the metadata of a valid `ArrowSchema` is null or in the format of the interface.
    push_bytes(out, unsafe { metadata_bytes(node.metadata) });
    out.extend_from_slice(&node.flags.to_le_bytes());
    out.extend_from_slice(&node.n_children.to_le_bytes());
    for i in 0..usize::try_from(node.n_children).unwrap_or(0) {
        // SAFETY: a valid `ArrowSchema` has `n_children` children, all valid.
        unsafe { describe_node(*node.children.add(i), out) };
    }
    if node.dictionary.is_null() {
        out.push(0);
    } else {
        out.push(1);
        // SAFETY: the dictionary of a valid `ArrowSchema` is valid when it is not null.
        unsafe { describe_node(node.dictionary, out) };
    }
}

/// # Safety
///
/// `value` must be null or a C string that stays valid for `'a`.
unsafe fn c_string<'a>(value: *const c_char) -> Option<&'a [u8]> {
    // SAFETY: `value` is not null here, so the caller passes a valid C string.
    (!value.is_null()).then(|| unsafe { CStr::from_ptr(value) }.to_bytes())
}

/// # Safety
///
/// `metadata` must be null or point to metadata in the format of the Arrow C data interface,
/// and stay valid for `'a`.
unsafe fn metadata_bytes<'a>(metadata: *const c_char) -> Option<&'a [u8]> {
    if metadata.is_null() {
        return None;
    }
    let base = metadata.cast::<u8>();
    // SAFETY: `at` is the offset of an `i32`: the number of pairs, or the length of a key or value.
    let read = |at: usize| unsafe { base.add(at).cast::<i32>().read_unaligned() };
    let pairs = usize::try_from(read(0)).unwrap_or(0);
    let mut at = 4;
    for _ in 0..pairs * 2 {
        at += 4 + usize::try_from(read(at)).unwrap_or(0);
    }
    // SAFETY: the loop has moved `at` past the last value, so `at` is the size of the metadata.
    Some(unsafe { std::slice::from_raw_parts(base, at) })
}

fn push_bytes(out: &mut Vec<u8>, bytes: Option<&[u8]>) {
    match bytes {
        Some(bytes) => {
            out.extend_from_slice(&u32::try_from(bytes.len()).unwrap_or(ABSENT).to_le_bytes());
            out.extend_from_slice(bytes);
        }
        None => out.extend_from_slice(&ABSENT.to_le_bytes()),
    }
}

pub(crate) fn flatten_offsets(data: &ArrayData, start: usize, len: usize) -> ArrayData {
    if len == 0 {
        return ArrayData::new_empty(data.data_type());
    }
    let first = data.offset() + start;
    let (children, buffers) = match data.data_type() {
        DataType::Struct(_) => (flatten_children(data, first, len), Vec::new()),
        DataType::Union(_, UnionMode::Sparse) => (
            flatten_children(data, first, len),
            vec![data.buffers()[0].slice_with_length(first, len)],
        ),
        DataType::FixedSizeList(_, size) => {
            let size = usize::try_from(*size).unwrap_or_default();
            let values = flatten_offsets(&data.child_data()[0], first * size, len * size);
            (vec![values], Vec::new())
        }
        _ => {
            let children = data
                .child_data()
                .iter()
                .map(|child| flatten_offsets(child, 0, child.len()))
                .collect();
            let builder = data.slice(start, len).into_builder().child_data(children);
            // SAFETY: the new children have the same rows as those they replace.
            return unsafe { builder.build_unchecked() };
        }
    };
    let nulls = data.nulls().map(|nulls| nulls.slice(start, len));
    let builder = ArrayData::builder(data.data_type().clone())
        .len(len)
        .nulls(nulls)
        .buffers(buffers)
        .child_data(children);
    // SAFETY: the buffers, nulls and children hold `len` rows of `data`, moved to offset 0.
    unsafe { builder.build_unchecked() }
}

fn flatten_children(data: &ArrayData, first: usize, len: usize) -> Vec<ArrayData> {
    data.child_data()
        .iter()
        .map(|child| flatten_offsets(child, first, len))
        .collect()
}

pub(crate) fn arrow_error(error: ArrowError) -> PyErr {
    invalid(error.to_string())
}

pub(crate) struct BlockingReader {
    schema: SchemaRef,
    streamer: ProcessBound<mosaico_core::TopicBatchStreamer>,
    pending: Option<RecordBatch>,
    checked: Instant,
}

impl BlockingReader {
    pub(crate) fn new(
        schema: SchemaRef,
        streamer: mosaico_core::TopicBatchStreamer,
        pending: Option<RecordBatch>,
    ) -> Self {
        Self {
            schema,
            streamer: ProcessBound::new(streamer),
            pending,
            checked: Instant::now(),
        }
    }
}

impl Iterator for BlockingReader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(batch) = self.pending.take() {
            return Some(Ok(batch));
        }
        let streamer = match self.streamer.get_mut() {
            Ok(streamer) => streamer,
            Err(message) => return Some(Err(external(message))),
        };
        let checked = &mut self.checked;
        catch_unwind(AssertUnwindSafe(|| next_blocking(streamer, checked)))
            .unwrap_or_else(|_| Some(Err(external("internal error while reading the stream"))))
    }
}

impl RecordBatchReader for BlockingReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

fn next_blocking(
    streamer: &mut mosaico_core::TopicBatchStreamer,
    checked: &mut Instant,
) -> Option<Result<RecordBatch, ArrowError>> {
    let runtime = match runtime() {
        Ok(runtime) => runtime,
        Err(message) => return Some(Err(external(message))),
    };
    let mut next = pin!(streamer.next_batch());
    loop {
        let wait = SIGNAL_CHECK_INTERVAL.saturating_sub(checked.elapsed());
        let polled = block_on(runtime, async {
            tokio::time::timeout(wait, next.as_mut()).await
        });
        if checked.elapsed() >= SIGNAL_CHECK_INTERVAL {
            *checked = Instant::now();
            if let Some(message) = interrupted() {
                return Some(Err(external(message)));
            }
        }
        if let Ok(result) = polled {
            return result
                .map_err(|e| ArrowError::ExternalError(Box::new(e)))
                .transpose();
        }
    }
}

struct Gil(pyo3::ffi::PyGILState_STATE);

impl Drop for Gil {
    fn drop(&mut self) {
        // SAFETY: the state comes from the `PyGILState_Ensure` call of `interrupted`, on this
        // thread.
        unsafe { pyo3::ffi::PyGILState_Release(self.0) };
    }
}

fn interrupted() -> Option<String> {
    if !on_main_thread() {
        return None;
    }
    // SAFETY: this is the main thread of a running interpreter.
    let _gil = Gil(unsafe { pyo3::ffi::PyGILState_Ensure() });
    Python::attach(|py| {
        let error = py.check_signals().err()?;
        let name = error
            .get_type(py)
            .name()
            .map(|name| name.to_string())
            .unwrap_or_default();
        raise_later(error);
        Some(format!("interrupted by {name}"))
    })
}

thread_local! {
    static RAISED: RefCell<Option<PyErr>> = const { RefCell::new(None) };
}

fn raise_later(error: PyErr) {
    let first = RAISED.with_borrow_mut(|saved| saved.is_none() && saved.replace(error).is_none());
    // SAFETY: `Py_AddPendingCall` can be called from any thread, and `raise_saved` ignores its
    // argument.
    if first && unsafe { pyo3::ffi::Py_AddPendingCall(Some(raise_saved), ptr::null_mut()) } != 0 {
        RAISED.with_borrow_mut(Option::take);
    }
}

extern "C" fn raise_saved(_: *mut c_void) -> c_int {
    match RAISED.with_borrow_mut(Option::take) {
        Some(error) => {
            Python::attach(|py| {
                if let Some(handled) = handled(py) {
                    error.set_context(py, Some(handled));
                }
                error.restore(py);
            });
            -1
        }
        None => 0,
    }
}

fn handled(py: Python<'_>) -> Option<PyErr> {
    let info = py.import("sys").ok()?.call_method0("exc_info").ok()?;
    let value = info.get_item(1).ok()?;
    (!value.is_none()).then(|| PyErr::from_value(value))
}

fn external(message: impl Into<String>) -> ArrowError {
    ArrowError::ExternalError(message.into().into())
}
