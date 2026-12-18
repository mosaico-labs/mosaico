//! The Python functions that encode and decode PNG images: one image, a list of them or the images
//! of a batch.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use arrow_array::{ArrayRef, BinaryArray, RecordBatch, make_array};
use mosaico_ontology::Pixels;
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedBytes;
use pyo3::types::PyBytes;

use crate::arrow::copy::copy;
use crate::arrow::ffi::{RawBatch, import_batch};
use crate::errors::{invalid, to_py};

#[pyfunction]
pub(crate) fn encode_png<'py>(
    py: Python<'py>,
    data: &[u8],
    height: i64,
    stride: i64,
) -> PyResult<Bound<'py, PyBytes>> {
    let height = dimension("height", height)?;
    let stride = dimension("stride", stride)?;
    let encoded = py
        .detach(|| {
            mosaico_ontology::encode_png(Pixels {
                data,
                height,
                stride,
            })
        })
        .map_err(to_py)?;
    Ok(PyBytes::new(py, &encoded))
}

fn dimension(name: &str, value: i64) -> PyResult<u32> {
    u32::try_from(value).map_err(|_| {
        invalid(format!(
            "{name} must be between 0 and {}, not {value}",
            u32::MAX
        ))
    })
}

#[pyfunction]
pub(crate) fn decode_png<'py>(py: Python<'py>, data: &[u8]) -> PyResult<Bound<'py, PyBytes>> {
    let decoded = py
        .detach(|| mosaico_ontology::decode_png(data))
        .map_err(to_py)?;
    Ok(PyBytes::new(py, &decoded))
}

#[pyfunction]
pub(crate) fn encode_png_column(
    py: Python<'_>,
    images: Vec<(PyBackedBytes, i64, i64)>,
) -> PyResult<RawBatch> {
    let pixels = images
        .iter()
        .map(|(data, height, stride)| {
            Ok(Pixels {
                data,
                height: dimension("height", *height)?,
                stride: dimension("stride", *stride)?,
            })
        })
        .collect::<PyResult<Vec<_>>>()?;
    let column = py
        .detach(|| mosaico_ontology::encode_png_column(&pixels))
        .map_err(to_py)?;
    column_batch(column)
}

#[pyfunction]
pub(crate) fn decode_png_column(py: Python<'_>, images: Vec<PyBackedBytes>) -> PyResult<RawBatch> {
    let images: Vec<&[u8]> = images.iter().map(|image| &image[..]).collect();
    let column = py
        .detach(|| mosaico_ontology::decode_png_column(&images))
        .map_err(to_py)?;
    column_batch(column)
}

fn column_batch(column: BinaryArray) -> PyResult<RawBatch> {
    let column: ArrayRef = Arc::new(column);
    RecordBatch::try_from_iter([("data", column)])
        .map(RawBatch::new)
        .map_err(|e| invalid(e.to_string()))
}

fn unshared(input: &RecordBatch, out: RecordBatch) -> PyResult<RecordBatch> {
    let shared: Vec<bool> = (out.columns().iter().zip(input.columns()))
        .map(|(out, input)| Arc::ptr_eq(out, input))
        .collect();
    if out.num_columns() == input.num_columns() && shared.iter().all(|&same| same) {
        return Ok(out);
    }
    let columns = catch_unwind(AssertUnwindSafe(|| {
        (out.columns().iter().zip(shared))
            .map(|(column, same)| {
                if same {
                    make_array(copy(&column.to_data()))
                } else {
                    column.clone()
                }
            })
            .collect()
    }))
    .map_err(|_| invalid("cannot copy the record batch: inconsistent Arrow data"))?;
    RecordBatch::try_new(out.schema(), columns).map_err(|e| invalid(e.to_string()))
}

fn transform_batch(
    py: Python<'_>,
    batch: &Bound<'_, PyAny>,
    transform: fn(&RecordBatch) -> mosaico_core::Result<RecordBatch>,
) -> PyResult<RawBatch> {
    let batch = import_batch(batch, None)?
        .and_then(super::arrow::ffi::Imported::batch)
        .map_err(invalid)?;
    let out = py.detach(|| unshared(&batch, transform(&batch).map_err(to_py)?))?;
    Ok(RawBatch::new(out))
}

#[pyfunction]
pub(crate) fn encode_png_batch(py: Python<'_>, batch: &Bound<'_, PyAny>) -> PyResult<RawBatch> {
    transform_batch(py, batch, mosaico_ontology::encode_png_batch)
}

#[pyfunction]
pub(crate) fn decode_png_batch(py: Python<'_>, batch: &Bound<'_, PyAny>) -> PyResult<RawBatch> {
    transform_batch(py, batch, mosaico_ontology::decode_png_batch)
}

#[pyfunction]
pub(crate) fn decode_png_batches(
    py: Python<'_>,
    batches: Vec<Bound<'_, PyAny>>,
) -> PyResult<Vec<RawBatch>> {
    let batches = batches
        .iter()
        .map(|batch| Ok(import_batch(batch, None)?.and_then(super::arrow::ffi::Imported::batch)))
        .collect::<PyResult<Result<Vec<_>, _>>>()?
        .map_err(invalid)?;
    py.detach(|| {
        let decoded = mosaico_ontology::decode_png_batches(&batches).map_err(to_py)?;
        (batches.iter().zip(decoded))
            .map(|(input, out)| unshared(input, out).map(RawBatch::new))
            .collect()
    })
}
