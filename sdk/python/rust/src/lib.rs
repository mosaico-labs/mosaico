//! The `mosaicolabs._core` extension module: the Python classes and functions built on the
//! `mosaico-core` crate.

#![allow(
    clippy::needless_pass_by_value,
    reason = "PyO3 hands over the arguments of Python functions as owned values, and the error helpers are passed to map_err"
)]

mod ahead;
mod arrow;
mod client;
mod errors;
mod image;
mod query;
mod read;
mod runtime;
mod values;
mod write;

use pyo3::prelude::*;

#[pymodule(name = "_core")]
fn core_module(m: &Bound<'_, PyModule>) -> PyResult<()> {
    runtime::track_pid();
    runtime::set_main_thread(m.py())?;
    m.add_class::<client::Client>()?;
    m.add_class::<read::SequenceHandler>()?;
    m.add_class::<read::TopicHandler>()?;
    m.add_class::<read::BatchStream>()?;
    m.add_class::<read::WindowStream>()?;
    m.add_class::<arrow::ffi::SchemaHolder>()?;
    m.add_class::<arrow::ffi::RawBatch>()?;
    m.add_class::<arrow::pylist::Rows>()?;
    m.add_class::<query::ResponseTopic>()?;
    m.add_class::<write::SequenceWriter>()?;
    m.add_class::<write::TopicWriter>()?;
    m.add_function(wrap_pyfunction!(client::set_trace_header, m)?)?;
    m.add_function(wrap_pyfunction!(query::clusterize_topics, m)?)?;
    m.add_function(wrap_pyfunction!(query::intersect_topics, m)?)?;
    m.add_function(wrap_pyfunction!(write::topic_name, m)?)?;
    m.add_function(wrap_pyfunction!(write::check_sequence_name, m)?)?;
    m.add_function(wrap_pyfunction!(write::check_user_metadata, m)?)?;
    m.add_function(wrap_pyfunction!(values::encode_rows, m)?)?;
    m.add_function(wrap_pyfunction!(arrow::pylist::to_pylist, m)?)?;
    m.add_function(wrap_pyfunction!(arrow::pylist::rows, m)?)?;
    m.add_function(wrap_pyfunction!(image::encode_png, m)?)?;
    m.add_function(wrap_pyfunction!(image::encode_png_column, m)?)?;
    m.add_function(wrap_pyfunction!(image::encode_png_batch, m)?)?;
    m.add_function(wrap_pyfunction!(image::decode_png, m)?)?;
    m.add_function(wrap_pyfunction!(image::decode_png_column, m)?)?;
    m.add_function(wrap_pyfunction!(image::decode_png_batch, m)?)?;
    m.add_function(wrap_pyfunction!(image::decode_png_batches, m)?)?;
    Ok(())
}
