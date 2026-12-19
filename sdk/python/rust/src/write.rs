//! The Python classes that write data: the session that adds topics to a sequence, and the writer
//! of each topic.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as SchemaLock, PoisonError};

use mosaico_core::{
    Encode, Error, FlushPolicy, Interrupter, SerializationFormat, SessionStatus,
    TopicLevelErrorPolicy, TopicWriterStatus, UserMetadata,
};
use pyo3::exceptions::{PyBaseException, PyException};
use pyo3::prelude::*;
use tokio::sync::Mutex;

use crate::arrow::ffi::{Imported, KnownSchema, import_batch, import_schema};
use crate::errors::{
    MosaicoError, StreamClosedError, invalid, parse_seconds, sequence_error, to_py,
};
use crate::record;
use crate::runtime::{Closing, ProcessBound, enter, run, run_now, wait, wait_closing};
use crate::values::{Problem, Stager, put_row, take_row};

#[pyclass(frozen, module = "mosaicolabs._core")]
pub(crate) struct SequenceWriter {
    session_locator: String,
    interrupter: Interrupter,
    left_open: AtomicBool,
    left_open_uncertain: AtomicBool,
    discarded: AtomicBool,
    inner: ProcessBound<Mutex<Option<mosaico_core::SequenceWriter>>>,
}

impl SequenceWriter {
    pub(crate) fn new(writer: mosaico_core::SequenceWriter) -> Self {
        Self {
            session_locator: writer.session_locator().to_owned(),
            interrupter: writer.interrupter(),
            left_open: AtomicBool::new(false),
            left_open_uncertain: AtomicBool::new(false),
            discarded: AtomicBool::new(false),
            inner: ProcessBound::new(Mutex::new(Some(writer))),
        }
    }

    fn closed(
        &self,
        py: Python<'_>,
        closing: Closing<Option<mosaico_core::Result<()>>>,
    ) -> PyResult<Option<PyErr>> {
        let left_open = |result: &mosaico_core::Result<()>| {
            if result.as_ref().is_err_and(Error::left_open) {
                self.left_open.store(true, Ordering::Relaxed);
            }
            if result.as_ref().is_err_and(Error::left_open_uncertain) {
                self.left_open_uncertain.store(true, Ordering::Relaxed);
            }
        };
        match closing {
            Closing::Done(result) => {
                let result = result.ok_or_else(ended)?;
                left_open(&result);
                result.map(|()| None).map_err(sequence_error)
            }
            Closing::Interrupted(result, signal) => {
                let result = result.ok_or_else(ended)?;
                left_open(&result);
                match result {
                    Ok(()) => Ok(Some(signal)),
                    Err(error) => Err(interrupted(py, signal, error, sequence_error)),
                }
            }
            Closing::Abandoned(signal) => {
                self.left_open.store(true, Ordering::Relaxed);
                self.left_open_uncertain.store(true, Ordering::Relaxed);
                Err(signal)
            }
        }
    }
}

pub(crate) type Opened = (Option<SequenceWriter>, Option<Py<PyBaseException>>);

pub(crate) fn opened(
    py: Python<'_>,
    closing: Closing<mosaico_core::Result<mosaico_core::SequenceWriter>>,
) -> PyResult<Opened> {
    match closing {
        Closing::Done(created) => Ok((
            Some(SequenceWriter::new(created.map_err(sequence_error)?)),
            None,
        )),
        Closing::Interrupted(Ok(writer), signal) => Ok((
            Some(SequenceWriter::new(writer)),
            Some(signal.into_value(py)),
        )),
        Closing::Interrupted(Err(error), signal) => {
            Err(interrupted(py, signal, error, sequence_error))
        }
        Closing::Abandoned(signal) => Ok((None, Some(signal.into_value(py)))),
    }
}

fn ended() -> PyErr {
    StreamClosedError::new_err("the write session has already ended")
}

fn interrupted(py: Python<'_>, signal: PyErr, error: Error, convert: fn(Error) -> PyErr) -> PyErr {
    let left_open = error.left_open();
    let error = convert(error);
    if left_open || !error.is_instance_of::<StreamClosedError>(py) {
        signal.set_cause(py, Some(error));
    }
    signal
}

fn reject_problem(
    py: Python<'_>,
    writer: &mosaico_core::TopicWriter,
    problem: Problem,
) -> PyResult<()> {
    let error = Error::invalid_argument(problem.into_message()?);
    Err(to_py(wait(py, writer.reject(error))?))
}

fn push_value<T: Encode>(
    py: Python<'_>,
    writer: &mosaico_core::TopicWriter,
    timestamp_ns: i64,
    value: PyResult<T>,
) -> PyResult<()> {
    match value {
        Ok(value) => run_now(py, || writer.push(timestamp_ns, &value)),
        Err(error) if !error.is_instance_of::<PyException>(py) => Err(error),
        Err(error) => {
            let message = error
                .value(py)
                .str()
                .map_or_else(|_| error.to_string(), |text| text.to_string());
            let error = Error::invalid_argument(message);
            Err(to_py(wait(py, writer.reject(error))?))
        }
    }
}

fn count<T: TryFrom<i64>>(name: &str, value: Option<i64>) -> PyResult<Option<T>> {
    value
        .map(|value| {
            T::try_from(value).map_err(|_| {
                invalid(format!(
                    "{name} must be a non-negative integer, got {value}"
                ))
            })
        })
        .transpose()
}

#[pymethods]
impl SequenceWriter {
    #[getter]
    fn session_locator(&self) -> &str {
        &self.session_locator
    }

    #[getter]
    fn left_open(&self) -> bool {
        self.left_open.load(Ordering::Relaxed)
    }

    #[getter]
    fn left_open_uncertain(&self) -> bool {
        self.left_open_uncertain.load(Ordering::Relaxed)
    }

    #[getter]
    fn discarded(&self) -> bool {
        self.discarded.load(Ordering::Relaxed)
    }

    #[pyo3(signature = (name, ontology_tag, format, schema, metadata, on_error))]
    #[allow(clippy::too_many_arguments)]
    fn topic_create(
        &self,
        py: Python<'_>,
        name: &str,
        ontology_tag: &str,
        format: &str,
        schema: &Bound<'_, PyAny>,
        metadata: Option<&str>,
        on_error: &str,
    ) -> PyResult<TopicWriter> {
        let format = match format {
            "default" => SerializationFormat::Default,
            "ragged" => SerializationFormat::Ragged,
            "image" => SerializationFormat::Image,
            other => return Err(invalid(format!("unknown serialization format '{other}'"))),
        };
        let on_error = match on_error {
            "raise" => TopicLevelErrorPolicy::Raise,
            "finalize" => TopicLevelErrorPolicy::Finalize,
            "ignore" => TopicLevelErrorPolicy::Ignore,
            other => {
                return Err(invalid(format!(
                    "topic error policy must be 'raise', 'finalize' or 'ignore', not '{other}'"
                )));
            }
        };
        let schema = import_schema(schema)?;
        let stager = Stager::new(py, &schema);
        let metadata = user_metadata(metadata)?;
        let _entered = enter(self.interrupter.id())?;
        let inner = self.inner.get()?;
        let created = wait_closing(
            py,
            async {
                match inner.lock().await.as_mut() {
                    Some(writer) => Some(
                        writer
                            .topic_create(
                                name,
                                ontology_tag,
                                format,
                                schema,
                                metadata.as_ref(),
                                on_error,
                            )
                            .await,
                    ),
                    None => None,
                }
            },
            &self.interrupter,
        )?;
        let writer = match created {
            Closing::Done(created) => created.ok_or_else(ended)?.map_err(sequence_error)?,
            Closing::Interrupted(Some(Err(error)), signal) => {
                return Err(interrupted(py, signal, error, sequence_error));
            }
            Closing::Interrupted(_, signal) | Closing::Abandoned(signal) => return Err(signal),
        };
        Ok(TopicWriter::new(
            writer,
            self.interrupter.clone(),
            on_error,
            stager,
        ))
    }

    fn finish(&self, py: Python<'_>) -> PyResult<Option<Py<PyBaseException>>> {
        let _entered = enter(self.interrupter.id())?;
        let inner = self.inner.get()?;
        let closing = wait_closing(
            py,
            async {
                let writer = inner.lock().await.take();
                match writer {
                    Some(writer) => Some(writer.finish().await),
                    None => None,
                }
            },
            &self.interrupter,
        )?;
        let record = |result: Option<mosaico_core::Result<SessionStatus>>| {
            result.map(|result| {
                result.map(|status| {
                    if status == SessionStatus::Discarded {
                        self.discarded.store(true, Ordering::Relaxed);
                    }
                })
            })
        };
        let closing = match closing {
            Closing::Done(result) => Closing::Done(record(result)),
            Closing::Interrupted(result, signal) => Closing::Interrupted(record(result), signal),
            Closing::Abandoned(signal) => Closing::Abandoned(signal),
        };
        Ok(self
            .closed(py, closing)?
            .map(|signal| signal.into_value(py)))
    }

    #[pyo3(signature = (reason, interrupted = false))]
    fn abort(&self, py: Python<'_>, reason: &str, interrupted: bool) -> PyResult<()> {
        let _entered = enter(self.interrupter.id())?;
        if interrupted {
            self.interrupter.interrupt();
        }
        let inner = self.inner.get()?;
        let closing = wait_closing(
            py,
            async {
                let writer = inner.lock().await.take();
                match writer {
                    Some(writer) => Some(writer.abort(reason).await),
                    None => None,
                }
            },
            &self.interrupter,
        )?;
        match self.closed(py, closing)? {
            Some(signal) => Err(signal),
            None => Ok(()),
        }
    }
}

#[pyclass(frozen, module = "mosaicolabs._core")]
pub(crate) struct TopicWriter(
    ProcessBound<mosaico_core::TopicWriter>,
    SchemaLock<Option<Arc<KnownSchema>>>,
    Interrupter,
    TopicLevelErrorPolicy,
    Option<Stager>,
);

impl TopicWriter {
    fn new(
        writer: mosaico_core::TopicWriter,
        interrupter: Interrupter,
        on_error: TopicLevelErrorPolicy,
        stager: Option<Stager>,
    ) -> Self {
        Self(
            ProcessBound::new(writer),
            SchemaLock::new(None),
            interrupter,
            on_error,
            stager,
        )
    }

    fn known_schema(&self) -> std::sync::MutexGuard<'_, Option<Arc<KnownSchema>>> {
        self.1.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn import(&self, batch: &Bound<'_, PyAny>) -> PyResult<Result<Imported, String>> {
        let known = self.known_schema().clone();
        let imported = import_batch(batch, known)?;
        if let Ok(imported) = &imported {
            *self.known_schema() = Some(imported.known().clone());
        }
        Ok(imported)
    }
}

#[pymethods]
impl TopicWriter {
    #[getter]
    fn name(&self) -> PyResult<String> {
        Ok(self.0.get()?.name().to_owned())
    }

    #[getter]
    fn status(&self) -> PyResult<&'static str> {
        match self.0.get()?.status() {
            TopicWriterStatus::Active => Ok("active"),
            TopicWriterStatus::Finalized => Ok("finalized"),
            TopicWriterStatus::FinalizedWithError => Ok("finalized_with_error"),
            TopicWriterStatus::IgnoredLastError => Ok("ignored_last_error"),
            TopicWriterStatus::Raised => Ok("raised_exception"),
            other => Err(MosaicoError::new_err(format!(
                "unknown topic writer status {other:?}"
            ))),
        }
    }

    #[getter]
    fn last_error(&self) -> PyResult<Option<String>> {
        Ok(self.0.get()?.last_error())
    }

    #[getter]
    fn ontology_tag(&self) -> PyResult<String> {
        Ok(self.0.get()?.ontology_tag().to_owned())
    }

    #[getter]
    fn dropped_record_count(&self) -> PyResult<u64> {
        Ok(self.0.get()?.dropped_record_count())
    }

    #[getter]
    fn written_record_count(&self) -> PyResult<u64> {
        Ok(self.0.get()?.written_record_count())
    }

    fn push_batch(&self, py: Python<'_>, batch: &Bound<'_, PyAny>) -> PyResult<()> {
        let writer = self.0.get()?;
        let _entered = enter(self.2.id())?;
        let batch = self.import(batch)?;
        run(py, async {
            match batch.and_then(Imported::owned) {
                Ok(batch) => writer.push_batch(batch).await,
                Err(message) => Err(writer.reject(Error::invalid_argument(message)).await),
            }
        })
    }

    fn push_row(&self, py: Python<'_>, row: &Bound<'_, PyAny>) -> PyResult<()> {
        let writer = self.0.get()?;
        let _entered = enter(self.2.id())?;
        let row = self.import(row)?;
        run_now(py, || async {
            match row.and_then(Imported::owned) {
                Ok(row) => writer.push_row(row).await,
                Err(message) => Err(writer.reject(Error::invalid_argument(message)).await),
            }
        })
    }

    fn push(
        &self,
        py: Python<'_>,
        kind: &str,
        timestamp_ns: i64,
        data: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let writer = self.0.get()?;
        let _entered = enter(self.2.id())?;
        match kind {
            "imu" => push_value(py, writer, timestamp_ns, record::imu(data)),
            "image" => push_value(py, writer, timestamp_ns, record::image(data)),
            "compressed_image" => {
                push_value(py, writer, timestamp_ns, record::compressed_image(data))
            }
            other => Err(invalid(format!("unknown record kind '{other}'"))),
        }
    }

    #[getter]
    fn generic(&self) -> bool {
        self.4.is_some()
    }

    fn push_values(
        &self,
        py: Python<'_>,
        timestamp_ns: i64,
        row: &Bound<'_, PyAny>,
    ) -> PyResult<bool> {
        let writer = self.0.get()?;
        let _entered = enter(self.2.id())?;
        let Some(stager) = &self.4 else {
            return Err(invalid("this topic does not take rows of values"));
        };
        let mut values = take_row();
        let result = match stager.stage(row, &mut values) {
            Ok(()) => run_now(py, || writer.push_values(timestamp_ns, &values)).map(|()| true),
            Err(problem) if problem.is_indirect() => Ok(false),
            Err(problem) => reject_problem(py, writer, problem).map(|()| true),
        };
        put_row(values);
        result
    }

    fn handle_error(&self, py: Python<'_>, reason: &str) -> PyResult<bool> {
        let writer = self.0.get()?;
        let _entered = enter(self.2.id())?;
        if self.3 != TopicLevelErrorPolicy::Finalize {
            return run(py, writer.suppress_error(reason));
        }
        match wait_closing(py, writer.suppress_error(reason), &self.2)? {
            Closing::Done(result) => result.map_err(to_py),
            Closing::Interrupted(Err(error), signal) => Err(interrupted(py, signal, error, to_py)),
            Closing::Interrupted(Ok(_), signal) | Closing::Abandoned(signal) => Err(signal),
        }
    }

    #[pyo3(signature = (error = None))]
    fn finalize(&self, py: Python<'_>, error: Option<&str>) -> PyResult<()> {
        let writer = self.0.get()?;
        let _entered = enter(self.2.id())?;
        match wait_closing(py, writer.finalize(error), &self.2)? {
            Closing::Done(result) => result.map_err(to_py),
            Closing::Interrupted(Err(error), signal) => Err(interrupted(py, signal, error, to_py)),
            Closing::Interrupted(Ok(()), signal) | Closing::Abandoned(signal) => Err(signal),
        }
    }

    fn reject(&self, py: Python<'_>, message: &str) -> PyResult<Py<PyBaseException>> {
        let writer = self.0.get()?;
        let _entered = enter(self.2.id())?;
        let error = wait(py, writer.reject(Error::invalid_argument(message)))?;
        Ok(to_py(error).into_value(py))
    }

    fn flush(&self, py: Python<'_>) -> PyResult<()> {
        let writer = self.0.get()?;
        let _entered = enter(self.2.id())?;
        run(py, writer.flush())
    }

    #[pyo3(signature = (max_bytes = None, max_rows = None, max_age = None))]
    fn set_flush_policy(
        &self,
        py: Python<'_>,
        max_bytes: Option<i64>,
        max_rows: Option<i64>,
        max_age: Option<f64>,
    ) -> PyResult<()> {
        let mut policy = FlushPolicy::default();
        policy.max_bytes = count("max_bytes", max_bytes)?;
        policy.max_rows = count("max_rows", max_rows)?;
        policy.max_age = max_age.map(|s| parse_seconds("max_age", s)).transpose()?;
        let writer = self.0.get()?;
        let _entered = enter(self.2.id())?;
        run(py, writer.set_flush_policy(policy))
    }
}

#[pyfunction]
pub(crate) fn topic_name(name: &str) -> String {
    mosaico_core::topic_name(name)
}

#[pyfunction]
pub(crate) fn check_sequence_name(name: &str) -> PyResult<()> {
    mosaico_core::check_sequence_name(name).map_err(to_py)
}

#[pyfunction]
pub(crate) fn check_user_metadata(text: &str) -> PyResult<()> {
    UserMetadata::from_json(text).map(drop).map_err(to_py)
}

pub(crate) fn user_metadata(text: Option<&str>) -> PyResult<Option<UserMetadata>> {
    text.map(UserMetadata::from_json).transpose().map_err(to_py)
}
