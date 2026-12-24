//! Converts the errors of `mosaico-core` to the exceptions of the Python package.

use std::time::Duration;

use mosaico_core::{Error, ErrorKind};
use pyo3::prelude::*;

pyo3::import_exception!(mosaicolabs.errors, MosaicoError);
pyo3::import_exception!(mosaicolabs.errors, ConnectError);
pyo3::import_exception!(mosaicolabs.errors, SequenceNotFoundError);
pyo3::import_exception!(mosaicolabs.errors, TopicNotFoundError);
pyo3::import_exception!(mosaicolabs.errors, InvalidArgumentError);
pyo3::import_exception!(mosaicolabs.errors, AlreadyExistsError);
pyo3::import_exception!(mosaicolabs.errors, UnauthenticatedError);
pyo3::import_exception!(mosaicolabs.errors, PermissionDeniedError);
pyo3::import_exception!(mosaicolabs.errors, StateError);
pyo3::import_exception!(mosaicolabs.errors, ServerError);
pyo3::import_exception!(mosaicolabs.errors, StreamError);
pyo3::import_exception!(mosaicolabs.errors, SchemaError);
pyo3::import_exception!(mosaicolabs.errors, StreamClosedError);
pyo3::import_exception!(mosaicolabs.errors, QueryTimeoutError);

pub(crate) fn to_py(error: Error) -> PyErr {
    let message = error.to_string();
    match error.kind() {
        ErrorKind::Connection => ConnectError::new_err(message),
        ErrorKind::NotFound => TopicNotFoundError::new_err(message),
        ErrorKind::InvalidArgument => InvalidArgumentError::new_err(message),
        ErrorKind::AlreadyExists => AlreadyExistsError::new_err(message),
        ErrorKind::Unauthenticated => UnauthenticatedError::new_err(message),
        ErrorKind::PermissionDenied => PermissionDeniedError::new_err(message),
        ErrorKind::FailedPrecondition => StateError::new_err(message),
        ErrorKind::Closed => StreamClosedError::new_err(message),
        ErrorKind::Stream => StreamError::new_err(message),
        ErrorKind::Schema => SchemaError::new_err(message),
        _ => ServerError::new_err(message),
    }
}

pub(crate) fn sequence_error(error: Error) -> PyErr {
    if error.kind() == ErrorKind::NotFound {
        return SequenceNotFoundError::new_err(error.to_string());
    }
    to_py(error)
}

pub(crate) fn invalid(message: impl Into<String>) -> PyErr {
    InvalidArgumentError::new_err(message.into())
}

pub(crate) fn parse_seconds(name: &str, seconds: f64) -> PyResult<Duration> {
    if seconds.is_nan() || seconds <= 0.0 {
        return Err(invalid(format!(
            "{name} must be a positive number of seconds, got {seconds:?}"
        )));
    }
    match Duration::try_from_secs_f64(seconds) {
        Ok(duration) if duration.is_zero() => Err(invalid(format!(
            "{name} must be at least 1 ns, got {seconds:?}"
        ))),
        Ok(duration) => Ok(duration),
        Err(_) => Err(invalid(format!("{name} too large: {seconds:?} s"))),
    }
}
