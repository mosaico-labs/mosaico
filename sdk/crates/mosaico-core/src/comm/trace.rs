//! Demo telemetry: the `x-mosaico-trace` header that links the server's telemetry events to
//! the SDK call that caused them.
//!
//! The Python SDK sets the header when a public call starts and clears it when the call ends
//! (see `mosaicolabs.telemetry`). A call made through `block_on` runs on the thread that set
//! it, so the thread's own value is used first. Requests sent from runtime threads (read-ahead,
//! background uploads) fall back to the value set last by any thread.

use std::cell::RefCell;
use std::sync::{PoisonError, RwLock};

use tonic::metadata::{Ascii, MetadataValue};

use crate::error::{Error, ErrorKind, Result};

/// The header that carries the trace context.
pub(crate) const TRACE_HEADER: &str = "x-mosaico-trace";

static LAST: RwLock<Option<MetadataValue<Ascii>>> = RwLock::new(None);

thread_local! {
    static THREAD: RefCell<Option<MetadataValue<Ascii>>> = const { RefCell::new(None) };
}

/// Sets the trace header for the requests sent from this thread, and as the fallback for the
/// requests sent from other threads. `None` clears this thread's value and keeps the fallback.
///
/// # Errors
///
/// [`ErrorKind::InvalidArgument`] if `value` has characters other than visible ASCII and spaces.
pub fn set_trace_header(value: Option<&str>) -> Result<()> {
    let invalid = || {
        Error::new(
            ErrorKind::InvalidArgument,
            "the trace header must contain only visible ASCII characters and spaces",
        )
    };
    let value = value
        .map(|v| {
            if !v.bytes().all(|b| b == b' ' || b.is_ascii_graphic()) {
                return Err(invalid());
            }
            MetadataValue::try_from(v).map_err(|_| invalid())
        })
        .transpose()?;
    if let Some(v) = &value {
        *LAST.write().unwrap_or_else(PoisonError::into_inner) = Some(v.clone());
    }
    THREAD.with(|t| *t.borrow_mut() = value);
    Ok(())
}

/// The trace header for a request sent from this thread, if any.
pub(crate) fn trace_header() -> Option<MetadataValue<Ascii>> {
    THREAD
        .with(|t| t.borrow().clone())
        .or_else(|| LAST.read().unwrap_or_else(PoisonError::into_inner).clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    // One test: the fallback is process-wide, so parallel tests would race on it.
    #[test]
    fn thread_value_wins_and_falls_back_to_last() {
        assert!(set_trace_header(Some("caf\u{e9}")).is_err());
        assert!(set_trace_header(Some("a\nb")).is_err());

        set_trace_header(Some(r#"{"session_id":"a"}"#)).unwrap();
        assert_eq!(trace_header().unwrap(), r#"{"session_id":"a"}"#);

        std::thread::spawn(|| {
            // No value of its own: the last one set by any thread.
            assert_eq!(trace_header().unwrap(), r#"{"session_id":"a"}"#);
            set_trace_header(Some("b")).unwrap();
            assert_eq!(trace_header().unwrap(), "b");
        })
        .join()
        .unwrap();

        // This thread keeps its own value.
        assert_eq!(trace_header().unwrap(), r#"{"session_id":"a"}"#);
        set_trace_header(None).unwrap();
        assert_eq!(trace_header().unwrap(), "b");
    }
}
