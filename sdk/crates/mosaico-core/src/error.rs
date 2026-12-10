use std::error::Error as StdError;
use std::fmt;

use arrow_flight::error::FlightError;
use tonic::{Code, Status};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ErrorKind {
    Connection,
    NotFound,
    AlreadyExists,
    InvalidArgument,
    Unauthenticated,
    PermissionDenied,
    FailedPrecondition,
    Cancelled,
    Closed,
    Stream,
    Protocol,
    Schema,
    Server,
}

#[derive(Debug)]
pub struct Error {
    kind: ErrorKind,
    message: String,
    source: Option<Box<dyn StdError + Send + Sync>>,
    left_open: LeftOpen,
    remains: Remains,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LeftOpen {
    No,
    Yes,
    Maybe,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Remains {
    Session,
    Sequence,
}

pub type Result<T> = std::result::Result<T, Error>;

impl Error {
    pub(crate) fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
            source: None,
            left_open: LeftOpen::No,
            remains: Remains::Session,
        }
    }

    pub(crate) fn closed(what: &str) -> Self {
        Self::new(ErrorKind::Closed, format!("{what} closed"))
    }

    pub(crate) fn with_source(mut self, source: impl StdError + Send + Sync + 'static) -> Self {
        self.source = Some(Box::new(source));
        self
    }

    pub(crate) fn session_left_open(mut self) -> Self {
        self.left_open = match self.kind {
            ErrorKind::NotFound => LeftOpen::No,
            kind if may_have_reached(kind) => LeftOpen::Maybe,
            _ => LeftOpen::Yes,
        };
        self
    }

    pub(crate) fn sequence_left_open(self) -> Self {
        Self {
            remains: Remains::Sequence,
            ..self.session_left_open()
        }
    }

    pub(crate) fn left_open_by(mut self, abort: &Error) -> Self {
        let text = self.to_string();
        let reached = may_have_reached(abort.kind);
        let left_open = if reached {
            LeftOpen::Maybe
        } else {
            LeftOpen::Yes
        };
        let stays = match (abort.remains, reached) {
            (Remains::Session, true) => "the session may stay open",
            (Remains::Session, false) => "the session stays open",
            (Remains::Sequence, true) => "the sequence may stay",
            (Remains::Sequence, false) => "the sequence stays",
        };
        let abort_text = abort.to_string();
        self.message = if abort_text == text {
            format!("{text}; {stays} on the server")
        } else {
            format!("{text}; {stays} on the server: {abort_text}")
        };
        self.left_open = left_open;
        self.remains = abort.remains;
        self
    }

    pub(crate) fn or_not_found(mut self, message: impl FnOnce() -> String) -> Self {
        if self.kind == ErrorKind::NotFound {
            self.message = message();
            self.source = None;
        }
        self
    }

    pub(crate) fn in_topic(mut self, locator: &str) -> Self {
        let label = format!("topic '{locator}': ");
        if self.kind != ErrorKind::Closed && !self.message.starts_with(&label) {
            self.message.insert_str(0, &label);
        }
        self
    }

    pub(crate) fn unanswered(self, remains_sequence: bool) -> Self {
        if !may_have_reached(self.kind) {
            return self;
        }
        let left = match remains_sequence {
            true => self.duplicate().sequence_left_open(),
            false => self.duplicate().session_left_open(),
        };
        self.left_open_by(&left)
    }

    pub(crate) fn prefixed(mut self, prefix: &str) -> Self {
        self.message = format!("{prefix}: {}", self.message);
        self
    }

    pub(crate) fn duplicate(&self) -> Self {
        Self::new(self.kind, self.to_string())
    }

    pub fn schema(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Schema, message)
    }

    pub fn invalid_argument(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::InvalidArgument, message)
    }

    pub fn kind(&self) -> ErrorKind {
        self.kind
    }

    pub fn left_open(&self) -> bool {
        self.left_open != LeftOpen::No
    }

    pub fn left_open_uncertain(&self) -> bool {
        self.left_open == LeftOpen::Maybe
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)?;
        if let Some(source) = &self.source {
            let cause = root_cause(source.as_ref());
            if !cause.is_empty() && !self.message.contains(&cause) {
                write!(f, ": {cause}")?;
            }
        }
        Ok(())
    }
}

impl StdError for Error {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.source
            .as_deref()
            .map(|e| e as &(dyn StdError + 'static))
    }
}

impl From<Status> for Error {
    fn from(status: Status) -> Self {
        let kind = match status.code() {
            _ if status.source().is_some() => ErrorKind::Connection,
            Code::Unavailable => ErrorKind::Connection,
            Code::NotFound => ErrorKind::NotFound,
            Code::AlreadyExists => ErrorKind::AlreadyExists,
            Code::InvalidArgument => ErrorKind::InvalidArgument,
            Code::Unauthenticated => ErrorKind::Unauthenticated,
            Code::PermissionDenied => ErrorKind::PermissionDenied,
            Code::FailedPrecondition => ErrorKind::FailedPrecondition,
            Code::Cancelled => ErrorKind::Cancelled,
            _ => ErrorKind::Server,
        };
        Error::new(kind, status_text(&status)).with_source(status)
    }
}

impl From<FlightError> for Error {
    fn from(error: FlightError) -> Self {
        match error {
            FlightError::Tonic(status) => Error::from(*status),
            other => Error::new(ErrorKind::Stream, other.to_string()).with_source(other),
        }
    }
}

fn may_have_reached(kind: ErrorKind) -> bool {
    matches!(kind, ErrorKind::Closed | ErrorKind::Connection)
}

fn status_text(status: &Status) -> String {
    if status.message().is_empty() {
        format!("{:?}", status.code())
    } else {
        format!("{} ({:?})", status.message(), status.code())
    }
}

fn root_cause(mut error: &(dyn StdError + 'static)) -> String {
    while let Some(source) = error.source() {
        error = source;
    }
    match error.downcast_ref::<Status>() {
        Some(status) => status_text(status),
        None => error.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    fn with_source(mut status: Status) -> Status {
        status.set_source(Arc::new(std::io::Error::other("stream reset")));
        status
    }

    #[test]
    fn transport_status_is_connection() {
        for status in [
            Status::internal("h2 protocol error"),
            Status::resource_exhausted("h2 protocol error"),
            Status::permission_denied("h2 protocol error"),
            Status::unknown("io"),
            Status::cancelled("timeout"),
        ] {
            let error = Error::from(with_source(status));
            assert_eq!(error.kind(), ErrorKind::Connection);
        }
    }

    #[test]
    fn server_status_kinds() {
        let cases = [
            (Status::internal("x"), ErrorKind::Server),
            (Status::permission_denied("x"), ErrorKind::PermissionDenied),
            (Status::resource_exhausted("x"), ErrorKind::Server),
            (Status::cancelled("x"), ErrorKind::Cancelled),
            (Status::unavailable("x"), ErrorKind::Connection),
        ];
        for (status, kind) in cases {
            assert_eq!(Error::from(status).kind(), kind);
        }
    }
}
