//! The error type of the crate, its kinds, and how the errors of gRPC and Arrow Flight are
//! converted to it.

use std::error::Error as StdError;
use std::fmt;

use arrow_flight::error::FlightError;
use tonic::{Code, Status};

/// The cause of an [`Error`], returned by [`Error::kind`] to tell failures apart.
///
/// The errors returned by the server get their kind from their gRPC status code. The client
/// uses the same kinds for the failures that it detects itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ErrorKind {
    /// The connection to the server failed.
    ///
    /// The server cannot be reached within the connect timeout, its certificate is not
    /// trusted, or the connection breaks or fails during a call. A request that fails this way
    /// may or may not have reached the server.
    Connection,
    /// A resource does not exist.
    ///
    /// The server has no sequence, topic or session with that name, or a handler or a write
    /// session has no topic with that name.
    NotFound,
    /// A resource to create already exists: a sequence name already used, or a topic created
    /// twice.
    AlreadyExists,
    /// An argument is not valid.
    ///
    /// Most arguments are checked before any request: names, user metadata, time ranges and
    /// connection options. The server refuses invalid arguments with this kind too, and so does
    /// a read of a topic that is still being written.
    InvalidArgument,
    /// The server refused the request because it could not authenticate it.
    ///
    /// A missing, unknown or expired API key gets [`Self::PermissionDenied`] instead. To detect
    /// a refused API key, check for both kinds: the errors of
    /// [`MosaicoClient::connect`](crate::MosaicoClient::connect) list both.
    Unauthenticated,
    /// The server refused the request: the API key is missing, unknown or expired, or it lacks
    /// the permission that the call needs. A malformed API key, such as a mistyped one, gets
    /// [`Self::InvalidArgument`] instead.
    PermissionDenied,
    /// The server refused the call because of the state of a resource.
    ///
    /// For example a session or a topic that is already finalized, or a topic that is already
    /// receiving data. The message of the server says which case it is.
    FailedPrecondition,
    /// The server cancelled the call, for example because the data stream of an upload failed
    /// on its side.
    Cancelled,
    /// An object was used after it was closed, or it was closed while a call was waiting.
    ///
    /// The message names what was closed, such as `client closed`, `sequence handler closed`,
    /// `topic handler closed` or `stream closed`. The calls of a
    /// [`TopicWriter`](crate::TopicWriter) say `the write session was closed` when its client
    /// was closed or its [`SequenceWriter`](crate::SequenceWriter) dropped, and
    /// `topic '/imu' is finalized`, possibly followed by a cause, once the topic is finalized.
    /// A request cut by a close may or may not have reached the server.
    Closed,
    /// A data stream failed in the client, for example a batch that cannot be decoded or
    /// encoded, or a background task of a read or of an upload that failed.
    Stream,
    /// The server sent an answer that the client cannot decode, or that lacks a required part.
    Protocol,
    /// Data does not match its schema.
    ///
    /// For example a topic schema without the columns that an ontology needs, a null in a
    /// required field, a pushed batch that does not match the schema of its topic, or user
    /// metadata that does not match the type asked by
    /// [`UserMetadata::deserialize_as`](crate::UserMetadata::deserialize_as).
    Schema,
    /// The server failed the request for a cause that no other kind covers, such as an
    /// internal error of the server or a feature that it does not support.
    Server,
    /// An error of your own code, given to the SDK with [`Error::other`].
    ///
    /// No failure of the SDK or of the server has this kind: a call returns it only to give
    /// such an error back, as [`SequenceWriter::complete`](crate::SequenceWriter::complete)
    /// does.
    Other,
}

/// The error of every fallible call of the SDK.
///
/// [`Error::kind`] tells the causes apart. The [`Display`](fmt::Display) form is a message for
/// people, followed by the root cause of the failure when the message does not already hold
/// it, and [`source`](StdError::source) returns the underlying error, if there is one: an error
/// that the server sent has none.
///
/// When a write fails, the cleanup that the [`SessionLevelErrorPolicy`] asks for can fail too
/// and leave a write session, or a sequence just created, on the server: [`Error::left_open`]
/// says so.
///
/// [`SessionLevelErrorPolicy`]: crate::SessionLevelErrorPolicy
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

/// The result type of the SDK, with [`Error`] as the error.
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
        let left = if remains_sequence {
            self.duplicate().sequence_left_open()
        } else {
            self.duplicate().session_left_open()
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

    /// Creates an error of kind [`ErrorKind::Schema`] with the given message.
    ///
    /// Implementations of [`Decode`](crate::Decode) and [`Encode`](crate::Encode) return
    /// it when data does not match the schema they need.
    pub fn schema(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Schema, message)
    }

    /// Creates an error of kind [`ErrorKind::InvalidArgument`] with the given message.
    ///
    /// Code built on the SDK can use it to refuse an invalid value with the same kind as the
    /// SDK.
    pub fn invalid_argument(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::InvalidArgument, message)
    }

    /// Turns an error of your own code into an [`Error`] of kind [`ErrorKind::Other`], with the
    /// original error as its [`source`](StdError::source).
    ///
    /// It takes an error of any type that is `Send` and `Sync`, a boxed error or a text. Use it
    /// for the calls that take an [`Error`]:
    /// [`SequenceWriter::complete`](crate::SequenceWriter::complete) and
    /// [`TopicWriter::handle_error`](crate::TopicWriter::handle_error). An [`Error`] is returned
    /// unchanged.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::error::Error as _;
    ///
    /// use mosaico_core::{Error, ErrorKind};
    ///
    /// let error = std::fs::read("missing.csv").map_err(Error::other).unwrap_err();
    /// assert_eq!(error.kind(), ErrorKind::Other);
    /// assert!(error.source().is_some_and(|source| source.is::<std::io::Error>()));
    /// ```
    pub fn other(error: impl Into<Box<dyn StdError + Send + Sync>>) -> Self {
        match error.into().downcast::<Self>() {
            Ok(error) => *error,
            Err(source) => {
                let mut error = Self::new(ErrorKind::Other, source.to_string());
                error.source = Some(source);
                error
            }
        }
    }

    /// Returns the cause of the error.
    #[must_use]
    pub fn kind(&self) -> ErrorKind {
        self.kind
    }

    /// Returns `true` when the failure left, or may have left, something on the server: a
    /// write session still open, or a sequence that the write created.
    ///
    /// Only the calls that open or end a write session can set it:
    /// [`MosaicoClient::sequence_create`](crate::MosaicoClient::sequence_create),
    /// [`MosaicoClient::sequence_update`](crate::MosaicoClient::sequence_update), and the
    /// [`SequenceWriter`](crate::SequenceWriter) methods that end the session. It is `true`
    /// when the cleanup after the failure, such as the one chosen by the
    /// [`SessionLevelErrorPolicy`], failed too, or when the request that created the sequence,
    /// the request of [`MosaicoClient::sequence_update`](crate::MosaicoClient::sequence_update)
    /// that opened the session, or the request that finalizes it was cut by a connection
    /// failure or a close ([`ErrorKind::Connection`] or [`ErrorKind::Closed`]).
    /// [`Self::left_open_uncertain`] is `true` as well in the second case, and in the first one
    /// when the cleanup request itself was cut this way.
    ///
    /// When the write created the sequence, with
    /// [`MosaicoClient::sequence_create`](crate::MosaicoClient::sequence_create), call
    /// [`MosaicoClient::sequence_delete`](crate::MosaicoClient::sequence_delete) to remove what
    /// stays: it aborts the open sessions of the sequence before deleting it. Do not call it for
    /// a session left open by
    /// [`MosaicoClient::sequence_update`](crate::MosaicoClient::sequence_update): it would also
    /// delete the topics that the sequence held before that session.
    ///
    /// [`SessionLevelErrorPolicy`]: crate::SessionLevelErrorPolicy
    #[must_use]
    pub fn left_open(&self) -> bool {
        self.left_open != LeftOpen::No
    }

    /// Returns `true` when the session or the sequence may have been left on the server, but
    /// the client cannot tell.
    ///
    /// This happens when the request that created the sequence, the request of
    /// [`MosaicoClient::sequence_update`](crate::MosaicoClient::sequence_update) that opened the
    /// session, the request that finalizes it, or the request of the cleanup, failed with
    /// [`ErrorKind::Connection`] or [`ErrorKind::Closed`]: the server may or may not have
    /// received it. When it returns `true`, [`Self::left_open`] returns `true` too.
    #[must_use]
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

impl Error {
    pub(crate) fn from_status(status: Status) -> Self {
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
        let error = Self::new(kind, status_text(&status));
        if status.source().is_some() {
            error.with_source(status)
        } else {
            error
        }
    }

    pub(crate) fn from_flight(error: FlightError) -> Self {
        match error {
            FlightError::Tonic(status) => Self::from_status(*status),
            other => Self::new(ErrorKind::Stream, other.to_string()).with_source(other),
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
            let error = Error::from_status(with_source(status));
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
            assert_eq!(Error::from_status(status).kind(), kind);
        }
    }

    #[test]
    fn server_error_has_no_source() {
        let refused = Error::from_status(Status::permission_denied("read permission required"));
        let text = "read permission required (PermissionDenied)";
        assert_eq!(refused.to_string(), text);
        assert!(refused.source().is_none());
        let wrapped = Error::new(refused.kind(), "cannot read batch").with_source(refused);
        assert_eq!(wrapped.to_string(), format!("cannot read batch: {text}"));
        let cut = Error::from_status(with_source(Status::unknown("io")));
        assert!(cut.source().is_some());
    }

    #[test]
    fn other_keeps_cause() {
        let unplugged = || std::io::Error::other("camera unplugged");
        let boxed: Box<dyn StdError + Send + Sync> = Box::new(unplugged());
        for error in [Error::other(unplugged()), Error::other(boxed)] {
            assert_eq!(error.kind(), ErrorKind::Other);
            assert_eq!(error.to_string(), "camera unplugged");
            assert!(error.source().unwrap().is::<std::io::Error>());
        }
        let text = Error::other("camera unplugged");
        assert_eq!(text.to_string(), "camera unplugged");
    }

    #[test]
    fn other_returns_sdk_error() {
        let lost = Error::new(ErrorKind::Connection, "connection reset").session_left_open();
        let error = Error::other(lost);
        assert_eq!(error.kind(), ErrorKind::Connection);
        assert!(error.left_open());
        assert!(error.source().is_none());
    }
}
