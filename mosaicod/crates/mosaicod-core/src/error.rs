use crate::types;

/// A trait for errors that can be safely exposed to external clients.
///
/// `PublicError` serves as a translation layer between internal system failures
/// and meaningful, user-facing error responses. It ensures that every error
/// returned by the server provides a consistent message and, where applicable,
/// helpful debugging resources like documentation links.
///
/// This trait is designed for minimal boilerplate. Implementers *only need to
/// define the [`PublicError::error()`] method*. The documentation links and string
/// formatting are handled by default implementations, though they can be
/// overridden if specific customization is required.
///
/// ```rust
/// use mosaicod_core::{Error, error::PublicError};
///
/// #[derive(Debug)]
/// struct MyCustomError();
///
/// impl PublicError for MyCustomError {
///     fn error(&self) -> Error {
///         Error::internal(None)
///     }
/// }
/// ```
pub trait PublicError: std::fmt::Debug {
    /// Returns the inner [`Error`] variant.
    ///
    /// This is used internally to build the error string representation.
    fn error(&self) -> Error;

    /// Returns an optional URL pointing to detailed documentation about the error.
    fn documentation_link(&self) -> Option<url::Url> {
        None
    }
}

impl std::fmt::Display for dyn PublicError + Send + Sync {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut client_string = self.error().to_string();

        // Ensure that the line ends with a `.`
        if !client_string.ends_with('.') {
            client_string.push('.');
        }

        write!(f, "{client_string}")?;
        if let Some(link) = self.documentation_link() {
            write!(f, " See {link} for more details.")?;
        }
        Ok(())
    }
}

/// Formats `error` and each of its sources, separated by `: `. The top-level error often
/// says only that something failed, while a source says why, such as a port already in use
/// or an unreachable host.
pub fn with_sources(error: &dyn std::error::Error) -> String {
    std::iter::successors(Some(error), |e| e.source())
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(": ")
}

/// Shorthand alias for a boxed public error.
pub type BoxPublicError = Box<dyn PublicError + Send + Sync + 'static>;

/// mosaicod custom public error result alias.
pub type PublicResult<T> = std::result::Result<T, BoxPublicError>;

/// Blanket implementation for auto-boxing.
impl<E> From<E> for Box<dyn PublicError + Send + Sync>
where
    E: PublicError + Send + Sync + 'static,
{
    fn from(error: E) -> Self {
        Box::new(error)
    }
}

/// Represents an error than can occur in mosaicod.
///
/// This is the public error type that can be returned to clients.
/// It is designed to be easily converted from internal errors,
/// and to provide a consistent error interface for clients.
///
/// The macro `#[error(msg)]` is used to define the error message
/// for each variant.
///
/// [`Error`] can be converted into a [`PublicError`] using the
/// [`Error::to_public_error`] method, which allows for additional
/// information to be provided about the error such as a documentation link.
#[derive(thiserror::Error, Debug, Clone)]
pub enum ErrorKind {
    #[error("{0} not found")]
    NotFound(String),
    #[error("{0} already exists")]
    AlreadyExists(String),
    #[error("Unauthorized: {0}")]
    Unauthorized(String),
    #[error("Unauthenticated: {0}")]
    Unauthenticated(String),
    #[error("Unimplemented")]
    Unimplemented,
    #[error("Session `{0}` already finalized.")]
    SessionAlreadyFinalized(String),
    #[error("Topic `{0}` has already been uploaded and finalized.")]
    TopicAlreadyFinalized(String),
    #[error(
        "DoPut not called for topic `{0}`. At least one with an empty batch is required to finalize the topic."
    )]
    MissingDoPut(String),
    #[error("Topic `{0}` is already uploading data.")]
    TopicUploadInProgress(String),
    #[error("Sequence `{0}` is not empty: abort its open sessions and delete its topics first.")]
    SequenceNotEmpty(String),
    #[error("{0} is not a valid {1} locator")]
    LocatorKindMismatch(String, String),
    #[error("{0} is not a valid locator")]
    BadLocator(String),
    #[error("{0} is not a valid UUID")]
    BadUuid(String),
    #[error("{0} is not a valid timestamp range")]
    BadTimestampRange(String),
    #[error("Bad request: {0}")]
    BadRequest(String),
    #[error("Bad header: {0}")]
    BadHeader(String),
    #[error("Stream error: {0}")]
    StreamError(String),
    #[error("Missing schema")]
    MissingSchema,
    #[error("Missing header in request")]
    MissingHeader,
    #[error("Request has no descriptor")]
    MissingDescriptor,
    #[error("Invalid configuration: {0}")]
    InvalidConfiguration(String),
    #[error("Unsupported descriptor")]
    UnsupportedDescriptor,
    #[error("Unsupported stream message, stream aborted.")]
    UnsupportedStreamMessage,
    #[error("Unsupported locator: {0}")]
    UnsupportedLocator(String),
    #[error("Unsupported operation")]
    UnsupportedOperation,
    #[error("Unsupported schema: {0}")]
    UnsupportedSchema(String),
    #[error("Unsupported time: {0}")]
    UnsupportedTime(String),
    #[error("Internal error: {0}")]
    Internal(String),
    #[error("Unsupported ontology type `{0}`")]
    UnsupportedOntologyType(String),
}

#[derive(Debug, Clone)]
pub struct Error(ErrorKind);

impl Error {
    #[must_use]
    pub fn kind(&self) -> &ErrorKind {
        &self.0
    }

    #[must_use]
    pub fn not_found(resource: String) -> Self {
        Self(ErrorKind::NotFound(resource))
    }

    #[must_use]
    pub fn already_exists(resource: String) -> Self {
        Self(ErrorKind::AlreadyExists(resource))
    }

    #[must_use]
    pub fn session_already_finalized(uuid: String) -> Self {
        Self(ErrorKind::SessionAlreadyFinalized(uuid))
    }

    #[must_use]
    pub fn topic_upload_in_progress(locator: String) -> Self {
        Self(ErrorKind::TopicUploadInProgress(locator))
    }

    #[must_use]
    pub fn topic_already_finalized(locator: String) -> Self {
        Self(ErrorKind::TopicAlreadyFinalized(locator))
    }

    #[must_use]
    pub fn missing_doput(locator: String) -> Self {
        Self(ErrorKind::MissingDoPut(locator))
    }

    #[must_use]
    pub fn sequence_not_empty(locator: String) -> Self {
        Self(ErrorKind::SequenceNotEmpty(locator))
    }

    pub fn stream_error(err: impl std::error::Error) -> Self {
        Self(ErrorKind::StreamError(err.to_string()))
    }

    #[must_use]
    pub fn unauthorized(msg: String) -> Self {
        Self(ErrorKind::Unauthorized(msg))
    }

    #[must_use]
    pub fn unauthenticated(msg: String) -> Self {
        Self(ErrorKind::Unauthenticated(msg))
    }

    #[must_use]
    pub fn unimplemented() -> Self {
        Self(ErrorKind::Unimplemented)
    }

    #[must_use]
    pub fn locator_kind_mismatch(locator: String, kind: String) -> Self {
        Self(ErrorKind::LocatorKindMismatch(locator, kind))
    }

    #[must_use]
    pub fn bad_locator(locator: String) -> Self {
        Self(ErrorKind::BadLocator(locator))
    }

    #[must_use]
    pub fn bad_uuid(uuid: String) -> Self {
        Self(ErrorKind::BadUuid(uuid))
    }

    #[must_use]
    pub fn bad_timestamp_range(ts_range: types::TimestampRange) -> Self {
        Self(ErrorKind::BadTimestampRange(ts_range.to_string()))
    }

    #[must_use]
    pub fn bad_request(msg: String) -> Self {
        Self(ErrorKind::BadRequest(msg))
    }

    #[must_use]
    pub fn bad_header(msg: String) -> Self {
        Self(ErrorKind::BadHeader(msg))
    }

    #[must_use]
    pub fn missing_schema() -> Self {
        Self(ErrorKind::MissingSchema)
    }

    #[must_use]
    pub fn missing_header() -> Self {
        Self(ErrorKind::MissingHeader)
    }

    #[must_use]
    pub fn missing_descriptor() -> Self {
        Self(ErrorKind::MissingDescriptor)
    }

    /// Used when a configuration variable is missing or is unable to read.
    #[must_use]
    #[allow(
        clippy::needless_pass_by_value,
        reason = "keep the existing constructor signature used by other crates"
    )]
    pub fn invalid_configuration(var_name: String, why: String) -> Self {
        Self(ErrorKind::InvalidConfiguration(format!(
            "{var_name}, {why}"
        )))
    }

    #[must_use]
    pub fn unsupported_descriptor() -> Self {
        Self(ErrorKind::UnsupportedDescriptor)
    }

    #[must_use]
    pub fn unsupported_stream_message() -> Self {
        Self(ErrorKind::UnsupportedStreamMessage)
    }

    #[must_use]
    pub fn unsupported_locator(locator: String) -> Self {
        Self(ErrorKind::UnsupportedLocator(locator))
    }

    #[must_use]
    pub fn unsupported_operation() -> Self {
        Self(ErrorKind::UnsupportedOperation)
    }

    #[must_use]
    pub fn unsupported_schema(msg: String) -> Self {
        Self(ErrorKind::UnsupportedSchema(msg))
    }

    #[must_use]
    pub fn unsupported_time(msg: String) -> Self {
        Self(ErrorKind::UnsupportedTime(msg))
    }

    #[must_use]
    pub fn internal(details: Option<String>) -> Self {
        let msg = if let Some(details) = details {
            details
        } else {
            "undefined".to_owned()
        };

        Self(ErrorKind::Internal(msg))
    }

    #[must_use]
    pub fn to_public_error(self) -> BoxPublicError {
        self.into()
    }

    #[must_use]
    pub fn unsupported_ontology_type(ontology_type: String) -> Self {
        Self(ErrorKind::UnsupportedOntologyType(ontology_type))
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{err}", err = self.0)
    }
}

impl PublicError for Error {
    fn error(&self) -> Error {
        self.clone()
    }

    fn documentation_link(&self) -> Option<url::Url> {
        let err = self.error();
        match err.kind() {
            ErrorKind::InvalidConfiguration(_) => {
                Some("https://docs.mosaico.dev/daemon/env".parse().unwrap())
            }
            ErrorKind::Internal(_) => Some("https://c.xkcd.com/random/comic/".parse().unwrap()),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_error_without_documentation_link() {
        assert_eq!(
            Error::missing_schema().to_public_error().to_string(),
            "Missing schema."
        );
    }

    #[test]
    fn public_error_with_documentation_link() {
        let error =
            Error::invalid_configuration("PORT".to_owned(), "missing".to_owned()).to_public_error();
        assert_eq!(
            error.to_string(),
            "Invalid configuration: PORT, missing. See https://docs.mosaico.dev/daemon/env for more details."
        );
    }
}
