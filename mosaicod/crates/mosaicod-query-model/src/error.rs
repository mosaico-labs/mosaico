use mosaicod_core as core;

/// Errors raised when decoding, validating or applying a query filter.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The input could not be decoded as a filter.
    #[error("query deserialization error: {0}")]
    DeserializationError(String),

    #[error("operation error :: field `{field}` has {err}")]
    OpError { field: String, err: super::OpError },

    #[error("aggregator error on field `{field}`: {err}")]
    AggregatorError {
        field: String,
        err: super::AggregatorError,
    },

    #[error("bad field `{field}`: {msg}")]
    BadField { field: String, msg: String },
}

impl Error {
    pub fn unsupported_op(field_name: String) -> Self {
        Self::OpError {
            field: field_name,
            err: super::OpError::UnsupportedOperation,
        }
    }

    pub fn empty_in(field_name: String) -> Self {
        Self::OpError {
            field: field_name,
            err: super::OpError::EmptyIn,
        }
    }

    pub fn empty_pattern(field_name: String) -> Self {
        Self::OpError {
            field: field_name,
            err: super::OpError::EmptyPattern,
        }
    }

    fn pattern_too_long(field_name: String) -> Self {
        Self::OpError {
            field: field_name,
            err: super::OpError::PatternTooLong,
        }
    }

    fn malformed_pattern(field_name: String, msg: String) -> Self {
        Self::OpError {
            field: field_name,
            err: super::OpError::MalformedPattern(msg),
        }
    }

    pub(crate) fn bad_field(field_name: String) -> Self {
        Self::BadField {
            field: field_name,
            msg: String::new(),
        }
    }

    pub fn bad_field_with_message(field: String, msg: String) -> Self {
        Self::BadField { field, msg }
    }

    pub fn list_too_large(field_name: String, max: usize) -> Self {
        Self::OpError {
            field: field_name,
            err: super::OpError::ListTooLarge { max },
        }
    }
}

impl core::error::PublicError for Error {
    fn error(&self) -> core::Error {
        match self {
            Self::BadField { field: _, msg: _ } => core::Error::bad_request(self.to_string()),
            Self::OpError { field, err } => core::Error::bad_request(format!("{field} : {err}")),
            Self::AggregatorError { field, err } => {
                core::Error::bad_request(format!("{field} : {err}"))
            }
            Self::DeserializationError(msg) => core::Error::bad_request(msg.to_owned()),
        }
    }
}

/// Converts a [`regex::Error`](crate::regex::Error) into an [`Error`] adding the field name to the error description.
pub fn regex_to_query_error(regex_err: super::regex::Error, field: String) -> Error {
    match regex_err {
        super::regex::Error::EmptyPattern => Error::empty_pattern(field),
        super::regex::Error::PatternTooLong => Error::pattern_too_long(field),
        super::regex::Error::MalformedPattern(err) => {
            Error::malformed_pattern(field.to_owned(), err.to_string())
        }
        err @ (super::regex::Error::UnclosedClass
        | super::regex::Error::InvalidRange(..)
        | super::regex::Error::NulCharacter) => Error::malformed_pattern(field, err.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::core::{self, error::PublicError};
    use super::{Error, regex_to_query_error};
    use crate::{AggregatorError, regex, wildcard_to_posix_regex};

    #[test]
    fn filter_errors_preserve_bad_request_messages() {
        let detail = ::regex::Error::Syntax("invalid regex syntax".into());
        let expected =
            format!("topic.name : match pattern conversion to POSIX regex error: {detail}");
        let malformed = regex::Error::MalformedPattern(detail);
        let pattern_error = |error| regex_to_query_error(error, "topic.name".into());
        for (error, message) in [
            (
                pattern_error(regex::Error::EmptyPattern),
                "topic.name : match pattern cannot be empty",
            ),
            (
                pattern_error(regex::Error::PatternTooLong),
                "topic.name : match pattern too long",
            ),
            (pattern_error(malformed), expected.as_str()),
            (
                pattern_error(wildcard_to_posix_regex("[z-a]").unwrap_err()),
                "topic.name : match pattern conversion to POSIX regex error: character class range `z-a` ends before it starts",
            ),
            (
                pattern_error(wildcard_to_posix_regex("[").unwrap_err()),
                "topic.name : match pattern conversion to POSIX regex error: character class opened with `[` is never closed with `]`",
            ),
            (
                pattern_error(wildcard_to_posix_regex("\0").unwrap_err()),
                "topic.name : match pattern conversion to POSIX regex error: pattern contains the NUL character",
            ),
            (Error::bad_field("imu".into()), "bad field `imu`: "),
            (
                Error::unsupported_op("imu.x".into()),
                "imu.x : unsupported operation",
            ),
            (
                Error::list_too_large("imu.x".into(), 8),
                "imu.x : list literal exceeds the maximum size of 8 for equality comparison",
            ),
            (
                Error::bad_field_with_message("imu.x".into(), "unknown field".into()),
                "bad field `imu.x`: unknown field",
            ),
            (
                Error::AggregatorError {
                    field: "imu.x".into(),
                    err: AggregatorError::MissingAggregator,
                },
                "imu.x : missing aggregator",
            ),
            (
                Error::DeserializationError("invalid input".into()),
                "invalid input",
            ),
        ] {
            let public = error.error();
            let core::ErrorKind::BadRequest(actual) = public.kind() else {
                panic!("expected a bad request for {error:?}, got {public:?}");
            };
            assert_eq!(actual, message);
        }
    }
}
