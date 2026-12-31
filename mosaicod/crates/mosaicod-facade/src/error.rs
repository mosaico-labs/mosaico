use mosaicod_core::{self as core};

#[derive(Debug)]
pub enum Error {
    MissingDbData(String),
    Query(mosaicod_query::Error),
    Internal(Box<dyn std::error::Error + Send + Sync>),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MissingDbData(msg) => write!(f, "{msg}"),
            Self::Query(e) => write!(f, "{e}"),
            Self::Internal(_) => write!(f, "internal"),
        }
    }
}

impl From<String> for Error {
    fn from(err: String) -> Self {
        Self::Internal(Box::new(StringError(err)))
    }
}

impl From<mosaicod_db::Error> for Error {
    fn from(err: mosaicod_db::Error) -> Self {
        match err {
            mosaicod_db::Error::QueryError(e) => Self::Query(e.into()),
            err => Self::Internal(Box::new(err)),
        }
    }
}

impl From<mosaicod_query::Error> for Error {
    fn from(err: mosaicod_query::Error) -> Self {
        Self::Query(err)
    }
}

impl From<tokio::sync::AcquireError> for Error {
    fn from(err: tokio::sync::AcquireError) -> Self {
        Self::Internal(Box::new(err))
    }
}

impl core::error::PublicError for Error {
    fn error(&self) -> core::Error {
        match self {
            Error::MissingDbData(msg) => core::Error::internal(Some(msg.clone())),
            Self::Query(e) => e.error(),
            _ => core::Error::internal(None),
        }
    }
}

/// Internal type used to map string to [`Error::Internal`].
#[derive(Debug)]
struct StringError(String);

impl std::fmt::Display for StringError {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for StringError {}

#[cfg(test)]
mod tests {
    use mosaicod_db as db;
    use mosaicod_query as query;
    use mosaicod_query_model as query_model;

    use super::Error;
    use super::core::{self, error::PublicError};

    #[test]
    fn filter_errors_from_the_database_and_query_engine_are_bad_requests() {
        let invalid = || query_model::Error::empty_in("topic.name".into());
        for (source, error) in [
            ("database", Error::from(db::Error::from(invalid()))),
            ("query engine", Error::from(query::Error::from(invalid()))),
        ] {
            let public = error.error();
            let core::ErrorKind::BadRequest(message) = public.kind() else {
                panic!("expected a bad request from {source}, got {public:?}");
            };
            assert_eq!(
                message, "topic.name : in operator requires at least one value",
                "{source}"
            );
        }
    }
}
