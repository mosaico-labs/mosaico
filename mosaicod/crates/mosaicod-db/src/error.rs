use mosaicod_core::{self as core};

#[derive(Debug)]
pub enum Error {
    /// An error occurred in the database backend.
    BackendError {
        /// The original backend error, including its diagnostic details.
        source: Box<dyn std::error::Error + Send + Sync>,
        /// Whether connecting again may succeed, determined when the error is converted.
        retryable: bool,
    },

    /// The record already exists.
    AlreadyExists,

    /// An error occurred regarding foreign Key constraints.
    ForeignKeyViolation,

    /// A text value has a character the database cannot store, such as NUL in Postgres.
    UnsupportedCharacter,

    /// An error occurred during database schema migration.
    MigrationError(Box<dyn std::error::Error + Send + Sync>),

    /// An error occurred during serialization or deserialization of data,
    /// typically to or from JSON in the database.
    SerializationError(serde_json::Error),

    /// Found some bad data inside the database.
    BadData(String),

    /// An attempt was made to handle an unrecognized or unsupported report type.
    UnknownNotificationType(String),

    /// A required field was found to be empty.
    EmptyField,

    /// The received query is empty.
    EmptyQuery,

    // Not found
    NotFound,

    /// The query received contains an unsupported operation.
    QueryError(mosaicod_query::Error),
}

impl Error {
    /// Whether connecting to the database again later may succeed.
    ///
    /// Returns `true` for a failure of the database backend, such as an unreachable server,
    /// unless it needs a change of configuration: wrong credentials, a missing database, an
    /// invalid configuration or a TLS failure. Returns `false` for every other error.
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::BackendError {
                retryable: true,
                ..
            }
        )
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BackendError { .. } => write!(f, "backend error"),
            Self::AlreadyExists => write!(f, "already exists"),
            Self::ForeignKeyViolation => write!(f, "foreign key violation"),
            Self::UnsupportedCharacter => write!(f, "unsupported character"),
            Self::MigrationError(_) => write!(f, "migration error"),
            Self::SerializationError(_) => write!(f, "serialization error"),
            Self::BadData(msg) => write!(f, "bad data: {0}", msg),
            Self::UnknownNotificationType(_) => write!(f, "unknown notification type"),
            Self::EmptyField => write!(f, "empty field"),
            Self::EmptyQuery => write!(f, "empty query"),
            Self::NotFound => write!(f, "not found"),
            Self::QueryError(_) => write!(f, "query error"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::BackendError { source, .. } => Some(source.as_ref()),
            Self::MigrationError(err) => Some(err.as_ref()),
            Self::SerializationError(err) => Some(err),
            Self::QueryError(err) => Some(err),

            _ => None,
        }
    }
}

impl From<sqlx::Error> for Error {
    fn from(value: sqlx::Error) -> Self {
        match &value {
            sqlx::Error::Database(err) if err.is_unique_violation() => Self::AlreadyExists,
            sqlx::Error::Database(err) if err.is_foreign_key_violation() => {
                Self::ForeignKeyViolation
            }
            // Postgres cannot store a NUL character in `text` (SQLSTATE 22021) or in `jsonb`
            // (SQLSTATE 22P05).
            #[cfg(feature = "postgres")]
            sqlx::Error::Database(err)
                if err
                    .code()
                    .is_some_and(|code| code == "22021" || code == "22P05") =>
            {
                Self::UnsupportedCharacter
            }
            sqlx::Error::RowNotFound => Self::NotFound,
            _ => Self::BackendError {
                retryable: is_retryable_backend_error(&value),
                source: Box::new(value),
            },
        }
    }
}

fn is_retryable_backend_error(err: &sqlx::Error) -> bool {
    match err {
        sqlx::Error::Configuration(_) | sqlx::Error::Tls(_) => false,
        // SQLSTATE classes 28 (invalid authorization) and 3D (missing database).
        sqlx::Error::Database(err) => !err
            .code()
            .is_some_and(|code| code.starts_with("28") || code.starts_with("3D")),
        _ => true,
    }
}

impl From<sqlx::migrate::MigrateError> for Error {
    fn from(value: sqlx::migrate::MigrateError) -> Self {
        Self::MigrationError(Box::new(value))
    }
}

impl From<mosaicod_query::Error> for Error {
    fn from(value: mosaicod_query::Error) -> Self {
        Self::QueryError(value)
    }
}

impl From<serde_json::Error> for Error {
    fn from(value: serde_json::Error) -> Self {
        Self::SerializationError(value)
    }
}

impl core::error::PublicError for Error {
    fn error(&self) -> core::Error {
        match self {
            Self::NotFound => core::Error::not_found(String::new()),
            Self::AlreadyExists => core::Error::already_exists(String::new()),
            Self::UnsupportedCharacter => core::Error::bad_request(
                "a text value has a character the database cannot store, such as NUL".to_owned(),
            ),
            Self::QueryError(e) => e.error(),
            _ => core::Error::internal(Some("database failure".to_owned())),
        }
    }
}
