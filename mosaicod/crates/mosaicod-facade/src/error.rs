use mosaicod_core::{self as core};

#[derive(Debug)]
pub enum Error {
    MissingDbData(String),
    Query(mosaicod_query::Error),
    Internal(Box<dyn std::error::Error + Send + Sync>),

    /// These migrations are embedded in the binary but not applied to the database yet.
    MigrationsPending(Vec<i64>),

    /// These migrations are applied to the database but unknown to the binary: the database
    /// is newer than the binary.
    MigrationsUnknown(Vec<i64>),

    /// These migrations are applied to the database but differ from the ones embedded in the
    /// binary.
    MigrationsModified(Vec<i64>),

    /// These migrations were started but never completed.
    MigrationsFailed(Vec<i64>),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MissingDbData(msg) => write!(f, "{msg}"),
            Self::Query(e) => write!(f, "{e}"),
            Self::Internal(_) => write!(f, "internal"),
            Self::MigrationsPending(v) => write!(f, "{} pending migrations", v.len()),
            Self::MigrationsUnknown(v) => {
                write!(f, "migrations unknown to this binary: {}", join(v))
            }
            Self::MigrationsModified(v) => write!(f, "modified migrations: {}", join(v)),
            Self::MigrationsFailed(v) => write!(f, "failed migrations: {}", join(v)),
        }
    }
}

fn join(versions: &[i64]) -> String {
    versions
        .iter()
        .map(i64::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

impl From<String> for Error {
    fn from(err: String) -> Self {
        Self::Internal(Box::new(StringError(err)))
    }
}

impl From<mosaicod_db::Error> for Error {
    fn from(err: mosaicod_db::Error) -> Self {
        match err {
            mosaicod_db::Error::QueryError(e) => Self::Query(e),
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
            Self::MigrationsPending(_) => core::Error::migrations_pending(format!(
                "{self}, run `mosaicod migrate apply` to apply them"
            )),
            Self::MigrationsUnknown(v) => core::Error::migrations_out_of_sync(format!(
                "the database is newer than this mosaicod version (unknown migrations: {})",
                join(v)
            )),
            Self::MigrationsModified(_) | Self::MigrationsFailed(_) => {
                core::Error::migrations_out_of_sync(self.to_string())
            }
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
