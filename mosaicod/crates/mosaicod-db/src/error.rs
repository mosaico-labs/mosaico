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
            Self::QueryError(e) => e.error(),
            _ => core::Error::internal(Some("database failure".to_owned())),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{error::Error as _, io};

    use mosaicod_core::{
        ErrorKind,
        error::{PublicError, with_sources},
    };

    use super::Error;

    #[test]
    fn row_not_found_maps_to_not_found() {
        let error = Error::from(sqlx::Error::RowNotFound);

        assert!(matches!(error, Error::NotFound));
        assert!(matches!(error.error().kind(), ErrorKind::NotFound(_)));
        assert!(!error.is_retryable());
    }

    #[test]
    fn backend_error_preserves_source_and_retryability() {
        let cases = [
            (sqlx::Error::Io(io::Error::other("connection lost")), true),
            (
                sqlx::Error::Configuration(Box::new(io::Error::other("invalid configuration"))),
                false,
            ),
            (
                sqlx::Error::Tls(Box::new(io::Error::other("invalid certificate"))),
                false,
            ),
        ];

        for (source, retryable) in cases {
            let details = with_sources(&source);
            let error = Error::from(source);

            assert!(matches!(error, Error::BackendError { .. }));
            assert!(error.source().unwrap().is::<sqlx::Error>());
            assert_eq!(error.is_retryable(), retryable);
            assert_eq!(with_sources(&error), format!("backend error: {details}"));
            assert!(
                matches!(error.error().kind(), ErrorKind::Internal(message) if message == "database failure")
            );
        }
    }

    #[test]
    fn migration_error_preserves_source() {
        let source = sqlx::migrate::MigrateError::VersionMissing(42);
        let details = source.to_string();
        let error = Error::from(source);

        assert!(matches!(error, Error::MigrationError(_)));
        assert!(error.source().unwrap().is::<sqlx::migrate::MigrateError>());
        assert!(!error.is_retryable());
        assert_eq!(with_sources(&error), format!("migration error: {details}"));
        assert!(
            matches!(error.error().kind(), ErrorKind::Internal(message) if message == "database failure")
        );
    }

    #[cfg(feature = "postgres")]
    mod postgres {
        use mosaicod_core::{ErrorKind, error::PublicError, types};

        use crate::testing::{Database, Pool};
        use crate::{
            Error, schema::SequenceRecord, sequence_create, sequence_delete_by_id, session_create,
        };

        async fn database_with_sequence(pool: Pool) -> (Database, SequenceRecord) {
            let database = Database::new(pool);
            let locator = "sequence".parse::<types::SequenceLocator>().unwrap();
            let path = "/sequence".to_owned().into();
            let sequence = sequence_create(&mut database.connection(), &locator, &path, None)
                .await
                .unwrap();
            (database, sequence)
        }

        #[sqlx::test(migrator = "crate::testing::MIGRATOR")]
        #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
        async fn unique_violation_maps_to_already_exists(pool: Pool) {
            let (database, sequence) = database_with_sequence(pool).await;

            let duplicate = sequence_create(
                &mut database.connection(),
                &sequence.locator(),
                &sequence.path_in_store(),
                None,
            )
            .await
            .unwrap_err();

            assert!(matches!(duplicate, Error::AlreadyExists));
            assert!(matches!(
                duplicate.error().kind(),
                ErrorKind::AlreadyExists(_)
            ));
            assert!(!duplicate.is_retryable());
        }

        #[sqlx::test(migrator = "crate::testing::MIGRATOR")]
        #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
        async fn foreign_key_violation_maps_to_internal_error(pool: Pool) {
            let (database, sequence) = database_with_sequence(pool).await;
            let mut connection = database.connection();
            let session_locator = types::SessionLocator::new(sequence.locator());
            session_create(&mut connection, &session_locator)
                .await
                .unwrap();
            let foreign_key = sequence_delete_by_id(
                &mut connection,
                sequence.sequence_id,
                types::allow_data_loss(),
            )
            .await
            .unwrap_err();

            assert!(matches!(foreign_key, Error::ForeignKeyViolation));
            assert!(
                matches!(foreign_key.error().kind(), ErrorKind::Internal(message) if message == "database failure")
            );
            assert!(!foreign_key.is_retryable());
        }

        #[sqlx::test(migrator = "crate::testing::MIGRATOR")]
        #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
        async fn backend_retryability_depends_on_sqlstate(pool: Pool) {
            for (code, retryable) in [
                ("28000", false),
                ("28P01", false),
                ("2D000", true),
                ("3D000", false),
                ("3F000", true),
                ("08006", true),
            ] {
                let statement = format!(
                    "DO $$ BEGIN RAISE EXCEPTION USING ERRCODE = '{code}', MESSAGE = 'database error'; END $$"
                );
                let source = sqlx::query(sqlx::AssertSqlSafe(statement))
                    .execute(&pool)
                    .await
                    .unwrap_err();
                assert_eq!(
                    source.as_database_error().unwrap().code().as_deref(),
                    Some(code)
                );
                let error = Error::from(source);

                assert!(matches!(error, Error::BackendError { .. }));
                assert_eq!(error.is_retryable(), retryable, "SQLSTATE {code}");
            }
        }
    }
}
