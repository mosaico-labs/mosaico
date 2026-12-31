//! Records of sessions and their completion state.

use mosaicod_core::types;

/// Represents a session record in the database.
#[derive(Debug, Eq, PartialEq, Hash)]
pub struct SessionRecord {
    /// The unique identifier for the session.
    pub session_id: i32,
    /// The ID of the sequence this session belongs to.
    pub sequence_id: i32,

    /// Stored resource locator for this session.
    pub locator_name: String,

    /// The unique UUID for the session.
    pub session_uuid: uuid::Uuid,

    /// Creation time, in nanoseconds since the Unix epoch.
    pub creation_unix_tstamp: i64,

    /// Completion time, in nanoseconds since the Unix epoch, if completed.
    pub completion_unix_tstamp: Option<i64>,
}

impl SessionRecord {
    /// Returns the resource locator for this session.
    ///
    /// # Panics
    ///
    /// Panics if the stored locator is invalid.
    pub fn locator(&self) -> types::SessionLocator {
        self.locator_name
            .parse()
            .unwrap_or_else(|_| panic!("Invalid session locator in DB {}", self.locator_name))
    }

    /// Returns the creation timestamp of the session.
    pub fn creation_timestamp(&self) -> types::Timestamp {
        types::Timestamp::from(self.creation_unix_tstamp)
    }

    /// Returns the completion timestamp of the session, if it has been completed.
    pub fn completion_timestamp(&self) -> Option<types::Timestamp> {
        self.completion_unix_tstamp.map(types::Timestamp::from)
    }

    pub fn uuid(&self) -> types::Uuid {
        self.session_uuid.into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SESSION_UUID: uuid::Uuid = uuid::Uuid::from_u128(123);

    fn session_record() -> SessionRecord {
        SessionRecord {
            session_id: 7,
            sequence_id: 11,
            locator_name: "sequence:session".to_owned(),
            session_uuid: SESSION_UUID,
            creation_unix_tstamp: 123_456,
            completion_unix_tstamp: None,
        }
    }

    #[test]
    fn session_record_preserves_stored_values() {
        let session = session_record();
        assert_eq!(session.locator().to_string(), "sequence:session");
        assert_eq!(session.uuid().as_ref(), &SESSION_UUID);
        assert_eq!(session.creation_timestamp().as_i64(), 123_456);
        assert_eq!(session.completion_timestamp(), None);
    }

    #[test]
    fn completed_session_preserves_completion_timestamp() {
        let session = SessionRecord {
            completion_unix_tstamp: Some(789_123),
            ..session_record()
        };
        assert_eq!(
            session.completion_timestamp(),
            Some(types::Timestamp::from(789_123))
        );
    }

    #[test]
    #[should_panic(expected = "Invalid session locator in DB sequence:")]
    fn invalid_stored_session_locator_panics() {
        let session = SessionRecord {
            locator_name: "sequence:".to_owned(),
            ..session_record()
        };
        session.locator();
    }
}
