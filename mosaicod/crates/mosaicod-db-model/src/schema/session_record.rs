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
