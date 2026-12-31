//! Records of cleanup runs and their results.

#[derive(Debug, PartialEq)]
pub struct CleanupLogRecord {
    pub cleanup_id: i32,
    /// Start time in UNIX seconds.
    pub start_unix_tstamp_secs: i64,
    /// End time in UNIX seconds, if the cleanup has finished.
    pub end_unix_tstamp_secs: Option<i64>,

    /// Stored JSON array of marked folders.
    pub marked_folders: serde_json::Value,
    /// Stored JSON array of unmarked folders.
    pub unmarked_folders: serde_json::Value,
    /// Stored JSON array of deleted folders.
    pub deleted_folders: serde_json::Value,
    /// Stored JSON array of folders and their deletion errors.
    pub failed_folders: serde_json::Value,

    /// The instance (see `instance_registry_t`) that performed this run, or `None` if the
    /// originating instance has been garbage collected from the registry.
    pub instance_id: Option<i32>,
}

impl CleanupLogRecord {
    pub fn start_datetime(&self) -> jiff::Timestamp {
        jiff::Timestamp::from_second(self.start_unix_tstamp_secs).unwrap_or_else(|_| {
            panic!(
                "Error converting cleanup log start UNIX timestamp {} to DateTime",
                self.start_unix_tstamp_secs
            )
        })
    }

    pub fn end_datetime(&self) -> Option<jiff::Timestamp> {
        self.end_unix_tstamp_secs.map(|t| {
            jiff::Timestamp::from_second(t).unwrap_or_else(|_| {
                panic!(
                    "Error converting cleanup log end UNIX timestamp {} to DateTime",
                    t
                )
            })
        })
    }

    pub fn marked_folders(&self) -> Vec<String> {
        serde_json::from_value(self.marked_folders.clone()).unwrap_or_else(|e| {
            panic!(
                "Error deserializing marked folders in cleanup log {}: {}",
                self.cleanup_id, e
            )
        })
    }

    pub fn unmarked_folders(&self) -> Vec<String> {
        serde_json::from_value(self.unmarked_folders.clone()).unwrap_or_else(|e| {
            panic!(
                "Error deserializing unmarked folders in cleanup log {}: {}",
                self.cleanup_id, e
            )
        })
    }

    pub fn deleted_folders(&self) -> Vec<String> {
        serde_json::from_value(self.deleted_folders.clone()).unwrap_or_else(|e| {
            panic!(
                "Error deserializing deleted folders in cleanup log {}: {}",
                self.cleanup_id, e
            )
        })
    }

    pub fn failed_folders(&self) -> Vec<(String, String)> {
        serde_json::from_value(self.failed_folders.clone()).unwrap_or_else(|e| {
            panic!(
                "Error deserializing failed folders in cleanup log {}: {}",
                self.cleanup_id, e
            )
        })
    }
}
