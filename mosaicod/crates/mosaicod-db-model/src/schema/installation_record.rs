use mosaicod_core::types;

/// The installation that every mosaicod process connected to the database belongs to.
#[derive(Debug, PartialEq)]
pub struct InstallationRecord {
    /// Unique identifier of the installation.
    pub installation_uuid: uuid::Uuid,
    /// Time the installation was recorded, in nanoseconds since the Unix epoch.
    pub creation_unix_tstamp: i64,
}

impl InstallationRecord {
    /// The ID that tells this installation from the others.
    pub fn uuid(&self) -> types::Uuid {
        self.installation_uuid.into()
    }

    /// When the installation was first recorded in the database.
    pub fn creation_timestamp(&self) -> jiff::Timestamp {
        jiff::Timestamp::from_nanosecond(i128::from(self.creation_unix_tstamp))
            .expect("an i64 of nanoseconds is always a valid timestamp")
    }
}
