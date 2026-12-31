//! Records of sequences and their stored metadata.

use mosaicod_core::types;
use mosaicod_marshal as marshal;

#[derive(Debug, PartialEq)]
pub struct SequenceRecord {
    pub sequence_id: i32,
    /// Unique identifier of the sequence.
    pub sequence_uuid: uuid::Uuid,
    /// Stored resource locator for this sequence.
    pub locator_name: String,

    /// Stored JSON metadata. Use [`Self::user_metadata`] to obtain the metadata blob.
    pub user_metadata: Option<serde_json::Value>,

    /// Hash of the paths and types of `user_metadata`, `None` when there is no metadata.
    pub metadata_shape: Option<i64>,

    /// Creation time, in nanoseconds since the Unix epoch.
    pub creation_unix_tstamp: i64,

    /// Path inside Object store where to find backup files and other sequence info.
    pub path_in_store: String,
}

impl SequenceRecord {
    pub fn creation_timestamp(&self) -> types::Timestamp {
        types::Timestamp::from(self.creation_unix_tstamp)
    }

    pub fn user_metadata(&self) -> Option<marshal::JsonMetadataBlob> {
        self.user_metadata.clone().map(Into::into)
    }

    /// Returns the resource locator for this sequence.
    ///
    /// # Panics
    ///
    /// Panics if the stored locator is invalid.
    pub fn locator(&self) -> types::SequenceLocator {
        self.locator_name
            .parse()
            .unwrap_or_else(|_| panic!("Invalid sequence locator in DB {}", self.locator_name))
    }

    pub fn uuid(&self) -> types::Uuid {
        self.sequence_uuid.into()
    }

    pub fn path_in_store(&self) -> types::SequencePathInStore {
        self.path_in_store.to_owned().into()
    }
}
