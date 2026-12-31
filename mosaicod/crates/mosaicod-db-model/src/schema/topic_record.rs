use mosaicod_core::types;
use mosaicod_marshal as marshal;
use tracing::error;

#[derive(Debug, Clone)]
pub struct TopicRecord {
    pub topic_id: i32,
    /// Unique identifier of the topic.
    pub topic_uuid: uuid::Uuid,
    /// Stored resource locator for this topic.
    pub locator_name: String,
    pub sequence_id: i32,
    pub session_id: i32,
    pub ontology_tag: String,

    /// Stored name of the serialization format.
    pub serialization_format: String,

    /// Stored JSON metadata. Use [`Self::user_metadata`] to obtain the metadata blob.
    pub user_metadata: Option<serde_json::Value>,

    /// Hash of the paths and types of `user_metadata`, `None` when there is no metadata.
    pub metadata_shape: Option<i64>,

    /// Path inside Object store where to find data and backup files.
    pub path_in_store: Option<String>,

    /// Creation time, in nanoseconds since the Unix epoch.
    pub creation_unix_tstamp: i64,
    /// Completion time, in nanoseconds since the Unix epoch, if finalized.
    pub completion_unix_tstamp: Option<i64>,

    /// First timestamp stored in the topic data.
    pub start_index_timestamp: Option<i64>,
    /// Last timestamp stored in the topic data.
    pub end_index_timestamp: Option<i64>,

    /// Optimization completion time, in nanoseconds since the Unix epoch, if optimized.
    pub optimization_end_unix_tstamp: Option<i64>,
}

impl TopicRecord {
    pub fn uuid(&self) -> types::Uuid {
        self.topic_uuid.into()
    }

    /// Returns the resource locator for this topic.
    ///
    /// # Panics
    ///
    /// Panics if the stored locator is invalid.
    pub fn locator(&self) -> types::TopicLocator {
        self.locator_name
            .parse()
            .unwrap_or_else(|_| panic!("Invalid topic locator in DB {}", self.locator_name))
    }

    pub fn path_in_store(&self) -> Option<types::TopicPathInStore> {
        self.path_in_store.clone().map(Into::into)
    }

    pub fn serialization_format(&self) -> Option<types::Format> {
        self.serialization_format
            .parse()
            .inspect_err(|e| error!("BUG: invalid serialization format in database: {}", e))
            .ok()
    }

    pub fn user_metadata(&self) -> Option<marshal::JsonMetadataBlob> {
        self.user_metadata.clone().map(Into::into)
    }

    pub fn creation_timestamp(&self) -> types::Timestamp {
        types::Timestamp::from(self.creation_unix_tstamp)
    }

    pub fn completion_timestamp(&self) -> Option<types::Timestamp> {
        self.completion_unix_tstamp.map(|ts| ts.into())
    }

    pub fn optimization_end_timestamp(&self) -> Option<types::Timestamp> {
        self.optimization_end_unix_tstamp.map(|ts| ts.into())
    }

    /// Returns first and last timestamps stored inside topic's data.
    pub fn timestamp_range(&self) -> Option<types::TimestampRange> {
        Some(types::TimestampRange::between(
            self.start_index_timestamp?.into(),
            self.end_index_timestamp?.into(),
        ))
    }
}
