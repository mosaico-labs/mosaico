//! One-directional JSON projections of the sequence user metadata and of the
//! topic properties and user metadata, used only to write the on-disk
//! `metadata.json` sidecar files.

use mosaicod_core::types;
use serde::{Deserialize, Serialize};

use super::{Format, JsonMetadataBlob};

type Error = types::MetadataError;

// ////////////////////////////////////////////////////////////////////////////
// SEQUENCE
// ////////////////////////////////////////////////////////////////////////////

#[derive(Serialize, Deserialize)]
pub struct JsonSequenceMetadata {
    pub user_metadata: JsonMetadataBlob,
}

impl TryFrom<Vec<u8>> for JsonSequenceMetadata {
    type Error = Error;
    fn try_from(bytes: Vec<u8>) -> Result<Self, Self::Error> {
        Ok(serde_json::from_slice(&bytes).map_err(|e| Error::DeserializationError(e.to_string())))?
    }
}

impl TryInto<Vec<u8>> for JsonSequenceMetadata {
    type Error = Error;
    fn try_into(self) -> Result<Vec<u8>, Self::Error> {
        Ok(serde_json::to_vec(&self).map_err(|e| Error::SerializationError(e.to_string())))?
    }
}

// ////////////////////////////////////////////////////////////////////////////
// TOPIC
// ////////////////////////////////////////////////////////////////////////////

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct JsonTopicOntologyMetadata {
    pub serialization_format: Format,
    pub ontology_tag: String,
    pub user_metadata: JsonMetadataBlob,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct JsonTopicMetadata {
    pub properties: JsonTopicProperties,
    pub ontology_metadata: JsonTopicOntologyMetadata,
}

impl JsonTopicMetadata {
    pub fn new(
        properties: types::TopicProperties,
        user_metadata: Option<JsonMetadataBlob>,
    ) -> Self {
        Self {
            ontology_metadata: JsonTopicOntologyMetadata {
                user_metadata: user_metadata
                    .unwrap_or(JsonMetadataBlob::from(serde_json::Value::Null)),
                ontology_tag: properties.ontology_tag.clone(),
                serialization_format: super::format_to_proto(properties.serialization_format),
            },
            properties: properties.into(),
        }
    }
}

impl TryFrom<Vec<u8>> for JsonTopicMetadata {
    type Error = Error;
    fn try_from(bytes: Vec<u8>) -> Result<Self, Self::Error> {
        Ok(serde_json::from_slice(&bytes).map_err(|e| Error::DeserializationError(e.to_string())))?
    }
}

impl TryInto<Vec<u8>> for JsonTopicMetadata {
    type Error = Error;
    fn try_into(self) -> Result<Vec<u8>, Self::Error> {
        Ok(serde_json::to_vec(&self).map_err(|e| Error::SerializationError(e.to_string())))?
    }
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct JsonTopicProperties {
    pub created_at: i64,
    pub completed_at: Option<i64>,
    pub session_locator: String,
    // Accept the pre-rename key so existing metadata files still load.
    #[serde(alias = "resource_locator")]
    pub locator: String,
}

impl From<types::TopicProperties> for JsonTopicProperties {
    fn from(value: types::TopicProperties) -> Self {
        Self {
            created_at: value.created_at.as_i64(),
            completed_at: value.completed_at.map(Into::into),
            session_locator: value.session_locator.to_string(),
            locator: value.locator.to_string(),
        }
    }
}
