//! This module defines the formatting structure for responses.
//!
//! Most types here are generated from `.proto` schemas in the repo-root
//! `proto/` directory (see `mosaicod-proto`).
//! Wire format is raw protobuf binary.

use mosaicod_core::{
    self as core,
    types::{self, Locator},
};
// ########
// Notifications
// ########
pub use mosaicod_proto::v1::responses::NotificationItem as ResponseNotificationItem;
/// Generic response message used to provide to clients the unique key of a resource.
pub use mosaicod_proto::v1::responses::ResourceUuid;
// ########
// Session
// ########
pub use mosaicod_proto::v1::responses::SessionCreate;
pub use mosaicod_proto::v1::responses::SessionFinalize;

use crate::{Error, JsonMetadataBlob};

pub fn notification_item<L: Locator>(value: types::Notification<L>) -> ResponseNotificationItem {
    ResponseNotificationItem {
        name: value.target.to_string(),
        notification_type: value.notification_type.to_string(),
        msg: value.msg.unwrap_or_default(),
        created_datetime: value.created_at.to_string(),
    }
}

pub use mosaicod_proto::v1::responses::NotificationList;

pub fn notification_list<L: Locator>(value: Vec<types::Notification<L>>) -> NotificationList {
    NotificationList {
        notifications: value.into_iter().map(notification_item).collect(),
    }
}

// #######
// Batches
// #######

pub use mosaicod_proto::v1::responses::{
    BatchItemError, SequenceInfo, SequenceInfoItem, SequenceInfoList, SessionInfo, TopicDataInfo,
    TopicInfo, TopicInfoItem, TopicInfoList, UserMetadataItem, UserMetadataList, batch_item_error,
    sequence_info_item, topic_info_item, user_metadata_item,
};

/// The result of one item of a batch request: its payload, or why there is none.
pub type BatchItemResult<T> = Result<T, BatchItemError>;

/// Item error for a locator that matches no resource.
pub fn batch_item_not_found(locator: &str) -> BatchItemError {
    BatchItemError {
        code: batch_item_error::Code::NotFound.into(),
        message: core::Error::not_found(locator.to_owned()).to_string(),
    }
}

/// Item error for a locator that is malformed or locates a resource of another kind.
pub fn batch_item_invalid_argument(err: &core::Error) -> BatchItemError {
    BatchItemError {
        code: batch_item_error::Code::InvalidArgument.into(),
        message: err.to_string(),
    }
}

/// Item error for a resource the caller is not authorized to access.
pub fn batch_item_unauthorized(reason: &str) -> BatchItemError {
    BatchItemError {
        code: batch_item_error::Code::Unauthorized.into(),
        message: core::Error::unauthorized(reason.to_owned()).to_string(),
    }
}

fn session_info(value: types::SessionMetadata) -> SessionInfo {
    SessionInfo {
        locator: value.locator.to_string(),
        created_at_ns: value.created_at.as_i64(),
        completed_at_ns: value.completed_at.map(Into::into),
        topics: value.topics.into_iter().map(|t| t.to_string()).collect(),
    }
}

fn sequence_info(value: types::SequenceInfo) -> SequenceInfo {
    SequenceInfo {
        created_at_ns: value.created_at.as_i64(),
        sessions: value.sessions.into_iter().map(session_info).collect(),
    }
}

/// Builds the `sequence_info` response from its items, in request order.
pub fn sequence_info_list(
    items: Vec<(String, BatchItemResult<types::SequenceInfo>)>,
) -> SequenceInfoList {
    use sequence_info_item::Result as R;

    SequenceInfoList {
        items: items
            .into_iter()
            .map(|(locator, item)| SequenceInfoItem {
                locator,
                result: Some(match item {
                    Ok(metadata) => R::Info(sequence_info(metadata)),
                    Err(err) => R::Error(err),
                }),
            })
            .collect(),
    }
}

fn topic_data_info(value: types::TopicDataInfo) -> TopicDataInfo {
    TopicDataInfo {
        interval: value.timestamp_range.map(crate::timestamp_range_to_proto),
        row_count: value.total_row_count,
        size_bytes: value.total_bytes,
        chunk_count: value.total_chunks,
    }
}

fn topic_info(value: types::TopicInfo) -> TopicInfo {
    let properties = value.properties;

    TopicInfo {
        created_at_ns: properties.created_at.as_i64(),
        completed_at_ns: properties.completed_at.map(Into::into),
        session_locator: properties.session_locator.to_string(),
        ontology_tag: properties.ontology_tag,
        serialization_format: crate::format_to_i32(properties.serialization_format),
        data_info: Some(topic_data_info(value.data_info)),
    }
}

/// Builds the `topic_info` response from its items, in request order.
pub fn topic_info_list(items: Vec<(String, BatchItemResult<types::TopicInfo>)>) -> TopicInfoList {
    use topic_info_item::Result as R;

    TopicInfoList {
        items: items
            .into_iter()
            .map(|(locator, item)| TopicInfoItem {
                locator,
                result: Some(match item {
                    Ok(info) => R::Info(topic_info(info)),
                    Err(err) => R::Error(err),
                }),
            })
            .collect(),
    }
}

/// Builds the `sequence_metadata` and `topic_metadata` responses from their items, in request
/// order. An item is `Ok(None)` when the resource has no user metadata.
pub fn user_metadata_list(
    items: Vec<(String, BatchItemResult<Option<JsonMetadataBlob>>)>,
) -> Result<UserMetadataList, Error> {
    use user_metadata_item::Result as R;

    let items = items
        .into_iter()
        .map(|(locator, item)| {
            let result = match item {
                Ok(metadata) => R::UserMetadata(
                    crate::user_metadata_to_bytes(metadata)
                        .map_err(|e| Error::SerializationError(e.to_string()))?,
                ),
                Err(err) => R::Error(err),
            };
            Ok(UserMetadataItem {
                locator,
                result: Some(result),
            })
        })
        .collect::<Result<_, Error>>()?;

    Ok(UserMetadataList { items })
}

// #####
// Query
// #####

pub use mosaicod_proto::v1::responses::Query;
/// Holds topic data: locator and optional timestamp.
pub use mosaicod_proto::v1::responses::QueryItemTopic as ResponseQueryItemTopic;

pub fn query_item_topic(value: (types::TopicLocator, String)) -> ResponseQueryItemTopic {
    ResponseQueryItemTopic {
        locator: value.0.to_string(),
        ontology_tag: value.1,
    }
}

pub use mosaicod_proto::v1::responses::QueryItem as ResponseQueryItem;

pub fn query_item(value: types::SequenceTopicGroup) -> ResponseQueryItem {
    ResponseQueryItem {
        sequence: value.sequence.to_string(),
        topics: value.topics.into_iter().map(query_item_topic).collect(),
    }
}

pub fn query_response(value: types::SequenceTopicGroupSet) -> Query {
    let vec: Vec<types::SequenceTopicGroup> = value.into();
    Query {
        items: vec.into_iter().map(query_item).collect(),
    }
}

// ########
// Metadata
// ########
pub use mosaicod_proto::v1::responses::MetadataSchema;

/// Converts the keys of the user metadata into their response message.
pub fn metadata_schema(value: types::MetadataSchema) -> MetadataSchema {
    use mosaicod_proto::v1::responses::{MetadataField, metadata_field::Type};

    let fields = value
        .fields
        .into_iter()
        .map(|field| {
            let kind = match field.kind {
                types::MetadataType::Null => Type::Null,
                types::MetadataType::Boolean => Type::Boolean,
                types::MetadataType::Integer => Type::Integer,
                types::MetadataType::Float => Type::Float,
                types::MetadataType::String => Type::String,
                types::MetadataType::Object => Type::Object,
                types::MetadataType::Array => Type::Array,
            };
            MetadataField {
                path: field.path,
                r#type: kind.into(),
                count: field.count,
            }
        })
        .collect();

    MetadataSchema {
        fields,
        incomplete: value.incomplete,
    }
}

// ####
// Clustering
// ####

// ####
// Misc
// ####
pub use mosaicod_proto::v1::responses::SemVerItem;
/// Server-configured limits that clients should respect (e.g. when sizing requests).
pub use mosaicod_proto::v1::responses::ServerConfig;
pub use mosaicod_proto::v1::responses::ServerInfo;
/// Single JSONL record emitted as response to a TopicFilterClusterize request:
/// one cluster per line, identified by a progressive `id` and bounded by ts.
pub use mosaicod_proto::v1::responses::TopicFilterClusterize;

pub fn server_info(version: &str, config: ServerConfig) -> Result<ServerInfo, semver::Error> {
    let parsed = semver::Version::parse(version)?;

    Ok(ServerInfo {
        version: version.to_owned(),
        semver: Some(SemVerItem {
            major: parsed.major,
            minor: parsed.minor,
            patch: parsed.patch,
            pre: if !parsed.pre.is_empty() {
                parsed.pre.to_string()
            } else {
                String::new()
            },
        }),
        config: Some(config),
    })
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use super::*;

    #[test]
    fn response_query_item() {
        let sequence = "my_sequence".parse().unwrap();
        let topics = vec![
            (
                "my_sequence/topic1/subtopic"
                    .parse::<types::TopicLocator>()
                    .unwrap(),
                "dummy_ontology".to_owned(),
            ),
            (
                "my_sequence/topic2/subtopic"
                    .parse::<types::TopicLocator>()
                    .unwrap(),
                "dummy_ontology".to_owned(),
            ),
        ];

        let group = types::SequenceTopicGroup::new(sequence, topics);
        let response = query_item(group);

        let bytes = response.encode_to_vec();
        let decoded = ResponseQueryItem::decode(bytes.as_slice()).unwrap();

        assert_eq!(decoded, response);
    }

    #[test]
    fn resource_uuid_wire_shape() {
        let response = ResourceUuid {
            uuid: "11111111-1111-1111-1111-111111111111".to_string(),
        };

        let bytes = response.encode_to_vec();
        let decoded = ResourceUuid::decode(bytes.as_slice()).unwrap();

        assert_eq!(decoded, response);
    }
}
