use arrow::array::RecordBatch;
use arrow_flight::Ticket;
use arrow_flight::decode::DecodedPayload;
use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::{Action, FlightDescriptor, FlightEndpoint, FlightInfo, PutResult};
use futures::StreamExt;
use futures::TryStreamExt;
use mosaicod_core::types;
use mosaicod_ext as ext;
use mosaicod_marshal::{self as marshal, requests, responses};
use mosaicod_proto::v1::{
    query as proto_query, requests as proto_requests, responses as proto_responses,
};
use prost::Message;
use tonic::Streaming;

use super::common::Client;

/// Encodes `msg` as raw protobuf binary into a Flight `Action` of the given type.
fn action(r#type: &str, msg: &impl Message) -> Action {
    let action = Action {
        r#type: r#type.to_owned(),
        body: msg.encode_to_vec().into(),
    };
    dbg!(&action);
    action
}

/// Create a new sequence.
/// Returns the `key` of the newly created sequence, this key is required to perform action
/// like create/upload topics, etc.
pub async fn sequence_create(
    client: &mut Client,
    sequence_name: &str,
    json_metadata: &str,
) -> Result<(), tonic::Status> {
    let action = action(
        "sequence_create",
        &requests::SequenceCreate {
            locator: sequence_name.to_owned(),
            user_metadata: json_metadata.as_bytes().to_vec(),
        },
    );

    let mut stream = client.do_action(action).await?.into_inner();

    while let Some(result) = stream.message().await? {
        dbg!(&result);
        assert!(result.body.is_empty());
    }

    Ok(())
}

pub async fn sequence_delete(client: &mut Client, locator: &str) -> Result<(), tonic::Status> {
    let action = action(
        "sequence_delete",
        &requests::ResourceLocator {
            locator: locator.to_owned(),
        },
    );

    let mut stream = client.do_action(action).await?.into_inner();

    while let Some(result) = stream.message().await? {
        dbg!(&result);
        assert!(result.body.is_empty());
    }

    Ok(())
}

pub async fn session_create(
    client: &mut Client,
    sequence_name: &str,
) -> Result<(types::SessionLocator, types::Uuid), tonic::Status> {
    let action = action(
        "session_create",
        &requests::ResourceLocator {
            locator: sequence_name.to_owned(),
        },
    );

    let mut stream = client.do_action(action).await?.into_inner();

    let mut key: Option<(types::SessionLocator, types::Uuid)> = None;

    while let Some(result) = stream.message().await? {
        dbg!(&result);
        let r = responses::SessionCreate::decode(result.body.as_ref())
            .map_err(|e| tonic::Status::internal(format!("failed to decode response: {e}")))?;

        let locator = r.locator.parse::<types::SessionLocator>().map_err(|e| {
            tonic::Status::internal(format!("Failed to parse session locator: {e}"))
        })?;

        let uuid = r
            .uuid
            .parse::<types::Uuid>()
            .map_err(|e| tonic::Status::internal(format!("Failed to parse session uuid: {e}")))?;

        key = Some((locator, uuid));
    }

    key.ok_or_else(|| tonic::Status::internal("Unable to return key"))
}

/// Finalizes the session. Returns true if the session had no topics and was discarded.
pub async fn session_finalize(
    client: &mut Client,
    session_uuid: &types::Uuid,
) -> Result<bool, tonic::Status> {
    let action = action(
        "session_finalize",
        &requests::SessionUuid {
            session_uuid: session_uuid.to_string(),
        },
    );

    let mut stream = client.do_action(action).await?.into_inner();

    let mut discarded = None;
    while let Some(result) = stream.message().await? {
        dbg!(&result);
        let r = responses::SessionFinalize::decode(result.body.as_ref())
            .map_err(|e| tonic::Status::internal(format!("failed to decode response: {e}")))?;
        discarded = Some(r.discarded);
    }

    discarded.ok_or_else(|| tonic::Status::internal("Unable to return response"))
}

/// Send an action to abort an open session, given its UUID.
pub async fn session_abort_by_uuid(
    client: &mut Client,
    session_uuid: &types::Uuid,
) -> Result<(), tonic::Status> {
    session_abort_target(
        client,
        Some(requests::session_abort::Target::SessionUuid(
            session_uuid.to_string(),
        )),
    )
    .await
}

/// Send an action to abort an open session, given its locator.
pub async fn session_abort_by_locator(
    client: &mut Client,
    session_locator: &types::SessionLocator,
) -> Result<(), tonic::Status> {
    session_abort_target(
        client,
        Some(requests::session_abort::Target::SessionLocator(
            session_locator.to_string(),
        )),
    )
    .await
}

/// Send an action to abort an open session, identified by `target`.
pub async fn session_abort_target(
    client: &mut Client,
    target: Option<requests::session_abort::Target>,
) -> Result<(), tonic::Status> {
    let action = action("session_abort", &requests::SessionAbort { target });

    let mut stream = client.do_action(action).await?.into_inner();

    while let Some(result) = stream.message().await? {
        dbg!(&result);
        assert!(result.body.is_empty());
    }

    Ok(())
}

/// Create a new topic.
/// Returns the `key` of the newly created topic, this key is required to upload topic data.
pub async fn topic_create(
    client: &mut Client,
    key: &types::Uuid,
    topic_name: &str,
    json_metadata: &str,
) -> Result<types::Uuid, tonic::Status> {
    let action = action(
        "topic_create",
        &requests::TopicCreate {
            locator: topic_name.to_owned(),
            session_uuid: key.to_string(),
            serialization_format: marshal::Format::Default as i32,
            ontology_tag: "mock".to_owned(),
            user_metadata: json_metadata.as_bytes().to_vec(),
        },
    );

    let mut stream = client.do_action(action).await?.into_inner();

    let mut key: Option<types::Uuid> = None;

    while let Some(result) = stream.message().await? {
        let r = responses::ResourceUuid::decode(result.body.as_ref())
            .map_err(|e| tonic::Status::internal(format!("failed to decode response: {e}")))?;

        let uuid: types::Uuid = r
            .uuid
            .parse::<types::Uuid>()
            .map_err(|e| tonic::Status::internal(format!("Failed to parse uuid: {e}")))?;

        key = Some(uuid);
    }

    key.ok_or_else(|| tonic::Status::internal("Unable to return key"))
}

/// Like [`topic_create`], but takes the raw request so tests can send wire
/// values the `Format` enum can't represent (e.g. an out-of-range
/// `serialization_format`).
pub async fn topic_create_raw(
    client: &mut Client,
    raw: requests::TopicCreate,
) -> Result<types::Uuid, tonic::Status> {
    let action = action("topic_create", &raw);

    let mut stream = client.do_action(action).await?.into_inner();

    let mut key: Option<types::Uuid> = None;

    while let Some(result) = stream.message().await? {
        let r = responses::ResourceUuid::decode(result.body.as_ref())
            .map_err(|e| tonic::Status::internal(format!("failed to decode response: {e}")))?;

        let uuid: types::Uuid = r
            .uuid
            .parse::<types::Uuid>()
            .map_err(|e| tonic::Status::internal(format!("Failed to parse uuid: {e}")))?;

        key = Some(uuid);
    }

    key.ok_or_else(|| tonic::Status::internal("Unable to return key"))
}

pub async fn topic_delete(client: &mut Client, locator: &str) -> Result<(), tonic::Status> {
    let action = action(
        "topic_delete",
        &requests::ResourceLocator {
            locator: locator.to_owned(),
        },
    );

    let mut stream = client.do_action(action).await?.into_inner();

    while let Some(result) = stream.message().await? {
        dbg!(&result);
        assert!(result.body.is_empty());
    }

    Ok(())
}

pub async fn do_put(
    client: &mut Client,
    topic_uuid: &types::Uuid,
    topic_name: &str,
    batches: Vec<RecordBatch>,
    no_descriptor: bool,
) -> Result<tonic::Response<Streaming<PutResult>>, tonic::Status> {
    let input_stream = futures::stream::iter(batches.into_iter().map(Ok));

    let cmd = mosaicod_proto::v1::flight::DoPutCmd {
        locator: topic_name.to_owned(),
        topic_uuid: topic_uuid.to_string(),
    }
    .encode_to_vec();

    let flight_data_stream = FlightDataEncoderBuilder::new()
        .with_max_flight_data_size(25_000_000)
        .with_flight_descriptor(if no_descriptor {
            None
        } else {
            Some(FlightDescriptor::new_cmd(cmd))
        })
        .build(input_stream)
        .map(|v| v.unwrap());

    client.do_put(flight_data_stream).await
}

pub async fn do_get(
    client: &mut Client,
    topic_name: &str,
) -> Result<Vec<RecordBatch>, tonic::Status> {
    let locator = topic_name.parse().unwrap();
    let ticket_payload = types::flight::TicketTopic {
        locator,
        timestamp_range: None,
    };

    let ticket = Ticket {
        ticket: marshal::flight::ticket_topic_to_bytes(ticket_payload).into(),
    };

    do_get_with_ticket(client, ticket).await
}

pub async fn do_get_with_ticket(
    client: &mut Client,
    ticket: arrow_flight::Ticket,
) -> Result<Vec<RecordBatch>, tonic::Status> {
    let stream = client.do_get(ticket).await?.into_inner();

    let record_batch_stream =
        FlightRecordBatchStream::new_from_flight_data(stream.map_err(|e| e.into()));

    let mut decoder = record_batch_stream.into_inner();

    let mut batches: Vec<RecordBatch> = vec![];

    while let Some(result) = decoder.next().await {
        let decoded = result?;
        if let DecodedPayload::RecordBatch(batch) = decoded.payload {
            batches.push(batch);
        }
    }

    Ok(batches)
}

pub async fn server_info(client: &mut Client) -> Result<(), tonic::Status> {
    let action = action("info", &requests::Empty {});

    let mut stream = client.do_action(action).await?.into_inner();

    while let Some(result) = stream.message().await? {
        dbg!(&result);
        let r = responses::ServerInfo::decode(result.body.as_ref())
            .map_err(|e| tonic::Status::internal(format!("failed to decode response: {e}")))?;

        assert!(!r.version.is_empty());

        r.semver.expect("semver is missing");

        let config = r.config.expect("config is missing");
        assert!(config.grpc_max_decode_message_size > 0);
        assert!(config.grpc_max_encode_message_size > 0);
        assert!(config.grpc_target_encode_message_size > 0);
    }

    Ok(())
}

/// Calls `list_flights` with the given raw `Criteria.expression`, usually a serialized
/// `ListFlightsCmd`, and collects the returned flight infos.
pub async fn list_flights(
    client: &mut Client,
    expression: Vec<u8>,
) -> Result<Vec<FlightInfo>, tonic::Status> {
    let criteria = arrow_flight::Criteria {
        expression: expression.into(),
    };

    client
        .list_flights(criteria)
        .await?
        .into_inner()
        .try_collect()
        .await
}

/// Returns flight info data for a sequence or a topic in the given interval.
pub async fn get_flight_info(
    client: &mut Client,
    topic_name: &str,
    interval: Option<types::TimestampRange>,
) -> Result<FlightInfo, tonic::Status> {
    let cmd = mosaicod_proto::v1::flight::GetFlightInfoCmd {
        locator: topic_name.to_owned(),
        timestamp_range: interval.map(marshal::timestamp_range_to_proto),
    }
    .encode_to_vec();

    dbg!(&cmd);

    let descriptor = FlightDescriptor::new_cmd(cmd);

    let info = client.get_flight_info(descriptor).await?.into_inner();

    Ok(info)
}

/// Returns the arrow schema for a topic.
pub async fn get_schema(
    client: &mut Client,
    topic_name: &str,
) -> Result<arrow::datatypes::Schema, tonic::Status> {
    let cmd = mosaicod_proto::v1::flight::GetSchemaCmd {
        locator: topic_name.to_owned(),
    }
    .encode_to_vec();

    dbg!(&cmd);

    let descriptor = FlightDescriptor::new_cmd(cmd);

    let schema_result = client.get_schema(descriptor).await?.into_inner();

    arrow::datatypes::Schema::try_from(schema_result)
        .map_err(|e| tonic::Status::internal(format!("failed to decode schema: {e}")))
}

pub async fn sequence_notification_create(
    client: &mut Client,
    locator: &str,
    notification_type: String,
    msg: String,
) -> Result<(), tonic::Status> {
    let action = action(
        "sequence_notification_create",
        &requests::NotificationCreate {
            locator: locator.to_owned(),
            notification_type,
            msg,
        },
    );

    let mut stream = client.do_action(action).await?.into_inner();

    while let Some(result) = stream.message().await? {
        dbg!(&result);
        assert!(result.body.is_empty());
    }

    Ok(())
}

/// Sends a batch action taking a list of locators and decodes its single response.
async fn batch_action<R: Message + Default>(
    client: &mut Client,
    r#type: &str,
    locators: &[&str],
) -> Result<R, tonic::Status> {
    let action = action(
        r#type,
        &requests::ResourceLocators {
            locators: locators.iter().map(|l| (*l).to_owned()).collect(),
        },
    );

    let mut response = None;
    let mut stream = client.do_action(action).await?.into_inner();
    while let Some(result) = stream.message().await? {
        dbg!(&result);
        response = Some(
            R::decode(result.body.as_ref())
                .map_err(|e| tonic::Status::internal(format!("failed to decode response: {e}")))?,
        );
    }

    response.ok_or_else(|| tonic::Status::internal("Unable to return response"))
}

pub async fn sequence_info(
    client: &mut Client,
    locators: &[&str],
) -> Result<responses::SequenceInfoList, tonic::Status> {
    batch_action(client, "sequence_info", locators).await
}

pub async fn sequence_metadata(
    client: &mut Client,
    locators: &[&str],
) -> Result<responses::UserMetadataList, tonic::Status> {
    batch_action(client, "sequence_metadata", locators).await
}

pub async fn topic_info(
    client: &mut Client,
    locators: &[&str],
) -> Result<responses::TopicInfoList, tonic::Status> {
    batch_action(client, "topic_info", locators).await
}

pub async fn topic_metadata(
    client: &mut Client,
    locators: &[&str],
) -> Result<responses::UserMetadataList, tonic::Status> {
    batch_action(client, "topic_metadata", locators).await
}

/// Returns the `sequence_info` of a single sequence as a [`types::SequenceInfo`]. An item
/// error is returned as a `NOT_FOUND` status.
pub async fn sequence_info_single(
    client: &mut Client,
    locator: &str,
) -> Result<types::SequenceInfo, tonic::Status> {
    use responses::sequence_info_item::Result as R;

    let response = sequence_info(client, &[locator]).await?;
    match response
        .items
        .into_iter()
        .next()
        .and_then(|item| item.result)
    {
        Some(R::Info(info)) => Ok(types::SequenceInfo {
            locator: locator.parse().unwrap(),
            created_at: info.created_at_ns.into(),
            sessions: info
                .sessions
                .into_iter()
                .map(|session| types::SessionMetadata {
                    locator: session.locator.parse().unwrap(),
                    topics: session.topics.iter().map(|t| t.parse().unwrap()).collect(),
                    created_at: session.created_at_ns.into(),
                    completed_at: session.completed_at_ns.map(Into::into),
                })
                .collect(),
        }),
        Some(R::Error(err)) => Err(tonic::Status::not_found(err.message)),
        None => Err(tonic::Status::internal("missing item")),
    }
}

/// Returns the `topic_info` of a single topic as a [`types::TopicInfo`]. An item error is
/// returned as a `NOT_FOUND` status.
pub async fn topic_info_single(
    client: &mut Client,
    locator: &str,
) -> Result<types::TopicInfo, tonic::Status> {
    use responses::topic_info_item::Result as R;

    let response = topic_info(client, &[locator]).await?;
    match response
        .items
        .into_iter()
        .next()
        .and_then(|item| item.result)
    {
        Some(R::Info(info)) => {
            let data_info = info.data_info.unwrap_or_default();
            Ok(types::TopicInfo {
                properties: types::TopicProperties {
                    locator: locator.parse().unwrap(),
                    session_locator: info.session_locator.parse().unwrap(),
                    created_at: info.created_at_ns.into(),
                    completed_at: info.completed_at_ns.map(Into::into),
                    ontology_tag: info.ontology_tag,
                    serialization_format: marshal::try_format_from_i32(info.serialization_format)
                        .unwrap(),
                },
                data_info: types::TopicDataInfo {
                    total_chunks: data_info.chunk_count,
                    total_bytes: data_info.size_bytes,
                    timestamp_range: data_info.interval.map(marshal::timestamp_range_from_proto),
                    total_row_count: data_info.row_count,
                },
            })
        }
        Some(R::Error(err)) => Err(tonic::Status::not_found(err.message)),
        None => Err(tonic::Status::internal("missing item")),
    }
}

/// Decodes the app metadata of a topic endpoint of `get_flight_info`: the topic locator, how its
/// data is encoded, and the statistics of its data within the requested time window.
pub fn endpoint_app_metadata(endpoint: &FlightEndpoint) -> types::TopicReadInfo {
    marshal::flight::topic_endpoint_app_metadata_from_bytes(&endpoint.app_metadata).unwrap()
}

pub async fn sequence_notification_list(
    client: &mut Client,
    locator: &str,
) -> Result<responses::NotificationList, tonic::Status> {
    let action = action(
        "sequence_notification_list",
        &requests::ResourceLocator {
            locator: locator.to_owned(),
        },
    );

    let mut ret = responses::NotificationList::default();
    let mut stream = client.do_action(action).await?.into_inner();
    while let Some(result) = stream.message().await? {
        dbg!(&result);
        ret = responses::NotificationList::decode(result.body.as_ref())
            .map_err(|e| tonic::Status::internal(format!("failed to decode response: {e}")))?;
    }

    Ok(ret)
}

pub async fn sequence_notification_purge(
    client: &mut Client,
    locator: &str,
) -> Result<(), tonic::Status> {
    let action = action(
        "sequence_notification_purge",
        &requests::ResourceLocator {
            locator: locator.to_owned(),
        },
    );

    let mut stream = client.do_action(action).await?.into_inner();
    while let Some(result) = stream.message().await? {
        dbg!(&result);
        assert!(result.body.is_empty());
    }

    Ok(())
}

pub async fn topic_notification_create(
    client: &mut Client,
    locator: &str,
    notification_type: String,
    msg: String,
) -> Result<(), tonic::Status> {
    let action = action(
        "topic_notification_create",
        &requests::NotificationCreate {
            locator: locator.to_owned(),
            notification_type,
            msg,
        },
    );

    let mut stream = client.do_action(action).await?.into_inner();

    while let Some(result) = stream.message().await? {
        dbg!(&result);
        assert!(result.body.is_empty());
    }

    Ok(())
}

pub async fn topic_notification_list(
    client: &mut Client,
    locator: &str,
) -> Result<responses::NotificationList, tonic::Status> {
    let action = action(
        "topic_notification_list",
        &requests::ResourceLocator {
            locator: locator.to_owned(),
        },
    );

    let mut ret = responses::NotificationList::default();
    let mut stream = client.do_action(action).await?.into_inner();
    while let Some(result) = stream.message().await? {
        dbg!(&result);
        ret = responses::NotificationList::decode(result.body.as_ref())
            .map_err(|e| tonic::Status::internal(format!("failed to decode response: {e}")))?;
    }

    Ok(ret)
}

pub async fn topic_notification_purge(
    client: &mut Client,
    locator: &str,
) -> Result<(), tonic::Status> {
    let action = action(
        "topic_notification_purge",
        &requests::ResourceLocator {
            locator: locator.to_owned(),
        },
    );

    let mut stream = client.do_action(action).await?.into_inner();
    while let Some(result) = stream.message().await? {
        dbg!(&result);
        assert!(result.body.is_empty());
    }

    Ok(())
}

pub async fn topic_filter_clusterize(
    client: &mut Client,
    locator: &str,
    clustering_dt_ns: u64,
    ontology: proto_query::OntologyFilter,
    timestamp_range: Option<marshal::TimestampRange>,
) -> Result<Vec<responses::TopicFilterClusterize>, tonic::Status> {
    let action = action(
        "topic_filter_clusterize",
        &requests::TopicClusterizeParams {
            locator: locator.to_owned(),
            clustering_dt_ns,
            ontology: Some(ontology),
            timestamp_range,
        },
    );

    let mut ret: Vec<responses::TopicFilterClusterize> = Vec::new();
    let mut stream = client.do_action(action).await?.into_inner();
    while let Some(result) = stream.message().await? {
        dbg!(&result);
        let r = responses::TopicFilterClusterize::decode(result.body.as_ref())
            .map_err(|e| tonic::Status::internal(format!("failed to decode response: {e}")))?;
        ret.push(r);
    }

    Ok(ret)
}

pub async fn topic_filter_intersect(
    client: &mut Client,
    topics: Vec<mosaicod_marshal::requests::TopicClusterizeParams>,
    intersect_dt_ns: u64,
) -> Result<Vec<responses::TopicFilterClusterize>, tonic::Status> {
    let action = action(
        "topic_filter_intersect",
        &requests::TopicFilterIntersect {
            topics,
            intersect_dt_ns,
        },
    );

    let mut ret: Vec<responses::TopicFilterClusterize> = Vec::new();
    let mut stream = client.do_action(action).await?.into_inner();
    while let Some(result) = stream.message().await? {
        dbg!(&result);
        let r = responses::TopicFilterClusterize::decode(result.body.as_ref())
            .map_err(|e| tonic::Status::internal(format!("failed to decode response: {e}")))?;
        ret.push(r);
    }

    Ok(ret)
}

pub async fn query(
    client: &mut Client,
    filter: proto_query::Filter,
) -> Result<Vec<responses::ResponseQueryItem>, tonic::Status> {
    let action = action(
        "query",
        &requests::Query {
            filter: Some(filter),
        },
    );

    let mut items: Vec<responses::ResponseQueryItem> = Vec::new();
    let mut stream = client.do_action(action).await?.into_inner();

    while let Some(result) = stream.message().await? {
        dbg!(&result);
        let r = responses::Query::decode(result.body.as_ref())
            .map_err(|e| tonic::Status::internal(format!("failed to decode response: {e}")))?;
        items.extend(r.items);
    }

    Ok(items)
}

/// Returns the keys of the user metadata of the sequences or topics, with their types and counts.
pub async fn metadata_schema(
    client: &mut Client,
    request: proto_requests::MetadataSchema,
) -> Result<proto_responses::MetadataSchema, tonic::Status> {
    let action = action("metadata_schema", &request);

    let mut response = None;
    let mut stream = client.do_action(action).await?.into_inner();
    while let Some(result) = stream.message().await? {
        assert!(response.is_none(), "expected a single response message");
        response = Some(
            proto_responses::MetadataSchema::decode(result.body.as_ref())
                .map_err(|e| tonic::Status::internal(format!("failed to decode response: {e}")))?,
        );
    }

    response.ok_or_else(|| tonic::Status::internal("Unable to return response"))
}

/// Helper function to create sequence notifications.
pub async fn setup_sequence_with_notifications(
    client: &mut Client,
    sequence_name: &str,
    notification_type: String,
    notifications_size: usize,
) -> Result<(), tonic::Status> {
    sequence_create(client, sequence_name, "").await.unwrap();
    for i in 0..notifications_size {
        let error_msg = format!("Error {}_{}", sequence_name, i + 1);
        sequence_notification_create(client, sequence_name, notification_type.clone(), error_msg)
            .await?;
    }

    Ok(())
}

/// Helper function to create sequence notifications.
pub async fn setup_topic_with_notifications(
    client: &mut Client,
    sequence_name: &str,
    topic_name: &str,
    notification_type: String,
    notifications_size: usize,
) -> Result<(), tonic::Status> {
    sequence_create(client, sequence_name, "").await.unwrap();
    let (_, session_uuid) = session_create(client, sequence_name).await.unwrap();
    let topic_uuid = topic_create(client, &session_uuid, topic_name, "")
        .await
        .unwrap();

    let batches = vec![ext::arrow::testing::dummy_batch(7, 10000, 5, 1, 1)];
    do_put(client, &topic_uuid, topic_name, batches, false)
        .await
        .unwrap();

    session_finalize(client, &session_uuid).await.unwrap();

    for i in 0..notifications_size {
        let error_msg = format!("Error {}_{}", topic_name, i + 1);
        topic_notification_create(client, topic_name, notification_type.clone(), error_msg).await?;
    }

    Ok(())
}
