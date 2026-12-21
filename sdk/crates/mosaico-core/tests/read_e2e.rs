#![allow(
    clippy::cast_possible_truncation,
    reason = "the tests build sample values from small loop counters"
)]

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use mosaico_core::{
    ConnectOptions, Decode, Error, ErrorKind, MosaicoClient, Ontology, Result, SerializationFormat,
    SessionLevelErrorPolicy, Timestamp, TimestampRange, TopicHandler, TopicLevelErrorPolicy,
    UserMetadata,
};
use serde::Deserialize;
use serde_json::json;

const T0: i64 = 1_700_000_000_000_000_000;
const ROWS: i64 = 100;

struct Value;

impl Ontology for Value {
    const TAG: &'static str = "Value";
}

impl Decode for Value {
    type Columns = Int64Array;
    type View<'a> = i64;

    fn columns(batch: &RecordBatch) -> Result<Int64Array> {
        batch
            .column_by_name("value")
            .and_then(|c| c.as_primitive_opt::<Int64Type>())
            .cloned()
            .ok_or_else(|| Error::schema("missing field value"))
    }

    fn view(columns: &Int64Array, row: usize) -> i64 {
        columns.value(row)
    }

    fn from_view(_: &i64) -> Result<Self> {
        Ok(Value)
    }
}

async fn client() -> MosaicoClient {
    let port = std::env::var("MOSAICO_PORT")
        .expect("MOSAICO_PORT is not set: e2e tests need mosaicod")
        .parse()
        .expect("MOSAICO_PORT is not a port number");
    MosaicoClient::connect(ConnectOptions::new("localhost", port))
        .await
        .expect("mosaicod reachable on MOSAICO_PORT")
}

fn unique(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{prefix}_{nanos}")
}

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("timestamp_ns", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

async fn write(client: &MosaicoClient, sequence: &str) {
    let mut writer = client
        .sequence_create(sequence, None, SessionLevelErrorPolicy::Report)
        .await
        .unwrap();
    let topic = writer
        .topic_create(
            "/value",
            Value::TAG,
            SerializationFormat::Default,
            schema(),
            None,
            TopicLevelErrorPolicy::Raise,
        )
        .await
        .unwrap();
    writer
        .topic_create(
            "/empty",
            Value::TAG,
            SerializationFormat::Default,
            schema(),
            None,
            TopicLevelErrorPolicy::Raise,
        )
        .await
        .unwrap();
    for start in (0..ROWS).step_by(30) {
        let end = (start + 30).min(ROWS);
        let timestamps: ArrayRef =
            Arc::new(Int64Array::from_iter_values((start..end).map(|i| T0 + i)));
        let values: ArrayRef = Arc::new(Int64Array::from_iter_values(start..end));
        let batch = RecordBatch::try_new(schema(), vec![timestamps, values]).unwrap();
        topic.push_batch(batch).await.unwrap();
    }
    writer.finish().await.unwrap();
}

#[derive(Debug, PartialEq, Deserialize)]
struct Rig {
    rate: u32,
    axes: Vec<String>,
    gains: Gains,
}

#[derive(Debug, PartialEq, Deserialize)]
struct Gains {
    p: f64,
    i: f64,
}

fn rig() -> UserMetadata {
    UserMetadata::from_serialize(&json!({
        "rate": 1000,
        "axes": ["x", "y", "z"],
        "gains": {"p": 0.1, "i": 2.5},
        "frames": [{"name": "base"}, {"name": "imu link"}],
    }))
    .unwrap()
}

async fn write_metadata(client: &MosaicoClient, sequence: &str, metadata: &UserMetadata) {
    let mut writer = client
        .sequence_create(sequence, Some(metadata), SessionLevelErrorPolicy::Report)
        .await
        .unwrap();
    for (name, metadata) in [("/rig", Some(metadata)), ("/plain", None)] {
        let topic = writer
            .topic_create(
                name,
                Value::TAG,
                SerializationFormat::Default,
                schema(),
                metadata,
                TopicLevelErrorPolicy::Raise,
            )
            .await
            .unwrap();
        let timestamps: ArrayRef = Arc::new(Int64Array::from(vec![T0]));
        let values: ArrayRef = Arc::new(Int64Array::from(vec![0]));
        let batch = RecordBatch::try_new(schema(), vec![timestamps, values]).unwrap();
        topic.push_batch(batch).await.unwrap();
    }
    writer.finish().await.unwrap();
}

async fn values(handler: &TopicHandler, range: impl Into<TimestampRange>) -> Result<Vec<i64>> {
    let mut stream = handler.get_data_streamer::<Value>(range).await?;
    let mut values = Vec::new();
    while let Some(msg) = stream.next().await? {
        assert_eq!(msg.timestamp_ns.as_ns(), T0 + msg.data);
        values.push(msg.data);
    }
    Ok(values)
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs mosaicod on MOSAICO_PORT"]
async fn read_back() {
    let client = client().await;
    let sequence = unique("rust_e2e_read_back");
    write(&client, &sequence).await;
    let handler = client.topic_handler(&sequence, "value").await.unwrap();
    let (_, batches) = handler.to_arrow(..).await.unwrap();
    let total: usize = batches.iter().map(RecordBatch::num_rows).sum();
    let all = values(&handler, ..).await.unwrap();
    let from = values(&handler, T0 + 10..).await.unwrap();
    let until = values(&handler, ..T0 + 10).await.unwrap();
    let window = values(&handler, T0 + 10..T0 + 20).await.unwrap();
    let empty_range = values(&handler, T0 + 20..T0 + 20).await;
    let missing = client.topic_handler(&sequence, "/missing").await;
    let empty = client.topic_handler(&sequence, "/empty").await.unwrap();
    let (empty_schema, empty_batches) = empty.to_arrow(..).await.unwrap();
    let _ = client.sequence_delete(&sequence).await;
    assert_eq!(handler.name(), "/value");
    assert_eq!(handler.ontology_tag(), Value::TAG);
    assert_eq!(handler.timestamp_ns_min(), Some(Timestamp::from_ns(T0)));
    assert_eq!(
        handler.timestamp_ns_max(),
        Some(Timestamp::from_ns(T0 + ROWS - 1))
    );
    assert_eq!(total, ROWS as usize);
    assert_eq!(all, (0..ROWS).collect::<Vec<_>>());
    assert_eq!(from, (10..ROWS).collect::<Vec<_>>());
    assert_eq!(until, (0..10).collect::<Vec<_>>());
    assert_eq!(window, (10..20).collect::<Vec<_>>());
    assert_eq!(
        empty_range.err().map(|e| e.kind()),
        Some(ErrorKind::InvalidArgument)
    );
    assert_eq!(missing.err().map(|e| e.kind()), Some(ErrorKind::NotFound));
    assert_eq!(empty.timestamp_ns_min(), None);
    assert!(empty_schema.fields().is_empty());
    assert_eq!(empty_batches, [] as [arrow_array::RecordBatch; 0]);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs mosaicod on MOSAICO_PORT"]
async fn handler_close() {
    let client = client().await;
    let cleanup = self::client().await;
    let sequence = unique("rust_e2e_handler_close");
    write(&client, &sequence).await;
    let handler = client.topic_handler(&sequence, "/value").await.unwrap();
    let mut batches = handler.get_batch_streamer(..).await.unwrap();
    let opened = batches.next_batch().await.unwrap().is_some();
    let mut messages = handler
        .clone()
        .get_data_streamer::<Value>(..)
        .await
        .unwrap();
    handler.close();
    let batches_closed = batches.next_batch().await.err().map(|e| e.kind());
    let messages_closed = messages.next().await.err().map(|e| e.kind());
    let reopened = values(&handler, ..).await.map(|v| v.len());
    client.close();
    let after_client = handler.get_batch_streamer(..).await;
    let _ = cleanup.sequence_delete(&sequence).await;
    assert!(opened);
    assert_eq!(batches_closed, Some(ErrorKind::Closed));
    assert_eq!(messages_closed, Some(ErrorKind::Closed));
    assert_eq!(reopened.unwrap(), ROWS as usize);
    assert_eq!(
        after_client.err().map(|e| e.kind()),
        Some(ErrorKind::Closed)
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs mosaicod on MOSAICO_PORT"]
async fn topic_metadata_roundtrip() {
    let client = client().await;
    let sequence = unique("rust_e2e_topic_metadata");
    let metadata = rig();
    write_metadata(&client, &sequence, &metadata).await;
    let direct = client.topic_handler(&sequence, "/rig").await.unwrap();
    let seq = client.sequence_handler(&sequence).await.unwrap();
    let listed = seq.topic_handler("rig").unwrap();
    let listed_plain = seq.topic_handler("/plain").unwrap();
    let plain = client.topic_handler(&sequence, "/plain").await.unwrap();
    let unread = client.topic_handler(&sequence, "/rig").await.unwrap();
    for topic in [&direct, &listed] {
        assert_eq!(topic.user_metadata().await.unwrap(), Some(&metadata));
        let typed = topic.user_metadata_as::<Rig>().await.unwrap().unwrap();
        assert_eq!(typed.rate, 1000);
        assert_eq!(typed.axes, ["x", "y", "z"]);
        assert_eq!(typed.gains, Gains { p: 0.1, i: 2.5 });
        let json = topic.user_metadata_json().await.unwrap().unwrap();
        assert_eq!(UserMetadata::from_json(json).unwrap(), metadata);
    }
    assert_eq!(plain.user_metadata().await.unwrap(), None);
    assert_eq!(plain.user_metadata_as::<Rig>().await.unwrap(), None);
    assert_eq!(plain.user_metadata_json().await.unwrap(), None);
    assert_eq!(listed_plain.user_metadata().await.unwrap(), None);
    let _ = client.sequence_delete(&sequence).await;
    assert_eq!(direct.user_metadata().await.unwrap(), Some(&metadata));
    let gone = unread.user_metadata().await.unwrap_err();
    assert_eq!(gone.kind(), ErrorKind::NotFound);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs mosaicod on MOSAICO_PORT"]
async fn sequence_metadata_typed() {
    let client = client().await;
    let sequence = unique("rust_e2e_sequence_metadata");
    let metadata = rig();
    write_metadata(&client, &sequence, &metadata).await;
    let seq = client.sequence_handler(&sequence).await.unwrap();
    let empty = unique("rust_e2e_sequence_no_metadata");
    write(&client, &empty).await;
    let bare = client.sequence_handler(&empty).await.unwrap();
    let unread = client.sequence_handler(&sequence).await.unwrap();
    assert_eq!(seq.user_metadata().await.unwrap(), Some(&metadata));
    let typed = seq.user_metadata_as::<Rig>().await.unwrap().unwrap();
    assert_eq!(typed.gains, Gains { p: 0.1, i: 2.5 });
    let mismatch = seq.user_metadata_as::<Gains>().await.unwrap_err();
    assert_eq!(mismatch.kind(), ErrorKind::Schema);
    assert_eq!(bare.user_metadata().await.unwrap(), None);
    let _ = client.sequence_delete(&sequence).await;
    let _ = client.sequence_delete(&empty).await;
    assert_eq!(seq.user_metadata().await.unwrap(), Some(&metadata));
    let gone = unread.user_metadata().await.unwrap_err();
    assert_eq!(gone.kind(), ErrorKind::NotFound);
    assert!(seq.created_timestamp() > Timestamp::from_ns(T0));
    let session = &seq.sessions()[0];
    assert!(session.completed_timestamp >= Some(session.created_timestamp));
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs mosaicod on MOSAICO_PORT"]
async fn topic_info() {
    let client = client().await;
    let info = client.info();
    let semver = &info.semver;
    assert!(info.version.starts_with(&format!(
        "{}.{}.{}",
        semver.major, semver.minor, semver.patch
    )));
    assert!(info.config.grpc_max_decode_message_size > 0);
    assert!(info.config.grpc_max_encode_message_size > 0);
    assert!(info.max_batch_size_bytes() < info.config.grpc_max_decode_message_size);
    let sequence = unique("rust_e2e_topic_info");
    write(&client, &sequence).await;
    let topic = client.topic_handler(&sequence, "/value").await.unwrap();
    let empty = client.topic_handler(&sequence, "/empty").await.unwrap();
    let fields = topic.ontology_schema().await.unwrap();
    let empty_fields = empty.ontology_schema().await.unwrap();
    let _ = client.sequence_delete(&sequence).await;
    assert_eq!(topic.msg_count(), ROWS as u64);
    assert!(topic.locked());
    assert!(topic.created_timestamp() > Timestamp::from_ns(T0));
    assert!(topic.completed_timestamp() >= Some(topic.created_timestamp()));
    assert_eq!(
        topic.serialization_format().unwrap(),
        SerializationFormat::Default
    );
    assert!(topic.chunks_number() >= 1);
    assert!(topic.total_size_bytes() > 0);
    let names: Vec<&str> = fields.iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["value"]);
    assert_eq!(empty.msg_count(), 0);
    assert!(empty_fields.is_empty());
}
