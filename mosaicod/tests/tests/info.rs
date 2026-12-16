use mosaicod_core::constants::MAX_BATCH_LOCATORS;
use mosaicod_db as db;
use mosaicod_ext as ext;
use mosaicod_marshal::{self as marshal, responses};
use responses::{batch_item_error::Code, sequence_info_item, topic_info_item, user_metadata_item};
use tests::{actions, common};

const SEQUENCE: &str = "test_sequence";
const TOPIC: &str = "test_sequence/my_topic";
const OPEN_TOPIC: &str = "test_sequence/open_topic";

/// Creates [`SEQUENCE`] with a finalized session holding [`TOPIC`] with data, and an open
/// session holding [`OPEN_TOPIC`] with no data. Returns the number of rows of [`TOPIC`] and
/// the locators of the finalized and of the open session.
async fn setup(client: &mut common::Client) -> (usize, String, String) {
    actions::sequence_create(client, SEQUENCE, r#"{"robot": "r1"}"#)
        .await
        .unwrap();

    let (finalized_session, session_uuid) =
        actions::session_create(client, SEQUENCE).await.unwrap();
    let topic_uuid = actions::topic_create(client, &session_uuid, TOPIC, r#"{"rate": 10}"#)
        .await
        .unwrap();
    let batch = ext::arrow::testing::dummy_batch(7, 10000, 5, 1, 1);
    let rows = batch.num_rows();
    actions::do_put(client, &topic_uuid, TOPIC, vec![batch], false)
        .await
        .unwrap();
    actions::session_finalize(client, &session_uuid)
        .await
        .unwrap();

    let (open_session, session_uuid) = actions::session_create(client, SEQUENCE).await.unwrap();
    actions::topic_create(client, &session_uuid, OPEN_TOPIC, "")
        .await
        .unwrap();

    (
        rows,
        finalized_session.to_string(),
        open_session.to_string(),
    )
}

fn error_code(error: &responses::BatchItemError) -> Code {
    Code::try_from(error.code).unwrap()
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_sequence_info(pool: sqlx::Pool<db::DatabaseType>) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;
    let (_, finalized_session, open_session) = setup(&mut client).await;

    let response = actions::sequence_info(&mut client, &[SEQUENCE, "missing", TOPIC, SEQUENCE])
        .await
        .unwrap();

    // Duplicates are removed, the order of the request is kept.
    let locators: Vec<&str> = response.items.iter().map(|i| i.locator.as_str()).collect();
    assert_eq!(locators, [SEQUENCE, "missing", TOPIC]);

    let Some(sequence_info_item::Result::Info(info)) = &response.items[0].result else {
        panic!("expected the info of `{SEQUENCE}`");
    };
    assert!(info.created_at_ns > 0);
    assert_eq!(info.sessions.len(), 2);

    let finalized = info
        .sessions
        .iter()
        .find(|s| s.locator == finalized_session)
        .unwrap();
    assert!(finalized.completed_at_ns.is_some());
    assert_eq!(finalized.topics, [TOPIC]);

    let open = info
        .sessions
        .iter()
        .find(|s| s.locator == open_session)
        .unwrap();
    assert!(open.completed_at_ns.is_none());
    assert_eq!(open.topics, [OPEN_TOPIC]);

    let Some(sequence_info_item::Result::Error(error)) = &response.items[1].result else {
        panic!("expected an error for a missing sequence");
    };
    assert_eq!(error_code(error), Code::NotFound);

    let Some(sequence_info_item::Result::Error(error)) = &response.items[2].result else {
        panic!("expected an error for a topic locator");
    };
    assert_eq!(error_code(error), Code::InvalidArgument);
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_info(pool: sqlx::Pool<db::DatabaseType>) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;
    let (rows, finalized_session, open_session) = setup(&mut client).await;

    let response = actions::topic_info(
        &mut client,
        &[TOPIC, OPEN_TOPIC, "test_sequence/missing", SEQUENCE],
    )
    .await
    .unwrap();
    assert_eq!(response.items.len(), 4);

    let Some(topic_info_item::Result::Info(info)) = &response.items[0].result else {
        panic!("expected the info of `{TOPIC}`");
    };
    assert!(info.created_at_ns > 0);
    assert!(info.completed_at_ns.is_some());
    assert_eq!(info.session_locator, finalized_session);
    assert_eq!(info.ontology_tag, "mock");
    assert_eq!(info.serialization_format, marshal::Format::Default as i32);
    let data_info = info.data_info.as_ref().unwrap();
    assert!(data_info.interval.is_some());
    assert_eq!(data_info.row_count, rows as u64);
    assert!(data_info.size_bytes > 0);
    assert!(data_info.chunk_count > 0);

    // A topic still being uploaded, with no data.
    let Some(topic_info_item::Result::Info(info)) = &response.items[1].result else {
        panic!("expected the info of `{OPEN_TOPIC}`");
    };
    assert!(info.completed_at_ns.is_none());
    assert_eq!(info.session_locator, open_session);
    let data_info = info.data_info.as_ref().unwrap();
    assert!(data_info.interval.is_none());
    assert_eq!(data_info.row_count, 0);

    let Some(topic_info_item::Result::Error(error)) = &response.items[2].result else {
        panic!("expected an error for a missing topic");
    };
    assert_eq!(error_code(error), Code::NotFound);

    let Some(topic_info_item::Result::Error(error)) = &response.items[3].result else {
        panic!("expected an error for a sequence locator");
    };
    assert_eq!(error_code(error), Code::InvalidArgument);
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_user_metadata(pool: sqlx::Pool<db::DatabaseType>) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;
    setup(&mut client).await;

    let metadata = |item: &responses::UserMetadataItem| match &item.result {
        Some(user_metadata_item::Result::UserMetadata(bytes)) => {
            serde_json::from_slice::<serde_json::Value>(bytes).ok()
        }
        other => panic!("expected the metadata of `{}`, got {other:?}", item.locator),
    };
    let error = |item: &responses::UserMetadataItem| match &item.result {
        Some(user_metadata_item::Result::Error(e)) => error_code(e),
        other => panic!("expected an error for `{}`, got {other:?}", item.locator),
    };

    let response = actions::sequence_metadata(&mut client, &[SEQUENCE, "missing", TOPIC])
        .await
        .unwrap();
    assert_eq!(
        metadata(&response.items[0]),
        Some(serde_json::json!({"robot": "r1"}))
    );
    assert_eq!(error(&response.items[1]), Code::NotFound);
    assert_eq!(error(&response.items[2]), Code::InvalidArgument);

    let response = actions::topic_metadata(
        &mut client,
        &[TOPIC, OPEN_TOPIC, "test_sequence/missing", SEQUENCE],
    )
    .await
    .unwrap();
    assert_eq!(
        metadata(&response.items[0]),
        Some(serde_json::json!({"rate": 10}))
    );
    // No metadata set: empty bytes.
    assert_eq!(metadata(&response.items[1]), None);
    assert_eq!(error(&response.items[2]), Code::NotFound);
    assert_eq!(error(&response.items[3]), Code::InvalidArgument);
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_batch_limits(pool: sqlx::Pool<db::DatabaseType>) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let err = actions::sequence_info(&mut client, &[]).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    let names: Vec<String> = (0..=MAX_BATCH_LOCATORS)
        .map(|i| format!("seq_{i}"))
        .collect();
    let too_many: Vec<&str> = names.iter().map(String::as_str).collect();
    let err = actions::topic_info(&mut client, &too_many)
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    // The limit itself is accepted, and duplicates do not count towards it.
    let mut max = too_many[..MAX_BATCH_LOCATORS].to_vec();
    max.push(max[0]);
    let response = actions::sequence_info(&mut client, &max).await.unwrap();
    assert_eq!(response.items.len(), MAX_BATCH_LOCATORS);
}
