use mosaicod_core::types;
use mosaicod_db as db;
use mosaicod_ext as ext;
use mosaicod_ext::arrow::testing::clustering_test_batch;
use mosaicod_marshal::{self as marshal, responses};
use mosaicod_proto::v1::query as proto_query;
use serde_json::json;
use tests::{self, actions, common, filter};
// ===========================================================================
// Topic tests
// ===========================================================================

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_create(pool: db::testing::Pool) -> sqlx::Result<()> {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;

    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";

    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();

    let (_, session_uuid) = actions::session_create(&mut client, sequence_name)
        .await
        .unwrap();
    assert!(session_uuid.is_valid());

    let topic_uuid =
        actions::topic_create(&mut client, &session_uuid, "test_sequence/my_topic", "")
            .await
            .unwrap();
    assert!(topic_uuid.is_valid());

    // Passing a wrong session uuid should trigger a NotFound error.
    let err = actions::topic_create(
        &mut client,
        &topic_uuid, // wrong uuid
        "test_sequence/my_topic",
        "",
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound);

    // Creating a topic with same name should trigger an ALreadyExists error.
    let err = actions::topic_create(&mut client, &session_uuid, "test_sequence/my_topic", "")
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::AlreadyExists);
    assert!(
        err.message()
            .starts_with("test_sequence/my_topic already exists"),
        "{err:?}"
    );

    // Create topic with malformed metadata should give an InvalidArgument error.
    assert_eq!(
        actions::topic_create(&mut client, &session_uuid, "test_sequence/my_topic", "{")
            .await
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );

    // Create topic with invalid key in metadata should give an InvalidArgument error.
    assert_eq!(
        actions::topic_create(
            &mut client,
            &session_uuid,
            "test_sequence/my_topic",
            r#"{"invalid--key": "dummy"}"#
        )
        .await
        .unwrap_err()
        .code(),
        tonic::Code::InvalidArgument
    );

    // Create topic with a NUL character in a metadata value should give an InvalidArgument
    // error, since the database cannot store it.
    assert_eq!(
        actions::topic_create(
            &mut client,
            &session_uuid,
            "test_sequence/my_topic",
            r#"{"note": "a\u0000b"}"#
        )
        .await
        .unwrap_err()
        .code(),
        tonic::Code::InvalidArgument
    );

    // Create topic with an out-of-range serialization_format (not representable by the
    // `Format` enum) should give an InvalidArgument error.
    assert_eq!(
        actions::topic_create_raw(
            &mut client,
            marshal::requests::TopicCreate {
                locator: "test_sequence/my_topic".to_owned(),
                session_uuid: session_uuid.to_string(),
                serialization_format: 99,
                ontology_tag: "mock".to_owned(),
                user_metadata: b"{}".to_vec(),
            },
        )
        .await
        .unwrap_err()
        .code(),
        tonic::Code::InvalidArgument
    );

    // Trying to create a topic inside an already finalized session should return a FailedPrecondition error.
    let batches = vec![ext::arrow::testing::dummy_batch(7, 10000, 5, 1, 1)];

    let response = actions::do_put(
        &mut client,
        &topic_uuid,
        "test_sequence/my_topic",
        batches,
        false,
    )
    .await
    .unwrap();

    if response.into_inner().message().await.unwrap().is_some() {
        panic!("Received a not-empty response!");
    }

    actions::session_finalize(&mut client, &session_uuid)
        .await
        .unwrap();

    assert_eq!(
        actions::topic_create(&mut client, &session_uuid, "test_sequence/my_topic2", "")
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );

    server.shutdown().await;
    Ok(())
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_create_invalid_chars(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();
    let (_, session_uuid) = actions::session_create(&mut client, sequence_name)
        .await
        .unwrap();

    for topic in [
        "cam#1",
        "cam?",
        "cam[0]",
        "cam*",
        "_cam",
        "cam/fr ont",
        "cam:1",
    ] {
        let name = format!("{sequence_name}/{topic}");
        let res = actions::topic_create(&mut client, &session_uuid, &name, "").await;
        assert_eq!(
            res.unwrap_err().code(),
            tonic::Code::InvalidArgument,
            "topic name {name:?} should be rejected"
        );
    }

    // Only the first character of the topic name must be a letter or a digit.
    for topic in ["1cam", "cam-1/front_left", "cam/_raw", "cam/-raw"] {
        let name = format!("{sequence_name}/{topic}");
        actions::topic_create(&mut client, &session_uuid, &name, "")
            .await
            .unwrap_or_else(|e| panic!("topic name {name:?} should be accepted: {e:?}"));
    }

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_create_invalid_format(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();
    let (_, session_uuid) = actions::session_create(&mut client, sequence_name)
        .await
        .unwrap();

    let bad_names = [
        "no_slash",
        "wrong_sequence/topic",
        "test_sequence/",
        "/topic_only",
    ];

    for name in bad_names {
        let res = actions::topic_create(&mut client, &session_uuid, name, "").await;
        assert!(res.is_err(), "topic name {:?} should be rejected", name);
        let code = res.unwrap_err().code();
        assert!(
            matches!(
                code,
                tonic::Code::InvalidArgument
                    | tonic::Code::NotFound
                    | tonic::Code::PermissionDenied
            ),
            "name {:?} got unexpected code {:?}",
            name,
            code
        );
    }

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_delete(pool: db::testing::Pool) -> sqlx::Result<()> {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;

    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    let topic_name = &format!("{}/my_topic", sequence_name);

    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();

    let (_, session_uuid) = actions::session_create(&mut client, sequence_name)
        .await
        .unwrap();
    assert!(session_uuid.is_valid());

    let topic_uuid = actions::topic_create(&mut client, &session_uuid, topic_name, "")
        .await
        .unwrap();
    assert!(topic_uuid.is_valid());

    let batches = vec![ext::arrow::testing::dummy_batch(7, 10000, 5, 1, 1)];
    actions::do_put(&mut client, &topic_uuid, topic_name, batches, false)
        .await
        .unwrap();

    actions::session_finalize(&mut client, &session_uuid)
        .await
        .unwrap();

    actions::topic_delete(&mut client, topic_name)
        .await
        .unwrap();

    let res = actions::topic_delete(&mut client, topic_name).await;
    assert_eq!(res.unwrap_err().code(), tonic::Code::NotFound);

    server.shutdown().await;
    Ok(())
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_flight_info(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;

    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";

    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();

    let (_, session_uuid) = actions::session_create(&mut client, sequence_name)
        .await
        .unwrap();
    assert!(session_uuid.is_valid());

    let topic_name = "test_sequence/my_empty_topic";

    // Wrong timestamp as input must generate an error.
    let wrong_ts_range = types::TimestampRange::between(200.into(), 100.into());
    let res = actions::get_flight_info(&mut client, topic_name, Some(wrong_ts_range))
        .await
        .unwrap_err();
    assert_eq!(res.code(), tonic::Code::InvalidArgument);

    // Check flight info for a locked topic without data.
    let uuid = actions::topic_create(&mut client, &session_uuid, topic_name, "")
        .await
        .unwrap();
    assert!(uuid.is_valid());

    // Metadata should be available even if topic is unlocked, but not all info are filled.
    let info = actions::get_flight_info(&mut client, topic_name, None)
        .await
        .unwrap();
    assert_eq!(info.endpoint.len(), 1);
    let types::TopicReadInfo {
        locator: endpoint_locator,
        ..
    } = actions::endpoint_app_metadata(&info.endpoint[0]);
    assert_eq!(endpoint_locator.to_string(), topic_name.to_string());

    let topic_info = actions::topic_info_single(&mut client, topic_name)
        .await
        .unwrap();

    assert!(topic_info.properties.completed_at.is_none());
    assert_eq!(
        topic_info.properties.locator.to_string(),
        topic_name.to_string()
    );
    assert_eq!(topic_info.data_info.total_chunks, 0);
    assert_eq!(topic_info.data_info.total_bytes, 0);
    assert!(topic_info.data_info.timestamp_range.is_none());
    assert_ne!(topic_info.properties.created_at.as_i64(), 0);
    assert!(topic_info.properties.completed_at.is_none());

    let batches = vec![ext::arrow::testing::dummy_empty_batch()];

    let response = actions::do_put(&mut client, &uuid, topic_name, batches, false)
        .await
        .unwrap();

    if response.into_inner().message().await.unwrap().is_some() {
        panic!("Received a not-empty response!");
    }

    let info = actions::get_flight_info(&mut client, topic_name, None)
        .await
        .unwrap();
    assert_eq!(info.endpoint.len(), 1);
    let types::TopicReadInfo {
        locator: endpoint_locator,
        ..
    } = actions::endpoint_app_metadata(&info.endpoint[0]);
    assert_eq!(endpoint_locator.to_string(), topic_name.to_string());

    let topic_info = actions::topic_info_single(&mut client, topic_name)
        .await
        .unwrap();

    assert!(topic_info.properties.completed_at.is_some());
    assert_ne!(topic_info.properties.created_at.as_i64(), 0);
    assert_ne!(topic_info.properties.completed_at.unwrap().as_i64(), 0);
    assert_eq!(
        topic_info.properties.locator.to_string(),
        topic_name.to_string()
    );

    assert_eq!(topic_info.data_info.total_chunks, 0);
    assert_eq!(topic_info.data_info.total_bytes, 0);
    assert!(topic_info.data_info.timestamp_range.is_none());

    // Check flight info for a locked topic with data.
    let topic_name = "test_sequence/my_topic";

    let uuid = actions::topic_create(&mut client, &session_uuid, topic_name, "")
        .await
        .unwrap();
    assert!(uuid.is_valid());

    let batches = vec![ext::arrow::testing::dummy_batch(7, 10000, 5, 1, 1)];

    let response = actions::do_put(&mut client, &uuid, topic_name, batches, false)
        .await
        .unwrap();

    if response.into_inner().message().await.unwrap().is_some() {
        panic!("Received a not-empty response!");
    }

    let info = actions::get_flight_info(&mut client, topic_name, None)
        .await
        .unwrap();
    assert_eq!(info.endpoint.len(), 1);
    let types::TopicReadInfo {
        locator: endpoint_locator,
        ..
    } = actions::endpoint_app_metadata(&info.endpoint[0]);
    assert_eq!(endpoint_locator.to_string(), topic_name.to_string());

    let topic_info = actions::topic_info_single(&mut client, topic_name)
        .await
        .unwrap();

    assert!(topic_info.properties.completed_at.is_some());
    assert_ne!(topic_info.properties.created_at.as_i64(), 0);
    assert_ne!(topic_info.properties.completed_at.unwrap().as_i64(), 0);
    assert_eq!(
        topic_info.properties.locator.to_string(),
        topic_name.to_string()
    );

    assert_eq!(topic_info.data_info.total_chunks, 1);
    assert_eq!(topic_info.data_info.total_bytes, 893);
    let ts_range: types::TimestampRange = topic_info.data_info.timestamp_range.unwrap();
    assert_eq!(ts_range.start, Some(10000.into()));
    assert_eq!(ts_range.end, Some(10030.into()));

    server.shutdown().await;
}

/// `i64::MIN` and `i64::MAX` are valid timestamps and are returned as the topic bounds.
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_flight_info_extreme_timestamps(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;

    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    let topic_name = &format!("{}/my_topic", sequence_name);

    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();
    let (_, session_uuid) = actions::session_create(&mut client, sequence_name)
        .await
        .unwrap();
    let uuid = actions::topic_create(&mut client, &session_uuid, topic_name, "")
        .await
        .unwrap();

    let batches = vec![clustering_test_batch(&[i64::MIN, 0, i64::MAX], &[1, 2, 3])];
    actions::do_put(&mut client, &uuid, topic_name, batches, false)
        .await
        .unwrap();

    let topic_info = actions::topic_info_single(&mut client, topic_name)
        .await
        .unwrap();
    assert_eq!(topic_info.data_info.total_row_count, 3);
    assert_eq!(
        topic_info.data_info.timestamp_range,
        Some(types::TimestampRange::between(
            i64::MIN.into(),
            i64::MAX.into()
        ))
    );

    let time_window = types::TimestampRange::ending_at(1.into());
    let info = actions::get_flight_info(&mut client, topic_name, Some(time_window))
        .await
        .unwrap();
    let read_info = actions::endpoint_app_metadata(info.endpoint.first().unwrap());
    assert_eq!(read_info.time_window.row_count, 2);
    assert_eq!(
        read_info.time_window.timestamp_range,
        Some(types::TimestampRange::between(i64::MIN.into(), 0.into()))
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_flight_info_before_data(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;

    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    let topic_name = &format!("{}/my_topic", sequence_name);

    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();
    let (_, session_uuid) = actions::session_create(&mut client, sequence_name)
        .await
        .unwrap();

    let user_metadata = json!({"custom_key": "custom_value"});
    let topic_uuid = actions::topic_create(
        &mut client,
        &session_uuid,
        topic_name,
        &user_metadata.to_string(),
    )
    .await
    .unwrap();
    assert!(topic_uuid.is_valid());

    let info = actions::get_flight_info(&mut client, topic_name, None)
        .await
        .unwrap();
    assert_eq!(info.endpoint.len(), 1);

    // Before any data is written, the endpoint names the topic, tells how its data is encoded
    // (hard-coded by `actions::topic_create`'s action body) and its window holds no data.
    let read_info = actions::endpoint_app_metadata(&info.endpoint[0]);
    assert_eq!(read_info.locator.to_string(), topic_name.to_string());
    assert_eq!(read_info.ontology_tag, "mock");
    assert_eq!(read_info.serialization_format, types::Format::Default);
    assert_eq!(read_info.time_window.row_count, 0);
    assert!(read_info.time_window.timestamp_range.is_none());

    let topic_info = actions::topic_info_single(&mut client, topic_name)
        .await
        .unwrap();

    assert!(topic_info.properties.completed_at.is_none());
    assert_eq!(
        topic_info.properties.locator.to_string(),
        topic_name.to_string()
    );
    assert_ne!(topic_info.properties.created_at.as_i64(), 0);
    assert!(topic_info.properties.completed_at.is_none());

    assert_eq!(topic_info.data_info.total_chunks, 0);
    assert_eq!(topic_info.data_info.total_bytes, 0);
    assert!(topic_info.data_info.timestamp_range.is_none());

    // ontology_tag and serialization_format are hard-coded by `actions::topic_create`'s
    // action body.
    assert_eq!(topic_info.properties.ontology_tag, "mock");
    assert_eq!(
        topic_info.properties.serialization_format,
        types::Format::Default
    );

    // Client-provided user_metadata must round-trip through topic_metadata.
    let response = actions::topic_metadata(&mut client, &[topic_name])
        .await
        .unwrap();
    let Some(responses::user_metadata_item::Result::UserMetadata(bytes)) =
        &response.items[0].result
    else {
        panic!("user_metadata missing");
    };
    let round_tripped: serde_json::Value = serde_json::from_slice(bytes).unwrap();
    assert_eq!(round_tripped, user_metadata);

    server.shutdown().await;
}

/// Requesting `get_flight_info` with a timestamp range for a topic that has no data at all must
/// not fail, and the resulting `time_window_info` must reflect an empty window (zero rows, no
/// interval) rather than being omitted.
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_flight_info_time_window_no_data(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;

    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    let topic_name = &format!("{}/my_topic", sequence_name);

    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();
    let (_, session_uuid) = actions::session_create(&mut client, sequence_name)
        .await
        .unwrap();

    let topic_uuid = actions::topic_create(&mut client, &session_uuid, topic_name, "")
        .await
        .unwrap();
    assert!(topic_uuid.is_valid());

    let info = actions::get_flight_info(
        &mut client,
        topic_name,
        Some(types::TimestampRange::between(10000.into(), 10030.into())),
    )
    .await
    .unwrap();
    assert_eq!(info.endpoint.len(), 1);

    let topic_info = actions::topic_info_single(&mut client, topic_name)
        .await
        .unwrap();
    let types::TopicReadInfo {
        locator: endpoint_locator,
        time_window: time_window_info,
        ..
    } = actions::endpoint_app_metadata(&info.endpoint[0]);
    assert_eq!(endpoint_locator.to_string(), topic_name.to_string());

    assert!(topic_info.properties.completed_at.is_none());
    assert_eq!(
        topic_info.properties.locator.to_string(),
        topic_name.to_string()
    );

    // Whole-topic stats are still all-zero/unbounded, same as without a time window.
    assert_eq!(topic_info.data_info.total_chunks, 0);
    assert_eq!(topic_info.data_info.total_bytes, 0);
    assert!(topic_info.data_info.timestamp_range.is_none());

    // A time window was requested, so `time_window_info` must be present, but with no data in it.
    assert_eq!(time_window_info.row_count, 0);
    assert!(time_window_info.timestamp_range.is_none());

    server.shutdown().await;
}

/// This test uploads two batches with disjoint timestamp ranges and requests a time window that
/// falls entirely inside the *last* chunk, to make sure `time_window_info` accounts for data outside of chunk 0.
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_flight_info_time_window_last_chunk(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;

    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    let topic_name = &format!("{}/my_topic", sequence_name);

    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();
    let (_, session_uuid) = actions::session_create(&mut client, sequence_name)
        .await
        .unwrap();

    let topic_uuid = actions::topic_create(&mut client, &session_uuid, topic_name, "")
        .await
        .unwrap();
    assert!(topic_uuid.is_valid());

    let batches = vec![
        ext::arrow::testing::dummy_batch(7, 10000, 5, 1, 1),
        ext::arrow::testing::dummy_batch(7, 20000, 5, 1, 1),
    ];

    let response = actions::do_put(&mut client, &topic_uuid, topic_name, batches, false)
        .await
        .unwrap();

    if response.into_inner().message().await.unwrap().is_some() {
        panic!("Received a not-empty response!");
    }

    // Sanity check: the upload did produce two chunks.
    let topic_info = actions::topic_info_single(&mut client, topic_name)
        .await
        .unwrap();
    assert_eq!(topic_info.data_info.total_chunks, 2);

    // Request a time window that falls entirely inside the last chunk (chunk 1) and does not
    // overlap chunk 0 at all. The end bound is exclusive, so use 20031 to include the 20030
    // sample.
    let time_window = types::TimestampRange::between(20010.into(), 20031.into());
    let info = actions::get_flight_info(&mut client, topic_name, Some(time_window))
        .await
        .unwrap();
    assert_eq!(info.endpoint.len(), 1);

    let types::TopicReadInfo {
        locator: endpoint_locator,
        time_window: time_window_info,
        ..
    } = actions::endpoint_app_metadata(&info.endpoint[0]);
    assert_eq!(endpoint_locator.to_string(), topic_name.to_string());
    assert_eq!(time_window_info.row_count, 5);
    let ts_range: types::TimestampRange = time_window_info.timestamp_range.unwrap();
    assert_eq!(ts_range.start, Some(20010.into()));
    assert_eq!(ts_range.end, Some(20030.into()));

    server.shutdown().await;
}

/// This test uploads two batches with disjoint timestamp ranges and requests a time window that
/// partially overlaps both chunks (without covering either one entirely).
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_flight_info_time_window_overlaps_two_chunks(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;

    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    let topic_name = &format!("{}/my_topic", sequence_name);

    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();
    let (_, session_uuid) = actions::session_create(&mut client, sequence_name)
        .await
        .unwrap();

    let topic_uuid = actions::topic_create(&mut client, &session_uuid, topic_name, "")
        .await
        .unwrap();
    assert!(topic_uuid.is_valid());

    let batches = vec![
        ext::arrow::testing::dummy_batch(7, 10000, 5, 1, 1),
        ext::arrow::testing::dummy_batch(7, 20000, 5, 1, 1),
    ];

    let response = actions::do_put(&mut client, &topic_uuid, topic_name, batches, false)
        .await
        .unwrap();

    if response.into_inner().message().await.unwrap().is_some() {
        panic!("Received a not-empty response!");
    }

    // Sanity check: the upload did produce two chunks.
    let topic_info = actions::topic_info_single(&mut client, topic_name)
        .await
        .unwrap();
    assert_eq!(topic_info.data_info.total_chunks, 2);

    // Request a time window that starts in the tail of chunk 0 (10020, 10025, 10030) and ends in
    // the head of chunk 1 (20000, 20005, 20010). The end bound is exclusive, so use 20011 to include the 20010 sample.
    let time_window = types::TimestampRange::between(10020.into(), 20011.into());
    let info = actions::get_flight_info(&mut client, topic_name, Some(time_window))
        .await
        .unwrap();
    assert_eq!(info.endpoint.len(), 1);

    let types::TopicReadInfo {
        locator: endpoint_locator,
        time_window: time_window_info,
        ..
    } = actions::endpoint_app_metadata(&info.endpoint[0]);
    assert_eq!(endpoint_locator.to_string(), topic_name.to_string());
    assert_eq!(time_window_info.row_count, 6);
    let ts_range: types::TimestampRange = time_window_info.timestamp_range.unwrap();
    assert_eq!(ts_range.start, Some(10020.into()));
    assert_eq!(ts_range.end, Some(20010.into()));

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_flight_info_with_data(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;

    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    let topic_name = &format!("{}/my_topic", sequence_name);

    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();
    let (_, session_uuid) = actions::session_create(&mut client, sequence_name)
        .await
        .unwrap();

    let user_metadata = json!({"custom_key": "custom_value"});
    let topic_uuid = actions::topic_create(
        &mut client,
        &session_uuid,
        topic_name,
        &user_metadata.to_string(),
    )
    .await
    .unwrap();
    assert!(topic_uuid.is_valid());

    let batches = vec![ext::arrow::testing::dummy_batch(7, 10000, 5, 1, 1)];
    let response = actions::do_put(&mut client, &topic_uuid, topic_name, batches, false)
        .await
        .unwrap();

    if response.into_inner().message().await.unwrap().is_some() {
        panic!("Received a not-empty response!");
    }

    actions::session_finalize(&mut client, &session_uuid)
        .await
        .unwrap();

    let info = actions::get_flight_info(&mut client, topic_name, None)
        .await
        .unwrap();
    assert_eq!(info.endpoint.len(), 1);

    // Without a time window, the endpoint covers the whole topic.
    let types::TopicReadInfo {
        locator: endpoint_locator,
        time_window: time_window_info,
        ..
    } = actions::endpoint_app_metadata(&info.endpoint[0]);
    assert_eq!(endpoint_locator.to_string(), topic_name.to_string());
    assert_eq!(time_window_info.row_count, 7);
    assert_eq!(
        time_window_info.timestamp_range.unwrap().start,
        Some(10000.into())
    );
    assert_eq!(
        time_window_info.timestamp_range.unwrap().end,
        Some(10030.into())
    );

    let topic_info = actions::topic_info_single(&mut client, topic_name)
        .await
        .unwrap();

    assert!(topic_info.properties.completed_at.is_some());
    assert_eq!(
        topic_info.properties.locator.to_string(),
        topic_name.to_string()
    );
    assert_ne!(topic_info.properties.created_at.as_i64(), 0);
    assert_ne!(topic_info.properties.completed_at.unwrap().as_i64(), 0);

    // The `metadata.json` written to the store at finalization agrees with the database.
    let topic_record =
        db::topic_find_by_locator(&mut server.db.connection(), &topic_name.parse().unwrap())
            .await
            .unwrap();
    let bytes = server
        .store
        .read_bytes(topic_record.path_in_store().unwrap().path_metadata())
        .await
        .unwrap();
    let stored_metadata = marshal::JsonTopicMetadata::try_from(bytes).unwrap();
    assert_eq!(
        stored_metadata.properties.completed_at,
        topic_info.properties.completed_at.map(|ts| ts.as_i64())
    );

    assert_eq!(topic_info.data_info.total_chunks, 1);
    assert_eq!(topic_info.data_info.total_bytes, 893);
    let ts_range: types::TimestampRange = topic_info.data_info.timestamp_range.unwrap();
    assert_eq!(ts_range.start, Some(10000.into()));
    assert_eq!(ts_range.end, Some(10030.into()));

    // ontology_tag and serialization_format are hard-coded by `actions::topic_create`'s
    // action body.
    assert_eq!(topic_info.properties.ontology_tag, "mock");
    assert_eq!(
        topic_info.properties.serialization_format,
        types::Format::Default
    );

    // Client-provided user_metadata must round-trip through topic_metadata.
    let response = actions::topic_metadata(&mut client, &[topic_name])
        .await
        .unwrap();
    let Some(responses::user_metadata_item::Result::UserMetadata(bytes)) =
        &response.items[0].result
    else {
        panic!("user_metadata missing");
    };
    let round_tripped: serde_json::Value = serde_json::from_slice(bytes).unwrap();
    assert_eq!(round_tripped, user_metadata);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_notification_create(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;

    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence_topic_notification_create";
    let topic_name = &format!("{}/my_topic", sequence_name);

    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();
    let (_, session_uuid) = actions::session_create(&mut client, sequence_name)
        .await
        .unwrap();
    let topic_uuid = actions::topic_create(&mut client, &session_uuid, topic_name, "")
        .await
        .unwrap();

    let batches = vec![ext::arrow::testing::dummy_batch(7, 10000, 5, 1, 1)];
    actions::do_put(&mut client, &topic_uuid, topic_name, batches, false)
        .await
        .unwrap();

    actions::session_finalize(&mut client, &session_uuid)
        .await
        .unwrap();

    let error_msg = format!("Error in {}", topic_name);
    actions::topic_notification_create(
        &mut client,
        topic_name,
        types::NotificationType::Error.to_string(),
        error_msg,
    )
    .await
    .unwrap();

    // A NUL character cannot be stored by the database.
    let err = actions::topic_notification_create(
        &mut client,
        topic_name,
        types::NotificationType::Error.to_string(),
        "a\0b".to_string(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_notification_list(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;

    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;
    let sequence_name = "test_sequence_topic_notification_create";
    let topic_name = &format!("{}/my_topic", sequence_name);
    let notification_type = types::NotificationType::Error.to_string();
    let notifications_size = 5;

    actions::setup_topic_with_notifications(
        &mut client,
        sequence_name,
        topic_name,
        notification_type.clone(),
        notifications_size,
    )
    .await
    .unwrap();

    let r = actions::topic_notification_list(&mut client, topic_name)
        .await
        .unwrap();
    let notifications = r.notifications;
    assert_eq!(notifications.len(), notifications_size);

    for (i, notification) in notifications.iter().enumerate() {
        let error_msg = format!("Error {}_{}", topic_name, i + 1);
        assert_eq!(notification.notification_type, notification_type);
        assert_eq!(notification.name, topic_name.as_str());
        assert_eq!(notification.msg, error_msg);
    }

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_notification_purge(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;

    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;
    let sequence_name = "test_sequence_topic_notification_create";
    let topic_name = &format!("{}/my_topic", sequence_name);
    let notification_type = types::NotificationType::Error.to_string();
    let notifications_size = 5;

    actions::setup_topic_with_notifications(
        &mut client,
        sequence_name,
        topic_name,
        notification_type.clone(),
        notifications_size,
    )
    .await
    .unwrap();

    let r = actions::topic_notification_list(&mut client, topic_name)
        .await
        .unwrap();
    let notifications = r.notifications;
    assert_eq!(notifications.len(), 5);

    actions::topic_notification_purge(&mut client, topic_name)
        .await
        .unwrap();

    let r = actions::topic_notification_list(&mut client, topic_name)
        .await
        .unwrap();
    let notifications = r.notifications;
    assert_eq!(notifications.len(), 0);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_notification_create_nonexistent(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();

    let res = actions::topic_notification_create(
        &mut client,
        "test_sequence/never_existed",
        types::NotificationType::Error.to_string(),
        "msg".to_string(),
    )
    .await;
    assert_eq!(res.unwrap_err().code(), tonic::Code::NotFound);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_notification_list_empty(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    let topic_name = &format!("{}/my_topic", sequence_name);

    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();
    let (_, session_uuid) = actions::session_create(&mut client, sequence_name)
        .await
        .unwrap();
    let topic_uuid = actions::topic_create(&mut client, &session_uuid, topic_name, "")
        .await
        .unwrap();
    let batches = vec![ext::arrow::testing::dummy_batch(7, 10000, 5, 1, 1)];
    actions::do_put(&mut client, &topic_uuid, topic_name, batches, false)
        .await
        .unwrap();
    actions::session_finalize(&mut client, &session_uuid)
        .await
        .unwrap();

    let r = actions::topic_notification_list(&mut client, topic_name)
        .await
        .unwrap();
    let notifications = r.notifications;
    assert_eq!(notifications.len(), 0);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_delete_nonexistent(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();

    let err = actions::topic_delete(&mut client, "test_sequence/never_existed")
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound);
    assert!(
        err.message()
            .starts_with("test_sequence/never_existed not found"),
        "{err:?}"
    );

    let res = actions::topic_delete(&mut client, "ghost_sequence/ghost_topic").await;
    assert_eq!(res.unwrap_err().code(), tonic::Code::NotFound);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_delete_unlocked(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    let topic_name = &format!("{}/unlocked_topic", sequence_name);

    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();
    let (_, session_uuid) = actions::session_create(&mut client, sequence_name)
        .await
        .unwrap();
    let topic_uuid = actions::topic_create(&mut client, &session_uuid, topic_name, "")
        .await
        .unwrap();
    assert!(topic_uuid.is_valid());

    let res = actions::topic_delete(&mut client, topic_name).await;
    assert!(res.is_ok());

    let res = actions::topic_delete(&mut client, topic_name).await;
    assert_eq!(res.unwrap_err().code(), tonic::Code::NotFound);

    server.shutdown().await;
}

/// Setup: sequence + session + topic + batch upload + finalize.
async fn setup_topic_with_batches(
    client: &mut common::Client,
    sequence_name: &str,
    topic_name: &str,
    batches: Vec<arrow::array::RecordBatch>,
) {
    actions::sequence_create(client, sequence_name, "")
        .await
        .unwrap();
    let (_, session_uuid) = actions::session_create(client, sequence_name)
        .await
        .unwrap();
    let topic_uuid = actions::topic_create(client, &session_uuid, topic_name, "")
        .await
        .unwrap();

    actions::do_put(client, &topic_uuid, topic_name, batches, false)
        .await
        .unwrap();
    actions::session_finalize(client, &session_uuid)
        .await
        .unwrap();
}

async fn setup_topic_with_batches_in_existing_seq(
    client: &mut common::Client,
    sequence_name: &str,
    topic_name: &str,
    batches: Vec<arrow::array::RecordBatch>,
) {
    let (_, session_uuid) = actions::session_create(client, sequence_name)
        .await
        .unwrap();
    let topic_uuid = actions::topic_create(client, &session_uuid, topic_name, "")
        .await
        .unwrap();

    actions::do_put(client, &topic_uuid, topic_name, batches, false)
        .await
        .unwrap();
    actions::session_finalize(client, &session_uuid)
        .await
        .unwrap();
}

fn ontology_value_gt_5() -> proto_query::OntologyFilter {
    filter::ontology_filter([("mock.value", filter::gt(5))])
}

fn ontology_value_lt_3() -> proto_query::OntologyFilter {
    filter::ontology_filter([("mock.value", filter::lt(3))])
}

fn clustering_test_batch_xy(ts: &[i64], xs: &[i64], ys: &[i64]) -> arrow::array::RecordBatch {
    use std::sync::Arc;

    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};

    let schema = Arc::new(Schema::new(vec![
        Field::new("timestamp_ns", DataType::Int64, false),
        Field::new("x", DataType::Int64, false),
        Field::new("y", DataType::Int64, false),
    ]));
    arrow::array::RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ts.to_vec())),
            Arc::new(Int64Array::from(xs.to_vec())),
            Arc::new(Int64Array::from(ys.to_vec())),
        ],
    )
    .unwrap()
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_filter_clusterize_three_clusters(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "seq_three";
    let topic_name = &format!("{sequence_name}/topic");

    let ts: Vec<i64> = vec![100, 110, 120, 200, 210, 220, 300, 310, 320];
    let val: Vec<i64> = vec![10, 10, 10, 10, 10, 10, 10, 10, 10];
    let batch = clustering_test_batch(&ts, &val);

    setup_topic_with_batches(&mut client, sequence_name, topic_name, vec![batch]).await;

    let clusters =
        actions::topic_filter_clusterize(&mut client, topic_name, 50, ontology_value_gt_5(), None)
            .await
            .unwrap();

    assert_eq!(clusters.len(), 3, "expected 3 clusters, got: {clusters:?}");

    let expected = [(100i64, 120i64), (200, 220), (300, 320)];
    for (i, (exp_start, exp_end)) in expected.iter().enumerate() {
        let start = clusters[i].ts.as_ref().unwrap().start_ns.unwrap();
        let end = clusters[i].ts.as_ref().unwrap().end_ns.unwrap();
        let id = clusters[i].id;
        assert_eq!(start, *exp_start, "cluster {i} start");
        assert_eq!(end, *exp_end, "cluster {i} end");
        assert_eq!(id, i as u64, "cluster {i} id");
    }

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_filter_clusterize_single_cluster_via_gap(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "seq_single";
    let topic_name = &format!("{sequence_name}/topic");

    let ts: Vec<i64> = vec![1_000, 1_010, 1_020, 1_030, 1_040, 1_050];
    let val: Vec<i64> = vec![10; 6];
    let batch = clustering_test_batch(&ts, &val);

    setup_topic_with_batches(&mut client, sequence_name, topic_name, vec![batch]).await;

    let clusters = actions::topic_filter_clusterize(
        &mut client,
        topic_name,
        100, // dt_ns >> max gap → un cluster
        ontology_value_gt_5(),
        None,
    )
    .await
    .unwrap();

    assert_eq!(clusters.len(), 1);
    assert_eq!(clusters[0].ts.as_ref().unwrap().start_ns.unwrap(), 1_000);
    assert_eq!(clusters[0].ts.as_ref().unwrap().end_ns.unwrap(), 1_050);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_filter_clusterize_dt_zero_returns_full_range(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "seq_dt_zero";
    let topic_name = &format!("{sequence_name}/topic");

    let ts: Vec<i64> = vec![100, 500, 1_000, 5_000, 10_000];
    let val: Vec<i64> = vec![10; 5];
    let batch = clustering_test_batch(&ts, &val);

    setup_topic_with_batches(&mut client, sequence_name, topic_name, vec![batch]).await;

    let clusters =
        actions::topic_filter_clusterize(&mut client, topic_name, 0, ontology_value_gt_5(), None)
            .await
            .unwrap();

    assert_eq!(clusters.len(), 1, "dt_ns=0 must yield exactly one cluster");
    assert_eq!(clusters[0].ts.as_ref().unwrap().start_ns.unwrap(), 100);
    assert_eq!(clusters[0].ts.as_ref().unwrap().end_ns.unwrap(), 10_000);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_filter_clusterize_ontology_actually_filters(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "seq_filter";
    let topic_name = &format!("{sequence_name}/topic");

    let ts: Vec<i64> = vec![100, 110, 120, 130, 140, 500, 510, 520];
    let val: Vec<i64> = vec![10, 1, 10, 1, 10, 10, 1, 10];
    let batch = clustering_test_batch(&ts, &val);

    setup_topic_with_batches(&mut client, sequence_name, topic_name, vec![batch]).await;

    let clusters =
        actions::topic_filter_clusterize(&mut client, topic_name, 50, ontology_value_gt_5(), None)
            .await
            .unwrap();

    assert_eq!(clusters.len(), 2, "got: {clusters:?}");
    assert_eq!(clusters[0].ts.as_ref().unwrap().start_ns.unwrap(), 100);
    assert_eq!(clusters[0].ts.as_ref().unwrap().end_ns.unwrap(), 140);
    assert_eq!(clusters[1].ts.as_ref().unwrap().start_ns.unwrap(), 500);
    assert_eq!(clusters[1].ts.as_ref().unwrap().end_ns.unwrap(), 520);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_filter_clusterize_empty_result(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "seq_empty";
    let topic_name = &format!("{sequence_name}/topic");

    let ts: Vec<i64> = vec![100, 200, 300];
    let val: Vec<i64> = vec![1, 2, 3];
    let batch = clustering_test_batch(&ts, &val);

    setup_topic_with_batches(&mut client, sequence_name, topic_name, vec![batch]).await;

    let clusters =
        actions::topic_filter_clusterize(&mut client, topic_name, 50, ontology_value_gt_5(), None)
            .await
            .unwrap();

    assert!(
        clusters.is_empty(),
        "expected 0 clusters, got: {clusters:?}"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_filter_clusterize_topic_without_data(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "seq_no_data";
    let topic_name = &format!("{sequence_name}/topic");

    // Only empty batches: the topic is finalized without data
    let batches = vec![ext::arrow::testing::dummy_empty_batch()];
    setup_topic_with_batches(&mut client, sequence_name, topic_name, batches).await;

    let clusters =
        actions::topic_filter_clusterize(&mut client, topic_name, 50, ontology_value_gt_5(), None)
            .await
            .unwrap();

    assert!(
        clusters.is_empty(),
        "expected 0 clusters, got: {clusters:?}"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_filter_clusterize_with_time_range(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "seq_range";
    let topic_name = &format!("{sequence_name}/topic");

    let ts: Vec<i64> = vec![100, 200, 300, 1_000, 1_100, 2_000, 2_100];
    let val: Vec<i64> = vec![10; 7];
    let batch = clustering_test_batch(&ts, &val);

    setup_topic_with_batches(&mut client, sequence_name, topic_name, vec![batch]).await;

    let ts_range = marshal::TimestampRange {
        start_ns: Some(500),
        end_ns: Some(1_500),
    };

    let clusters = actions::topic_filter_clusterize(
        &mut client,
        topic_name,
        100,
        ontology_value_gt_5(),
        Some(ts_range),
    )
    .await
    .unwrap();

    assert_eq!(clusters.len(), 1);
    assert_eq!(clusters[0].ts.as_ref().unwrap().start_ns.unwrap(), 1_000);
    assert_eq!(clusters[0].ts.as_ref().unwrap().end_ns.unwrap(), 1_100);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_filter_clusterize_single_row(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "seq_one_row";
    let topic_name = &format!("{sequence_name}/topic");

    let ts: Vec<i64> = vec![100, 200, 300];
    let val: Vec<i64> = vec![1, 10, 1];
    let batch = clustering_test_batch(&ts, &val);

    setup_topic_with_batches(&mut client, sequence_name, topic_name, vec![batch]).await;

    let clusters =
        actions::topic_filter_clusterize(&mut client, topic_name, 50, ontology_value_gt_5(), None)
            .await
            .unwrap();

    assert_eq!(clusters.len(), 1);
    assert_eq!(clusters[0].ts.as_ref().unwrap().start_ns.unwrap(), 200);
    assert_eq!(clusters[0].ts.as_ref().unwrap().end_ns.unwrap(), 200);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_filter_clusterize_across_batches(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "seq_multi";
    let topic_name = &format!("{sequence_name}/topic");

    let b1 = clustering_test_batch(&[100, 110, 120], &[10; 3]);
    let b2 = clustering_test_batch(&[130, 140], &[10; 2]);
    let b3 = clustering_test_batch(&[1_000, 1_010], &[10; 2]);

    setup_topic_with_batches(&mut client, sequence_name, topic_name, vec![b1, b2, b3]).await;

    let clusters =
        actions::topic_filter_clusterize(&mut client, topic_name, 50, ontology_value_gt_5(), None)
            .await
            .unwrap();

    assert_eq!(clusters.len(), 2, "got: {clusters:?}");
    assert_eq!(clusters[0].ts.as_ref().unwrap().start_ns.unwrap(), 100);
    assert_eq!(clusters[0].ts.as_ref().unwrap().end_ns.unwrap(), 140);
    assert_eq!(clusters[1].ts.as_ref().unwrap().start_ns.unwrap(), 1_000);
    assert_eq!(clusters[1].ts.as_ref().unwrap().end_ns.unwrap(), 1_010);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_filter_clusterize_gap_equals_dt(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "seq_gap_eq";
    let topic_name = &format!("{sequence_name}/topic");

    let ts: Vec<i64> = vec![100, 150, 200, 250];
    let val: Vec<i64> = vec![10; 4];
    let batch = clustering_test_batch(&ts, &val);

    setup_topic_with_batches(&mut client, sequence_name, topic_name, vec![batch]).await;

    let clusters =
        actions::topic_filter_clusterize(&mut client, topic_name, 50, ontology_value_gt_5(), None)
            .await
            .unwrap();

    assert_eq!(clusters.len(), 1, "got: {clusters:?}");

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_filter_clusterize_empty_timestamp_range(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    let topic_name = &format!("{}/test_topic", sequence_name);
    let clustering_dt_ns: u64 = 10;
    let ontology = filter::ontology_filter([("imu.acceleration.x", filter::gt(5))]);

    // Start == End
    let timestamp = marshal::TimestampRange {
        start_ns: Some(10000),
        end_ns: Some(10000),
    };

    let res = actions::topic_filter_clusterize(
        &mut client,
        topic_name,
        clustering_dt_ns,
        ontology.clone(),
        Some(timestamp),
    )
    .await;

    assert!(res.is_err());
    assert_eq!(res.unwrap_err().code(), tonic::Code::InvalidArgument);

    // Start > End
    let timestamp = marshal::TimestampRange {
        start_ns: Some(10000),
        end_ns: Some(3000),
    };

    let res = actions::topic_filter_clusterize(
        &mut client,
        topic_name,
        clustering_dt_ns,
        ontology,
        Some(timestamp),
    )
    .await;

    assert!(res.is_err());
    assert_eq!(res.unwrap_err().code(), tonic::Code::InvalidArgument);
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_filter_clusterize_more_ontology(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "seq_multi_field";
    let topic_name = &format!("{sequence_name}/topic");

    //                  idx: 0    1    2    3    4    5
    let ts: Vec<i64> = vec![100, 110, 120, 200, 210, 300];
    let x: Vec<i64> = vec![10, 10, 10, 10, 1, 10]; // x > 5 fails at idx 4
    let y: Vec<i64> = vec![1, 1, 1, 1, 1, 10]; // y < 3 fails at idx 5
    let batch = clustering_test_batch_xy(&ts, &x, &y);

    setup_topic_with_batches(&mut client, sequence_name, topic_name, vec![batch]).await;

    // x > 5 AND y < 3 keeps ts [100, 110, 120, 200]; with dt 50 that is two
    // clusters: (100, 120) and (200, 200). idx 4 and 5 are excluded by the AND.
    let ontology = filter::ontology_filter([("mock.x", filter::gt(5)), ("mock.y", filter::lt(3))]);

    let clusters = actions::topic_filter_clusterize(&mut client, topic_name, 50, ontology, None)
        .await
        .unwrap();

    assert_eq!(clusters.len(), 2, "expected 2 clusters, got: {clusters:?}");

    let expected = [(100, 120), (200, 200)];
    for (i, (exp_start, exp_end)) in expected.iter().enumerate() {
        let start = clusters[i].ts.as_ref().unwrap().start_ns.unwrap();
        let end = clusters[i].ts.as_ref().unwrap().end_ns.unwrap();
        assert_eq!(start, *exp_start, "cluster {i} start");
        assert_eq!(end, *exp_end, "cluster {i} end");
    }

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_filter_clusterize_wrong_ontology_tag(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "seq_wrong_tag";
    let topic_name = &format!("{sequence_name}/topic");

    let ts: Vec<i64> = vec![100, 110, 120];
    let val: Vec<i64> = vec![10; 3];
    let batch = clustering_test_batch(&ts, &val);
    setup_topic_with_batches(&mut client, sequence_name, topic_name, vec![batch]).await;

    // Topic uses ontology_tag "mock"; "imu" does not match it.
    let ontology = filter::ontology_filter([("imu.acceleration.x", filter::gt(5))]);

    let res = actions::topic_filter_clusterize(&mut client, topic_name, 50, ontology, None).await;

    assert!(res.is_err());
    assert_eq!(res.unwrap_err().code(), tonic::Code::InvalidArgument);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_filter_clusterize_multiple_ontology_tags(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "seq_mixed_tags";
    let topic_name = &format!("{sequence_name}/topic");

    let ts: Vec<i64> = vec![100, 110, 120];
    let val: Vec<i64> = vec![10; 3];
    let batch = clustering_test_batch(&ts, &val);
    setup_topic_with_batches(&mut client, sequence_name, topic_name, vec![batch]).await;

    // Topic uses ontology_tag "mock"; mixing "mock" with "imu" spans two ontologies.
    let ontology = filter::ontology_filter([
        ("mock.value", filter::gt(5)),
        ("imu.acceleration.y", filter::lt(3)),
    ]);

    let res = actions::topic_filter_clusterize(&mut client, topic_name, 50, ontology, None).await;

    assert!(res.is_err());
    assert_eq!(res.unwrap_err().code(), tonic::Code::InvalidArgument);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_filter_intersect_no_intersection(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_no_intersect";

    // Topic 1: cluster [100, 150]
    let t1 = &format!("{seq}/topic_1");
    setup_topic_with_batches(
        &mut client,
        seq,
        t1,
        vec![clustering_test_batch(&[100, 150], &[6, 7])],
    )
    .await;

    // Topic 2: cluster [300, 400]
    let t2 = &format!("{seq}/topic_2");
    setup_topic_with_batches_in_existing_seq(
        &mut client,
        seq,
        t2,
        vec![clustering_test_batch(&[300, 400], &[1, 1])],
    )
    .await;

    let topics = vec![
        mosaicod_marshal::requests::TopicClusterizeParams {
            locator: t1.to_owned(),
            clustering_dt_ns: 100,
            ontology: Some(ontology_value_gt_5()),
            timestamp_range: None,
        },
        mosaicod_marshal::requests::TopicClusterizeParams {
            locator: t2.to_owned(),
            clustering_dt_ns: 100,
            ontology: Some(ontology_value_lt_3()),
            timestamp_range: None,
        },
    ];

    let items = actions::topic_filter_intersect(&mut client, topics, 10)
        .await
        .unwrap();

    assert_eq!(items.len(), 0);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_filter_intersect_topic_without_matches(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_intersect_no_match";

    // Topic 1: clusters [100, 110] and [500, 510], all values > 5
    let t1 = &format!("{seq}/topic_1");
    setup_topic_with_batches(
        &mut client,
        seq,
        t1,
        vec![clustering_test_batch(&[100, 110, 500, 510], &[6, 7, 8, 9])],
    )
    .await;

    // Topic 2: same timestamps, no value > 5
    let t2 = &format!("{seq}/topic_2");
    setup_topic_with_batches_in_existing_seq(
        &mut client,
        seq,
        t2,
        vec![clustering_test_batch(&[100, 110, 500, 510], &[1, 1, 1, 1])],
    )
    .await;

    let topics = [t1, t2]
        .into_iter()
        .map(|t| mosaicod_marshal::requests::TopicClusterizeParams {
            locator: t.to_owned(),
            clustering_dt_ns: 50,
            ontology: Some(ontology_value_gt_5()),
            timestamp_range: None,
        })
        .collect();

    let items = actions::topic_filter_intersect(&mut client, topics, 0)
        .await
        .unwrap();

    assert_eq!(items.len(), 0, "got: {items:?}");

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_filter_intersect_multiple(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_multi";

    // Topic 1: clusters [100,110] and [500,510]
    let t1 = &format!("{seq}/topic_1");
    setup_topic_with_batches(
        &mut client,
        seq,
        t1,
        vec![clustering_test_batch(&[100, 110, 500, 510], &[6, 7, 8, 9])],
    )
    .await;

    // Topic 2: clusters [105,115] and [495,505]
    let t2 = &format!("{seq}/topic_2");
    setup_topic_with_batches_in_existing_seq(
        &mut client,
        seq,
        t2,
        vec![clustering_test_batch(&[105, 115, 495, 505], &[1, 2, 1, 2])],
    )
    .await;

    let topics = vec![
        mosaicod_marshal::requests::TopicClusterizeParams {
            locator: t1.to_owned(),
            clustering_dt_ns: 50,
            ontology: Some(ontology_value_gt_5()),
            timestamp_range: None,
        },
        mosaicod_marshal::requests::TopicClusterizeParams {
            locator: t2.to_owned(),
            clustering_dt_ns: 50,
            ontology: Some(ontology_value_lt_3()),
            timestamp_range: None,
        },
    ];

    let items = actions::topic_filter_intersect(&mut client, topics, 0)
        .await
        .unwrap();

    assert_eq!(items.len(), 2, "got: {items:?}");

    assert_eq!(items[0].ts.as_ref().unwrap().start_ns.unwrap(), 105);
    assert_eq!(items[0].ts.as_ref().unwrap().end_ns.unwrap(), 110);

    assert_eq!(items[1].ts.as_ref().unwrap().start_ns.unwrap(), 500);
    assert_eq!(items[1].ts.as_ref().unwrap().end_ns.unwrap(), 505);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_filter_intersect_multiple_ontology_fields(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_intersect_multi_field";

    // Topic 1: x > 5 AND y < 3 keeps ts [100, 110] (900 dropped by y), cluster (100, 110).
    let t1 = &format!("{seq}/topic_1");
    setup_topic_with_batches(
        &mut client,
        seq,
        t1,
        vec![clustering_test_batch_xy(
            &[100, 110, 900],
            &[10, 10, 10],
            &[1, 1, 10],
        )],
    )
    .await;

    // Topic 2: x > 5 AND y < 3 keeps ts [105, 115] (800 dropped by x), cluster (105, 115).
    let t2 = &format!("{seq}/topic_2");
    setup_topic_with_batches_in_existing_seq(
        &mut client,
        seq,
        t2,
        vec![clustering_test_batch_xy(
            &[105, 115, 800],
            &[10, 10, 1],
            &[1, 1, 1],
        )],
    )
    .await;

    let multi_field =
        filter::ontology_filter([("mock.x", filter::gt(5)), ("mock.y", filter::lt(3))]);
    let multi_field_2 =
        filter::ontology_filter([("mock.x", filter::gt(5)), ("mock.y", filter::lt(3))]);

    let topics = vec![
        mosaicod_marshal::requests::TopicClusterizeParams {
            locator: t1.to_owned(),
            clustering_dt_ns: 50,
            ontology: Some(multi_field),
            timestamp_range: None,
        },
        mosaicod_marshal::requests::TopicClusterizeParams {
            locator: t2.to_owned(),
            clustering_dt_ns: 50,
            ontology: Some(multi_field_2),
            timestamp_range: None,
        },
    ];

    // Clusters (100,110) and (105,115) overlap -> intersection (105, 110).
    let items = actions::topic_filter_intersect(&mut client, topics, 0)
        .await
        .unwrap();

    assert_eq!(items.len(), 1, "got: {items:?}");
    assert_eq!(items[0].ts.as_ref().unwrap().start_ns.unwrap(), 105);
    assert_eq!(items[0].ts.as_ref().unwrap().end_ns.unwrap(), 110);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_filter_intersect_multiple_ontology_tags(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_intersect_mixed_tags";

    let t1 = &format!("{seq}/topic_1");
    setup_topic_with_batches(
        &mut client,
        seq,
        t1,
        vec![clustering_test_batch(&[100, 110], &[6, 7])],
    )
    .await;

    let t2 = &format!("{seq}/topic_2");
    setup_topic_with_batches_in_existing_seq(
        &mut client,
        seq,
        t2,
        vec![clustering_test_batch(&[105, 115], &[1, 2])],
    )
    .await;

    // Topic 1 mixes "mock" with "imu": two ontologies in one filter -> rejected.
    let mixed_tags = filter::ontology_filter([
        ("mock.value", filter::gt(5)),
        ("imu.acceleration.y", filter::lt(3)),
    ]);

    let topics = vec![
        mosaicod_marshal::requests::TopicClusterizeParams {
            locator: t1.to_owned(),
            clustering_dt_ns: 50,
            ontology: Some(mixed_tags),
            timestamp_range: None,
        },
        mosaicod_marshal::requests::TopicClusterizeParams {
            locator: t2.to_owned(),
            clustering_dt_ns: 50,
            ontology: Some(ontology_value_lt_3()),
            timestamp_range: None,
        },
    ];

    let res = actions::topic_filter_intersect(&mut client, topics, 0).await;

    assert!(res.is_err());
    assert_eq!(res.unwrap_err().code(), tonic::Code::InvalidArgument);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_filter_intersect_three_topics(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_three";

    // Topic 1: cluster [100, 200]
    let t1 = &format!("{seq}/topic_1");
    setup_topic_with_batches(
        &mut client,
        seq,
        t1,
        vec![clustering_test_batch(&[100, 200], &[6, 7])],
    )
    .await;

    // Topic 2: cluster [120, 180]
    let t2 = &format!("{seq}/topic_2");
    setup_topic_with_batches_in_existing_seq(
        &mut client,
        seq,
        t2,
        vec![clustering_test_batch(&[120, 180], &[1, 2])],
    )
    .await;

    // Topic 3: cluster [130, 170]
    let t3 = &format!("{seq}/topic_3");
    setup_topic_with_batches_in_existing_seq(
        &mut client,
        seq,
        t3,
        vec![clustering_test_batch(&[130, 170], &[6, 7])],
    )
    .await;

    let topics = vec![
        mosaicod_marshal::requests::TopicClusterizeParams {
            locator: t1.to_owned(),
            clustering_dt_ns: 150,
            ontology: Some(ontology_value_gt_5()),
            timestamp_range: None,
        },
        mosaicod_marshal::requests::TopicClusterizeParams {
            locator: t2.to_owned(),
            clustering_dt_ns: 100,
            ontology: Some(ontology_value_lt_3()),
            timestamp_range: None,
        },
        mosaicod_marshal::requests::TopicClusterizeParams {
            locator: t3.to_owned(),
            clustering_dt_ns: 100,
            ontology: Some(ontology_value_gt_5()),
            timestamp_range: None,
        },
    ];

    let items = actions::topic_filter_intersect(&mut client, topics, 0)
        .await
        .unwrap();

    assert_eq!(items.len(), 1, "got: {items:?}");
    assert_eq!(items[0].ts.as_ref().unwrap().start_ns.unwrap(), 130);
    assert_eq!(items[0].ts.as_ref().unwrap().end_ns.unwrap(), 170);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_filter_intersect_within_tolerance(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_tolerance";

    // Topic 1: cluster [100, 140]
    let t1 = &format!("{seq}/topic_1");
    setup_topic_with_batches(
        &mut client,
        seq,
        t1,
        vec![clustering_test_batch(&[100, 140], &[6, 7])],
    )
    .await;

    // Topic 2: cluster [155, 200]
    let t2 = &format!("{seq}/topic_2");
    setup_topic_with_batches_in_existing_seq(
        &mut client,
        seq,
        t2,
        vec![clustering_test_batch(&[155, 200], &[1, 2])],
    )
    .await;

    let topics = vec![
        mosaicod_marshal::requests::TopicClusterizeParams {
            locator: t1.to_owned(),
            clustering_dt_ns: 50,
            ontology: Some(ontology_value_gt_5()),
            timestamp_range: None,
        },
        mosaicod_marshal::requests::TopicClusterizeParams {
            locator: t2.to_owned(),
            clustering_dt_ns: 50,
            ontology: Some(ontology_value_lt_3()),
            timestamp_range: None,
        },
    ];

    // intersect_dt_ns=20: gap 15 < 20, within tolerance.
    // Tolerance interval: [155 - 20/2, 140 + 20/2] = [145, 150]
    let items = actions::topic_filter_intersect(&mut client, topics, 20)
        .await
        .unwrap();

    assert_eq!(items.len(), 1, "got: {items:?}");
    assert_eq!(items[0].ts.as_ref().unwrap().start_ns.unwrap(), 145);
    assert_eq!(items[0].ts.as_ref().unwrap().end_ns.unwrap(), 150);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_filter_intersect_different_sequences(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let t1 = "my_seq_1/topic";
    setup_topic_with_batches(
        &mut client,
        "my_seq_1",
        t1,
        vec![clustering_test_batch(&[100], &[6])],
    )
    .await;

    let t2 = "my_seq_2/topic";
    setup_topic_with_batches(
        &mut client,
        "my_seq_2",
        t2,
        vec![clustering_test_batch(&[100], &[1])],
    )
    .await;

    let topics = vec![
        mosaicod_marshal::requests::TopicClusterizeParams {
            locator: t1.to_owned(),
            clustering_dt_ns: 50,
            ontology: Some(ontology_value_gt_5()),
            timestamp_range: None,
        },
        mosaicod_marshal::requests::TopicClusterizeParams {
            locator: t2.to_owned(),
            clustering_dt_ns: 50,
            ontology: Some(ontology_value_lt_3()),
            timestamp_range: None,
        },
    ];

    let res = actions::topic_filter_intersect(&mut client, topics, 0).await;

    assert!(res.is_err());
    assert_eq!(res.unwrap_err().code(), tonic::Code::InvalidArgument);

    server.shutdown().await;
}

/// Listing or purging the notifications of a missing topic fails with not found, whether its
/// sequence exists or not.
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_topic_notifications_of_missing_topic(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    actions::sequence_create(&mut client, "existing", "")
        .await
        .unwrap();

    for topic in ["existing/missing", "missing/missing"] {
        let err = actions::topic_notification_list(&mut client, topic)
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::NotFound, "list {topic}");

        let err = actions::topic_notification_purge(&mut client, topic)
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::NotFound, "purge {topic}");
    }

    server.shutdown().await;
}
