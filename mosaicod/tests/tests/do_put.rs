use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use mosaicod_core::types::Uuid;
use mosaicod_db as db;
use mosaicod_ext as ext;
use tests::{self, actions, common};

// ===========================================================================
// Do put
// ===========================================================================
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_do_put(pool: sqlx::Pool<db::DatabaseType>) {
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

    let uuid = actions::topic_create(&mut client, &session_uuid, "test_sequence/my_topic", "")
        .await
        .unwrap();
    assert!(uuid.is_valid());

    let batches = vec![ext::arrow::testing::dummy_batch(7, 10000, 5, 1, 1)];

    let response = actions::do_put(&mut client, &uuid, "test_sequence/my_topic", batches, false)
        .await
        .unwrap();

    let mut response_reader = response.into_inner();
    if response_reader.message().await.unwrap().is_some() {
        panic!("Received a not-empty response!");
    }

    // Check do_put() without descriptor.
    let batches = vec![ext::arrow::testing::dummy_batch(7, 10000, 5, 1, 1)];
    assert_eq!(
        actions::do_put(&mut client, &uuid, "test_sequence/my_topic", batches, true)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument,
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_do_put_nonexistent_topic_uuid(pool: sqlx::Pool<db::DatabaseType>) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();

    let fake_uuid = Uuid::new();
    let batches = vec![ext::arrow::testing::dummy_batch(7, 10000, 5, 1, 1)];

    let res = actions::do_put(
        &mut client,
        &fake_uuid,
        "test_sequence/ghost",
        batches,
        false,
    )
    .await;
    assert_eq!(res.unwrap_err().code(), tonic::Code::NotFound);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_do_put_on_locked_topic(pool: sqlx::Pool<db::DatabaseType>) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    let topic_name = &format!("{}/locked", sequence_name);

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

    let batches = vec![ext::arrow::testing::dummy_batch(7, 10000, 5, 1, 1)];
    let res = actions::do_put(&mut client, &topic_uuid, topic_name, batches, false).await;
    assert_eq!(res.unwrap_err().code(), tonic::Code::FailedPrecondition);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_do_put_descriptor_mismatch(pool: sqlx::Pool<db::DatabaseType>) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    let topic_a = &format!("{}/topic_a", sequence_name);
    let topic_b = &format!("{}/topic_b", sequence_name);

    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();
    let (_, session_uuid) = actions::session_create(&mut client, sequence_name)
        .await
        .unwrap();
    let uuid_a = actions::topic_create(&mut client, &session_uuid, topic_a, "")
        .await
        .unwrap();
    let _uuid_b = actions::topic_create(&mut client, &session_uuid, topic_b, "")
        .await
        .unwrap();

    let batches = vec![ext::arrow::testing::dummy_batch(7, 10000, 5, 1, 1)];
    let res = actions::do_put(&mut client, &uuid_a, topic_b, batches, false).await;
    assert_eq!(res.unwrap_err().code(), tonic::Code::PermissionDenied);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_do_put_no_schema_empty_batches(pool: sqlx::Pool<db::DatabaseType>) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    let topic_name = &format!("{}/no_batches", sequence_name);

    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();
    let (_, session_uuid) = actions::session_create(&mut client, sequence_name)
        .await
        .unwrap();
    let topic_uuid = actions::topic_create(&mut client, &session_uuid, topic_name, "")
        .await
        .unwrap();

    let res = actions::do_put(&mut client, &topic_uuid, topic_name, vec![], false).await;
    assert!(res.is_err(), "do_put with no batches should error");

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_do_put_schema_with_empty_batches(pool: sqlx::Pool<db::DatabaseType>) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    let topic_name = &format!("{}/no_batches", sequence_name);

    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();
    let (_, session_uuid) = actions::session_create(&mut client, sequence_name)
        .await
        .unwrap();
    let topic_uuid = actions::topic_create(&mut client, &session_uuid, topic_name, "")
        .await
        .unwrap();

    let record_batch_vec = vec![ext::arrow::testing::dummy_empty_batch()];
    let res = actions::do_put(
        &mut client,
        &topic_uuid,
        topic_name,
        record_batch_vec,
        false,
    )
    .await;
    assert!(
        res.is_ok(),
        "do_put with schema but empty batches should not fail."
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_do_put_nullable_timestamp(pool: sqlx::Pool<db::DatabaseType>) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    let topic_name = &format!("{}/nullable_timestamp", sequence_name);

    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();
    let (_, session_uuid) = actions::session_create(&mut client, sequence_name)
        .await
        .unwrap();
    let topic_uuid = actions::topic_create(&mut client, &session_uuid, topic_name, "")
        .await
        .unwrap();

    // A nullable `timestamp_ns`, as pyarrow makes it by default, with and without null values
    for timestamps in [vec![Some(10), Some(20)], vec![Some(10), None]] {
        let schema = Schema::new(vec![
            Field::new("timestamp_ns", DataType::Int64, true),
            Field::new("value", DataType::Int64, false),
        ]);
        let values = vec![1; timestamps.len()];
        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(Int64Array::from(timestamps)),
                Arc::new(Int64Array::from(values)),
            ],
        )
        .unwrap();

        let res = actions::do_put(&mut client, &topic_uuid, topic_name, vec![batch], false).await;
        assert_eq!(res.unwrap_err().code(), tonic::Code::InvalidArgument);
    }

    // The schema is rejected before anything is written, so the topic still accepts a valid upload.
    let batches = vec![ext::arrow::testing::dummy_batch(7, 10000, 5, 1, 1)];
    actions::do_put(&mut client, &topic_uuid, topic_name, batches, false)
        .await
        .unwrap();

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_do_put_duplicate_field(pool: sqlx::Pool<db::DatabaseType>) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    let topic_name = &format!("{}/duplicate_field", sequence_name);

    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();
    let (_, session_uuid) = actions::session_create(&mut client, sequence_name)
        .await
        .unwrap();
    let topic_uuid = actions::topic_create(&mut client, &session_uuid, topic_name, "")
        .await
        .unwrap();

    // Two columns named `value`.
    let column = |v: i64| Arc::new(Int64Array::from(vec![v])) as ArrayRef;
    let batch = RecordBatch::try_from_iter([
        ("timestamp_ns", column(1)),
        ("value", column(1)),
        ("value", column(200)),
    ])
    .unwrap();

    let res = actions::do_put(&mut client, &topic_uuid, topic_name, vec![batch], false).await;
    assert_eq!(res.unwrap_err().code(), tonic::Code::InvalidArgument);

    // The schema is rejected before anything is written, so the topic still accepts a valid upload.
    let batches = vec![ext::arrow::testing::dummy_batch(7, 10000, 5, 1, 1)];
    actions::do_put(&mut client, &topic_uuid, topic_name, batches, false)
        .await
        .unwrap();

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_do_put_text_with_nul(pool: sqlx::Pool<db::DatabaseType>) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    let topic_name = &format!("{}/text_with_nul", sequence_name);

    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();
    let (_, session_uuid) = actions::session_create(&mut client, sequence_name)
        .await
        .unwrap();
    let topic_uuid = actions::topic_create(&mut client, &session_uuid, topic_name, "")
        .await
        .unwrap();

    let batch = |labels: Vec<&str>| {
        RecordBatch::try_from_iter([
            (
                "timestamp_ns",
                Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
            ),
            ("label", Arc::new(StringArray::from(labels)) as ArrayRef),
        ])
        .unwrap()
    };

    // The database cannot store a NUL character in the stats of a text field.
    let err = actions::do_put(
        &mut client,
        &topic_uuid,
        topic_name,
        vec![batch(vec!["a\0b", "c"])],
        false,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(err.message().contains("`label`"), "{err:?}");

    // As after any upload that fails midway, the topic stays in the uploading state, and
    // the session can be aborted.
    actions::session_abort_by_uuid(&mut client, &session_uuid)
        .await
        .unwrap();

    server.shutdown().await;
}
