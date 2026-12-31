use std::collections::HashMap;

use mosaicod_core::types;
use mosaicod_db as db;
use mosaicod_ext as ext;
use mosaicod_marshal::responses;
use tests::{self, actions, common};

// ===========================================================================
// Sequence tests
// ===========================================================================
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_sequence_create(pool: db::testing::Pool) -> sqlx::Result<()> {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;

    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    // Check that sequences with same name are not allowed.
    actions::sequence_create(&mut client, "test_sequence", "")
        .await
        .unwrap();

    let err = actions::sequence_create(&mut client, "test_sequence", "")
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::AlreadyExists);
    assert!(
        err.message().starts_with("test_sequence already exists"),
        "{err:?}"
    );

    // Check malformed metadata json.
    assert_eq!(
        actions::sequence_create(&mut client, "test_malformed_sequence", "{")
            .await
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );

    // Check invalid key in metadata json.
    assert_eq!(
        actions::sequence_create(
            &mut client,
            "test_malformed_sequence",
            r#"{"invalid--key": "dummy"}"#
        )
        .await
        .unwrap_err()
        .code(),
        tonic::Code::InvalidArgument
    );

    // Check a NUL character in a metadata value, which the database cannot store.
    assert_eq!(
        actions::sequence_create(
            &mut client,
            "test_malformed_sequence",
            r#"{"note": "a\u0000b"}"#
        )
        .await
        .unwrap_err()
        .code(),
        tonic::Code::InvalidArgument
    );

    server.shutdown().await;
    Ok(())
}

/// Creating a sequence with empty (zero-byte) `user_metadata` must succeed and behave the same
/// as not sending `user_metadata` at all: reading the sequence's metadata back must show no
/// `user_metadata`.
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_sequence_create_empty_user_metadata(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;

    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";

    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();

    let response = actions::sequence_metadata(&mut client, &[sequence_name])
        .await
        .unwrap();
    assert!(matches!(
        &response.items[0].result,
        Some(responses::user_metadata_item::Result::UserMetadata(bytes)) if bytes.is_empty()
    ));

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_sequence_flight_info(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;

    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";

    // Empty timestamp range as input must generate an error.
    let empty_ts_range = types::TimestampRange::between(200.into(), 100.into());
    let res = actions::get_flight_info(&mut client, sequence_name, Some(empty_ts_range))
        .await
        .unwrap_err();
    assert_eq!(res.code(), tonic::Code::InvalidArgument);

    let empty_ts_range = types::TimestampRange::between(100.into(), 100.into());
    let res = actions::get_flight_info(&mut client, sequence_name, Some(empty_ts_range))
        .await
        .unwrap_err();
    assert_eq!(res.code(), tonic::Code::InvalidArgument);

    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();

    // The manifest for a sequence without sessions should be empty.
    let info = actions::get_flight_info(&mut client, sequence_name, None)
        .await
        .unwrap();

    assert_eq!(info.endpoint.len(), 0);
    let sequence_metadata = actions::sequence_info_single(&mut client, sequence_name)
        .await
        .unwrap();

    assert!(sequence_metadata.sessions.is_empty());
    assert_eq!(sequence_metadata.locator.to_string(), sequence_name);
    assert_ne!(sequence_metadata.created_at.as_i64(), 0);

    let (session_locator, session_uuid) = actions::session_create(&mut client, sequence_name)
        .await
        .unwrap();
    assert!(session_uuid.is_valid());

    // Check the manifest for a sequence with a still running session and no topic yet injected.
    let info = actions::get_flight_info(&mut client, sequence_name, None)
        .await
        .unwrap();

    assert_eq!(info.endpoint.len(), 0);
    let sequence_metadata = actions::sequence_info_single(&mut client, sequence_name)
        .await
        .unwrap();

    assert_eq!(sequence_metadata.locator.to_string(), sequence_name);
    assert_ne!(sequence_metadata.created_at.as_i64(), 0);
    assert_eq!(sequence_metadata.sessions.len(), 1);
    assert_eq!(sequence_metadata.sessions[0].locator, session_locator);
    assert_ne!(sequence_metadata.sessions[0].created_at.as_i64(), 0);
    assert!(sequence_metadata.sessions[0].completed_at.is_none());
    assert!(sequence_metadata.sessions[0].topics.is_empty());

    let topic_name = "test_sequence/my_topic";

    let topic_uuid = actions::topic_create(&mut client, &session_uuid, topic_name, "")
        .await
        .unwrap();
    assert!(topic_uuid.is_valid());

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

    // Check the manifest for a sequence with a still running session and a topic injected.
    let info = actions::get_flight_info(&mut client, sequence_name, None)
        .await
        .unwrap();

    assert_eq!(info.endpoint.len(), 1);
    let sequence_metadata = actions::sequence_info_single(&mut client, sequence_name)
        .await
        .unwrap();

    assert_eq!(sequence_metadata.locator.to_string(), sequence_name);
    assert_ne!(sequence_metadata.created_at.as_i64(), 0);
    assert_eq!(sequence_metadata.sessions.len(), 1);
    assert_eq!(sequence_metadata.sessions[0].locator, session_locator);
    assert_ne!(sequence_metadata.sessions[0].created_at.as_i64(), 0);
    assert!(sequence_metadata.sessions[0].completed_at.is_none());
    assert_eq!(sequence_metadata.sessions[0].topics.len(), 1);
    assert_eq!(
        sequence_metadata.sessions[0].topics[0].to_string(),
        topic_name
    );

    let _ = actions::session_finalize(&mut client, &session_uuid).await;

    // Check the manifest for a sequence with a finalized session and a topic injected.
    let info = actions::get_flight_info(&mut client, sequence_name, None)
        .await
        .unwrap();

    assert_eq!(info.endpoint.len(), 1);
    let sequence_metadata = actions::sequence_info_single(&mut client, sequence_name)
        .await
        .unwrap();

    assert_eq!(sequence_metadata.locator.to_string(), sequence_name);
    assert_ne!(sequence_metadata.created_at.as_i64(), 0);
    assert_eq!(sequence_metadata.sessions.len(), 1);
    let sm = &sequence_metadata.sessions[0];
    assert_eq!(sm.locator, session_locator);
    assert_ne!(sm.created_at.as_i64(), 0);
    assert_ne!(sm.completed_at.unwrap().as_i64(), 0);
    assert_eq!(sm.topics.len(), 1);
    assert_eq!(sm.topics[0].to_string(), topic_name);

    assert_eq!(info.endpoint.len(), 1);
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

/// Requesting a sequence's flight info with a timestamp range must scope every topic endpoint's
/// statistics to the given window, while the topic's whole-topic `data_info`, read with
/// `topic_info`, stays unaffected.
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_sequence_flight_info_time_window(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;

    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    let topic_name = "test_sequence/my_topic";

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

    // Request a window covering only a subset of the topic's data.
    let info = actions::get_flight_info(
        &mut client,
        sequence_name,
        Some(types::TimestampRange::between(10014.into(), 10018.into())),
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

    // Whole-topic stats must still reflect all 7 rows.
    assert_eq!(topic_info.data_info.total_chunks, 1);
    assert_eq!(topic_info.data_info.total_row_count, 7);

    // But the time-window-scoped info must reflect only the requested window (a single row).
    assert_eq!(time_window_info.row_count, 1);
    let interval = time_window_info.timestamp_range.unwrap();
    assert_eq!(interval.start, Some(10015.into()));
    assert_eq!(interval.end, Some(10015.into()));

    server.shutdown().await;
}

/// Each endpoint of a sequence's flight info belongs to one topic: it carries the topic locator,
/// the statistics of that topic's data within the requested window and a ticket that reads only
/// that data. A topic with no data in the window still has an endpoint, with no rows. The
/// sequence itself carries no app metadata.
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_sequence_flight_info_endpoint_per_topic(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;

    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    let topic_a = "test_sequence/topic_a";
    let topic_b = "test_sequence/topic_b";

    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();
    let (_, session_uuid) = actions::session_create(&mut client, sequence_name)
        .await
        .unwrap();

    // topic_a holds 10000..=10030 and topic_b 20000..=20030, 7 rows each, 5 ns apart.
    for (topic_name, start_ts) in [(topic_a, 10000), (topic_b, 20000)] {
        let topic_uuid = actions::topic_create(&mut client, &session_uuid, topic_name, "")
            .await
            .unwrap();
        let batches = vec![ext::arrow::testing::dummy_batch(7, start_ts, 5, 1, 1)];
        actions::do_put(&mut client, &topic_uuid, topic_name, batches, false)
            .await
            .unwrap();
    }
    actions::session_finalize(&mut client, &session_uuid)
        .await
        .unwrap();

    // The window holds 10010, 10015 and 10020 of topic_a, and nothing of topic_b.
    let info = actions::get_flight_info(
        &mut client,
        sequence_name,
        Some(types::TimestampRange::between(10010.into(), 10021.into())),
    )
    .await
    .unwrap();

    assert!(info.app_metadata.is_empty());
    assert_eq!(info.endpoint.len(), 2);

    let mut endpoints = HashMap::new();
    for endpoint in &info.endpoint {
        let read_info = actions::endpoint_app_metadata(endpoint);
        // ontology_tag and serialization_format are hard-coded by `actions::topic_create`
        assert_eq!(read_info.ontology_tag, "mock");
        assert_eq!(read_info.serialization_format, types::Format::Default);
        let ticket = endpoint.ticket.clone().unwrap();
        endpoints.insert(
            read_info.locator.to_string(),
            (read_info.time_window, ticket),
        );
    }

    let (time_window_info, ticket) = endpoints.remove(topic_a).unwrap();
    assert_eq!(time_window_info.row_count, 3);
    assert_eq!(
        time_window_info.timestamp_range.unwrap().start,
        Some(10010.into())
    );
    assert_eq!(
        time_window_info.timestamp_range.unwrap().end,
        Some(10020.into())
    );
    let batches = actions::do_get_with_ticket(&mut client, ticket)
        .await
        .unwrap();
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 3);

    let (time_window_info, ticket) = endpoints.remove(topic_b).unwrap();
    assert_eq!(time_window_info.row_count, 0);
    assert!(time_window_info.timestamp_range.is_none());
    let batches = actions::do_get_with_ticket(&mut client, ticket)
        .await
        .unwrap();
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 0);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_sequence_delete(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;

    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    let topic_name = &format!("{}/my_topic", sequence_name);

    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();

    let (session_locator, session_uuid) = actions::session_create(&mut client, sequence_name)
        .await
        .unwrap();
    assert!(session_uuid.is_valid());
    assert_eq!(session_locator.sequence, sequence_name);
    assert_eq!(session_locator.to_string().split(':').count(), 2);
    let session_locator_str = session_locator.to_string();
    let mut split = session_locator_str.split(':');
    split.next();
    assert!(split.next().unwrap().parse::<ulid::Ulid>().is_ok());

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

    assert_eq!(server.store.list("", None).await.unwrap().len(), 2);

    // The finalized session blocks the delete until its last topic is deleted, which removes
    // the session too.
    let res = actions::sequence_delete(&mut client, sequence_name).await;
    assert_eq!(res.unwrap_err().code(), tonic::Code::FailedPrecondition);

    actions::topic_delete(&mut client, topic_name)
        .await
        .unwrap();

    actions::sequence_delete(&mut client, sequence_name)
        .await
        .unwrap();

    // Make sure that delete command did not actually remove any file from Store.
    assert_eq!(server.store.list("", None).await.unwrap().len(), 2);

    let err = actions::sequence_delete(&mut client, sequence_name)
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound);
    assert!(
        err.message().starts_with("test_sequence not found"),
        "{err:?}"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_sequence_notification_create(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;

    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence_notification_create";
    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();

    actions::sequence_notification_create(
        &mut client,
        sequence_name,
        types::NotificationType::Error.to_string(),
        "Error test_sequence_notification_create".to_string(),
    )
    .await
    .unwrap();

    // A NUL character cannot be stored by the database.
    let err = actions::sequence_notification_create(
        &mut client,
        sequence_name,
        types::NotificationType::Error.to_string(),
        "a\0b".to_string(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_sequence_notification_list(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;

    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence_notification_list";
    let notifications_size = 5;
    let notification_type = types::NotificationType::Error.to_string();
    actions::setup_sequence_with_notifications(
        &mut client,
        sequence_name,
        notification_type.clone(),
        notifications_size,
    )
    .await
    .unwrap();

    let r = actions::sequence_notification_list(&mut client, sequence_name)
        .await
        .unwrap();

    let notifications = r.notifications;
    assert_eq!(notifications.len(), notifications_size);

    for (i, notification) in notifications.iter().enumerate() {
        let error_msg = format!("Error {}_{}", sequence_name, i + 1);
        assert_eq!(notification.notification_type, notification_type);
        assert_eq!(notification.name, sequence_name);
        assert_eq!(notification.msg, error_msg);
    }

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_sequence_notification_purge(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;

    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence_notification_purge";
    let notification_type = types::NotificationType::Error.to_string();

    let notifications_size = 10;
    actions::setup_sequence_with_notifications(
        &mut client,
        sequence_name,
        notification_type,
        notifications_size,
    )
    .await
    .unwrap();

    actions::sequence_notification_purge(&mut client, sequence_name)
        .await
        .unwrap();

    let r = actions::sequence_notification_list(&mut client, sequence_name)
        .await
        .unwrap();

    let notifications = r.notifications;
    assert_eq!(notifications.len(), 0);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_sequence_delete_with_active_session(pool: db::testing::Pool) {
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

    // An open session blocks the delete, even without topics.
    let res = actions::sequence_delete(&mut client, sequence_name).await;
    assert_eq!(res.unwrap_err().code(), tonic::Code::FailedPrecondition);

    actions::session_abort_by_uuid(&mut client, &session_uuid)
        .await
        .unwrap();

    actions::sequence_delete(&mut client, sequence_name)
        .await
        .unwrap();

    let res = actions::sequence_delete(&mut client, sequence_name).await;
    assert_eq!(res.unwrap_err().code(), tonic::Code::NotFound);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_sequence_delete_keeps_finalized_data(pool: db::testing::Pool) {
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

    // The delete fails and the sequence, its session and its topic are all still there.
    let res = actions::sequence_delete(&mut client, sequence_name).await;
    assert_eq!(res.unwrap_err().code(), tonic::Code::FailedPrecondition);

    actions::get_flight_info(&mut client, sequence_name, None)
        .await
        .unwrap();
    actions::get_flight_info(&mut client, topic_name, None)
        .await
        .unwrap();

    let res = actions::session_abort_by_uuid(&mut client, &session_uuid).await;
    assert_eq!(res.unwrap_err().code(), tonic::Code::FailedPrecondition);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_sequence_notification_create_nonexistent(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let res = actions::sequence_notification_create(
        &mut client,
        "ghost_sequence",
        types::NotificationType::Error.to_string(),
        "msg".to_string(),
    )
    .await;
    assert_eq!(res.unwrap_err().code(), tonic::Code::NotFound);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_sequence_notification_list_empty(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();

    let r = actions::sequence_notification_list(&mut client, sequence_name)
        .await
        .unwrap();
    let notifications = r.notifications;
    assert_eq!(notifications.len(), 0);

    server.shutdown().await;
}

/// Listing or purging the notifications of a missing sequence fails with not found.
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_sequence_notification_list_nonexistent(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let err = actions::sequence_notification_list(&mut client, "ghost_sequence")
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound);

    let err = actions::sequence_notification_purge(&mut client, "ghost_sequence")
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_sequence_notification_invalid_type(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();

    let res = actions::sequence_notification_create(
        &mut client,
        sequence_name,
        "this_is_not_a_valid_type".to_string(),
        "msg".to_string(),
    )
    .await;
    assert_eq!(res.unwrap_err().code(), tonic::Code::InvalidArgument);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_sequence_notification_purge_empty(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();

    actions::sequence_notification_purge(&mut client, sequence_name)
        .await
        .unwrap();

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_sequence_create_empty_name(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let res = actions::sequence_create(&mut client, "", "").await;
    assert_eq!(res.unwrap_err().code(), tonic::Code::InvalidArgument);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_sequence_create_invalid_chars(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let bad_names = [
        "with space",
        "with/slash",
        "with\nnewline",
        "with\ttab",
        "with\"quote",
        "with!bang",
        "with'apostrophe",
        "with*asterisk",
        "with£pound",
        "with$dollar",
        "with%percent",
        "with&amp",
        "with.dot",
        "with_emoji_🚀",
        "caffè",
        "モザイク",
        "with?question",
        "with#hash",
        "with[brackets]",
        "with^caret",
        "with~tilde",
        "with\\backslash",
        "with:colon",
        "_underscore_first",
        "-dash_first",
    ];

    for name in bad_names {
        let res = actions::sequence_create(&mut client, name, "").await;
        assert_eq!(
            res.unwrap_err().code(),
            tonic::Code::InvalidArgument,
            "name {:?} should be rejected",
            name
        );
    }

    // Allowed names.
    for name in ["1run", "run-1", "Run_2-b"] {
        actions::sequence_create(&mut client, name, "")
            .await
            .unwrap_or_else(|e| panic!("name {name:?} should be accepted: {e:?}"));
    }

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_sequence_create_very_long_name(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let long_name = "a".repeat(10_000);
    let res = actions::sequence_create(&mut client, &long_name, "").await;
    if let Err(status) = res {
        assert_eq!(
            status.code(),
            tonic::Code::InvalidArgument,
            "long name should give InvalidArgument or be accepted, not {:?}",
            status.code()
        );
    }

    server.shutdown().await;
}
