use arrow_flight::Ticket;
use mosaicod_core::types;
use mosaicod_db as db;
use mosaicod_ext as ext;
use mosaicod_marshal as marshal;
use tests::{self, actions, common};

// ===========================================================================
// Do get tests
// ===========================================================================

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_do_get_basic(pool: sqlx::Pool<db::DatabaseType>) {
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

    let original_batch = ext::arrow::testing::dummy_batch(7, 10000, 5, 1, 1);
    let batches = vec![original_batch.clone()];
    actions::do_put(&mut client, &topic_uuid, topic_name, batches, false)
        .await
        .unwrap();
    actions::session_finalize(&mut client, &session_uuid)
        .await
        .unwrap();

    let info = actions::get_flight_info(&mut client, topic_name, None)
        .await
        .unwrap();
    let ticket = info.endpoint[0].ticket.clone().unwrap();

    let received_batches = actions::do_get_with_ticket(&mut client, ticket)
        .await
        .unwrap();

    let topic_info = actions::topic_info_single(&mut client, topic_name)
        .await
        .unwrap();
    let types::TopicReadInfo {
        locator: endpoint_locator,
        time_window: time_window_info,
        ..
    } = actions::endpoint_app_metadata(&info.endpoint[0]);
    assert_eq!(endpoint_locator.to_string(), topic_name.to_string());

    assert_eq!(topic_info.data_info.total_row_count, 7);
    let interval = topic_info.data_info.timestamp_range.unwrap();
    assert_eq!(interval.start, Some(10000.into()));
    assert_eq!(interval.end, Some(10030.into()));
    // Without a time window, the endpoint statistics cover the whole topic.
    assert_eq!(time_window_info.row_count, 7);
    assert_eq!(
        time_window_info.timestamp_range.unwrap().start,
        Some(10000.into())
    );
    assert_eq!(
        time_window_info.timestamp_range.unwrap().end,
        Some(10030.into())
    );

    assert_eq!(received_batches.len(), 1);
    assert_eq!(received_batches[0].num_rows(), original_batch.num_rows());
    assert_eq!(
        received_batches[0].num_columns(),
        original_batch.num_columns()
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_do_get_with_interval(pool: sqlx::Pool<db::DatabaseType>) {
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

    let original_batch = ext::arrow::testing::dummy_batch(7, 10000, 5, 1, 1);
    let batches = vec![original_batch.clone()];
    actions::do_put(&mut client, &topic_uuid, topic_name, batches, false)
        .await
        .unwrap();
    actions::session_finalize(&mut client, &session_uuid)
        .await
        .unwrap();

    // Check with smaller interval.
    let info = actions::get_flight_info(
        &mut client,
        topic_name,
        Some(types::TimestampRange::between(10014.into(), 10018.into())),
    )
    .await
    .unwrap();
    let ticket = info.endpoint[0].ticket.clone().unwrap();

    let topic_info = actions::topic_info_single(&mut client, topic_name)
        .await
        .unwrap();
    let types::TopicReadInfo {
        locator: endpoint_locator,
        time_window: time_window_info,
        ..
    } = actions::endpoint_app_metadata(&info.endpoint[0]);
    assert_eq!(endpoint_locator.to_string(), topic_name.to_string());

    assert_eq!(topic_info.data_info.total_chunks, 1);
    assert_eq!(topic_info.data_info.total_row_count, 7);
    assert_eq!(topic_info.data_info.total_bytes, 893);
    let whole_data_interval = topic_info.data_info.timestamp_range.unwrap();
    assert_eq!(whole_data_interval.start, Some(10000.into()));
    assert_eq!(whole_data_interval.end, Some(10030.into()));
    assert_eq!(time_window_info.row_count, 1);
    let time_window_interval = time_window_info.timestamp_range.unwrap();
    assert_eq!(time_window_interval.start, Some(10015.into()));
    assert_eq!(time_window_interval.end, Some(10015.into()));

    let received_batches = actions::do_get_with_ticket(&mut client, ticket)
        .await
        .unwrap();

    assert_eq!(received_batches.len(), 1);
    assert_eq!(received_batches[0].num_rows(), 1);
    assert_eq!(
        received_batches[0].num_columns(),
        original_batch.num_columns()
    );

    assert_eq!(received_batches.len(), 1);
    assert_eq!(received_batches[0].num_rows(), 1);
    assert_eq!(
        received_batches[0].num_columns(),
        original_batch.num_columns()
    );

    // Check with smaller interval (end equal to one timestamp sample).
    let info = actions::get_flight_info(
        &mut client,
        topic_name,
        Some(types::TimestampRange::between(10014.into(), 10025.into())),
    )
    .await
    .unwrap();
    let ticket = info.endpoint[0].ticket.clone().unwrap();

    let topic_info = actions::topic_info_single(&mut client, topic_name)
        .await
        .unwrap();
    let types::TopicReadInfo {
        locator: endpoint_locator,
        time_window: time_window_info,
        ..
    } = actions::endpoint_app_metadata(&info.endpoint[0]);
    assert_eq!(endpoint_locator.to_string(), topic_name.to_string());

    assert_eq!(topic_info.data_info.total_chunks, 1);
    assert_eq!(topic_info.data_info.total_row_count, 7);
    assert_eq!(topic_info.data_info.total_bytes, 893);
    let whole_data_interval = topic_info.data_info.timestamp_range.unwrap();
    assert_eq!(whole_data_interval.start, Some(10000.into()));
    assert_eq!(whole_data_interval.end, Some(10030.into()));
    assert_eq!(time_window_info.row_count, 2);
    let time_window_interval = time_window_info.timestamp_range.unwrap();
    assert_eq!(time_window_interval.start, Some(10015.into()));
    assert_eq!(time_window_interval.end, Some(10020.into()));

    let received_batches = actions::do_get_with_ticket(&mut client, ticket)
        .await
        .unwrap();

    assert_eq!(received_batches.len(), 1);
    assert_eq!(received_batches[0].num_rows(), 2);
    assert_eq!(
        received_batches[0].num_columns(),
        original_batch.num_columns()
    );

    // Check with greater interval (all timestamp samples included).
    let info = actions::get_flight_info(
        &mut client,
        topic_name,
        Some(types::TimestampRange::between(9999.into(), 10100.into())),
    )
    .await
    .unwrap();
    let ticket = info.endpoint[0].ticket.clone().unwrap();

    let topic_info = actions::topic_info_single(&mut client, topic_name)
        .await
        .unwrap();
    let types::TopicReadInfo {
        locator: endpoint_locator,
        time_window: time_window_info,
        ..
    } = actions::endpoint_app_metadata(&info.endpoint[0]);
    assert_eq!(endpoint_locator.to_string(), topic_name.to_string());

    assert_eq!(topic_info.data_info.total_chunks, 1);
    assert_eq!(topic_info.data_info.total_row_count, 7);
    assert_eq!(topic_info.data_info.total_bytes, 893);
    let whole_data_interval = topic_info.data_info.timestamp_range.unwrap();
    assert_eq!(whole_data_interval.start, Some(10000.into()));
    assert_eq!(whole_data_interval.end, Some(10030.into()));
    assert_eq!(time_window_info.row_count, 7);
    let time_window_interval = time_window_info.timestamp_range.unwrap();
    assert_eq!(time_window_interval.start, Some(10000.into()));
    assert_eq!(time_window_interval.end, Some(10030.into()));

    let received_batches = actions::do_get_with_ticket(&mut client, ticket)
        .await
        .unwrap();

    assert_eq!(received_batches.len(), 1);
    assert_eq!(received_batches[0].num_rows(), 7);
    assert_eq!(
        received_batches[0].num_columns(),
        original_batch.num_columns()
    );

    // Check with interval exceeding the batches' timestamps. Do_get should return no data.
    let info = actions::get_flight_info(
        &mut client,
        topic_name,
        Some(types::TimestampRange::between(10100.into(), 10101.into())),
    )
    .await
    .unwrap();
    let ticket = info.endpoint[0].ticket.clone().unwrap();

    let topic_info = actions::topic_info_single(&mut client, topic_name)
        .await
        .unwrap();
    let types::TopicReadInfo {
        locator: endpoint_locator,
        time_window: time_window_info,
        ..
    } = actions::endpoint_app_metadata(&info.endpoint[0]);
    assert_eq!(endpoint_locator.to_string(), topic_name.to_string());

    assert_eq!(topic_info.data_info.total_chunks, 1);
    assert_eq!(topic_info.data_info.total_row_count, 7);
    assert_eq!(topic_info.data_info.total_bytes, 893);
    let whole_data_interval = topic_info.data_info.timestamp_range.unwrap();
    assert_eq!(whole_data_interval.start, Some(10000.into()));
    assert_eq!(whole_data_interval.end, Some(10030.into()));
    assert_eq!(time_window_info.row_count, 0);
    assert!(time_window_info.timestamp_range.is_none());

    let received_batches = actions::do_get_with_ticket(&mut client, ticket)
        .await
        .unwrap();

    assert!(received_batches.is_empty());

    // Same here, but with an input interval where the end corresponds to the first timestamp in the data.
    // (being the end excluded it should still return no data)
    let info = actions::get_flight_info(
        &mut client,
        topic_name,
        Some(types::TimestampRange::between(9999.into(), 10000.into())),
    )
    .await
    .unwrap();
    let ticket = info.endpoint[0].ticket.clone().unwrap();

    let topic_info = actions::topic_info_single(&mut client, topic_name)
        .await
        .unwrap();
    let types::TopicReadInfo {
        locator: endpoint_locator,
        time_window: time_window_info,
        ..
    } = actions::endpoint_app_metadata(&info.endpoint[0]);
    assert_eq!(endpoint_locator.to_string(), topic_name.to_string());

    assert_eq!(topic_info.data_info.total_chunks, 1);
    assert_eq!(topic_info.data_info.total_row_count, 7);
    assert_eq!(topic_info.data_info.total_bytes, 893);
    let whole_data_interval = topic_info.data_info.timestamp_range.unwrap();
    assert_eq!(whole_data_interval.start, Some(10000.into()));
    assert_eq!(whole_data_interval.end, Some(10030.into()));
    assert_eq!(time_window_info.row_count, 0);
    assert!(time_window_info.timestamp_range.is_none());

    let received_batches = actions::do_get_with_ticket(&mut client, ticket)
        .await
        .unwrap();

    assert!(received_batches.is_empty());

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_do_get_unlocked_topic(pool: sqlx::Pool<db::DatabaseType>) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    let topic_name = &format!("{}/unlocked", sequence_name);

    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();
    let (_, session_uuid) = actions::session_create(&mut client, sequence_name)
        .await
        .unwrap();
    let _ = actions::topic_create(&mut client, &session_uuid, topic_name, "")
        .await
        .unwrap();

    let info = actions::get_flight_info(&mut client, topic_name, None)
        .await
        .unwrap();
    let ticket = info.endpoint[0].ticket.clone().unwrap();

    let res = actions::do_get_with_ticket(&mut client, ticket).await;
    assert_eq!(
        res.unwrap_err().code(),
        tonic::Code::FailedPrecondition,
        "reading from an unlocked topic should fail"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_do_get_nonexistent_topic(pool: sqlx::Pool<db::DatabaseType>) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let fake_locator = "ghost_sequence/ghost_topic".parse().unwrap();
    let ticket_payload = types::flight::TicketTopic {
        locator: fake_locator,
        timestamp_range: None,
    };

    let fake_ticket = Ticket {
        ticket: marshal::flight::ticket_topic_to_bytes(ticket_payload).into(),
    };

    let res = actions::do_get_with_ticket(&mut client, fake_ticket).await;
    dbg!(&res);
    assert_eq!(res.unwrap_err().code(), tonic::Code::NotFound);
    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_do_get_empty_topic(pool: sqlx::Pool<db::DatabaseType>) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    let topic_name = &format!("{}/empty_topic", sequence_name);

    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();
    let (_, session_uuid) = actions::session_create(&mut client, sequence_name)
        .await
        .unwrap();
    let _ = actions::topic_create(&mut client, &session_uuid, topic_name, "")
        .await
        .unwrap();

    let info = actions::get_flight_info(&mut client, topic_name, None)
        .await
        .unwrap();
    let ticket = info.endpoint[0].ticket.clone().unwrap();

    assert_eq!(
        actions::do_get_with_ticket(&mut client, ticket)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_do_get_topic_without_data(pool: sqlx::Pool<db::DatabaseType>) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let sequence_name = "test_sequence";
    let topic_name = &format!("{}/no_data", sequence_name);

    actions::sequence_create(&mut client, sequence_name, "")
        .await
        .unwrap();
    let (_, session_uuid) = actions::session_create(&mut client, sequence_name)
        .await
        .unwrap();
    let topic_uuid = actions::topic_create(&mut client, &session_uuid, topic_name, "")
        .await
        .unwrap();

    // Only empty batches: the topic is finalized without data
    let batches = vec![ext::arrow::testing::dummy_empty_batch()];
    actions::do_put(&mut client, &topic_uuid, topic_name, batches, false)
        .await
        .unwrap();
    actions::session_finalize(&mut client, &session_uuid)
        .await
        .unwrap();

    let batches = actions::do_get(&mut client, topic_name).await.unwrap();
    assert!(batches.is_empty(), "expected no batches, got: {batches:?}");

    server.shutdown().await;
}
