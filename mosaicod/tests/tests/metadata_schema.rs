//! Tests of the `metadata_schema` action, which lists the keys of the user metadata of the
//! sequences or topics, with their types and how many of them have each key.

use mosaicod_api_key::Permission;
use mosaicod_db as db;
use mosaicod_proto::v1::{
    query as proto_query, requests as proto_requests, responses as proto_responses,
};
use proto_requests::metadata_schema::Scope;
use proto_responses::metadata_field::Type;
use serde_json::{Value, json};
use tests::{actions, common, filter};

/// Asks for the keys of the user metadata of `scope` that match `filter`.
async fn schema(
    client: &mut common::Client,
    scope: Scope,
    filter: proto_query::Filter,
) -> proto_responses::MetadataSchema {
    actions::metadata_schema(
        client,
        proto_requests::MetadataSchema {
            scope: scope as i32,
            filter: Some(filter),
        },
    )
    .await
    .unwrap()
}

/// Returns the keys of an answer as `(path, type, count)`, in the order of the answer.
fn keys(answer: &proto_responses::MetadataSchema) -> Vec<(&str, Type, u64)> {
    answer
        .fields
        .iter()
        .map(|field| (field.path.as_str(), field.r#type(), field.count))
        .collect()
}

/// A filter on the sequences whose name matches `glob`.
fn sequence_named(glob: &str) -> proto_query::Filter {
    proto_query::Filter {
        sequence: Some(proto_query::SequenceFilter {
            name: Some(filter::matches(glob)),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// A sequence condition: the `driver` in the user metadata is `driver`.
fn driver_is(driver: &str) -> proto_query::SequenceFilter {
    proto_query::SequenceFilter {
        user_metadata: filter::metadata([("driver", filter::eq(driver))]),
        ..Default::default()
    }
}

/// A topic condition: the name of the topic, inside its sequence, starts with `front`.
fn front_topics() -> proto_query::TopicFilter {
    proto_query::TopicFilter {
        name: Some(filter::matches("/front*")),
        ..Default::default()
    }
}

/// A filter with the given conditions. `filtering(None, None)` is the empty filter.
fn filtering(
    sequence: Option<proto_query::SequenceFilter>,
    topic: Option<proto_query::TopicFilter>,
) -> proto_query::Filter {
    proto_query::Filter {
        sequence,
        topic,
        ..Default::default()
    }
}

/// The expected entry for an integer key that one sequence or topic has.
fn own(path: &'static str) -> (&'static str, Type, u64) {
    (path, Type::Integer, 1)
}

/// The expected entry for the `driver` key, found in `count` sequences.
fn driver(count: u64) -> (&'static str, Type, u64) {
    ("driver", Type::String, count)
}

/// Creates a sequence with `metadata`, and one topic for each `(name, metadata)`. The topics
/// get no data, so they are still being uploaded. An empty metadata text means no metadata.
async fn create_sequence_with_topics(
    client: &mut common::Client,
    sequence: &str,
    metadata: &str,
    topics: &[(&str, &str)],
) {
    actions::sequence_create(client, sequence, metadata)
        .await
        .unwrap();

    let (_, session_uuid) = actions::session_create(client, sequence).await.unwrap();

    for (name, topic_metadata) in topics {
        let locator = format!("{sequence}/{name}");
        actions::topic_create(client, &session_uuid, &locator, topic_metadata)
            .await
            .unwrap();
    }
}

/// Inserts a sequence with the user metadata `metadata` and the metadata shape `shape`, with
/// plain SQL, so that rows that the action can't create can be tested.
async fn insert_sequence(server: &common::Server, name: &str, metadata: &str, shape: i64) {
    sqlx::query(
        "INSERT INTO sequence_t
            (sequence_uuid, locator_name, user_metadata, path_in_store, creation_unix_tstamp, metadata_shape)
         VALUES (gen_random_uuid(), $1, $2::jsonb, $1, 0, $3)",
    )
    .bind(name)
    .bind(metadata)
    .bind(shape)
    .execute(server.db.pool())
    .await
    .unwrap();
}

/// The answer lists each key with its type, once for each sequence that has it, in the order
/// of the path and then of the type.
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn metadata_schema_lists_keys_types_and_counts(pool: sqlx::Pool<db::DatabaseType>) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    // `x` is a float in one sequence and an integer in the other, because a number from 1e16 on
    // is an integer. The list `l` has two elements, but `l[*]` counts once, because counts are
    // of sequences and not of values
    actions::sequence_create(
        &mut client,
        "seq_a",
        r#"{"x": 1e16, "l": [1, 2], "s": "a"}"#,
    )
    .await
    .unwrap();
    actions::sequence_create(&mut client, "seq_b", r#"{"x": 2.5, "s": "b"}"#)
        .await
        .unwrap();

    let answer = schema(&mut client, Scope::Sequence, proto_query::Filter::default()).await;
    assert_eq!(
        keys(&answer),
        [
            ("l", Type::Array, 1),
            ("l[*]", Type::Integer, 1),
            ("s", Type::String, 2),
            ("x", Type::Integer, 1),
            ("x", Type::Float, 1),
        ]
    );
    assert!(!answer.incomplete);

    server.shutdown().await;
}

/// Each row of the table is a filter, with the keys listed for the sequences and for the
/// topics. Each sequence and topic has a key of its own, so the keys show which ones were
/// counted.
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn metadata_schema_applies_sequence_and_topic_filters(pool: sqlx::Pool<db::DatabaseType>) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    // `alice` has two "front" topics and one topic without metadata
    create_sequence_with_topics(
        &mut client,
        "alice",
        r#"{"driver": "Alice", "alice_key": 1}"#,
        &[
            ("front_1", r#"{"front_1": 1}"#),
            ("front_2", r#"{"front_2": 1}"#),
            ("plain", ""),
        ],
    )
    .await;
    // `bob` has no "front" topic
    create_sequence_with_topics(
        &mut client,
        "bob",
        r#"{"driver": "Bob", "bob_key": 1}"#,
        &[("back", r#"{"back": 1}"#)],
    )
    .await;
    // `empty` has the same driver as `alice`, and no topics
    create_sequence_with_topics(
        &mut client,
        "empty",
        r#"{"driver": "Alice", "empty_key": 1}"#,
        &[],
    )
    .await;

    // (what the row shows, filter, keys of the sequences, keys of the topics)
    let cases = [
        (
            "an empty filter matches everything",
            filtering(None, None),
            vec![
                own("alice_key"),
                own("bob_key"),
                driver(3),
                own("empty_key"),
            ],
            vec![own("back"), own("front_1"), own("front_2")],
        ),
        (
            // Sequences: `alice` and `empty`. Topics: those of `alice`
            "a sequence condition",
            filtering(Some(driver_is("Alice")), None),
            vec![own("alice_key"), driver(2), own("empty_key")],
            vec![own("front_1"), own("front_2")],
        ),
        (
            // `alice` has two matching topics and is counted once
            "a topic condition",
            filtering(None, Some(front_topics())),
            vec![own("alice_key"), driver(1)],
            vec![own("front_1"), own("front_2")],
        ),
        (
            // `empty` has the right driver but no "front" topic
            "both conditions, matched by `alice`",
            filtering(Some(driver_is("Alice")), Some(front_topics())),
            vec![own("alice_key"), driver(1)],
            vec![own("front_1"), own("front_2")],
        ),
        (
            // The "front" topics are not in the sequence of `bob`, so the answers are empty
            "both conditions, matched by nothing",
            filtering(Some(driver_is("Bob")), Some(front_topics())),
            vec![],
            vec![],
        ),
    ];

    for (description, filter, sequence_keys, topic_keys) in cases {
        let answer = schema(&mut client, Scope::Sequence, filter.clone()).await;
        assert_eq!(keys(&answer), sequence_keys, "sequences: {description}");

        let answer = schema(&mut client, Scope::Topic, filter).await;
        assert_eq!(keys(&answer), topic_keys, "topics: {description}");
    }

    server.shutdown().await;
}

/// When some metadata can't be read or some keys don't fit in the answer, the answer is
/// marked as incomplete. Each case uses sequences with names of its own, so that the
/// cases don't count each other's rows.
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn metadata_schema_marks_incomplete_answers(pool: sqlx::Pool<db::DatabaseType>) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    // A document with a number too big to be read back is left out, and the other one stays
    insert_sequence(&server, "bad/unreadable", r#"{"n": 1e400}"#, 1).await;
    insert_sequence(&server, "bad/readable", r#"{"ok": 1}"#, 2).await;

    let answer = schema(&mut client, Scope::Sequence, sequence_named("bad/*")).await;
    assert_eq!(keys(&answer), [("ok", Type::Integer, 1)]);
    assert!(answer.incomplete);

    // Only 10,000 shapes are read, so two of the 10,002 shapes are left out. The shape with
    // two rows is inserted last, but it is the most common one, so it stays.
    insert_many_sequences(&server).await;
    insert_sequence(&server, "many/pair_a", r#"{"pair": true}"#, -1).await;
    insert_sequence(&server, "many/pair_b", r#"{"pair": true}"#, -1).await;

    let answer = schema(&mut client, Scope::Sequence, sequence_named("many/*")).await;
    assert_eq!(
        keys(&answer),
        [("k", Type::Integer, 9999), ("pair", Type::Boolean, 2)]
    );
    assert!(answer.incomplete);

    // Only 10,000 keys are returned. The key of two rows is more common than the others, so
    // it stays, and one of the keys that are in a single row is left out.
    insert_wide_sequences(&server).await;

    let answer = schema(&mut client, Scope::Sequence, sequence_named("wide/*")).await;
    assert_eq!(answer.fields.len(), 10_000);
    assert!(keys(&answer).contains(&("other", Type::Integer, 2)));
    assert!(answer.incomplete);

    server.shutdown().await;
}

/// Inserts 10,001 sequences named `many/...`, each with a shape of its own and the key `k`.
async fn insert_many_sequences(server: &common::Server) {
    sqlx::query(
        "INSERT INTO sequence_t
            (sequence_uuid, locator_name, user_metadata, path_in_store, creation_unix_tstamp, metadata_shape)
         SELECT gen_random_uuid(), 'many/' || i, '{\"k\": 1}'::jsonb, 'many/' || i, 0, i
         FROM generate_series(1, 10001) AS i",
    )
    .execute(server.db.pool())
    .await
    .unwrap();
}

/// Inserts a sequence whose metadata has 10,000 keys, and two sequences with the key `other`.
async fn insert_wide_sequences(server: &common::Server) {
    let wide: serde_json::Map<String, Value> = (0..10_000)
        .map(|i| (format!("key_{i}"), json!(1)))
        .collect();

    insert_sequence(server, "wide/1", &Value::Object(wide).to_string(), 1).await;
    insert_sequence(server, "wide/2", r#"{"other": 1}"#, 2).await;
    insert_sequence(server, "wide/3", r#"{"other": 1}"#, 2).await;
}

/// Each path returned for topic metadata is accepted by `query` as a key with the "exists"
/// operator, and finds the topic. A key made of many digits, such as the date `20260101`, is
/// returned as `*`, which `query` accepts as any key.
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn metadata_schema_paths_are_accepted_by_query(pool: sqlx::Pool<db::DatabaseType>) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    create_sequence_with_topics(
        &mut client,
        "paths",
        "",
        &[(
            "t",
            r#"{"a": {"b": 1}, "logs": [{"id": 1}], "20260101": 1}"#,
        )],
    )
    .await;

    let answer = schema(&mut client, Scope::Topic, proto_query::Filter::default()).await;
    assert_eq!(
        keys(&answer),
        [
            ("*", Type::Integer, 1),
            ("a", Type::Object, 1),
            ("a.b", Type::Integer, 1),
            ("logs", Type::Array, 1),
            ("logs[*]", Type::Object, 1),
            ("logs[*].id", Type::Integer, 1),
        ]
    );

    for field in &answer.fields {
        let query = proto_query::Filter {
            topic: Some(proto_query::TopicFilter {
                user_metadata: filter::metadata([(field.path.as_str(), filter::ex())]),
                ..Default::default()
            }),
            ..Default::default()
        };

        let items = actions::query(&mut client, query).await.unwrap();
        let locators: Vec<&str> = items
            .iter()
            .flat_map(|item| item.topics.iter().map(|topic| topic.locator.as_str()))
            .collect();
        assert_eq!(locators, ["paths/t"], "query with the path {}", field.path);
    }

    server.shutdown().await;
}

/// A scope is required and an ontology filter with predicates is refused, both with
/// `InvalidArgument`. A key with only write permission can't read the schema, and gets
/// `PermissionDenied`.
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn metadata_schema_rejects_invalid_requests_and_checks_permission(
    pool: sqlx::Pool<db::DatabaseType>,
) {
    let mut server = common::ServerBuilder::new(common::HOST, pool)
        .enable_tls()
        .enable_api_key()
        .build()
        .await;

    let (_, read_token) = server.create_api_key(Permission::Read.into(), None).await;
    let (_, write_token) = server.create_api_key(Permission::Write.into(), None).await;
    let mut reader = common::make_client(&read_token, server.port()).await;
    let mut writer = common::make_client(&write_token, server.port()).await;

    // The scope is missing
    let without_scope = proto_requests::MetadataSchema {
        scope: Scope::Unspecified as i32,
        filter: None,
    };
    let err = actions::metadata_schema(&mut reader, without_scope)
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    // The ontology filter has predicates, which are not supported
    let with_predicates = proto_requests::MetadataSchema {
        scope: Scope::Sequence as i32,
        filter: Some(proto_query::Filter {
            ontology: Some(filter::ontology_filter([("imu.x", filter::ex())])),
            ..Default::default()
        }),
    };
    let err = actions::metadata_schema(&mut reader, with_predicates)
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    // A key without read permission is refused
    let valid = proto_requests::MetadataSchema {
        scope: Scope::Topic as i32,
        filter: None,
    };
    let err = actions::metadata_schema(&mut writer, valid)
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied);

    server.shutdown().await;
}
