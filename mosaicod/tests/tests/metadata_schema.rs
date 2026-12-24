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
    let request = proto_requests::MetadataSchema {
        scope: scope as i32,
        filter: Some(filter),
    };
    actions::metadata_schema(client, request).await.unwrap()
}

/// Returns the keys of an answer as `(path, type, count)`, in the order of the answer.
fn keys(answer: &proto_responses::MetadataSchema) -> Vec<(&str, Type, u64)> {
    answer
        .fields
        .iter()
        .map(|field| (field.path.as_str(), field.r#type(), field.count))
        .collect()
}

/// Inserts with plain SQL one sequence for each shape number, named `name` followed by it.
/// This chooses the shapes and stores metadata that `sequence_create` would refuse.
async fn insert_sequences(
    server: &common::Server,
    name: &str,
    metadata: &str,
    shapes: std::ops::RangeInclusive<i64>,
) {
    sqlx::query(
        "INSERT INTO sequence_t
            (sequence_uuid, locator_name, user_metadata, path_in_store, creation_unix_tstamp, metadata_shape)
         SELECT gen_random_uuid(), $1 || i, $2::jsonb, $1 || i, 0, i
         FROM generate_series($3, $4) AS i",
    )
    .bind(name)
    .bind(metadata)
    .bind(shapes.start())
    .bind(shapes.end())
    .execute(server.db.pool())
    .await
    .unwrap();
}

/// The keys come with their types and counts, in order, their paths work in `query`, and
/// invalid requests are refused.
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn metadata_schema_describes_keys_usable_in_query(pool: sqlx::Pool<db::DatabaseType>) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    actions::sequence_create(&mut client, "seq", "")
        .await
        .unwrap();
    let (_, session) = actions::session_create(&mut client, "seq").await.unwrap();
    // `x` has two types because a number from 1e16 on is an integer. `20260101` has 8 digits,
    // so it is taken for an identifier and returned as `*`
    for (locator, metadata) in [
        (
            "seq/a",
            r#"{"x": 1e16, "list": [{"id": 1}, {"id": 2}], "s": "a", "on": true}"#,
        ),
        (
            "seq/b",
            r#"{"x": 2.5, "s": "b", "map": {"none": null}, "20260101": 1}"#,
        ),
    ] {
        actions::topic_create(&mut client, &session, locator, metadata)
            .await
            .unwrap();
    }

    // `list[*]` counts once for its two elements: counts are of topics, not of values
    let answer = schema(&mut client, Scope::Topic, Default::default()).await;
    assert_eq!(
        keys(&answer),
        [
            ("*", Type::Integer, 1),
            ("list", Type::Array, 1),
            ("list[*]", Type::Object, 1),
            ("list[*].id", Type::Integer, 1),
            ("map", Type::Object, 1),
            ("map.none", Type::Null, 1),
            ("on", Type::Boolean, 1),
            ("s", Type::String, 2),
            ("x", Type::Integer, 1),
            ("x", Type::Float, 1),
        ]
    );
    assert!(!answer.incomplete);

    for field in &answer.fields {
        let query = proto_query::Filter {
            topic: Some(proto_query::TopicFilter {
                user_metadata: filter::metadata([(field.path.as_str(), filter::ex())]),
                ..Default::default()
            }),
            ..Default::default()
        };
        let items = actions::query(&mut client, query).await.unwrap();
        assert!(!items.is_empty(), "query with the path {}", field.path);
    }

    let without_scope = proto_requests::MetadataSchema {
        scope: Scope::Unspecified as i32,
        filter: None,
    };
    let with_predicates = proto_requests::MetadataSchema {
        scope: Scope::Sequence as i32,
        filter: Some(proto_query::Filter {
            ontology: Some(filter::ontology_filter([("imu.x", filter::ex())])),
            ..Default::default()
        }),
    };
    for request in [without_scope, with_predicates] {
        let err = actions::metadata_schema(&mut client, request)
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }

    server.shutdown().await;
}

/// Sequence and topic filters choose which sequences or topics are counted.
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn metadata_schema_applies_sequence_and_topic_filters(pool: sqlx::Pool<db::DatabaseType>) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    // Each sequence and topic has a key with its own name, to show which ones were counted.
    // `plain` is a topic without metadata
    for (sequence, driver, topics) in [
        ("alice", "Alice", &["front_1", "front_2", "rear"][..]),
        ("bob", "Bob", &["front_3", "plain"][..]),
        ("empty", "Alice", &[][..]),
    ] {
        let metadata = format!(r#"{{"driver": "{driver}", "{sequence}": 1}}"#);
        actions::sequence_create(&mut client, sequence, &metadata)
            .await
            .unwrap();
        let (_, session) = actions::session_create(&mut client, sequence)
            .await
            .unwrap();
        for topic in topics {
            let metadata = match *topic {
                "plain" => String::new(),
                _ => format!(r#"{{"{topic}": 1}}"#),
            };
            let locator = format!("{sequence}/{topic}");
            actions::topic_create(&mut client, &session, &locator, &metadata)
                .await
                .unwrap();
        }
    }

    let driven_by = |driver| {
        Some(proto_query::SequenceFilter {
            user_metadata: filter::metadata([("driver", filter::eq(driver))]),
            ..Default::default()
        })
    };
    let front = Some(proto_query::TopicFilter {
        name: Some(filter::matches("/front*")),
        ..Default::default()
    });
    let filtering = |sequence, topic| proto_query::Filter {
        sequence,
        topic,
        ..Default::default()
    };

    // (filter, keys and counts of the sequences, keys and counts of the topics)
    let cases = [
        (
            filtering(None, None),
            vec![("alice", 1), ("bob", 1), ("driver", 3), ("empty", 1)],
            vec![("front_1", 1), ("front_2", 1), ("front_3", 1), ("rear", 1)],
        ),
        (
            filtering(driven_by("Alice"), None),
            vec![("alice", 1), ("driver", 2), ("empty", 1)],
            vec![("front_1", 1), ("front_2", 1), ("rear", 1)],
        ),
        (
            // `alice` has two matching topics and is counted once
            filtering(None, front.clone()),
            vec![("alice", 1), ("bob", 1), ("driver", 2)],
            vec![("front_1", 1), ("front_2", 1), ("front_3", 1)],
        ),
        (
            filtering(driven_by("Alice"), front),
            vec![("alice", 1), ("driver", 1)],
            vec![("front_1", 1), ("front_2", 1)],
        ),
        (filtering(driven_by("Nobody"), None), vec![], vec![]),
    ];

    for (filter, sequences, topics) in cases {
        for (scope, expected) in [(Scope::Sequence, sequences), (Scope::Topic, topics)] {
            let answer = schema(&mut client, scope, filter.clone()).await;
            let counts: Vec<(&str, u64)> = keys(&answer)
                .into_iter()
                .map(|(path, _, count)| (path, count))
                .collect();
            assert_eq!(counts, expected, "{scope:?} with {filter:?}");
        }
    }

    server.shutdown().await;
}

/// Unreadable metadata and keys over the limits are left out, and the answer says that it is
/// incomplete.
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn metadata_schema_marks_incomplete_answers(pool: sqlx::Pool<db::DatabaseType>) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    // The name prefix keeps the rows of each case apart
    let named = |glob: &str| proto_query::Filter {
        sequence: Some(proto_query::SequenceFilter {
            name: Some(filter::matches(glob)),
            ..Default::default()
        }),
        ..Default::default()
    };

    // The number is too big to be read back
    insert_sequences(&server, "bad/unreadable", r#"{"n": 1e400}"#, 1..=1).await;
    insert_sequences(&server, "bad/readable", r#"{"ok": 1}"#, 2..=2).await;

    let answer = schema(&mut client, Scope::Sequence, named("bad/*")).await;
    assert_eq!(keys(&answer), [("ok", Type::Integer, 1)]);
    assert!(answer.incomplete);

    // 10,002 shapes are two over the limit. The most common one is inserted last, and stays
    insert_sequences(&server, "many/", r#"{"k": 1}"#, 1..=10_001).await;
    insert_sequences(&server, "many/pair_a", r#"{"pair": true}"#, -1..=-1).await;
    insert_sequences(&server, "many/pair_b", r#"{"pair": true}"#, -1..=-1).await;

    let answer = schema(&mut client, Scope::Sequence, named("many/*")).await;
    assert_eq!(
        keys(&answer),
        [("k", Type::Integer, 9999), ("pair", Type::Boolean, 2)]
    );
    assert!(answer.incomplete);

    // 10,001 keys are one over the limit. `other` sorts last, but it is the most common and stays
    let wide: serde_json::Map<String, Value> = (0..10_000)
        .map(|i| (format!("key_{i}"), json!(1)))
        .collect();
    insert_sequences(&server, "wide/a", &Value::Object(wide).to_string(), 1..=1).await;
    insert_sequences(&server, "wide/b", r#"{"other": 1}"#, 2..=2).await;
    insert_sequences(&server, "wide/c", r#"{"other": 1}"#, 2..=2).await;

    let answer = schema(&mut client, Scope::Sequence, named("wide/*")).await;
    assert_eq!(answer.fields.len(), 10_000);
    assert_eq!(keys(&answer).last(), Some(&("other", Type::Integer, 2)));
    assert!(answer.incomplete);

    server.shutdown().await;
}
