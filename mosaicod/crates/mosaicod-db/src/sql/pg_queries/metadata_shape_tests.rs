use mosaicod_core::types;
use mosaicod_marshal as marshal;
use serde_json::{Value, json};
use sqlx::Pool;

use crate::{DatabaseType, core::testing, sequence_create, session_create, topic_create};

fn documents() -> Vec<Option<Value>> {
    vec![
        None,
        Some(json!(null)),
        Some(json!(["x"])),
        Some(json!({"a": [[1, 2.5], {"b": null}], "c": {"d": true, "e": "x"}})),
        Some(json!({"x": 20.0})),
        Some(json!({"x": 1e15})),
        Some(json!({"x": 1e16})),
        Some(json!({
            "6F1C2A90-3B7E-4D55-9A41-0C8F2E7B1D23": 1,
            "a3f91b77c0de451": 1,
            "a3f91b77c0de4512": 1,
            "1234567": 1,
            "12345678": 1
        })),
        Some(json!({"ab": 1, "a": {"b": 1}, "a-b": 1, "a b": 1, "Z": 1})),
        Some(json!({"": {"a": 1}})),
    ]
}

#[sqlx::test(migrations = false)]
#[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
async fn stored_hash_matches_rust(pool: Pool<DatabaseType>) {
    let before = testing::MIGRATOR
        .iter()
        .take_while(|m| m.description != "metadata shape")
        .last()
        .unwrap()
        .version;
    testing::MIGRATOR.run_to(before, &pool).await.unwrap();

    let documents = documents();
    for (i, document) in documents.iter().enumerate() {
        sqlx::query(
            "WITH sequence AS (
                INSERT INTO sequence_t
                    (sequence_uuid, locator_name, path_in_store, user_metadata, creation_unix_tstamp)
                VALUES ($1, $2, $2, $3, 0)
                RETURNING sequence_id
            ), session AS (
                INSERT INTO session_t (session_uuid, locator_name, sequence_id, creation_unix_tstamp)
                SELECT $1, $2, sequence_id, 0 FROM sequence
                RETURNING sequence_id, session_id
            )
            INSERT INTO topic_t
                (topic_uuid, locator_name, path_in_store, user_metadata, creation_unix_tstamp,
                 sequence_id, session_id, serialization_format, ontology_tag)
            SELECT $1, $2, $2, $3, 0, sequence_id, session_id, '', '' FROM session",
        )
        .bind(uuid::Uuid::new_v4())
        .bind(format!("old_{i}"))
        .bind(document)
        .execute(&pool)
        .await
        .unwrap();
    }

    testing::MIGRATOR.run(&pool).await.unwrap();

    let database = testing::Database::new(pool.clone());
    for (i, document) in documents.iter().enumerate() {
        let sequence = sequence_create(
            &mut database.connection(),
            &format!("new_{i}").parse().unwrap(),
            &types::SequencePathInStore::new(),
            document.clone(),
        )
        .await
        .unwrap();
        let session = session_create(
            &mut database.connection(),
            &types::SessionLocator::new(sequence.locator()),
        )
        .await
        .unwrap();
        let topic = topic_create(
            &mut database.connection(),
            &format!("new_{i}/topic").parse().unwrap(),
            session.uuid(),
            "",
            "",
            Some(types::TopicPathInStore::new()),
            document.clone(),
        )
        .await
        .unwrap();

        let expected = document
            .as_ref()
            .map(|metadata| marshal::metadata_shape(metadata).hash());
        let stored_sequence: Option<i64> =
            sqlx::query_scalar("SELECT metadata_shape FROM sequence_t WHERE locator_name = $1")
                .bind(format!("old_{i}"))
                .fetch_one(&pool)
                .await
                .unwrap();
        let stored_topic: Option<i64> =
            sqlx::query_scalar("SELECT metadata_shape FROM topic_t WHERE locator_name = $1")
                .bind(format!("old_{i}"))
                .fetch_one(&pool)
                .await
                .unwrap();

        assert_eq!(stored_sequence, expected, "migrated sequence {document:?}");
        assert_eq!(stored_topic, expected, "migrated topic {document:?}");
        assert_eq!(
            sequence.metadata_shape, expected,
            "new sequence {document:?}"
        );
        assert_eq!(topic.metadata_shape, expected, "new topic {document:?}");
    }
}
