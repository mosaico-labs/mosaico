//! The hash of the metadata shape is computed in two places: in SQL by the migration, for the
//! rows that already exist, and in Rust for the new ones. If the two disagreed, the same
//! metadata would have two hashes, so this test compares them.

use mosaicod_core::types;
use mosaicod_marshal as marshal;
use serde_json::{Value, json};
use sqlx::Pool;

use crate::{DatabaseType, core::testing, sequence_create, session_create, topic_create};

/// Documents on which the SQL and the Rust code could disagree.
fn documents() -> Vec<Option<Value>> {
    vec![
        // No metadata at all, which has no hash, and metadata that is a JSON null, which has one
        None,
        Some(json!(null)),
        // An array as the root, then every type, nested
        Some(json!(["x"])),
        Some(json!({"a": [[1, 2.5], {"b": null}], "c": {"d": true, "e": "x"}})),
        // Floats without decimals: from 1e16 on they count as integers
        Some(json!({"x": 20.0})),
        Some(json!({"x": 1e15})),
        Some(json!({"x": 1e16})),
        // Keys that are identifiers, replaced by `*`, and keys one digit too short to be one
        Some(json!({
            "6F1C2A90-3B7E-4D55-9A41-0C8F2E7B1D23": 1,
            "a3f91b77c0de451": 1,
            "a3f91b77c0de4512": 1,
            "1234567": 1,
            "12345678": 1
        })),
        // Keys that PostgreSQL and Rust sort differently, unless both compare the bytes
        Some(json!({"ab": 1, "a": {"b": 1}, "a-b": 1, "a b": 1, "Z": 1})),
        // An empty key, which must not be confused with the root
        Some(json!({"": {"a": 1}})),
        // Paths of 256 bytes, which are kept, and longer ones, which are left out. The limit
        // is in bytes: the last key has 129 characters but 258 bytes
        Some(json!({
            "x".repeat(250): {"short": 1, "longer": {"a": 1}},
            "é".repeat(129): 1
        })),
    ]
}

/// Inserts a sequence, its session and a topic, all called `name`, with the same metadata.
/// It uses plain SQL because the functions of this crate need the column that the migration adds.
async fn insert_before_migration(pool: &Pool<DatabaseType>, name: &str, metadata: &Option<Value>) {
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
    .bind(name)
    .bind(metadata)
    .execute(pool)
    .await
    .unwrap();
}

#[sqlx::test(migrations = false)]
#[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
async fn migration_and_rust_compute_the_same_hash(pool: Pool<DatabaseType>) {
    // Bring the database to the version just before the migration under test
    let before = testing::MIGRATOR
        .iter()
        .take_while(|m| m.description != "metadata shape")
        .last()
        .unwrap()
        .version;
    testing::MIGRATOR.run_to(before, &pool).await.unwrap();

    // Store each document in the old database, then migrate it: the SQL computes the hashes
    let documents = documents();
    for (i, document) in documents.iter().enumerate() {
        insert_before_migration(&pool, &format!("old_{i}"), document).await;
    }

    testing::MIGRATOR.run(&pool).await.unwrap();

    // Store each document again in the migrated database: this time Rust computes the hash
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

        // The old and the new rows must have the hash of the document
        let expected = document
            .as_ref()
            .map(|metadata| marshal::metadata_shape(metadata).hash());
        let migrated_sequence: Option<i64> =
            sqlx::query_scalar("SELECT metadata_shape FROM sequence_t WHERE locator_name = $1")
                .bind(format!("old_{i}"))
                .fetch_one(&pool)
                .await
                .unwrap();
        let migrated_topic: Option<i64> =
            sqlx::query_scalar("SELECT metadata_shape FROM topic_t WHERE locator_name = $1")
                .bind(format!("old_{i}"))
                .fetch_one(&pool)
                .await
                .unwrap();

        assert_eq!(
            migrated_sequence, expected,
            "migrated sequence {document:?}"
        );
        assert_eq!(migrated_topic, expected, "migrated topic {document:?}");
        assert_eq!(
            sequence.metadata_shape, expected,
            "new sequence {document:?}"
        );
        assert_eq!(topic.metadata_shape, expected, "new topic {document:?}");
    }
}
