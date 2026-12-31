use mosaicod_core::types::{self, authorization::LocatorFilters};
use mosaicod_marshal as marshal;
use mosaicod_query as query;
use sqlx::{Row, postgres::PgRow};
use tracing::{trace, warn};

use super::{bind_locator_patterns, compile_locator_filters};
use crate::{
    Error, TopicResult,
    core::{AsExec, DatabaseType},
    sql::schema,
};

fn cast_topic_id(row: PgRow) -> Result<i32, Error> {
    Ok(row.try_get("topic_id")?)
}

/// Find a topic given its uuid.
pub async fn topic_find_by_ids(
    exe: &mut impl AsExec,
    ids: Vec<i32>,
) -> Result<Vec<TopicResult>, Error> {
    trace!("searching topics with the following ids `{:?}`", ids);
    let res = sqlx::query_as!(
        schema::TopicResult,
        "SELECT topic_t.topic_id, topic_t.sequence_id, topic_t.locator_name, topic_t.ontology_tag FROM topic_t WHERE topic_id = ANY($1)",
        &ids[..]
    )
    .fetch_all(exe.as_exec()).await?;
    Ok(res)
}

/// Find a topic given its name.
pub async fn topic_find_by_locator(
    exe: &mut impl AsExec,
    topic: &types::TopicLocator,
) -> Result<schema::TopicRecord, Error> {
    trace!("searching topic by locator name `{}`", topic);
    let res = sqlx::query_as!(
        schema::TopicRecord,
        "SELECT * FROM topic_t WHERE locator_name=$1",
        topic.to_string()
    )
    .fetch_one(exe.as_exec())
    .await?;
    Ok(res)
}

/// Finds the topics with the given locators. Locators with no topic are left out of the
/// result, which has no particular order.
pub async fn topic_find_by_locators(
    exe: &mut impl AsExec,
    topics: &[types::TopicLocator],
) -> Result<Vec<schema::TopicRecord>, Error> {
    trace!("searching {} topics by locator name", topics.len());
    let names: Vec<String> = topics.iter().map(ToString::to_string).collect();
    let res = sqlx::query_as!(
        schema::TopicRecord,
        "SELECT * FROM topic_t WHERE locator_name = ANY($1)",
        &names,
    )
    .fetch_all(exe.as_exec())
    .await?;
    Ok(res)
}

/// Find a topic given its UUID.
pub async fn topic_find_by_uuid(
    exe: &mut impl AsExec,
    uuid: &types::Uuid,
) -> Result<schema::TopicRecord, Error> {
    trace!("searching by resource UUID `{}`", uuid);
    let res = sqlx::query_as!(
        schema::TopicRecord,
        "SELECT * FROM topic_t WHERE topic_uuid=$1",
        uuid.as_ref()
    )
    .fetch_one(exe.as_exec())
    .await?;
    Ok(res)
}

/// Find a topic given its id.
pub async fn topic_find_by_id(
    exe: &mut impl AsExec,
    topic_id: i32,
) -> Result<schema::TopicRecord, Error> {
    trace!("searching topic by id `{}`", topic_id);
    let res = sqlx::query_as!(
        schema::TopicRecord,
        "SELECT * FROM topic_t WHERE topic_id=$1",
        topic_id
    )
    .fetch_one(exe.as_exec())
    .await?;
    Ok(res)
}

/// Search for a topic with the given path_in_store.
pub async fn topic_find_path_in_store(
    exe: &mut impl AsExec,
    path_in_store: &str,
) -> Result<bool, Error> {
    trace!(
        "searching if path_in_store `{}` is assigned to a topic",
        path_in_store
    );
    let found: bool = sqlx::query_scalar!(
        r#"SELECT EXISTS(SELECT 1 FROM topic_t WHERE path_in_store=$1) as "found!""#,
        path_in_store
    )
    .fetch_one(exe.as_exec())
    .await?;

    Ok(found)
}

/// Return all topics.
pub async fn topic_find_all(exe: &mut impl AsExec) -> Result<Vec<schema::TopicRecord>, Error> {
    trace!("retrieving all topics");
    Ok(
        sqlx::query_as!(schema::TopicRecord, "SELECT * FROM topic_t")
            .fetch_all(exe.as_exec())
            .await?,
    )
}

/// Deletes a topic record from the database by its id, **bypassing any lock state**.
///
/// This function requires a [`DataLossToken`](types::DataLossToken) because it permanently removes the record
/// from the database without checking whether it is locked or referenced
/// elsewhere. Improper use can lead to data inconsistency or loss.
pub async fn topic_delete(
    exe: &mut impl AsExec,
    locator: &types::TopicLocator,
    _: types::DataLossToken,
) -> Result<(), Error> {
    warn!("(data loss) deleting topic record {}", locator);
    let result = sqlx::query!(
        "DELETE FROM topic_t WHERE locator_name=$1",
        locator.to_string()
    )
    .execute(exe.as_exec())
    .await?;

    if result.rows_affected() == 0 {
        return Err(Error::NotFound);
    }

    Ok(())
}

pub async fn topic_create(
    exe: &mut impl AsExec,
    locator: &types::TopicLocator,
    session_uuid: types::Uuid,
    ontology_tag: &str,
    serialization_format: &str,
    path_in_store: Option<types::TopicPathInStore>,
    user_metadata: Option<serde_json::Value>,
) -> Result<schema::TopicRecord, Error> {
    trace!("creating a new topic {}", locator);

    let metadata_shape = user_metadata
        .as_ref()
        .map(|metadata| marshal::metadata_shape(metadata).hash());
    let res = sqlx::query_as!(
        schema::TopicRecord,
        r#"
            INSERT INTO topic_t
                (
                    topic_uuid, sequence_id, session_id, locator_name, creation_unix_tstamp,
                    serialization_format, ontology_tag, user_metadata, path_in_store, metadata_shape
                )
            SELECT $1, seq.sequence_id, sess.session_id, $2, $3, $4, $5, $6, $7, $8
            FROM sequence_t as seq JOIN session_t as sess ON sess.sequence_id = seq.sequence_id
            WHERE seq.locator_name = $9 AND sess.session_uuid = $10 AND sess.completion_unix_tstamp IS NULL
            RETURNING topic_t.*
            "#,
        uuid::Uuid::from(types::Uuid::new()),
        locator.to_string(),
        types::Timestamp::now().as_i64(),
        serialization_format,
        ontology_tag,
        user_metadata,
        path_in_store.map(|x| x.to_string()),
        metadata_shape,
        locator.sequence.to_string(),
        uuid::Uuid::from(session_uuid)
    )
    .fetch_one(exe.as_exec())
    .await?;

    Ok(res)
}

pub async fn topic_update_serialization_format(
    exe: &mut impl AsExec,
    loc: &types::TopicLocator,
    serialization_format: &str,
) -> Result<schema::TopicRecord, Error> {
    trace!(
        "updating serialization_format to `{}` for `{}`",
        serialization_format, loc
    );
    let res = sqlx::query_as!(
        schema::TopicRecord,
        r#"
            UPDATE topic_t
            SET serialization_format = $1
            WHERE locator_name = $2
            RETURNING *
    "#,
        serialization_format,
        loc.to_string()
    )
    .fetch_one(exe.as_exec())
    .await?;
    Ok(res)
}

pub async fn topic_update_ontology_tag(
    exe: &mut impl AsExec,
    loc: &types::TopicLocator,
    ontology_tag: &str,
) -> Result<schema::TopicRecord, Error> {
    trace!("updating ontology_tag to `{}` for `{}`", ontology_tag, loc);
    let res = sqlx::query_as!(
        schema::TopicRecord,
        r#"
            UPDATE topic_t
            SET ontology_tag = $1
            WHERE locator_name = $2
            RETURNING *
    "#,
        ontology_tag,
        loc.to_string(),
    )
    .fetch_one(exe.as_exec())
    .await?;

    Ok(res)
}

pub async fn topic_update_index_timestamp_range(
    exe: &mut impl AsExec,
    loc: &types::TopicLocator,
    ts_range: types::TimestampRange,
) -> Result<schema::TopicRecord, Error> {
    trace!(
        "updating index timestamp range to `{:?}` for topic `{}`",
        ts_range, loc
    );
    let res = sqlx::query_as!(
        schema::TopicRecord,
        r#"
            UPDATE topic_t
            SET start_index_timestamp = $1, end_index_timestamp = $2
            WHERE locator_name = $3
            RETURNING *
    "#,
        ts_range.start.map(i64::from),
        ts_range.end.map(i64::from),
        loc.to_string(),
    )
    .fetch_one(exe.as_exec())
    .await?;

    Ok(res)
}

pub async fn topic_update_completion_tstamp(
    exe: &mut impl AsExec,
    topic_id: i32,
    completion_ts: i64,
) -> Result<(), Error> {
    trace!(
        "updating completion timestamp to `{}` for topic `{}`",
        completion_ts, topic_id
    );
    sqlx::query!(
        r#"
            UPDATE topic_t
            SET completion_unix_tstamp = $1
            WHERE topic_id = $2
    "#,
        completion_ts,
        topic_id,
    )
    .execute(exe.as_exec())
    .await?;

    Ok(())
}

pub async fn topic_update_path_in_store_if_null(
    exe: &mut impl AsExec,
    topic_id: i32,
    path_in_store: types::TopicPathInStore,
) -> Result<bool, Error> {
    trace!(
        "updating path_in_store to `{}` for topic with id {}",
        path_in_store, topic_id
    );

    let res = sqlx::query!(
        r#"
            UPDATE topic_t
            SET path_in_store = $1
            WHERE topic_id = $2 AND path_in_store IS NULL
            "#,
        Some(String::from(path_in_store)),
        topic_id,
    )
    .execute(exe.as_exec())
    .await?;

    Ok(res.rows_affected() != 0)
}

/// Updates optimization completion timestamp and path in store for the given `topic_id`.
pub async fn topic_optimization_complete(
    exe: &mut impl AsExec,
    topic_id: i32,
    optimization_end_ts: i64,
    path_in_store: types::TopicPathInStore,
) -> Result<(), Error> {
    trace!("store optimization completed for topic `{}`", topic_id);
    sqlx::query!(
        r#"
            UPDATE topic_t
            SET optimization_end_unix_tstamp = $1, path_in_store = $2
            WHERE topic_id = $3
    "#,
        optimization_end_ts,
        Some(String::from(path_in_store)),
        topic_id,
    )
    .execute(exe.as_exec())
    .await?;

    Ok(())
}

pub async fn topic_delete_path_in_store(
    exe: &mut impl AsExec,
    topic_id: i32,
) -> Result<bool, Error> {
    trace!("removing path_in_store for topic with id {}", topic_id);
    let res = sqlx::query!(
        r#"
            UPDATE topic_t
            SET path_in_store = NULL
            WHERE topic_id = $1
    "#,
        topic_id,
    )
    .execute(exe.as_exec())
    .await?;

    Ok(res.rows_affected() != 0)
}

/// Compiles the sequence and topic conditions into SQL clauses, with their values in order.
/// The statement must name the two tables `sequence` and `topic`.
pub(super) fn compile_filters(
    sequence: Option<query::SequenceFilter>,
    topic: Option<query::TopicFilter>,
    placeholder: query::Placeholder,
) -> Result<query::CompilerResult, Error> {
    let mut qb = query::ClausesCompiler::new();

    let mut sql_fmt = super::SqlQueryCompiler::new(placeholder.clone());
    let mut json_fmt = super::JsonQueryCompiler::new(placeholder);

    if let Some(seq) = sequence {
        if let Some(op) = seq.name {
            qb = qb.expr("sequence.locator_name", op, &mut sql_fmt);
        }

        if let Some(op) = seq.created_at {
            qb = qb.expr("sequence.creation_unix_tstamp", op, &mut sql_fmt);
        }

        let fmt = json_fmt.with_field("sequence.user_metadata".into());

        for (field, op) in seq.user_metadata {
            qb = qb.expr(&field, op, fmt);
        }
    }

    if let Some(top) = topic {
        if let Some(op) = top.name {
            // Substring has a +1 for zero based indexing
            //
            // So using sequence locator '/a/b' and topic locator 'a/b/c/d'
            // the query produces '/c/d', slash included
            qb = qb.expr(
                "SUBSTRING(topic.locator_name, LENGTH(sequence.locator_name) + 1)",
                op,
                &mut sql_fmt,
            );
        }

        if let Some(op) = top.created_at {
            qb = qb.expr("topic.creation_unix_tstamp", op, &mut sql_fmt);
        }

        if let Some(op) = top.ontology_tag {
            qb = qb.expr("topic.ontology_tag", op, &mut sql_fmt);
        }

        if let Some(op) = top.serialization_format {
            qb = qb.expr("topic.serialization_format", op, &mut sql_fmt);
        }

        let fmt = json_fmt.with_field("topic.user_metadata".into());

        for (field, op) in top.user_metadata {
            qb = qb.expr(&field, op, fmt);
        }
    }

    Ok(qb.compile()?)
}

/// Binds the values of compiled clauses to a statement, in order.
pub(super) fn bind_filter_values<'q>(
    mut statement: sqlx::query::Query<'q, DatabaseType, sqlx::postgres::PgArguments>,
    values: Vec<query::Value>,
) -> Result<sqlx::query::Query<'q, DatabaseType, sqlx::postgres::PgArguments>, Error> {
    for v in values.into_iter() {
        match v {
            query::Value::Integer(v) => statement = statement.bind(v),
            query::Value::Float(v) => statement = statement.bind(v),
            query::Value::Text(v) => statement = statement.bind(v),
            query::Value::Boolean(v) => statement = statement.bind(v),
            query::Value::IntegerArray(_)
            | query::Value::FloatArray(_)
            | query::Value::TextArray(_)
            | query::Value::BooleanArray(_) => {
                return Err(query::Error::DeserializationError(
                    "array values are not supported in sequence and topic filters".to_owned(),
                )
                .into());
            }
        }
    }

    Ok(statement)
}

/// Returns the ids of the topics matching the sequence and topic filters of a query, among
/// those whose locators pass `locator_filters`.
///
/// `ontology_tag` keeps only the topics with that ontology tag, and `on_sequences` only the
/// topics of those sequences. A query without any condition returns every topic that passes
/// `locator_filters`.
///
/// # Errors
///
/// Returns [`Error::QueryError`] if a condition cannot be turned into SQL, for example one
/// comparing with an array value, and an error if the query fails.
pub async fn topic_from_query_filter(
    exe: &mut impl AsExec,
    filter_seq: Option<query::SequenceFilter>,
    filter_top: Option<query::TopicFilter>,
    ontology_tag: Option<&str>,
    on_sequences: Option<&[i32]>,
    locator_filters: &LocatorFilters,
) -> Result<Vec<i32>, Error> {
    if locator_filters.denies_all() {
        return Ok(Vec::new());
    }

    let select = r#"
        SELECT topic.topic_id
        FROM topic_t topic
        INNER JOIN sequence_t sequence
            ON topic.sequence_id = sequence.sequence_id
    "#;

    // The placeholder counter is shared: the clauses added below continue its numbering
    let mut placeholder = query::Placeholder::new();
    let qr = compile_filters(filter_seq, filter_top, placeholder.clone())?;

    let mut clauses = qr.clauses;
    if ontology_tag.is_some() {
        let p = placeholder.consume();
        clauses.push(format!("topic.ontology_tag = ${p}"));
    }
    if on_sequences.is_some() {
        let p = placeholder.consume();
        clauses.push(format!("topic.sequence_id = ANY(${p})"));
    }

    let Some(sequences) = compile_locator_filters(
        "sequence.locator_name",
        locator_filters.sequences(),
        placeholder.clone(),
    ) else {
        return Ok(Vec::new());
    };
    let Some(topics) =
        compile_locator_filters("topic.locator_name", locator_filters.topics(), placeholder)
    else {
        return Ok(Vec::new());
    };
    clauses.extend_from_slice(&sequences.clauses);
    clauses.extend_from_slice(&topics.clauses);

    let query = if clauses.is_empty() {
        select.to_owned()
    } else {
        format!("{select} WHERE {}", clauses.join(" AND "))
    };

    trace!("query values: {:?}", qr.values);
    trace!("generated SQL query: {}", query);

    // Do not cache the prepared statement: sqlx caches statements by query text, and
    // the same text is built for operands of different types (e.g. `3` and `3.5`).
    // A cached statement keeps the parameter types of its first execution, so an
    // operand of another type would be silently misread (an integer decoded as a float).
    //
    // SAFETY (SQL): the only user input in `query` is the `user_metadata` keys,
    // which `valid_key` of `query_rs` in the `mosaicod-marshal` crate restricts
    // to a safe set of characters. All values are bound as parameters.
    let mut r = bind_filter_values(
        sqlx::query(sqlx::AssertSqlSafe(query)).persistent(false),
        qr.values,
    )?;

    // Bound in the same order as their placeholders were consumed
    if let Some(tag) = ontology_tag {
        r = r.bind(tag.to_owned());
    }
    if let Some(seq_ids) = on_sequences {
        r = r.bind(seq_ids);
    }
    let r = bind_locator_patterns(bind_locator_patterns(r, sequences), topics);

    let r = r.map(cast_topic_id).fetch_all(exe.as_exec()).await?;
    trace!("query returned {} results", r.len());
    r.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use mosaicod_core::types::{
        MetadataBlob,
        authorization::{FilterScope, LocatorFilter},
    };
    use mosaicod_marshal as marshal;
    use sqlx::Pool;

    use super::*;
    use crate::core::{DatabaseType, testing};
    use crate::{sequence_create, session_create};

    async fn topic_record_from_query_filter(
        cx: &mut impl AsExec,
        filter_seq: Option<query::SequenceFilter>,
        filter_top: Option<query::TopicFilter>,
    ) -> Result<Vec<schema::TopicRecord>, Error> {
        topic_records_passing(cx, filter_seq, filter_top, &LocatorFilters::default()).await
    }

    /// Returns the topics matching the filters among those passing `locator_filters`, sorted by
    /// id.
    async fn topic_records_passing(
        cx: &mut impl AsExec,
        filter_seq: Option<query::SequenceFilter>,
        filter_top: Option<query::TopicFilter>,
        locator_filters: &LocatorFilters,
    ) -> Result<Vec<schema::TopicRecord>, Error> {
        let mut ids: Vec<i32> =
            topic_from_query_filter(cx, filter_seq, filter_top, None, None, locator_filters)
                .await?;
        ids.sort_unstable();

        let mut topics = Vec::with_capacity(ids.len());
        for id in ids {
            topics.push(topic_find_by_id(cx, id).await?);
        }
        Ok(topics)
    }

    async fn setup_fake_db(database: crate::Database) {
        let mut cx = database.connection();

        let metadata = marshal::JsonMetadataBlob::try_from_str(
            r#"{"key1": ["value", "value2", "val3"], "key3": { "key4": "value1" }, "key4": "value2", "key5": 200 }"#,
        )
            .unwrap();

        let sequence_record = sequence_create(
            &mut cx,
            &"my_sequence".parse().unwrap(),
            &types::SequencePathInStore::new(),
            Some(metadata.into()),
        )
        .await
        .unwrap();

        let session_record = session_create(
            &mut cx,
            &types::SessionLocator::new(sequence_record.locator()),
        )
        .await
        .unwrap();

        let metadata = marshal::JsonMetadataBlob::try_from_str(
            r#"{"key1": "value1", "key2": 100, "key3": { "key4": "value2", "key5": 100 }}"#,
        )
        .unwrap();

        topic_create(
            &mut database.connection(),
            &"my_sequence/topic".parse().unwrap(),
            session_record.uuid(),
            "",
            "",
            Some(types::TopicPathInStore::new()),
            Some(metadata.into()),
        )
        .await
        .unwrap();

        let metadata = marshal::JsonMetadataBlob::try_from_str(
            r#"{"key1": "value1", "key3": { "key4": "value2" }, "key4": "value2", "key5": 100, "key6": true }"#,
        )
            .unwrap();

        topic_create(
            &mut database.connection(),
            &"my_sequence/topic2".parse().unwrap(),
            session_record.uuid(),
            "",
            "",
            Some(types::TopicPathInStore::new()),
            Some(metadata.into()),
        )
        .await
        .unwrap();

        // Create second sequence.
        let metadata = marshal::JsonMetadataBlob::try_from_str(
            r#"{"key1": ["value", "val", "val2"], "key3": { "key4": "value1", "key8": true }, "key4": "value2", "key5": 100 }"#,
        )
            .unwrap();

        let sequence2_record = sequence_create(
            &mut cx,
            &"my_sequence2".parse().unwrap(),
            &types::SequencePathInStore::new(),
            Some(metadata.into()),
        )
        .await
        .unwrap();

        let session2_record = session_create(
            &mut cx,
            &types::SessionLocator::new(sequence2_record.locator()),
        )
        .await
        .unwrap();

        let metadata = marshal::JsonMetadataBlob::try_from_str(
            r#"{"key1": "value1", "key2": [ {"key1": 4, "key6": 5}, {"key3": false, "key4": "value"} ], "key3": { "key4": "value2", "key5": { "key6": "value6", "key7": [ 1, 3, 6 ], "key1": "value1" } }, "key4": "value2", "key6": 1 }"#,
        )
            .unwrap();

        topic_create(
            &mut database.connection(),
            &"my_sequence2/topic".parse().unwrap(),
            session2_record.uuid(),
            "",
            "",
            Some(types::TopicPathInStore::new()),
            Some(metadata.into()),
        )
        .await
        .unwrap();
    }

    fn sequence_filter(
        name: Option<query::Op<query::Text>>,
        key: &str,
        op: query::Op<query::Value>,
    ) -> query::Filter {
        query::Filter {
            sequence: Some(query::SequenceFilter {
                name,
                created_at: None,
                user_metadata: HashMap::from([(key.to_owned(), op)]),
            }),
            ..Default::default()
        }
    }

    fn topic_filter(
        name: Option<query::Op<query::Text>>,
        key: &str,
        op: query::Op<query::Value>,
    ) -> query::Filter {
        query::Filter {
            topic: Some(query::TopicFilter {
                name,
                user_metadata: HashMap::from([(key.to_owned(), op)]),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_topic_from_query_filter_match_regex(pool: Pool<DatabaseType>) {
        let database = testing::Database::new(pool);

        setup_fake_db(database.clone()).await;

        let mut cx = database.connection();

        // This returns a match because of the default json path LAX mode (no need for [*]).
        let filter = sequence_filter(
            Some(query::Op::Eq("my_sequence".into())),
            "key1",
            query::Op::Match(query::Value::Text("value2".into())),
        );
        let res = topic_record_from_query_filter(&mut cx, filter.sequence, filter.topic)
            .await
            .unwrap();

        assert_eq!(res.len(), 2);
        assert_eq!(res[0].locator_name, "my_sequence/topic");
        assert_eq!(res[1].locator_name, "my_sequence/topic2");

        let filter = sequence_filter(
            Some(query::Op::Eq("my_sequence".into())),
            "key1",
            query::Op::Match(query::Value::Text("value, value2".into())),
        );
        let res = topic_record_from_query_filter(&mut cx, filter.sequence, filter.topic)
            .await
            .unwrap();
        assert!(res.is_empty());

        // Test single * to match anything....
        let filter = sequence_filter(
            None,
            "key4",
            query::Op::Match(query::Value::Text("*".into())),
        );
        let res = topic_record_from_query_filter(&mut cx, filter.sequence, filter.topic)
            .await
            .unwrap();
        assert_eq!(res.len(), 3);
        assert_eq!(res[0].locator_name, "my_sequence/topic");
        assert_eq!(res[1].locator_name, "my_sequence/topic2");
        assert_eq!(res[2].locator_name, "my_sequence2/topic");
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_topic_from_query_filter_match_regex_special_characters(pool: Pool<DatabaseType>) {
        let database = testing::Database::new(pool);
        let mut cx = database.connection();

        let sequence = sequence_create(
            &mut cx,
            &"special".parse().unwrap(),
            &types::SequencePathInStore::new(),
            None,
        )
        .await
        .unwrap();
        let session = session_create(&mut cx, &types::SessionLocator::new(sequence.locator()))
            .await
            .unwrap();

        // Each topic stores one value under `name`.
        let values = [
            ("dot", r#""v1.0""#),
            ("any", r#""v1x0""#),
            ("plus", r#""a+""#),
            ("double", r#""aa""#),
            ("backslash", r#""a\\b""#),
            ("quote", r#""say \"hi\"""#),
        ];
        for (topic, value) in values {
            let metadata =
                marshal::JsonMetadataBlob::try_from_str(&format!(r#"{{"name": {value}}}"#))
                    .unwrap();
            topic_create(
                &mut cx,
                &format!("special/{topic}").parse().unwrap(),
                session.uuid(),
                "",
                "",
                Some(types::TopicPathInStore::new()),
                Some(metadata.into()),
            )
            .await
            .unwrap();
        }

        // The characters a regular expression or a JSONPath string treats specially match
        // themselves only.
        for (pattern, expected) in [
            ("v1.0", "special/dot"),
            ("a+", "special/plus"),
            (r"a\b", "special/backslash"),
            (r#"say "hi""#, "special/quote"),
        ] {
            let filter = topic_filter(
                None,
                "name",
                query::Op::Match(query::Value::Text(pattern.into())),
            );
            let res = topic_record_from_query_filter(&mut cx, filter.sequence, filter.topic)
                .await
                .unwrap();
            let found: Vec<_> = res.iter().map(|r| r.locator_name.as_str()).collect();
            assert_eq!(found, [expected], "pattern {pattern}");
        }
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_topic_from_query_filter_match_character_class(pool: Pool<DatabaseType>) {
        let database = testing::Database::new(pool);
        let mut cx = database.connection();

        let sequence = sequence_create(
            &mut cx,
            &"classes".parse().unwrap(),
            &types::SequencePathInStore::new(),
            None,
        )
        .await
        .unwrap();
        let session = session_create(&mut cx, &types::SessionLocator::new(sequence.locator()))
            .await
            .unwrap();

        // Topic names can't hold these characters, so each topic stores its value in its
        // user metadata, under `name`.
        let values = ["a[b", "a]b", "a~b", r"a\b", "a-b", "a^b", "axb", "a5b"];
        for (i, value) in values.iter().enumerate() {
            let metadata = marshal::JsonMetadataBlob::try_from_str(
                &serde_json::json!({ "name": value }).to_string(),
            )
            .unwrap();
            topic_create(
                &mut cx,
                &format!("classes/t{i}").parse().unwrap(),
                session.uuid(),
                "",
                "",
                Some(types::TopicPathInStore::new()),
                Some(metadata.into()),
            )
            .await
            .unwrap();
        }
        let locator_of = |value: &str| {
            let i = values.iter().position(|v| *v == value).unwrap();
            format!("classes/t{i}")
        };

        // The characters the regex engines treat specially inside a class are literal, and
        // a leading `^` negates the class.
        for (class, expected) in [
            (r"[][~\-]", ["a-b", "a[b", r"a\b", "a]b", "a~b"]),
            ("[^]^0-9]", ["a-b", "a[b", r"a\b", "a~b", "axb"]),
        ] {
            let filter = topic_filter(
                None,
                "name",
                query::Op::Match(query::Value::Text(format!("a{class}b"))),
            );
            let res = topic_record_from_query_filter(&mut cx, filter.sequence, filter.topic)
                .await
                .unwrap();
            let mut found: Vec<_> = res.iter().map(|r| r.locator_name.clone()).collect();
            found.sort_unstable();
            let mut expected = expected.map(locator_of);
            expected.sort_unstable();
            assert_eq!(found, expected, "class {class}");
        }
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_topic_from_query_filter_match_newline(pool: Pool<DatabaseType>) {
        let database = testing::Database::new(pool);
        let mut cx = database.connection();

        let sequence = sequence_create(
            &mut cx,
            &"lines".parse().unwrap(),
            &types::SequencePathInStore::new(),
            None,
        )
        .await
        .unwrap();
        let session = session_create(&mut cx, &types::SessionLocator::new(sequence.locator()))
            .await
            .unwrap();
        let metadata = marshal::JsonMetadataBlob::try_from_str(
            &serde_json::json!({ "notes": "line 1\nline 2" }).to_string(),
        )
        .unwrap();
        topic_create(
            &mut cx,
            &"lines/notes".parse().unwrap(),
            session.uuid(),
            "",
            "",
            Some(types::TopicPathInStore::new()),
            Some(metadata.into()),
        )
        .await
        .unwrap();

        for (pattern, matches) in [
            ("line 1*line 2", true),
            ("line 1?line 2", true),
            ("line 1[^x]line 2", true),
            ("line 1\nline 2", true),
            ("line 1#line 2", false),
        ] {
            let filter = topic_filter(
                None,
                "notes",
                query::Op::Match(query::Value::Text(pattern.to_owned())),
            )
            .topic;
            let res = topic_record_from_query_filter(&mut cx, None, filter)
                .await
                .unwrap();
            assert_eq!(res.len(), usize::from(matches), "pattern {pattern:?}");
        }
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_topic_from_query_filter_with_glob_pattern(pool: Pool<DatabaseType>) {
        let database = testing::Database::new(pool);

        setup_fake_db(database.clone()).await;

        let mut cx = database.connection();

        // Search for "key6" at third level existence inside topics' user metadata.
        let filter = topic_filter(
            Some(query::Op::Match("/topic*".into())),
            "*.*.key6",
            query::Op::Ex,
        );
        let res = topic_record_from_query_filter(&mut cx, filter.sequence, filter.topic)
            .await
            .unwrap();

        assert_eq!(res.len(), 1);
        assert_eq!(res[0].locator_name, "my_sequence2/topic");

        // Search for "key5" with value 100 at second level inside topics' user metadata.
        let filter = topic_filter(
            Some(query::Op::Match("/topic*".into())),
            "*.key5",
            query::Op::Eq(query::Value::Integer(100)),
        );
        let res = topic_record_from_query_filter(&mut cx, filter.sequence, filter.topic)
            .await
            .unwrap();

        assert_eq!(res.len(), 1);
        assert_eq!(res[0].locator_name, "my_sequence/topic");

        // Search for list element with "value2" inside sequence's user metadata.
        let filter = sequence_filter(
            Some(query::Op::Match("my_sequence*".into())),
            "key1[*]",
            query::Op::Eq(query::Value::Text("value2".into())),
        );
        let res = topic_record_from_query_filter(&mut cx, filter.sequence, filter.topic)
            .await
            .unwrap();

        assert_eq!(res.len(), 2);
        assert_eq!(res[0].locator_name, "my_sequence/topic");
        assert_eq!(res[1].locator_name, "my_sequence/topic2");

        // Search for "key8" as list item inside sequence's user metadata. This works beacuse Postgres uses LAX mode by default.
        let filter = sequence_filter(
            Some(query::Op::Match("my_sequence*".into())),
            "*[*].key8",
            query::Op::Eq(query::Value::Boolean(true)),
        );
        let res = topic_record_from_query_filter(&mut cx, filter.sequence, filter.topic)
            .await
            .unwrap();

        assert_eq!(res.len(), 1);
        assert_eq!(res[0].locator_name, "my_sequence2/topic");

        // Search for any key with value in [1, 100, 200] at first level inside topics' user metadata.
        let filter = topic_filter(
            Some(query::Op::Match("/topic*".into())),
            "*",
            query::Op::In(vec![
                query::Value::Integer(1),
                query::Value::Integer(100),
                query::Value::Integer(200),
            ]),
        );
        let res = topic_record_from_query_filter(&mut cx, filter.sequence, filter.topic)
            .await
            .unwrap();

        assert_eq!(res.len(), 3);
        assert_eq!(res[0].locator_name, "my_sequence/topic");
        assert_eq!(res[1].locator_name, "my_sequence/topic2");
        assert_eq!(res[2].locator_name, "my_sequence2/topic");
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_topic_from_query_filter_with_recursive_glob_pattern(pool: Pool<DatabaseType>) {
        let database = testing::Database::new(pool);

        setup_fake_db(database.clone()).await;

        let mut cx = database.connection();

        // Search for "key5" at every level inside topics' user metadata.
        let filter = topic_filter(
            Some(query::Op::Match("/topic*".into())),
            "**.key5",
            query::Op::Eq(query::Value::Integer(100)),
        );
        let res = topic_record_from_query_filter(&mut cx, filter.sequence, filter.topic)
            .await
            .unwrap();

        assert_eq!(res.len(), 2);
        assert_eq!(res[0].locator_name, "my_sequence/topic");
        assert_eq!(res[1].locator_name, "my_sequence/topic2");

        // Search for "key6" inside an array in topics' metadata. This returns 2 results because Postgres operates in LAX mode by default.
        let filter = topic_filter(
            Some(query::Op::Match("/topic*".into())),
            "**[*].key6",
            query::Op::Ex,
        );
        let res = topic_record_from_query_filter(&mut cx, filter.sequence, filter.topic)
            .await
            .unwrap();

        assert_eq!(res.len(), 2);
        assert_eq!(res[0].locator_name, "my_sequence/topic2");
        assert_eq!(res[1].locator_name, "my_sequence2/topic");

        // Search for any key with value in [1, 100, 200] at any level inside topics' user metadata.
        let filter = topic_filter(
            Some(query::Op::Match("/topic*".into())),
            "**",
            query::Op::In(vec![
                query::Value::Text("value5".into()),
                query::Value::Text("value6".into()),
                query::Value::Boolean(true),
            ]),
        );
        let res = topic_record_from_query_filter(&mut cx, filter.sequence, filter.topic)
            .await
            .unwrap();

        assert_eq!(res.len(), 2);
        assert_eq!(res[0].locator_name, "my_sequence/topic2");
        assert_eq!(res[1].locator_name, "my_sequence2/topic");

        // Search for any key with value in [1, 100, 200] at any level inside topics' user metadata.
        let filter = topic_filter(
            Some(query::Op::Match("/topic*".into())),
            "**[*]",
            query::Op::Eq(query::Value::Boolean(false)),
        );
        let res = topic_record_from_query_filter(&mut cx, filter.sequence, filter.topic)
            .await
            .unwrap();

        assert_eq!(res.len(), 1);
        assert_eq!(res[0].locator_name, "my_sequence2/topic");
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_filter_rejects_arrays(pool: Pool<DatabaseType>) {
        let database = testing::Database::new(pool);
        let mut cx = database.connection();

        let array = query::Value::TextArray(vec!["a".into(), "b".into()]);
        for filter in [
            topic_filter(None, "key1", query::Op::Eq(array.clone())),
            sequence_filter(None, "key1", query::Op::Neq(array)),
        ] {
            let res = topic_record_from_query_filter(&mut cx, filter.sequence, filter.topic).await;
            assert!(matches!(
                res,
                Err(Error::QueryError(query::Error::DeserializationError(_)))
            ));
        }
    }

    /// Returns the sorted locators of the topics matching `filter` among those passing
    /// `locator_filters`.
    async fn find_filtered(
        cx: &mut impl AsExec,
        filter: query::Filter,
        locator_filters: LocatorFilters,
    ) -> Vec<String> {
        let mut names: Vec<String> =
            topic_records_passing(cx, filter.sequence, filter.topic, &locator_filters)
                .await
                .unwrap()
                .into_iter()
                .map(|topic| topic.locator_name)
                .collect();
        names.sort();
        names
    }

    fn patterns(allow: &[&str], deny: &[&str]) -> LocatorFilter {
        LocatorFilter::patterns(
            allow.iter().map(|p| p.parse().unwrap()).collect(),
            deny.iter().map(|p| p.parse().unwrap()).collect(),
        )
    }

    fn sequence_named(name: &str) -> query::Filter {
        query::Filter {
            sequence: Some(query::SequenceFilter {
                name: Some(query::Op::Eq(name.into())),
                created_at: None,
                user_metadata: HashMap::new(),
            }),
            ..Default::default()
        }
    }

    /// The locator filters restrict the topics matched by the conditions of the query, on the
    /// sequence and on the topic locators.
    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_topic_from_query_filter_with_locator_filters(pool: Pool<DatabaseType>) {
        let database = testing::Database::new(pool);
        setup_fake_db(database.clone()).await;
        let mut cx = database.connection();

        let topics = LocatorFilters::from_iter([
            (FilterScope::Topic, LocatorFilter::allow_all()),
            (FilterScope::TopicMetadata, patterns(&["*"], &["*/topic2"])),
        ]);
        assert_eq!(
            find_filtered(&mut cx, sequence_named("my_sequence"), topics).await,
            vec!["my_sequence/topic"]
        );

        let sequences =
            LocatorFilters::from_iter([(FilterScope::Sequence, patterns(&["my_sequence2"], &[]))]);
        assert_eq!(
            find_filtered(&mut cx, sequence_named("my_sequence"), sequences).await,
            Vec::<String>::new()
        );
    }

    /// Without conditions, a search returns every topic passing the locator filters.
    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_topic_from_query_filter_without_conditions(pool: Pool<DatabaseType>) {
        let database = testing::Database::new(pool);
        setup_fake_db(database.clone()).await;
        let mut cx = database.connection();

        let sequences =
            LocatorFilters::from_iter([(FilterScope::Sequence, patterns(&["my_sequence"], &[]))]);
        assert_eq!(
            find_filtered(&mut cx, query::Filter::default(), sequences).await,
            vec!["my_sequence/topic", "my_sequence/topic2"]
        );

        assert_eq!(
            find_filtered(&mut cx, query::Filter::default(), LocatorFilters::default()).await,
            vec![
                "my_sequence/topic",
                "my_sequence/topic2",
                "my_sequence2/topic"
            ]
        );
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_topic_from_query_filter_with_deny_all(pool: Pool<DatabaseType>) {
        let database = testing::Database::new(pool);
        setup_fake_db(database.clone()).await;
        let mut cx = database.connection();

        let deny_all = LocatorFilters::from_iter([(FilterScope::Topic, LocatorFilter::deny_all())]);
        assert_eq!(
            find_filtered(&mut cx, sequence_named("my_sequence"), deny_all).await,
            Vec::<String>::new()
        );
    }
}
