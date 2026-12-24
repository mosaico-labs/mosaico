use futures::{Stream, StreamExt};
use mosaicod_core::types;
use mosaicod_query as query;
use sqlx::Row;
use tracing::trace;

use super::{bind_filter_values, compile_filters};
use crate::{Error, core::AsExec};

/// The rows whose user metadata has the same shape.
#[derive(Debug)]
pub struct MetadataShapeGroup {
    /// The id of one row of the group.
    pub id: i32,
    /// The number of rows of the group.
    pub count: u64,
    /// The user metadata of the row `id`, as JSON text.
    pub example: String,
}

/// Groups the sequences or topics that match the filters by the shape of their user metadata,
/// returning at most `limit` groups, the ones with the most rows first.
///
/// Rows without user metadata are left out. Without filters, every row matches. A row deleted
/// concurrently can't leave a group without its example.
///
/// The groups are read one at a time, because the examples can be large.
///
/// # Errors
///
/// Returns an error if a filter can't be applied. The stream gives an error if the database
/// can't be read.
pub fn metadata_shape_find_groups(
    exe: &mut impl AsExec,
    scope: types::MetadataScope,
    filter_seq: Option<query::SequenceFilter>,
    filter_top: Option<query::TopicFilter>,
    limit: usize,
) -> Result<impl Stream<Item = Result<MetadataShapeGroup, Error>>, Error> {
    let placeholder = query::Placeholder::new();
    let sequence = compile_filters(filter_seq, None, placeholder.clone())?;
    let topic = compile_filters(None, filter_top, placeholder)?;

    let mut clauses = sequence.clauses;
    let (alias, from) = match scope {
        types::MetadataScope::Sequence => {
            if !topic.is_unfiltered() {
                clauses.push(format!(
                    "EXISTS (SELECT 1 FROM topic_t topic \
                     WHERE topic.sequence_id = sequence.sequence_id AND {})",
                    topic.clauses.join(" AND ")
                ));
            }
            ("sequence", "sequence_t sequence")
        }
        types::MetadataScope::Topic => {
            clauses.extend(topic.clauses);
            let from = if clauses.is_empty() {
                "topic_t topic"
            } else {
                "topic_t topic INNER JOIN sequence_t sequence \
                 ON topic.sequence_id = sequence.sequence_id"
            };
            ("topic", from)
        }
    };

    clauses.push(format!("{alias}.metadata_shape IS NOT NULL"));

    let sql = format!(
        "SELECT g.id, g.n, t.user_metadata::text AS user_metadata
         FROM (SELECT min({alias}.{alias}_id) AS id, count(*) AS n
               FROM {from}
               WHERE {}
               GROUP BY {alias}.metadata_shape
               ORDER BY n DESC, id
               LIMIT {limit}) g
         JOIN {alias}_t t ON t.{alias}_id = g.id
         ORDER BY g.n DESC, g.id",
        clauses.join(" AND ")
    );

    trace!("query values: {:?} {:?}", sequence.values, topic.values);
    trace!("generated SQL query: {}", sql);

    // Do not cache the prepared statement, for the reason explained in `topic_from_query_filter`.
    //
    // SAFETY (SQL): the only user input in `sql` is the `user_metadata` keys, which
    // `valid_key` of `query_rs` in the `mosaicod-marshal` crate restricts to a safe set of
    // characters. All values are bound as parameters.
    let statement = sqlx::query(sqlx::AssertSqlSafe(sql)).persistent(false);
    let statement = bind_filter_values(statement, sequence.values)?;
    let statement = bind_filter_values(statement, topic.values)?;

    Ok(statement.fetch(exe.as_exec()).map(|row| {
        let row = row?;
        Ok(MetadataShapeGroup {
            id: row.try_get("id")?,
            count: row.try_get::<i64, _>("n")? as u64,
            example: row.try_get("user_metadata")?,
        })
    }))
}
