//! Discovery of the keys and types of the user metadata.

use std::cmp::Reverse;
use std::collections::BTreeMap;

use mosaicod_core::{error::PublicResult as Result, types};
use mosaicod_db as db;
use mosaicod_marshal as marshal;
use mosaicod_query as query;
use tracing::warn;

/// Maximum number of different shapes of metadata read to answer a request.
const MAX_SHAPES: usize = 10_000;
/// Maximum number of fields in an answer.
const MAX_FIELDS: usize = 10_000;

/// Returns the keys of the user metadata of the sequences or topics that match `filter`,
/// with their types and counts, ordered by path and type. The ontology part of the filter is
/// ignored.
///
/// The answer is marked as incomplete when some metadata can't be read, which is logged, or
/// when there are too many shapes or fields. The most common ones are kept, and among equally
/// common fields the first by path and type.
///
/// Returns an error if a filter can't be applied or the database can't be read.
pub async fn schema(
    db: &db::Database,
    scope: types::MetadataScope,
    filter: query::Filter,
) -> Result<types::MetadataSchema> {
    let (sequence_filter, topic_filter, _) = filter.into_parts();

    let mut groups = db::metadata_shape_find_groups(
        &mut db.connection(),
        scope,
        sequence_filter,
        topic_filter,
        MAX_SHAPES + 1,
    )
    .await?;

    let mut incomplete = groups.len() > MAX_SHAPES;
    groups.truncate(MAX_SHAPES);

    let mut counts: BTreeMap<(String, types::MetadataType), u64> = BTreeMap::new();
    for group in groups {
        let shape = match marshal::metadata_shape_from_text(&group.example) {
            Ok(shape) => shape,
            Err(e) => {
                warn!("skipping metadata of {scope:?} with id {}: {e}", group.id);
                incomplete = true;
                continue;
            }
        };

        for field in shape {
            *counts.entry(field).or_insert(0) += group.count;
        }
    }

    let mut fields: Vec<types::MetadataField> = counts
        .into_iter()
        .map(|((path, kind), count)| types::MetadataField { path, kind, count })
        .collect();

    if fields.len() > MAX_FIELDS {
        incomplete = true;
        fields.sort_by_key(|field| Reverse(field.count));
        fields.truncate(MAX_FIELDS);
        fields.sort_by(|a, b| (&a.path, a.kind).cmp(&(&b.path, b.kind)));
    }

    Ok(types::MetadataSchema { fields, incomplete })
}
