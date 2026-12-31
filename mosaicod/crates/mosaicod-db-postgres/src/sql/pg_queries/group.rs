use std::collections::HashMap;

use mosaicod_core::types;

use super::*;
use crate::{Error, core::AsExec, sql::schema};

pub async fn sequences_group_from_topics(
    exe: &mut impl AsExec,
    topics: impl Iterator<Item = schema::TopicResult>,
) -> Result<(Vec<i32>, Vec<types::SequenceTopicGroup>), Error> {
    let mut topics = topics.collect::<Vec<_>>();
    if topics.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    topics.sort_unstable_by_key(|t| t.sequence_id);

    let mut seq_ids: Vec<i32> = topics.iter().map(|t| t.sequence_id).collect();
    seq_ids.dedup();

    let seq_records: HashMap<i32, String> = sequence_locators_find_by_ids(exe, &seq_ids)
        .await?
        .into_iter()
        .collect();

    if seq_ids.len() != seq_records.len() {
        return Err(Error::BadData(format!(
            "expected {} sequences, got {}",
            seq_ids.len(),
            seq_records.len()
        )));
    }

    let mut groups = Vec::with_capacity(seq_ids.len());
    for run in topics.chunk_by(|a, b| a.sequence_id == b.sequence_id) {
        let seq_id = run[0].sequence_id;
        let locator_name = &seq_records[&seq_id];

        let locator = locator_name
            .parse::<types::SequenceLocator>()
            .map_err(|_| Error::BadData(locator_name.clone()))?;

        let mut group_topics = Vec::with_capacity(run.len());
        for topic in run {
            group_topics.push((
                topic
                    .locator_name
                    .parse()
                    .map_err(|_| Error::BadData(topic.locator_name.clone()))?,
                topic.ontology_tag.clone(),
            ))
        }

        groups.push(types::SequenceTopicGroup::new(locator, group_topics));
    }

    Ok((seq_ids, groups))
}
