use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures::{StreamExt, TryStreamExt, stream};
use prost::Message as _;

use crate::comm::action::ActionKind;
use crate::comm::connection::Connection;
use crate::comm::proto;
use crate::error::{Error, ErrorKind, Result};
use crate::read::topic::{INFO_CALLS, finalized};
use crate::time::{Timestamp, TimestampRange};

use super::check::parse_field;
use super::filter::{
    CatalogKey, Condition, Entry, Query, QueryExpression, QuerySequence, QueryTopic,
};
use super::lower::cluster_filter;

const CLUSTER_CALLS: usize = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct TopicCluster {
    pub id: u64,
    pub first_timestamp_ns: Timestamp,
    pub last_timestamp_ns: Timestamp,
}

impl TopicCluster {
    pub fn range(&self) -> TimestampRange {
        let end = self
            .last_timestamp_ns
            .as_ns()
            .checked_add(1)
            .map(Timestamp::from_ns);
        TimestampRange::new(Some(self.first_timestamp_ns), end)
    }

    fn decode(body: &[u8], action: ActionKind) -> Result<Self> {
        let message = proto::responses::TopicFilterClusterize::decode(body).map_err(|e| {
            Error::new(ErrorKind::Protocol, format!("invalid '{action}' response")).with_source(e)
        })?;
        let range = message.ts.ok_or_else(|| {
            Error::new(
                ErrorKind::Protocol,
                format!("'{action}' response without a time range"),
            )
        })?;
        let first = range.start_ns.unwrap_or(i64::MIN);
        let last = range.end_ns.unwrap_or(i64::MAX);
        if first > last {
            return Err(Error::new(
                ErrorKind::Protocol,
                format!(
                    "'{action}' response with cluster {} ending at {last}, before its start {first}",
                    message.id
                ),
            ));
        }
        Ok(Self {
            id: message.id,
            first_timestamp_ns: Timestamp::from_ns(first),
            last_timestamp_ns: Timestamp::from_ns(last),
        })
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ClusterOptions {
    pub clustering_dt_ns: u64,
    pub clustering_map: HashMap<String, u64>,
}

impl ClusterOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn clustering_dt_ns(mut self, dt_ns: u64) -> Self {
        self.clustering_dt_ns = dt_ns;
        self
    }

    pub fn clustering_dt_ns_for(mut self, ontology_tag: impl Into<String>, dt_ns: u64) -> Self {
        self.clustering_map.insert(ontology_tag.into(), dt_ns);
        self
    }

    fn dt_for(&self, ontology_tag: &str) -> u64 {
        dt_for(&self.clustering_map, self.clustering_dt_ns, ontology_tag)
    }
}

fn dt_for(map: &HashMap<String, u64>, fallback: u64, ontology_tag: &str) -> u64 {
    map.get(ontology_tag).copied().unwrap_or(fallback)
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct IntersectOptions {
    pub intersect_dt_ns: u64,
    pub clustering_dt_ns: u64,
    pub clustering_map: HashMap<String, u64>,
}

impl IntersectOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn intersect_dt_ns(mut self, dt_ns: u64) -> Self {
        self.intersect_dt_ns = dt_ns;
        self
    }

    pub fn clustering_dt_ns(mut self, dt_ns: u64) -> Self {
        self.clustering_dt_ns = dt_ns;
        self
    }

    pub fn clustering_dt_ns_for(mut self, ontology_tag: impl Into<String>, dt_ns: u64) -> Self {
        self.clustering_map.insert(ontology_tag.into(), dt_ns);
        self
    }

    fn dt_for(&self, ontology_tag: &str) -> u64 {
        dt_for(&self.clustering_map, self.clustering_dt_ns, ontology_tag)
    }
}

#[derive(Clone, Default, PartialEq)]
pub struct QueryResponse {
    items: Vec<QueryResponseItem>,
}

impl QueryResponse {
    pub(crate) async fn run(connection: &Connection, query: &Query) -> Result<Self> {
        connection.ensure_open()?;
        let Some(body) = query.encode()? else {
            return Ok(Self::default());
        };
        let expressions: Arc<[QueryExpression]> = query
            .ontology
            .as_ref()
            .map_or_else(Vec::new, |part| part.expressions.clone())
            .into();
        let bodies = connection
            .long_stream()
            .do_action_each(ActionKind::Query, body, |body| {
                let message = proto::responses::Query::decode(body).map_err(|e| {
                    Error::new(ErrorKind::Protocol, "invalid 'query' response").with_source(e)
                })?;
                message
                    .items
                    .into_iter()
                    .map(|item| QueryResponseItem::from_proto(item, connection, &expressions))
                    .collect::<Result<Vec<_>>>()
            })
            .await?;
        let mut items: Vec<QueryResponseItem> = bodies.into_iter().flatten().collect();
        items.sort_by(|a, b| a.sequence_name.cmp(&b.sequence_name));
        Ok(Self { items })
    }

    pub fn items(&self) -> &[QueryResponseItem] {
        &self.items
    }

    pub fn len(&self) -> usize {
        self.items.len()
    }

    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    pub fn iter(&self) -> std::slice::Iter<'_, QueryResponseItem> {
        self.items.iter()
    }

    pub fn to_query_sequence(&self) -> Result<QuerySequence> {
        if self.items.is_empty() {
            return Err(Error::invalid_argument(
                "cannot build a QuerySequence from an empty response",
            ));
        }
        let names: BTreeSet<&str> = self
            .items
            .iter()
            .map(|item| item.sequence_name.as_str())
            .collect();
        Ok(QuerySequence {
            entries: vec![(CatalogKey::Name, Entry::Condition(names_in(names)))],
        })
    }

    pub fn to_query_topic(&self) -> Result<QueryTopic> {
        if self.items.is_empty() {
            return Err(Error::invalid_argument(
                "cannot build a QueryTopic from an empty response",
            ));
        }
        let names: BTreeSet<&str> = self
            .items
            .iter()
            .flat_map(|item| item.topics.iter().map(|topic| topic.name.as_str()))
            .collect();
        Ok(QueryTopic {
            entries: vec![(CatalogKey::Name, Entry::Condition(names_in(names)))],
        })
    }
}

fn names_in(names: BTreeSet<&str>) -> Condition {
    Condition::in_(names.into_iter().map(str::to_owned).collect::<Vec<_>>())
}

impl<'a> IntoIterator for &'a QueryResponse {
    type Item = &'a QueryResponseItem;
    type IntoIter = std::slice::Iter<'a, QueryResponseItem>;

    fn into_iter(self) -> Self::IntoIter {
        self.items.iter()
    }
}

impl fmt::Debug for QueryResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueryResponse")
            .field("items", &self.items)
            .finish()
    }
}

#[derive(Clone, PartialEq)]
pub struct QueryResponseItem {
    sequence_name: String,
    topics: Vec<QueryResponseItemTopic>,
}

impl QueryResponseItem {
    fn from_proto(
        item: proto::responses::QueryItem,
        connection: &Connection,
        expressions: &Arc<[QueryExpression]>,
    ) -> Result<Self> {
        let mut topics = item
            .topics
            .into_iter()
            .map(|topic| {
                QueryResponseItemTopic::from_proto(topic, &item.sequence, connection, expressions)
            })
            .collect::<Result<Vec<_>>>()?;
        topics.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(Self {
            sequence_name: item.sequence,
            topics,
        })
    }

    pub fn sequence_name(&self) -> &str {
        &self.sequence_name
    }

    pub fn topics(&self) -> &[QueryResponseItemTopic] {
        &self.topics
    }

    pub async fn clusterize_all(
        &self,
        options: &ClusterOptions,
    ) -> Result<BTreeMap<String, Vec<TopicCluster>>> {
        let topics: Vec<&QueryResponseItemTopic> = self.topics.iter().collect();
        clusterize_topics(&topics, options).await
    }

    pub async fn intersect(
        &self,
        others: &[&QueryResponseItem],
        options: &IntersectOptions,
    ) -> Result<Vec<TopicCluster>> {
        let topics: Vec<&QueryResponseItemTopic> = self
            .topics
            .iter()
            .chain(others.iter().flat_map(|item| item.topics.iter()))
            .collect();
        intersect_topics(&topics, options).await
    }
}

impl fmt::Debug for QueryResponseItem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueryResponseItem")
            .field("sequence_name", &self.sequence_name)
            .field("topics", &self.topics)
            .finish()
    }
}

#[derive(Clone)]
pub struct QueryResponseItemTopic {
    locator: String,
    sequence_name: String,
    name: String,
    ontology_tag: String,
    expressions: Arc<[QueryExpression]>,
    connection: Connection,
    finalized: Arc<AtomicBool>,
}

impl QueryResponseItemTopic {
    fn from_proto(
        topic: proto::responses::QueryItemTopic,
        sequence_name: &str,
        connection: &Connection,
        expressions: &Arc<[QueryExpression]>,
    ) -> Result<Self> {
        let name = topic
            .locator
            .trim_start_matches('/')
            .strip_prefix(sequence_name)
            .filter(|name| name.len() > 1 && name.starts_with('/'))
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::Protocol,
                    format!(
                        "'query' response with topic '{}' outside its sequence '{sequence_name}'",
                        topic.locator
                    ),
                )
            })?
            .to_owned();
        Ok(Self {
            locator: format!("{sequence_name}{name}"),
            sequence_name: sequence_name.to_owned(),
            name,
            ontology_tag: topic.ontology_tag,
            expressions: expressions.clone(),
            connection: connection.clone(),
            finalized: Arc::default(),
        })
    }

    pub fn locator(&self) -> &str {
        &self.locator
    }

    pub fn sequence_name(&self) -> &str {
        &self.sequence_name
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn ontology_tag(&self) -> &str {
        &self.ontology_tag
    }

    pub async fn clusterize(
        &self,
        clustering_dt_ns: u64,
        range: impl Into<TimestampRange>,
    ) -> Result<Vec<TopicCluster>> {
        self.connection.ensure_open()?;
        let range = range.into();
        range.check()?;
        let params = self.params(clustering_dt_ns, range.to_proto())?;
        ensure_finalized(&[self]).await?;
        self.run(params).await
    }

    pub async fn intersect(
        &self,
        others: &[&QueryResponseItemTopic],
        options: &IntersectOptions,
    ) -> Result<Vec<TopicCluster>> {
        let topics: Vec<&QueryResponseItemTopic> = std::iter::once(self)
            .chain(others.iter().copied())
            .collect();
        intersect_topics(&topics, options).await
    }

    fn params(
        &self,
        clustering_dt_ns: u64,
        timestamp_range: Option<proto::time::TimestampRange>,
    ) -> Result<proto::requests::TopicClusterizeParams> {
        let ontology = cluster_filter(&self.expressions, &self.ontology_tag)
            .map_err(|error| error.in_topic(&self.locator))?;
        Ok(proto::requests::TopicClusterizeParams {
            locator: self.locator.clone(),
            clustering_dt_ns,
            ontology: Some(ontology),
            timestamp_range,
        })
    }

    async fn run(
        &self,
        params: proto::requests::TopicClusterizeParams,
    ) -> Result<Vec<TopicCluster>> {
        clusters(
            &self.connection,
            ActionKind::TopicFilterClusterize,
            params.encode_to_vec(),
        )
        .await
        .map_err(|error| error.in_topic(&self.locator))
    }
}

impl QueryResponseItemTopic {
    fn own_expressions(&self) -> impl Iterator<Item = &QueryExpression> {
        self.expressions.iter().filter(|expression| {
            parse_field(&expression.field).is_ok_and(|path| path.tag == self.ontology_tag)
        })
    }
}

impl PartialEq for QueryResponseItemTopic {
    fn eq(&self, other: &Self) -> bool {
        self.connection.same_client(&other.connection)
            && self.locator == other.locator
            && self.sequence_name == other.sequence_name
            && self.name == other.name
            && self.ontology_tag == other.ontology_tag
            && (Arc::ptr_eq(&self.expressions, &other.expressions)
                || self.own_expressions().eq(other.own_expressions()))
    }
}

impl fmt::Debug for QueryResponseItemTopic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueryResponseItemTopic")
            .field("locator", &self.locator)
            .field("ontology_tag", &self.ontology_tag)
            .finish()
    }
}

async fn clusters(
    connection: &Connection,
    action: ActionKind,
    body: Vec<u8>,
) -> Result<Vec<TopicCluster>> {
    connection
        .long_stream()
        .do_action_each(action, body, |body| TopicCluster::decode(body, action))
        .await
}

async fn ensure_finalized(topics: &[&QueryResponseItemTopic]) -> Result<()> {
    let mut seen = BTreeSet::new();
    let checks: Vec<_> = topics
        .iter()
        .filter(|topic| seen.insert(topic.locator.as_str()))
        .map(|topic| check_finalized(topic))
        .collect();
    stream::iter(checks)
        .buffered(INFO_CALLS)
        .try_collect()
        .await
}

async fn check_finalized(topic: &QueryResponseItemTopic) -> Result<()> {
    if topic.finalized.load(Ordering::Relaxed) {
        return Ok(());
    }
    let locator = &topic.locator;
    let done = finalized(&topic.connection, locator)
        .await
        .map_err(|error| match error.kind() {
            ErrorKind::NotFound => error,
            _ => error.in_topic(locator),
        })?;
    if done {
        topic.finalized.store(true, Ordering::Relaxed);
        return Ok(());
    }
    Err(Error::invalid_argument(format!(
        "topic '{locator}' is still being written: it can be clusterized once finalized"
    )))
}

#[doc(hidden)]
pub async fn clusterize_topics(
    topics: &[&QueryResponseItemTopic],
    options: &ClusterOptions,
) -> Result<BTreeMap<String, Vec<TopicCluster>>> {
    if let Some(topic) = topics.first() {
        topic.connection.ensure_open()?;
    }
    let calls = topics
        .iter()
        .enumerate()
        .map(|(index, topic)| {
            let params = topic.params(options.dt_for(&topic.ontology_tag), None)?;
            Ok(async move {
                let clusters = topic.run(params).await?;
                Ok::<_, Error>((index, topic.name.clone(), clusters))
            })
        })
        .collect::<Result<Vec<_>>>()?;
    ensure_finalized(topics).await?;
    let mut results: Vec<_> = stream::iter(calls)
        .buffer_unordered(CLUSTER_CALLS)
        .try_collect()
        .await?;
    results.sort_unstable_by_key(|(index, _, _)| *index);
    Ok(results
        .into_iter()
        .map(|(_, name, clusters)| (name, clusters))
        .collect())
}

#[doc(hidden)]
pub async fn intersect_topics(
    topics: &[&QueryResponseItemTopic],
    options: &IntersectOptions,
) -> Result<Vec<TopicCluster>> {
    let Some(first) = topics.first().copied() else {
        return Err(Error::invalid_argument(
            "intersect needs at least one topic",
        ));
    };
    first.connection.ensure_open()?;
    for topic in topics {
        if !topic.connection.same_client(&first.connection) {
            return Err(Error::invalid_argument(format!(
                "intersect takes the topics of one client: '{}' comes from another client than '{}'",
                topic.locator, first.locator
            )));
        }
        if topic.sequence_name != first.sequence_name {
            return Err(Error::invalid_argument(format!(
                "all topics must belong to sequence {}, but {} belongs to {}",
                first.sequence_name, topic.locator, topic.sequence_name
            )));
        }
    }
    let mut params: Vec<(Vec<u8>, proto::requests::TopicClusterizeParams)> = Vec::new();
    for topic in topics {
        let topic_params = topic.params(options.dt_for(&topic.ontology_tag), None)?;
        let body = topic_params.encode_to_vec();
        if params.iter().all(|(sent, _)| *sent != body) {
            params.push((body, topic_params));
        }
    }
    params.sort_by(|(a_body, a), (b_body, b)| {
        a.locator.cmp(&b.locator).then_with(|| a_body.cmp(b_body))
    });
    ensure_finalized(topics).await?;
    if let [(_, single)] = params.as_slice() {
        return first.run(single.clone()).await;
    }
    let request = proto::requests::TopicFilterIntersect {
        topics: params.into_iter().map(|(_, params)| params).collect(),
        intersect_dt_ns: options.intersect_dt_ns,
    };
    clusters(
        &first.connection,
        ActionKind::TopicFilterIntersect,
        request.encode_to_vec(),
    )
    .await
}

#[cfg(test)]
mod tests;
