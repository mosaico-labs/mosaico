//! The results of a query: the sequences and topics that match, and the calls that find the time
//! intervals where their data matches.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures::{StreamExt, TryStreamExt, stream};
use prost::Message as _;

use super::check::parse_field;
use super::filter::{
    CatalogKey, Condition, Entry, Query, QueryExpression, QuerySequence, QueryTopic,
};
use super::lower::cluster_filter;
use crate::comm::action::ActionKind;
use crate::comm::connection::Connection;
use crate::comm::proto;
use crate::error::{Error, ErrorKind, Result};
use crate::read::info::{take, topic_infos};
use crate::time::{Timestamp, TimestampRange};

const CLUSTER_CALLS: usize = 4;

/// A time interval where the data expressions of a query hold.
///
/// Clusters come from [`QueryResponseItemTopic::clusterize`] and
/// [`QueryResponseItem::clusterize_all`], in time order, and from
/// [`QueryResponseItemTopic::intersect`] and [`QueryResponseItem::intersect`]. Both bounds are
/// included; [`Self::range`] gives the interval with the end excluded, as reads take it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct TopicCluster {
    /// The position of the cluster in its result, counted from 0.
    pub id: u64,
    /// The start of the interval, included: for a clusterize call, the timestamp of the first
    /// matching sample of the cluster.
    pub first_timestamp_ns: Timestamp,
    /// The end of the interval, included: for a clusterize call, the timestamp of the last
    /// matching sample of the cluster.
    pub last_timestamp_ns: Timestamp,
}

impl TopicCluster {
    /// Returns the interval as a [`TimestampRange`], with the end excluded.
    ///
    /// Reads take that form, such as [`crate::TopicHandler::get_batch_streamer`], so a read
    /// over the range returns the samples of the topic within the interval. When
    /// [`Self::last_timestamp_ns`] is [`Timestamp::MAX`], the range has no end.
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

/// The clustering gaps of [`QueryResponseItem::clusterize_all`], by ontology tag.
///
/// The gap of a topic, in nanoseconds, is the largest time between two consecutive matching
/// samples of one cluster: a longer time starts a new cluster. A gap of `0` gives one cluster
/// from the first match to the last. A topic takes the gap of its ontology tag in
/// [`Self::clustering_map`], or [`Self::clustering_dt_ns`] when its tag has none; by default
/// every topic has a gap of `0`.
///
/// Build the options with [`Self::new`] and the setters, such as
/// `ClusterOptions::new().clustering_dt_ns_for("IMU", 100_000_000)`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ClusterOptions {
    /// The gap, in nanoseconds, of the topics whose ontology tag isn't in
    /// [`Self::clustering_map`].
    pub clustering_dt_ns: u64,
    /// The gap, in nanoseconds, of the topics of each ontology tag.
    pub clustering_map: HashMap<String, u64>,
}

impl ClusterOptions {
    /// Creates options that give every topic a gap of `0`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the gap, in nanoseconds, of the topics whose ontology tag has no gap of its own.
    #[must_use]
    pub fn clustering_dt_ns(mut self, dt_ns: u64) -> Self {
        self.clustering_dt_ns = dt_ns;
        self
    }

    /// Sets the gap, in nanoseconds, of the topics with the ontology tag `ontology_tag`.
    #[must_use]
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

/// The options of [`QueryResponseItemTopic::intersect`] and [`QueryResponseItem::intersect`].
///
/// Each topic is first clustered with the gap of its ontology tag, as described on
/// [`ClusterOptions`]. The clusters of different topics then count as simultaneous when they
/// overlap, or when they are at most [`Self::intersect_dt_ns`] apart. By default every gap and
/// the tolerance are `0`.
///
/// Build the options with [`Self::new`] and the setters, such as
/// `IntersectOptions::new().intersect_dt_ns(200_000_000)`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct IntersectOptions {
    /// The tolerance, in nanoseconds, between the clusters of different topics: clusters at
    /// most this far apart still count as simultaneous. `0` requires them to overlap.
    pub intersect_dt_ns: u64,
    /// The gap, in nanoseconds, of the topics whose ontology tag isn't in
    /// [`Self::clustering_map`].
    pub clustering_dt_ns: u64,
    /// The gap, in nanoseconds, of the topics of each ontology tag.
    pub clustering_map: HashMap<String, u64>,
}

impl IntersectOptions {
    /// Creates options with a tolerance of `0` and a gap of `0` for every topic.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the tolerance, in nanoseconds, between the clusters of different topics.
    #[must_use]
    pub fn intersect_dt_ns(mut self, dt_ns: u64) -> Self {
        self.intersect_dt_ns = dt_ns;
        self
    }

    /// Sets the gap, in nanoseconds, of the topics whose ontology tag has no gap of its own.
    #[must_use]
    pub fn clustering_dt_ns(mut self, dt_ns: u64) -> Self {
        self.clustering_dt_ns = dt_ns;
        self
    }

    /// Sets the gap, in nanoseconds, of the topics with the ontology tag `ontology_tag`.
    #[must_use]
    pub fn clustering_dt_ns_for(mut self, ontology_tag: impl Into<String>, dt_ns: u64) -> Self {
        self.clustering_map.insert(ontology_tag.into(), dt_ns);
        self
    }

    fn dt_for(&self, ontology_tag: &str) -> u64 {
        dt_for(&self.clustering_map, self.clustering_dt_ns, ontology_tag)
    }
}

/// The result of [`crate::MosaicoClient::query`]: the matching sequences, each with its
/// matching topics.
///
/// The items are sorted by sequence name, and the topics of each item by topic name. A query
/// that matches nothing gives an empty response. A `for` loop goes over the items, by reference
/// with `&response` and by value with `response`. Two responses are equal when their items are
/// equal, in order.
///
/// [`Self::to_query_sequence`] and [`Self::to_query_topic`] turn the response into query parts,
/// to chain queries.
///
/// # Examples
///
/// List the sequences that have an IMU topic, with their matching topics:
///
/// ```rust,no_run
/// # async fn example() -> mosaico_core::Result<()> {
/// use mosaico_core::{ConnectOptions, MosaicoClient, Query, QueryTopic};
///
/// let client = MosaicoClient::connect(ConnectOptions::new("localhost", 6726)).await?;
/// let query = Query::new().append(QueryTopic::new().with_ontology_tag("IMU"));
/// let response = client.query(&query).await?;
/// for item in &response {
///     println!("sequence {}", item.sequence_name());
///     for topic in item.topics() {
///         println!("  topic {} ({})", topic.name(), topic.ontology_tag());
///     }
/// }
/// # Ok(())
/// # }
/// ```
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

    /// Returns the matching sequences, sorted by name.
    #[must_use]
    pub fn items(&self) -> &[QueryResponseItem] {
        &self.items
    }

    /// Returns the number of matching sequences.
    #[must_use]
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// Returns `true` when no sequence matched the query.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// Returns an iterator over the matching sequences, sorted by name.
    pub fn iter(&self) -> std::slice::Iter<'_, QueryResponseItem> {
        self.items.iter()
    }

    /// Builds a [`QuerySequence`] that matches the sequences of the response, by name.
    ///
    /// It chains queries: appended to a new query, it restricts that query to the sequences
    /// found by this one. Chaining finds the sequences that hold several topics matching
    /// different topic conditions, which one query can't do, since every topic of its response
    /// satisfies the same [`QueryTopic`] part. For example, to find the sequences that have both
    /// a topic named `/camera/front` and a topic tagged `IMU`, run a query on the first topic,
    /// then append the result of this method to a query on the second. The returned part
    /// already holds a condition on the name, so adding another one, such as
    /// [`QuerySequence::with_name_match`], makes [`Query::check`] fail.
    ///
    /// # Errors
    ///
    /// Returns an error of kind [`crate::ErrorKind::InvalidArgument`] if the response is empty.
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
            entries: vec![(CatalogKey::Name, Entry::Condition(Condition::in_(names)))],
        })
    }

    /// Builds a [`QueryTopic`] that matches the topics of the response, by name.
    ///
    /// A topic name matches in every sequence, so append [`Self::to_query_sequence`] too to
    /// stay within the sequences of the response; even then, a name found in one of them also
    /// matches the topics of that name in the others. The part already holds a condition on
    /// the name, so adding another one, such as [`QueryTopic::with_name`], makes
    /// [`Query::check`] fail.
    ///
    /// # Errors
    ///
    /// Returns an error of kind [`crate::ErrorKind::InvalidArgument`] if the response is empty.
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
            entries: vec![(CatalogKey::Name, Entry::Condition(Condition::in_(names)))],
        })
    }
}

impl<'a> IntoIterator for &'a QueryResponse {
    type Item = &'a QueryResponseItem;
    type IntoIter = std::slice::Iter<'a, QueryResponseItem>;

    fn into_iter(self) -> Self::IntoIter {
        self.items.iter()
    }
}

impl IntoIterator for QueryResponse {
    type Item = QueryResponseItem;
    type IntoIter = std::vec::IntoIter<QueryResponseItem>;

    fn into_iter(self) -> Self::IntoIter {
        self.items.into_iter()
    }
}

impl fmt::Debug for QueryResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueryResponse")
            .field("items", &self.items)
            .finish()
    }
}

/// A sequence that matched a query, with its topics that matched.
///
/// [`Self::clusterize_all`] and [`Self::intersect`] ask the server when, in time, the data
/// expressions of the query hold on these topics. Two items are equal when they have the same
/// sequence name and equal topics, in order.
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

    /// Returns the name of the sequence.
    #[must_use]
    pub fn sequence_name(&self) -> &str {
        &self.sequence_name
    }

    /// Returns the topics of the sequence that matched the query, sorted by name.
    #[must_use]
    pub fn topics(&self) -> &[QueryResponseItemTopic] {
        &self.topics
    }

    /// Returns the topics of the sequence that matched the query, sorted by name, without
    /// copying them.
    #[must_use]
    pub fn into_topics(self) -> Vec<QueryResponseItemTopic> {
        self.topics
    }

    /// Calls [`QueryResponseItemTopic::clusterize`] on every topic of the item, over its whole
    /// time span, and returns the clusters of each topic by topic name.
    ///
    /// Each topic uses the gap that `options` gives for its ontology tag. Aggregated
    /// expressions are left out, as in [`QueryResponseItemTopic::clusterize`]. All the topics
    /// are checked before the first clusterize request is sent; the requests then run a few at
    /// a time, and the first error stops the others.
    ///
    /// # Errors
    ///
    /// Returns an error of kind:
    ///
    /// - [`crate::ErrorKind::Closed`] if the client is closed, before or during the call;
    /// - [`crate::ErrorKind::InvalidArgument`] if, for a topic, the query has only aggregated
    ///   data expressions on its ontology tag, or none at all, or if a topic is still being
    ///   written;
    /// - [`crate::ErrorKind::NotFound`] if a topic no longer exists;
    /// - another kind if the server or the connection fails.
    pub async fn clusterize_all(
        &self,
        options: &ClusterOptions,
    ) -> Result<BTreeMap<String, Vec<TopicCluster>>> {
        let topics: Vec<&QueryResponseItemTopic> = self.topics.iter().collect();
        clusterize_topics(&topics, options).await
    }

    /// Computes the time intervals where all the topics of this item and of `others` match at
    /// once.
    ///
    /// It works as [`QueryResponseItemTopic::intersect`] on all these topics, which must belong
    /// to one sequence: `others` are items of the same sequence, for example from other
    /// queries.
    ///
    /// # Errors
    ///
    /// Returns an error of kind:
    ///
    /// - [`crate::ErrorKind::InvalidArgument`] if there are no topics at all, if the topics
    ///   come from different sequences or clients, if, for a topic, the query has only
    ///   aggregated data expressions on its ontology tag, or none at all, or if a topic is still
    ///   being written;
    /// - [`crate::ErrorKind::Closed`] if the client is closed, before or during the call;
    /// - [`crate::ErrorKind::NotFound`] if a topic no longer exists;
    /// - another kind if the server or the connection fails.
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

/// A topic that matched a query.
///
/// The topic keeps the data expressions of the query and a handle on the client, so
/// [`Self::clusterize`] and [`Self::intersect`] can ask the server when, in the data of the
/// topic, the expressions on its ontology tag hold. Changing or dropping the query afterwards
/// changes nothing; closing the client makes these calls fail.
///
/// Two topics are equal when they come from the same client, with the same locator and
/// ontology tag, and the same data expressions on that tag.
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

    /// Returns the locator of the topic: the sequence name followed by the topic name, such as
    /// `run_1/sensors/imu`.
    pub fn locator(&self) -> &str {
        &self.locator
    }

    /// Returns the name of the sequence the topic belongs to.
    pub fn sequence_name(&self) -> &str {
        &self.sequence_name
    }

    /// Returns the name of the topic in its sequence, starting with `/`, such as
    /// `/sensors/imu`.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the ontology tag of the data of the topic, such as `IMU`.
    pub fn ontology_tag(&self) -> &str {
        &self.ontology_tag
    }

    /// Computes the time intervals where the data expressions of the query hold on this topic.
    ///
    /// It sends the expressions whose path starts with the ontology tag of the topic, leaving
    /// out the aggregated ones, which describe the whole topic and not single samples. The
    /// samples that satisfy all of them, taken in time order, form the clusters: a new cluster
    /// starts wherever two consecutive matches are more than `clustering_dt_ns` nanoseconds
    /// apart, and `0` gives one cluster from the first match to the last. `range` limits the
    /// search to a time window, start included and end excluded as in reads, and `..` searches
    /// the whole topic.
    ///
    /// Returns the clusters in time order, none if nothing matches.
    ///
    /// # Errors
    ///
    /// Returns an error of kind:
    ///
    /// - [`crate::ErrorKind::Closed`] if the client is closed, before or during the call;
    /// - [`crate::ErrorKind::InvalidArgument`] if the start of `range` isn't before its end, if
    ///   the query has only aggregated data expressions on the ontology tag of the topic, or
    ///   none at all, or if the topic is still being written;
    /// - [`crate::ErrorKind::NotFound`] if the topic no longer exists;
    /// - another kind if the server or the connection fails.
    ///
    /// # Examples
    ///
    /// Find when the acceleration on x of each matching IMU topic went above 5, merging the
    /// matches less than 100 ms apart:
    ///
    /// ```rust,no_run
    /// # async fn example() -> mosaico_core::Result<()> {
    /// use mosaico_core::{
    ///     ConnectOptions, MosaicoClient, Query, QueryOntologyCatalog, QueryableField,
    /// };
    ///
    /// let client = MosaicoClient::connect(ConnectOptions::new("localhost", 6726)).await?;
    /// let query = Query::new().append(
    ///     QueryOntologyCatalog::new()
    ///         .with_expression(QueryableField::new("IMU.acceleration.x").gt(5.0)),
    /// );
    /// for item in &client.query(&query).await? {
    ///     for topic in item.topics() {
    ///         for cluster in topic.clusterize(100_000_000, ..).await? {
    ///             println!(
    ///                 "{}: from {} to {} ns",
    ///                 topic.locator(),
    ///                 cluster.first_timestamp_ns,
    ///                 cluster.last_timestamp_ns,
    ///             );
    ///         }
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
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

    /// Computes the time intervals where this topic and `others` all match at once.
    ///
    /// Each topic is clustered as by [`Self::clusterize`], over its whole time span, with the
    /// gap that `options` gives for its ontology tag. Each interval of the result stands for
    /// one cluster of every topic, all overlapping: it is the time they have in common. With a
    /// tolerance of `options.intersect_dt_ns`, clusters at most that far apart count as
    /// overlapping too. When such clusters don't overlap, the interval runs from half the
    /// tolerance before the latest cluster start to half the tolerance after the earliest
    /// cluster end: it is centered on the gap between them, lasts the tolerance minus the gap,
    /// and may hold no matching sample. A topic without any match gives an empty result.
    ///
    /// The topics may come from different queries, each with the expressions of its own query,
    /// but they must belong to one sequence and one client. Their order doesn't change the
    /// result, a topic given twice with the same expressions counts once, and a single topic
    /// gives its own clusters.
    ///
    /// # Errors
    ///
    /// Returns an error of kind:
    ///
    /// - [`crate::ErrorKind::Closed`] if the client is closed, before or during the call;
    /// - [`crate::ErrorKind::InvalidArgument`] if the topics come from different sequences or
    ///   clients, if, for a topic, the query has only aggregated data expressions on its
    ///   ontology tag, or none at all, or if a topic is still being written;
    /// - [`crate::ErrorKind::NotFound`] if a topic no longer exists;
    /// - another kind if the server or the connection fails.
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
            .finish_non_exhaustive()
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
    let mut groups: Vec<Vec<&QueryResponseItemTopic>> = Vec::new();
    for topic in topics.iter().copied().filter(|topic| {
        !topic.finalized.load(Ordering::Relaxed) && seen.insert(topic.locator.as_str())
    }) {
        match groups
            .iter_mut()
            .find(|group| group[0].connection.same_client(&topic.connection))
        {
            Some(group) => group.push(topic),
            None => groups.push(vec![topic]),
        }
    }
    for group in groups {
        let locators: Vec<String> = group.iter().map(|topic| topic.locator.clone()).collect();
        let mut infos = topic_infos(&group[0].connection, &locators).await?;
        for topic in group {
            let locator = &topic.locator;
            let info = take(&mut infos, locator).map_err(|error| match error.kind() {
                ErrorKind::NotFound => {
                    error.or_not_found(|| format!("topic '{locator}' not found"))
                }
                _ => error.in_topic(locator),
            })?;
            if info.completed_at_ns.is_none() {
                return Err(Error::invalid_argument(format!(
                    "topic '{locator}' is still being written: it can be clusterized once finalized"
                )));
            }
            topic.finalized.store(true, Ordering::Relaxed);
        }
    }
    Ok(())
}

/// Calls [`QueryResponseItemTopic::clusterize`] on each of `topics`, over its whole time span,
/// and returns the clusters of each topic by topic name.
///
/// [`QueryResponseItem::clusterize_all`] calls it on the topics of an item. Each topic uses the
/// gap that `options` gives for its ontology tag, and the aggregated expressions are left out.
/// All the topics are checked before the first clusterize request is sent, so one topic
/// without a data expression on its ontology tag, once the aggregated ones are left out, or
/// still being written, makes the whole call fail. The requests then run a few at a time, and
/// the first error stops the others.
///
/// With two topics of the same name, such as topics of different sequences, the clusters of
/// the last one in `topics` are kept. An empty `topics` gives an empty map without any call.
///
/// # Errors
///
/// Returns an error of kind:
///
/// - [`crate::ErrorKind::Closed`] if the client is closed, before or during the call;
/// - [`crate::ErrorKind::InvalidArgument`] if, for a topic, the query has only aggregated data
///   expressions on its ontology tag, or none at all, or if a topic is still being written;
/// - [`crate::ErrorKind::NotFound`] if a topic no longer exists;
/// - another kind if the server or the connection fails.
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

/// Computes the time intervals where all of `topics` match at once.
///
/// [`QueryResponseItemTopic::intersect`] and [`QueryResponseItem::intersect`] call it on their
/// topics; it works as described there. The topics are sent in the order of their locators, a
/// topic given twice with the same expressions is sent once, and when one topic is left it is
/// clusterized instead.
///
/// # Errors
///
/// Returns an error of kind:
///
/// - [`crate::ErrorKind::InvalidArgument`] if `topics` is empty, if the topics come from
///   different sequences or clients, if, for a topic, the query has only aggregated data
///   expressions on its ontology tag, or none at all, or if a topic is still being written;
/// - [`crate::ErrorKind::Closed`] if the client is closed, before or during the call;
/// - [`crate::ErrorKind::NotFound`] if a topic no longer exists;
/// - another kind if the server or the connection fails.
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
