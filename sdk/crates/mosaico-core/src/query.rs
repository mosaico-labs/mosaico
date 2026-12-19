//! Queries on the stored sequences and topics: how they are built, checked and sent to the server,
//! and their results.

mod check;
mod filter;
mod lower;
mod response;
mod rewrite;

pub use filter::{
    AggregatedField, Aggregator, Condition, Operator, Query, QueryExpression, QueryOntologyCatalog,
    QueryPart, QueryScalar, QuerySequence, QueryTopic, QueryValue, QueryableField,
};
pub use response::{
    ClusterOptions, IntersectOptions, QueryResponse, QueryResponseItem, QueryResponseItemTopic,
    TopicCluster, clusterize_topics, intersect_topics,
};
