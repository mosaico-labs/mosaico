//! Converts a query to the filters that the server reads: one to find the matching topics, and one
//! to find the time intervals that match in a topic.

use std::collections::HashMap;
use std::fmt::Write;

use prost::Message as _;

use super::check::parse_field;
use super::filter::{Aggregator, CatalogKey, Condition, Entry, Query, QueryExpression};
use super::rewrite;
use crate::comm::proto;
use crate::error::{Error, Result};
use crate::time::{Timestamp, TimestampRange};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Target {
    Query,
    Cluster,
}

fn created(range: &TimestampRange) -> Option<Condition> {
    let start = range.start().map(Timestamp::as_ns);
    let last = range.end().map(|end| end.as_ns().saturating_sub(1));
    Some(match (start, last) {
        (Some(start), Some(last)) => Condition::between(start, last),
        (Some(start), None) => Condition::geq(start),
        (None, Some(last)) => Condition::leq(last),
        (None, None) => return None,
    })
}

#[derive(Default)]
struct Catalog {
    name: Option<proto::query::Condition>,
    created_at_ns: Option<proto::query::Condition>,
    ontology_tag: Option<proto::query::Condition>,
    serialization_format: Option<proto::query::Condition>,
    user_metadata: HashMap<String, proto::query::Condition>,
}

fn catalog(entries: &[(CatalogKey, Entry)], names: fn(&mut Condition)) -> Catalog {
    let mut catalog = Catalog::default();
    for (key, entry) in entries {
        let mut condition = match entry {
            Entry::Condition(condition) => condition.clone(),
            Entry::Created(range) => match created(range) {
                Some(condition) => condition,
                None => continue,
            },
        };
        match key {
            CatalogKey::Name => {
                names(&mut condition);
                catalog.name = Some(condition.to_proto());
            }
            CatalogKey::CreatedAt => catalog.created_at_ns = Some(condition.to_proto()),
            CatalogKey::OntologyTag => catalog.ontology_tag = Some(condition.to_proto()),
            CatalogKey::SerializationFormat => {
                catalog.serialization_format = Some(condition.to_proto());
            }
            CatalogKey::Metadata(name) => {
                catalog
                    .user_metadata
                    .insert(name.clone(), condition.to_proto());
            }
            CatalogKey::Unknown(_) => {}
        }
    }
    catalog
}

fn predicate(expression: &QueryExpression, target: Target) -> proto::query::OntologyPredicate {
    let mut condition = expression.condition.clone();
    if expression.aggregator.is_none()
        && let Ok(path) = parse_field(&expression.field)
        && path.is_timestamp()
    {
        rewrite::integral_timestamp(&mut condition);
        if target == Target::Query {
            rewrite::strict_integer(&mut condition);
        }
    }
    proto::query::OntologyPredicate {
        field: expression.field.clone(),
        aggregator: expression.aggregator.map(Aggregator::to_proto),
        condition: Some(condition.to_proto()),
    }
}

pub(crate) fn query_filter(query: &Query) -> Result<Option<proto::query::Filter>> {
    query.check()?;
    let sequence = query
        .sequence
        .as_ref()
        .filter(|part| !part.entries.is_empty())
        .map(|part| {
            let catalog = catalog(&part.entries, rewrite::sequence_names);
            proto::query::SequenceFilter {
                name: catalog.name,
                created_at_ns: catalog.created_at_ns,
                user_metadata: catalog.user_metadata,
            }
        });
    let topic = query
        .topic
        .as_ref()
        .filter(|part| !part.entries.is_empty())
        .map(|part| {
            let catalog = catalog(&part.entries, rewrite::topic_names);
            proto::query::TopicFilter {
                name: catalog.name,
                created_at_ns: catalog.created_at_ns,
                ontology_tag: catalog.ontology_tag,
                serialization_format: catalog.serialization_format,
                user_metadata: catalog.user_metadata,
            }
        });
    let ontology = query
        .ontology
        .as_ref()
        .filter(|part| !part.expressions.is_empty())
        .map(|part| proto::query::OntologyFilter {
            predicates: part
                .expressions
                .iter()
                .map(|expression| predicate(expression, Target::Query))
                .collect(),
        });
    let empty = sequence.is_none() && topic.is_none() && ontology.is_none();
    Ok((!empty).then_some(proto::query::Filter {
        sequence,
        topic,
        ontology,
    }))
}

pub(crate) fn cluster_filter(
    expressions: &[QueryExpression],
    ontology_tag: &str,
) -> Result<proto::query::OntologyFilter> {
    let mut predicates = Vec::new();
    let mut aggregated = Vec::new();
    for expression in expressions {
        match parse_field(&expression.field) {
            Ok(path) if path.tag == ontology_tag => {}
            _ => continue,
        }
        if expression.aggregator.is_some() {
            aggregated.push(expression.field.as_str());
        } else {
            predicates.push(predicate(expression, Target::Cluster));
        }
    }
    if predicates.is_empty() {
        let mut message = String::from("At least 1 filtering condition is required, found 0");
        for field in aggregated {
            let _ = write!(
                message,
                "; aggregator error on field `{field}`: unexpected aggregator"
            );
        }
        return Err(Error::invalid_argument(message));
    }
    Ok(proto::query::OntologyFilter { predicates })
}

impl Query {
    pub(crate) fn encode(&self) -> Result<Option<Vec<u8>>> {
        let filter = query_filter(self)?;
        Ok(filter.map(|filter| {
            proto::requests::Query {
                filter: Some(filter),
            }
            .encode_to_vec()
        }))
    }

    #[cfg(test)]
    pub(crate) fn encode_cluster(&self, ontology_tag: &str) -> Result<Vec<u8>> {
        self.check()?;
        let expressions = self
            .ontology
            .as_ref()
            .map_or(&[][..], |part| &part.expressions[..]);
        Ok(cluster_filter(expressions, ontology_tag)?.encode_to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::{
        Operator, QueryOntologyCatalog, QuerySequence, QueryTopic, QueryValue, QueryableField,
    };

    fn ontology(expressions: Vec<QueryExpression>) -> Query {
        let catalog = expressions.into_iter().fold(
            QueryOntologyCatalog::new(),
            QueryOntologyCatalog::with_expression,
        );
        Query::new().append(catalog)
    }

    fn predicates(query: &Query) -> Vec<proto::query::OntologyPredicate> {
        query_filter(query)
            .unwrap()
            .unwrap()
            .ontology
            .unwrap()
            .predicates
    }

    #[allow(
        clippy::unnecessary_wraps,
        reason = "the tests compare the result with optional fields of the proto messages"
    )]
    fn condition(op: Operator, value: QueryValue) -> Option<proto::query::Condition> {
        Some(Condition::new(op, Some(value)).to_proto())
    }

    #[test]
    fn empty_filter() {
        assert_eq!(query_filter(&Query::new()).unwrap(), None);
        let parts = Query::new()
            .append(QuerySequence::new())
            .append(QueryTopic::new())
            .append(QueryOntologyCatalog::new());
        assert_eq!(query_filter(&parts).unwrap(), None);
        assert_eq!(parts.encode().unwrap(), None);
    }

    #[test]
    fn empty_catalog() {
        let query = Query::new()
            .append(QuerySequence::new().with_name("run_1"))
            .append(QueryOntologyCatalog::new());
        let filter = query_filter(&query).unwrap().unwrap();
        assert!(filter.ontology.is_none());
        assert!(filter.topic.is_none());
        assert_eq!(
            filter.sequence.unwrap().name,
            condition(Operator::Eq, QueryValue::Text("run_1".into()))
        );
    }

    #[test]
    fn lowering() {
        let query = Query::new()
            .append(
                QuerySequence::new()
                    .with_name_match("/r2b_*")
                    .with_created_timestamp(100_i64..200)
                    .with_user_metadata("robot", Condition::neq("galileo")),
            )
            .append(
                QueryTopic::new()
                    .with_name("chassis/imu")
                    .with_ontology_tag("IMU")
                    .with_created_timestamp(100_i64..),
            )
            .append(
                QueryOntologyCatalog::new()
                    .with_expression(QueryableField::new("IMU.acceleration.z").neq(9.8))
                    .with_expression(QueryableField::new("IMU.acceleration.z").max().lt(40)),
            );
        let filter = query_filter(&query).unwrap().unwrap();
        let sequence = filter.sequence.unwrap();
        assert_eq!(
            sequence.name,
            condition(Operator::Match, QueryValue::Text("r2b_*".into()))
        );
        assert_eq!(
            sequence.created_at_ns,
            condition(Operator::Between, QueryValue::IntegerArray(vec![100, 199]))
        );
        assert_eq!(
            sequence.user_metadata.get("robot").cloned(),
            condition(Operator::Neq, QueryValue::Text("galileo".into()))
        );
        let topic = filter.topic.unwrap();
        assert_eq!(
            topic.name,
            condition(Operator::Eq, QueryValue::Text("/chassis/imu".into()))
        );
        assert_eq!(
            topic.ontology_tag,
            condition(Operator::Eq, QueryValue::Text("IMU".into()))
        );
        assert_eq!(
            topic.created_at_ns,
            condition(Operator::Geq, QueryValue::Integer(100))
        );
        let predicates = filter.ontology.unwrap().predicates;
        assert_eq!(
            predicates[0].condition,
            condition(Operator::Neq, QueryValue::Float(9.8))
        );
        assert_eq!(predicates[0].aggregator, None);
        assert_eq!(
            predicates[1].condition,
            condition(Operator::Lt, QueryValue::Integer(40))
        );
        assert_eq!(
            predicates[1].aggregator,
            Some(proto::query::Aggregator::Max as i32)
        );
        let bytes = query.encode().unwrap().unwrap();
        let decoded = proto::requests::Query::decode(bytes.as_slice()).unwrap();
        assert_eq!(
            decoded.filter.unwrap().ontology.unwrap().predicates,
            predicates
        );
    }

    #[test]
    fn created_bounds() {
        let lowered = |range: TimestampRange| {
            let query = Query::new().append(QueryTopic::new().with_created_timestamp(range));
            query_filter(&query)
                .unwrap()
                .unwrap()
                .topic
                .unwrap()
                .created_at_ns
        };
        assert_eq!(
            lowered((..10_i64).into()),
            condition(Operator::Leq, QueryValue::Integer(9))
        );
        assert_eq!(
            lowered((i64::MIN..i64::MIN + 1).into()),
            condition(
                Operator::Between,
                QueryValue::IntegerArray(vec![i64::MIN, i64::MIN])
            )
        );
        assert_eq!(
            lowered((5_i64..).into()),
            condition(Operator::Geq, QueryValue::Integer(5))
        );
    }

    #[test]
    fn timestamp_rewrites() {
        let query = ontology(vec![
            QueryableField::new("IMU.timestamp_ns").gt(1_700_000_000_000_000_000_i64),
            QueryableField::new("IMU.timestamp_ns").lt(1.8e18),
            QueryableField::new("IMU.timestamp_ns").neq(5),
            QueryableField::new("IMU.header.stamp").gt(5),
            QueryableField::new("IMU.timestamp_ns").max().gt(5),
        ]);
        let predicates = predicates(&query);
        assert_eq!(
            predicates[0].condition,
            condition(
                Operator::Geq,
                QueryValue::Integer(1_700_000_000_000_000_001)
            )
        );
        assert_eq!(
            predicates[1].condition,
            condition(
                Operator::Leq,
                QueryValue::Integer(1_799_999_999_999_999_999)
            )
        );
        assert_eq!(
            predicates[2].condition,
            condition(Operator::Neq, QueryValue::Integer(5))
        );
        assert_eq!(
            predicates[3].condition,
            condition(Operator::Gt, QueryValue::Integer(5))
        );
        assert_eq!(
            predicates[4].condition,
            condition(Operator::Gt, QueryValue::Integer(5))
        );
    }

    #[test]
    fn neq_as_written() {
        let query = ontology(vec![
            QueryableField::new("Joint.positions[?]").neq(1.0),
            QueryableField::new("Joint.positions[2]").neq(1.0),
            QueryableField::new("Imu.flag").neq(true),
            QueryableField::new("Imu.x").neq(f64::NAN),
            QueryableField::new("Joint.flags[!]").neq(true),
        ]);
        let values = [
            QueryValue::Float(1.0),
            QueryValue::Float(1.0),
            QueryValue::Boolean(true),
            QueryValue::Float(f64::NAN),
            QueryValue::Boolean(true),
        ];
        let predicates = predicates(&query);
        assert_eq!(predicates.len(), values.len());
        for (predicate, value) in predicates.iter().zip(values) {
            assert_eq!(
                format!("{:?}", predicate.condition),
                format!("{:?}", condition(Operator::Neq, value))
            );
        }
    }

    #[test]
    fn cluster_predicates() {
        let query = ontology(vec![
            QueryableField::new("IMU.acceleration.z").neq(9.8),
            QueryableField::new("IMU.timestamp_ns").gt(1.7e18),
            QueryableField::new("IMU.acceleration.z").max().lt(40),
            QueryableField::new("IMU.acceleration.x").gt(1.0),
            QueryableField::new("GPS.status").eq(1),
        ]);
        let bytes = query.encode_cluster("IMU").unwrap();
        let filter = proto::query::OntologyFilter::decode(bytes.as_slice()).unwrap();
        let fields: Vec<_> = filter.predicates.iter().map(|p| p.field.as_str()).collect();
        assert_eq!(
            fields,
            [
                "IMU.acceleration.z",
                "IMU.timestamp_ns",
                "IMU.acceleration.x"
            ]
        );
        assert_eq!(
            filter.predicates[0].condition,
            condition(Operator::Neq, QueryValue::Float(9.8))
        );
        assert_eq!(
            filter.predicates[1].condition,
            condition(Operator::Gt, QueryValue::Integer(1_700_000_000_000_000_000))
        );
        assert!(filter.predicates.iter().all(|p| p.aggregator.is_none()));
        let gps = query.encode_cluster("GPS").unwrap();
        assert_eq!(
            proto::query::OntologyFilter::decode(gps.as_slice())
                .unwrap()
                .predicates
                .len(),
            1
        );
        let error = query.encode_cluster("imu").unwrap_err();
        assert!(
            error
                .to_string()
                .contains("At least 1 filtering condition is required, found 0")
        );
        let only_aggregated = ontology(vec![QueryableField::new("IMU.a.x").mean().gt(1.0)]);
        let message = only_aggregated
            .encode_cluster("IMU")
            .unwrap_err()
            .to_string();
        assert!(message.contains("aggregator error on field `IMU.a.x`: unexpected aggregator"));
        assert!(Query::new().encode_cluster("IMU").is_err());
    }
}
