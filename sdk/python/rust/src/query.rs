//! Builds queries from the values that the Python package passes, and gives it their results.

use std::collections::HashMap;
use std::time::Duration;

use mosaico_core::{
    Aggregator, ClusterOptions, Condition, IntersectOptions, Operator, Query, QueryExpression,
    QueryOntologyCatalog, QueryResponseItemTopic, QuerySequence, QueryTopic, Timestamp,
    TimestampRange, TopicCluster, Value,
};
use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyFloat, PyInt, PyList, PyString, PyTuple};

use crate::errors::{QueryTimeoutError, invalid, parse_seconds, to_py};
use crate::runtime::{ProcessBound, run, wait};

pub(crate) type CatalogEntry<'py> = (String, String, Bound<'py, PyAny>);
pub(crate) type DataEntry<'py> = (String, Option<String>, String, Bound<'py, PyAny>);
type ClusterTuple = (u64, i64, i64);

fn operator(name: &str) -> PyResult<Operator> {
    Operator::from_name(name).ok_or_else(|| invalid(format!("unknown query operator '{name}'")))
}

fn aggregator(name: &str) -> PyResult<Aggregator> {
    Aggregator::from_name(name).ok_or_else(|| invalid(format!("unknown aggregator '{name}'")))
}

fn shown(value: &Bound<'_, PyAny>) -> Option<String> {
    value
        .str()
        .ok()
        .map(|text| text.to_string_lossy().into_owned())
}

fn unsupported(value: &Bound<'_, PyAny>) -> PyErr {
    PyTypeError::new_err(match shown(value) {
        Some(text) => format!("Unsupported query value: {text}"),
        None => "Unsupported query value".to_owned(),
    })
}

fn scalar(value: &Bound<'_, PyAny>) -> PyResult<Value> {
    if let Ok(flag) = value.cast::<PyBool>() {
        return Ok(Value::Boolean(flag.is_true()));
    }
    if value.is_instance_of::<PyInt>() {
        return value
            .extract::<i64>()
            .map(Value::Integer)
            .map_err(|_| match shown(value) {
                Some(text) => invalid(format!("integer {text} is outside the int64 range")),
                None => invalid("integer outside the int64 range"),
            });
    }
    if let Ok(number) = value.cast::<PyFloat>() {
        return Ok(Value::Float(number.value()));
    }
    if let Ok(text) = value.cast::<PyString>() {
        return Ok(Value::Text(text.to_str()?.to_owned()));
    }
    Err(unsupported(value))
}

fn array(items: Vec<Value>) -> Option<Value> {
    macro_rules! collect {
        ($variant:ident) => {
            items
                .into_iter()
                .map(|item| match item {
                    Value::$variant(value) => Some(value),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()
                .map(Value::from)
        };
    }
    match items.first() {
        None => Some(Value::IntegerArray(Vec::new())),
        Some(Value::Integer(_)) => collect!(Integer),
        Some(Value::Float(_)) => collect!(Float),
        Some(Value::Text(_)) => collect!(Text),
        Some(Value::Boolean(_)) => collect!(Boolean),
        Some(_) => None,
    }
}

fn value(value: &Bound<'_, PyAny>) -> PyResult<Option<Value>> {
    if value.is_none() {
        return Ok(None);
    }
    let items: Vec<Bound<'_, PyAny>> = if let Ok(list) = value.cast::<PyList>() {
        list.iter().collect()
    } else if let Ok(tuple) = value.cast::<PyTuple>() {
        tuple.iter().collect()
    } else {
        return scalar(value).map(Some);
    };
    let scalars = items.iter().map(scalar).collect::<PyResult<Vec<_>>>()?;
    array(scalars).map(Some).ok_or_else(|| match shown(value) {
        Some(text) => {
            PyTypeError::new_err(format!("All values must be of the same type, got {text}"))
        }
        None => PyTypeError::new_err("All values must be of the same type"),
    })
}

fn condition(op: &str, operand: &Bound<'_, PyAny>) -> PyResult<Condition> {
    Ok(Condition::new(operator(op)?, value(operand)?))
}

pub(crate) fn build(
    sequence: Option<Vec<CatalogEntry<'_>>>,
    topic: Option<Vec<CatalogEntry<'_>>>,
    ontology: Option<Vec<DataEntry<'_>>>,
) -> PyResult<Query> {
    let mut query = Query::new();
    if let Some(entries) = sequence {
        let mut part = QuerySequence::new();
        for (key, op, operand) in &entries {
            part = part.with_condition(key, condition(op, operand)?);
        }
        query = query.append(part);
    }
    if let Some(entries) = topic {
        let mut part = QueryTopic::new();
        for (key, op, operand) in &entries {
            part = part.with_condition(key, condition(op, operand)?);
        }
        query = query.append(part);
    }
    if let Some(entries) = ontology {
        let mut part = QueryOntologyCatalog::new();
        for (field, aggregated, op, operand) in &entries {
            let aggregated = aggregated.as_deref().map(aggregator).transpose()?;
            let expression =
                QueryExpression::new(field.as_str(), aggregated, condition(op, operand)?);
            part = part.with_expression(expression);
        }
        query = query.append(part);
    }
    Ok(query)
}

pub(crate) fn deadline(timeout: Option<f64>) -> PyResult<Option<Duration>> {
    timeout
        .map(|seconds| parse_seconds("timeout", seconds))
        .transpose()
}

pub(crate) fn within<F, T>(
    py: Python<'_>,
    call: impl FnOnce() -> String,
    limit: Option<Duration>,
    future: F,
) -> PyResult<T>
where
    F: Future<Output = mosaico_core::Result<T>> + Send,
    T: Send,
{
    let Some(limit) = limit else {
        return run(py, future);
    };
    match wait(py, async move { tokio::time::timeout(limit, future).await })? {
        Ok(result) => result.map_err(to_py),
        Err(_) => Err(QueryTimeoutError::new_err(format!(
            "{} timed out after {} s",
            call(),
            limit.as_secs_f64()
        ))),
    }
}

fn tuples(clusters: Vec<TopicCluster>) -> Vec<ClusterTuple> {
    clusters
        .into_iter()
        .map(|cluster| {
            (
                cluster.id,
                cluster.first_timestamp_ns.as_ns(),
                cluster.last_timestamp_ns.as_ns(),
            )
        })
        .collect()
}

#[pyclass(frozen, module = "mosaicolabs._core")]
pub(crate) struct ResponseTopic(ProcessBound<QueryResponseItemTopic>);

impl ResponseTopic {
    pub(crate) fn new(topic: QueryResponseItemTopic) -> Self {
        Self(ProcessBound::new(topic))
    }
}

#[pymethods]
impl ResponseTopic {
    #[getter]
    fn locator(&self) -> PyResult<String> {
        Ok(self.0.get()?.locator().to_owned())
    }

    #[getter]
    fn sequence_name(&self) -> PyResult<String> {
        Ok(self.0.get()?.sequence_name().to_owned())
    }

    #[getter]
    fn name(&self) -> PyResult<String> {
        Ok(self.0.get()?.name().to_owned())
    }

    #[getter]
    fn ontology_tag(&self) -> PyResult<String> {
        Ok(self.0.get()?.ontology_tag().to_owned())
    }

    fn __eq__(&self, other: &Self) -> PyResult<bool> {
        Ok(self.0.get()? == other.0.get()?)
    }

    #[pyo3(signature = (clustering_dt_ns, start_timestamp_ns = None, end_timestamp_ns = None, timeout = None))]
    fn clusterize(
        &self,
        py: Python<'_>,
        clustering_dt_ns: u64,
        start_timestamp_ns: Option<i64>,
        end_timestamp_ns: Option<i64>,
        timeout: Option<f64>,
    ) -> PyResult<Vec<ClusterTuple>> {
        let topic = self.0.get()?;
        let limit = deadline(timeout)?;
        let range = TimestampRange::new(
            start_timestamp_ns.map(Timestamp::from_ns),
            end_timestamp_ns.map(Timestamp::from_ns),
        );
        within(
            py,
            || format!("clusterize of topic '{}'", topic.locator()),
            limit,
            topic.clusterize(clustering_dt_ns, range),
        )
        .map(tuples)
    }
}

fn handles<'a>(
    topics: &'a [Bound<'_, ResponseTopic>],
) -> PyResult<Vec<&'a QueryResponseItemTopic>> {
    topics.iter().map(|topic| topic.get().0.get()).collect()
}

#[pyfunction]
#[pyo3(signature = (topics, clustering_dt_ns, clustering_map, timeout = None))]
pub(crate) fn clusterize_topics(
    py: Python<'_>,
    topics: Vec<Bound<'_, ResponseTopic>>,
    clustering_dt_ns: u64,
    clustering_map: HashMap<String, u64>,
    timeout: Option<f64>,
) -> PyResult<Vec<(String, Vec<ClusterTuple>)>> {
    let topics = handles(&topics)?;
    let limit = deadline(timeout)?;
    let mut options = ClusterOptions::new().clustering_dt_ns(clustering_dt_ns);
    options.clustering_map = clustering_map;
    let clusters = within(
        py,
        || "clusterize_all".to_owned(),
        limit,
        mosaico_core::clusterize_topics(&topics, &options),
    )?;
    Ok(clusters
        .into_iter()
        .map(|(name, clusters)| (name, tuples(clusters)))
        .collect())
}

#[pyfunction]
#[pyo3(signature = (topics, intersect_dt_ns, clustering_dt_ns, clustering_map, timeout = None))]
pub(crate) fn intersect_topics(
    py: Python<'_>,
    topics: Vec<Bound<'_, ResponseTopic>>,
    intersect_dt_ns: u64,
    clustering_dt_ns: u64,
    clustering_map: HashMap<String, u64>,
    timeout: Option<f64>,
) -> PyResult<Vec<ClusterTuple>> {
    let topics = handles(&topics)?;
    let limit = deadline(timeout)?;
    let mut options = IntersectOptions::new()
        .intersect_dt_ns(intersect_dt_ns)
        .clustering_dt_ns(clustering_dt_ns);
    options.clustering_map = clustering_map;
    within(
        py,
        || "intersect".to_owned(),
        limit,
        mosaico_core::intersect_topics(&topics, &options),
    )
    .map(tuples)
}
