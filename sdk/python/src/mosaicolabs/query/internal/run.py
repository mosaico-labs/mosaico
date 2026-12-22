"""
Query Execution.

Internal helpers of
[`MosaicoClient.query()`][mosaicolabs.comm.MosaicoClient.query]: they turn the
parts of a query built with the Python builders into the entries the Rust core
expects (field, operator, value and aggregator), run the query through the core,
and wrap the matching sequences and topics in a
[`QueryResponse`][mosaicolabs.query.response.QueryResponse].
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Tuple, Type

from mosaicolabs import _core, telemetry
from mosaicolabs.errors import InvalidArgumentError
from mosaicolabs.query.builders import (
    Query,
    QueryOntologyCatalog,
    QuerySequence,
    QueryTopic,
)
from mosaicolabs.query.expressions import (
    _QueryCatalogExpression,
    _QueryExpression,
    _QuerySequenceExpression,
    _QueryTopicExpression,
)
from mosaicolabs.query.response import (
    QueryResponse,
    QueryResponseItem,
    QueryResponseItemSequence,
    QueryResponseItemTopic,
    _timeout,
)

_SDK_OPERATORS = frozenset(
    {
        "eq",
        "neq",
        "lt",
        "leq",
        "gt",
        "geq",
        "between",
        "outside",
        "in",
        "match",
        "ex",
        "nex",
    }
)


_SDK_AGGREGATORS = frozenset(
    {
        "max",
        "min",
        "range",
        "count",
        "count_valid",
        "mean",
        "var",
        "std",
        "first",
        "last",
        "rate",
    }
)


_SDK_EXPRESSIONS: Dict[str, Type[_QueryExpression]] = {
    "ontology": _QueryCatalogExpression,
    "topic": _QueryTopicExpression,
    "sequence": _QuerySequenceExpression,
}


_PARTS: Tuple[Tuple[type, str], ...] = (
    (QuerySequence, "sequence"),
    (QueryTopic, "topic"),
    (QueryOntologyCatalog, "ontology"),
)


def _sdk_expression(expr: Any, scope: str) -> Tuple[str, str, Any, Optional[str]]:
    if not isinstance(expr, _SDK_EXPRESSIONS[scope]):
        raise TypeError(
            f"Invalid expression type: expected a {_SDK_EXPRESSIONS[scope].__name__}, "
            f"but got '{type(expr).__name__}'."
        )
    key = expr.key
    op = expr.op
    if type(op) is not str or op not in _SDK_OPERATORS:
        raise InvalidArgumentError(f"unsupported operator {op!r} on field '{key}'")
    aggregator = expr.aggregator
    if aggregator is not None:
        if scope != "ontology":
            raise InvalidArgumentError(
                f"aggregator error on field `{key}`: only data fields can be aggregated"
            )
        if type(aggregator) is not str or aggregator not in _SDK_AGGREGATORS:
            raise InvalidArgumentError(
                f"aggregator error on field `{key}`: unsupported aggregator"
            )
    value = list(expr.value) if isinstance(expr.value, (list, tuple)) else expr.value
    return key, op, value, aggregator


def _catalog_entries(part: Any, scope: str) -> Optional[List[Tuple[str, str, Any]]]:
    if part is None:
        return None
    entries = [_sdk_expression(expression, scope) for expression in part.expressions()]
    return [(key, op, value) for key, op, value, _ in entries]


def _data_entries(part: Any) -> Optional[List[Tuple[str, Optional[str], str, Any]]]:
    if part is None:
        return None
    entries = [
        _sdk_expression(expression, "ontology") for expression in part.expressions()
    ]
    return [(key, aggregator, op, value) for key, op, value, aggregator in entries]


def _part_kind(part: Any) -> str:
    for kind, name in _PARTS:
        if isinstance(part, kind):
            return name
    raise TypeError(
        "a query part must be a QuerySequence, QueryTopic or QueryOntologyCatalog, "
        f"not {type(part).__name__}"
    )


def _query_entries(
    query: Query,
) -> Tuple[
    Optional[List[Tuple[str, str, Any]]],
    Optional[List[Tuple[str, str, Any]]],
    Optional[List[Tuple[str, Optional[str], str, Any]]],
]:
    parts: Dict[str, Any] = {}
    for part in query._queries:
        kind = _part_kind(part)
        if kind in parts:
            raise InvalidArgumentError(
                f"Duplicate query type detected: '{type(parts[kind]).__name__}' and "
                f"'{type(part).__name__}' are both {kind} queries. "
                "A query takes at most one part of each type."
            )
        parts[kind] = part
    return (
        _catalog_entries(parts.get("sequence"), "sequence"),
        _catalog_entries(parts.get("topic"), "topic"),
        _data_entries(parts.get("ontology")),
    )


def _run_query(
    core: _core.Client,
    queries: Tuple[Any, ...],
    query: Optional[Query],
    timeout: Optional[float],
) -> QueryResponse:
    if queries and query is not None:
        raise InvalidArgumentError("pass the query parts or query=, not both")
    if len(queries) == 1 and isinstance(queries[0], Query):
        query = queries[0]
    elif queries:
        query = Query(*queries)
    elif query is None:
        raise InvalidArgumentError("Expected input queries or a 'Query' object")
    if not isinstance(query, Query):
        raise TypeError(f"query must be a Query, not {type(query).__name__}")
    entries = _query_entries(query)
    if telemetry.enabled():
        telemetry.annotate(
            query=dict(zip(("sequence", "topic", "ontology"), entries)),
        )
    items = core.query(*entries, _timeout(timeout))
    response = QueryResponse(
        [
            QueryResponseItem(
                QueryResponseItemSequence(name=sequence_name),
                [QueryResponseItemTopic(topic) for topic in topics],
            )
            for sequence_name, topics in items
        ]
    )
    if telemetry.enabled():
        telemetry.annotate(
            result_sequences=len(response),
            result_topics=sum(len(it.topics) for it in response),
        )
    return response
