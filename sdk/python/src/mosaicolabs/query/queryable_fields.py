"""
Queryable Fields Module.

This module defines the public queryable types, one per underlying data type
(`QueryableNumeric`, `QueryableString`, `QueryableBool`). The leaf fields of the
`.Q` proxy of a `Serializable` class work like them: when you write
`IMU.Q.acceleration.x`, the `.x` attribute you get back has the operators and
aggregators of a `QueryableNumeric` and builds the same expressions, although it
is not an instance of that class. Each type only exposes the comparison
operators that make sense for its data type (e.g. numeric fields get
`.lt()`/`.gt()`/`.between()`, string fields get `.match()`, boolean fields only
get `.eq()`), so calling an operator of another data type raises an
`AttributeError` when the expression is built, before any query is sent.

The same holds for the aggregators, which compare a single value computed over
the whole topic instead of the single samples (e.g. `.max()`, `.mean()`,
`.count()`): each class only exposes the aggregators of its data type. Boolean
fields also expose `.max()` and `.min()`, but no query can use them:
[`MosaicoClient.query()`][mosaicolabs.comm.MosaicoClient.query] raises an
[`InvalidArgumentError`][mosaicolabs.errors.InvalidArgumentError] for a query that
aggregates a boolean field (see
[`QueryableBool`][mosaicolabs.query.queryable_fields.QueryableBool]).

Because a `Queryable*` field only needs a fully-qualified, dot-notated path
(`f"{ontology_tag}.field.subfield"`) to build its `_QueryCatalogExpression`, the
classes in this module double as a class-free escape hatch for
[Unmodeled][mosaicolabs.models.core.Unmodeled] ontology models: you can build the
exact same expression a resolved class's `.Q` proxy would produce, without
resolving (or even having) that class at all - as long as you know the field's
path and its data type.

Example:
    ```python
    from mosaicolabs import MosaicoClient, QueryOntologyCatalog
    from mosaicolabs.query.queryable_fields import QueryableNumeric

    with MosaicoClient.connect("localhost", 6726) as client:
        # Equivalent to `SomeResolvedClass.Q.temperature.celsius.lt(22.0)`,
        # but requires no resolved class - only the known tag and field path.
        qresponse = client.query(
            QueryOntologyCatalog().with_expression(
                QueryableNumeric("SomeResolvedClass.temperature.celsius").lt(22.0)
            )
        )
    ```
"""

from .expressions import _QueryCatalogExpression
from .generation.mixins import (
    _QueryableBool,
    _QueryableField,
    _QueryableNumeric,
    _QueryableString,
)

# Public types for composing queryable fields


class QueryableNumeric(_QueryableField, _QueryableNumeric):
    """
    The queryable type of a numeric field.

    `IMU.Q.acceleration.x` works like a `QueryableNumeric` instance, with the
    same operators, although it is not an instance of this class; construct this
    class directly by path when no resolved class is available. It exposes the
    numeric operators `.eq()`, `.lt()`, ...
    Values passed to any operator must be `int` or `float`.

    It also exposes all the aggregators: `.max()`, `.min()`, `.range()`,
    `.count()`, `.count_valid()`, `.mean()`, `.var()`, `.std()`, `.first()`,
    `.last()` and `.rate()`. An aggregator returns a copy of the field, whose
    operators compare the aggregated value, e.g.
    `QueryableNumeric("IMU.acceleration.x").max().lt(20.0)`.

    Use it directly when you know the exact server-side field path you want to
    filter on but don't have (or don't want to construct) a `Serializable` class
    to hang a `.Q` proxy off of - most commonly for
    [`Unmodeled`][mosaicolabs.models.core.unmodeled.Unmodeled] ontology data.

    Example:
        ```python
        from mosaicolabs.query.queryable_fields import QueryableNumeric

        # Equivalent to `IMU.Q.acceleration.x.gt(9.8)`, addressed by path alone.
        expr = QueryableNumeric("IMU.acceleration.x").gt(9.8)
        ```

    Args:
        path (str): The fully-qualified, dot-notated field path, prefixed by the
            ontology tag (e.g. `"IMU.acceleration.x"`, or
            `f"{ontology_tag}.temperature.celsius"` for an unmodeled ontology).
    """

    def __init__(self, path: str):
        super().__init__(path, _QueryCatalogExpression)


class QueryableString(_QueryableField, _QueryableString):
    """
    The queryable type of a string field.

    `IMU.Q.header.frame_id` works like a `QueryableString` instance, with the
    same operators, although it is not an instance of this class; construct this
    class directly by path when no resolved class is available. It exposes the
    string operators `.eq()`, `.match()`, ...
    Values passed to any operator must be `str`.

    It also exposes the aggregators `.max()`, `.min()`, `.first()` and
    `.last()`, whose operators compare strings (lexicographically, for `.max()`
    and `.min()`), and `.count()`, `.count_valid()` and `.rate()`, which return
    a numeric field with the operators of
    [`QueryableNumeric`][mosaicolabs.query.queryable_fields.QueryableNumeric],
    e.g. `QueryableString("IMU.header.frame_id").count().gt(100)`.

    Use it directly when you know the exact server-side field path you want to
    filter on but don't have (or don't want to construct) a `Serializable` class
    to hang a `.Q` proxy off of - most commonly for
    [`Unmodeled`][mosaicolabs.models.core.unmodeled.Unmodeled] ontology data.

    Example:
        ```python
        from mosaicolabs.query.queryable_fields import QueryableString

        # Equivalent to `IMU.Q.header.frame_id.eq("imu_link")`, addressed by path alone.
        expr = QueryableString("IMU.header.frame_id").eq("imu_link")
        ```

    Args:
        path (str): The fully-qualified, dot-notated field path, prefixed by the
            ontology tag (e.g. `"IMU.header.frame_id"`, or
            `f"{ontology_tag}.status.label"` for an unmodeled ontology).
    """

    def __init__(self, path: str):
        super().__init__(path, _QueryCatalogExpression)


class QueryableBool(_QueryableField, _QueryableBool):
    """
    The queryable type of a boolean field.

    `ROI.Q.do_rectify` works like a `QueryableBool` instance, with the same
    operators, although it is not an instance of this class; construct this
    class directly by path when no resolved class is available. Booleans only
    support equality, so it exposes just `.eq()`.
    Values passed to the operator must be `bool`.

    It also exposes the aggregators `.max()` and `.min()`, but no query can use
    them: building the expression raises nothing, but
    [`MosaicoClient.query()`][mosaicolabs.comm.MosaicoClient.query] raises an
    [`InvalidArgumentError`][mosaicolabs.errors.InvalidArgumentError] for a query
    that aggregates a boolean field, before any request. To find the topics
    where at least one sample is `True`, use `.eq(True)` without an aggregator.

    Use it directly when you know the exact server-side field path you want to
    filter on but don't have (or don't want to construct) a `Serializable` class
    to hang a `.Q` proxy off of - most commonly for
    [`Unmodeled`][mosaicolabs.models.core.unmodeled.Unmodeled] ontology data.

    Example:
        ```python
        from mosaicolabs.query.queryable_fields import QueryableBool

        # Equivalent to `ROI.Q.do_rectify.eq(True)`, addressed by path alone.
        expr = QueryableBool("ROI.do_rectify").eq(True)
        ```

    Args:
        path (str): The fully-qualified, dot-notated field path, prefixed by the
            ontology tag (e.g. `"ROI.do_rectify"`, or
            `f"{ontology_tag}.status.is_online"` for an unmodeled ontology).
    """

    def __init__(self, path: str):
        super().__init__(path, _QueryCatalogExpression)
