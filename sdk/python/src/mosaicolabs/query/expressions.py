from typing import Any, Optional


class _QueryExpression:
    """
    Base class for all atomic comparison operations in the Mosaico Query DSL.

    A `_QueryExpression` represents the smallest indivisible unit of a query.
    It is typically not instantiated directly by the user, but is instead the result
    of a terminal method call on a queryable field (e.g., `.gt()`, `.eq()`, `.between()`)
    via the **`.Q` query proxy**.

    The class manages the expression lifecycle in a Query:

    1.  **Generation**: A user calls `IMU.Q.acceleration.x.gt(9.8)`, which generates
        a [`_QueryCatalogExpression`][mosaicolabs.query.expressions._QueryCatalogExpression] (a subclass of this class).
    2.  **Validation**: A [Builder][mosaicolabs.query.builders] receives the expression
        and validates its type and key uniqueness.
    3.  **Serialization**: [`MosaicoClient.query()`][mosaicolabs.comm.MosaicoClient.query]
        passes the field, operator, value and aggregator of the expression to the
        Rust core, which builds the request sent to the platform.

    Attributes:
        full_path (str): The complete, dot-separated path to the target field on the platform.
        op (str): The operator (e.g., `"eq"`, `"gt"`, `"between"`).
        value (Any): The comparison value or data structure (e.g., a constant, a list for `"in"`, or a range for `"between"`).
        aggregator (Optional[str]): The aggregator applied to the field before the comparison (e.g., `"max"`), if any.
    """

    def __init__(
        self,
        full_path: str,
        op: str,
        value: Any,
        aggregator: Optional[str] = None,
    ):
        # self.key is the full path used in the final query dict, e.g., "GPS.status".
        # Aggregated expressions share the key of the field and carry the aggregator
        # apart, e.g., "GPS.status" with `"max"`
        self.key = full_path
        self.aggregator = aggregator

        self.op = op
        self.value = value


class _QueryTopicExpression(_QueryExpression):
    """
    An atomic comparison unit specialized for the **Topic Catalog** context.

    This class is utilized exclusively by the [`QueryTopic`][mosaicolabs.query.builders.QueryTopic]
    builder to filter topics based on system attributes (like `name` or `ontology_tag`)
    and nested user metadata.

    The [`QueryTopic`][mosaicolabs.query.builders.QueryTopic] class enforces that all
    provided expressions are instances of this type to prevent cross-domain query
    contamination.

    **Internal Translation Example:**

    | User Call | Internal Translation |
    | --- | --- |
    | `QueryTopic().with_user_metadata("calibrated", eq=True)` | `_QueryTopicExpression("user_metadata.calibrated", "eq", True)` |
    | `QueryTopic().with_name("camera_front")` | `_QueryTopicExpression("name", "eq", "camera_front")` |
    | `QueryTopic().with_ontology_tag("imu")` | `_QueryTopicExpression("ontology_tag", "eq", "imu")` |

    """

    pass


class _QuerySequenceExpression(_QueryExpression):
    """
    An atomic comparison unit specialized for the **Sequence Catalog** context.

    This class represents filters targeting high-level sequence containers.
    It is the only expression type accepted by the
    [`QuerySequence`][mosaicolabs.query.builders.QuerySequence] builder.

    It handles fields such as the sequence `name`, `created_at_ns`, or custom
    entries within the sequence's `user_metadata`.

    **Internal Translation Example:**

    | User Call | Internal Translation |
    | --- | --- |
    | `QuerySequence().with_user_metadata("project", eq="Apollo")` | `_QuerySequenceExpression("user_metadata.project", "eq", "Apollo")` |
    | `QuerySequence().with_name("Apollo")` | `_QuerySequenceExpression("name", "eq", "Apollo")` |
    | `QuerySequence().with_created_timestamp(time_start=1704067200_000000000)` | `_QuerySequenceExpression("created_at_ns", "geq", 1704067200_000000000)` |

    """

    pass


class _QueryCatalogExpression(_QueryExpression):
    """
    An atomic comparison unit specialized for **Data Ontology** (Sensor Payload) filtering.

    This expression type is used by the
    [`QueryOntologyCatalog`][mosaicolabs.query.builders.QueryOntologyCatalog] builder
    to filter actual sensor data values across the entire platform.

    Because ontology queries target specific fields within a sensor payload (e.g.,
    accelerometer readings), these expressions use fully qualified dot-notated paths
    prefixed by the ontology tag.

    **Internal Translation Example:**

    | User Call | Internal Translation |
    | --- | --- |
    | `IMU.Q.acceleration.x.gt(9.8)` | `_QueryCatalogExpression("IMU.acceleration.x", "gt", 9.8)` |
    | `IMU.Q.acceleration.y.gt(9.8)` | `_QueryCatalogExpression("IMU.acceleration.y", "gt", 9.8)` |
    | `IMU.Q.acceleration.z.gt(9.8)` | `_QueryCatalogExpression("IMU.acceleration.z", "gt", 9.8)` |

    """

    def get_expr_tag(self) -> str:
        """
        Returns the ontology tag the expression refers to as a string. For example:
        IMU.Q.acceleration.x.gt(9.8) -> imu
        GPS.Q.position.x.lt(1.0) -> gps
        """
        return self.key.split(".")[0]
