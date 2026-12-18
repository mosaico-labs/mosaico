"""
Query Responses.

The classes returned by
[`MosaicoClient.query()`][mosaicolabs.comm.MosaicoClient.query]: a
[`QueryResponse`][mosaicolabs.query.response.QueryResponse] holds the matching
sequences, each a [`QueryResponseItem`][mosaicolabs.query.response.QueryResponseItem]
with its matching topics. Items and topics compute, on the server, the time
intervals where the data expressions of the query hold (`clusterize`,
`clusterize_all`) or where several topics match at once (`intersect`).
"""

from __future__ import annotations

import operator
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, ClassVar, Dict, List, Optional, Tuple, Union, overload

from mosaicolabs import _core
from mosaicolabs.errors import InvalidArgumentError
from mosaicolabs.query.builders import QuerySequence, QueryTopic
from mosaicolabs.query.expressions import (
    _QuerySequenceExpression,
    _QueryTopicExpression,
)
from mosaicolabs.query.topic_cluster import TimestampRange, TopicCluster

_U64_MAX = 2**64 - 1


_I64_MIN = -(2**63)


_I64_MAX = 2**63 - 1


def _text(name: str, value: Any) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{name} must be a str, not {type(value).__name__}")
    return value


def _number(value: int) -> str:
    return (
        str(value)
        if value.bit_length() <= 256
        else f"an integer of {value.bit_length()} bits"
    )


def _timestamp(name: str, value: Any) -> Optional[int]:
    if value is None:
        return None
    if isinstance(value, bool):
        raise TypeError(f"{name} must be an int, not bool")
    try:
        number = operator.index(value)
    except TypeError as e:
        raise TypeError(f"{name} must be an int, not {type(value).__name__}") from e
    if not _I64_MIN <= number <= _I64_MAX:
        raise InvalidArgumentError(
            f"{name} must fit in an int64, got {_number(number)}"
        )
    return number


def _timeout(timeout: Optional[float]) -> Optional[float]:
    if timeout is None:
        return None
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
        raise TypeError(
            f"timeout must be a number of seconds or None, not {type(timeout).__name__}"
        )
    try:
        return float(timeout)
    except OverflowError as e:
        raise InvalidArgumentError("timeout too large") from e


def _dt(name: str, value: Any) -> int:
    if value is None:
        return 0
    if isinstance(value, bool):
        raise TypeError(f"{name} must be an int, not bool")
    try:
        number = operator.index(value)
    except TypeError as e:
        raise TypeError(f"{name} must be an int, not {type(value).__name__}") from e
    if not 0 <= number <= _U64_MAX:
        raise InvalidArgumentError(
            f"{name} must be between 0 and 2**64 - 1, got {_number(number)}"
        )
    return number


def _cluster_dt(name: str, value: Any) -> int:
    if value is None:
        return _dt(
            "QueryResponseItemTopic.DEFAULT_CLUSTERING_DT",
            QueryResponseItemTopic.DEFAULT_CLUSTERING_DT,
        )
    return _dt(name, value)


def _clustering_map(clustering_map: Optional[Mapping[str, int]]) -> Dict[str, int]:
    if clustering_map is None:
        return {}
    if not isinstance(clustering_map, Mapping):
        raise TypeError(
            f"clustering_map must be a dict, not {type(clustering_map).__name__}"
        )
    entries = {}
    for tag, dt in clustering_map.items():
        entries[_text("a clustering_map key", tag)] = _cluster_dt(
            f"clustering_map[{tag!r}]", dt
        )
    return entries


def _bounds(timestamp_range: Any) -> Tuple[Optional[int], Optional[int]]:
    if timestamp_range is None:
        return None, None
    try:
        start, end = timestamp_range.start, timestamp_range.end
    except AttributeError as e:
        raise TypeError(
            f"timestamp_range must be a TimestampRange, not {type(timestamp_range).__name__}"
        ) from e
    return _timestamp("timestamp_range.start", start), _timestamp(
        "timestamp_range.end", end
    )


def _clusters(raw: List[Tuple[int, int, int]]) -> List[TopicCluster]:
    return [
        TopicCluster(id=id, timerange=TimestampRange(start=start, end=end))
        for id, start, end in raw
    ]


def _handles(topics: Sequence[Any], what: str) -> List[_core.ResponseTopic]:
    handles = []
    for topic in topics:
        if not isinstance(topic, QueryResponseItemTopic):
            raise TypeError(
                f"{what} must hold QueryResponseItemTopic objects, not {type(topic).__name__}"
            )
        handles.append(topic._core)
    return handles


def _intersect(
    topics: List[Any],
    intersect_dt_ns: Optional[int],
    clustering_map: Optional[Mapping[str, int]],
    override_clustering_dt_ns: Optional[int],
    timeout: Optional[float],
) -> List[TopicCluster]:
    handles = _handles(topics, "intersect")
    raw = _core.intersect_topics(
        handles,
        _dt("intersect_dt_ns", intersect_dt_ns),
        _cluster_dt("override_clustering_dt_ns", override_clustering_dt_ns),
        _clustering_map(clustering_map),
        _timeout(timeout),
    )
    return _clusters(raw)


@dataclass
class QueryResponseItemSequence:
    """
    A sequence that matched a query.

    Attributes:
        name (str): The name of the sequence.
    """

    name: str


class QueryResponseItemTopic:
    """
    A topic that matched a query.

    The topic keeps the data expressions of the query: the expressions of its
    [`QueryOntologyCatalog`][mosaicolabs.query.builders.QueryOntologyCatalog]
    whose path starts with the ontology tag of the topic (for example
    `IMU.Q.acceleration.x.gt(5.0)` for an `IMU` topic).
    [`clusterize()`][mosaicolabs.query.response.QueryResponseItemTopic.clusterize]
    and [`intersect()`][mosaicolabs.query.response.QueryResponseItemTopic.intersect]
    ask the server when, in the data of the topic, these expressions hold.
    Changing the query builders afterwards changes nothing.

    Two topics are equal when they come from the same client, with the same
    locator and the same data expressions on their ontology tag. Topics cannot be
    hashed.

    Attributes:
        locator (str): The locator of the topic: the sequence name followed by the
            topic name (e.g., `seq1/front_camera/image_raw`).
        ontology_tag (str): The ontology tag of the topic data (e.g., "IMU").
        name (str): The name of the topic in its sequence, starting with `/`
            (e.g., `/front_camera/image_raw`).
        sequence_name (str): The name of the sequence of the topic.
    """

    __slots__ = ("_core", "locator", "ontology_tag", "name", "sequence_name")
    DEFAULT_CLUSTERING_DT: ClassVar[int] = 0
    """
    The clustering gap, in nanoseconds, used when a call does not give one:
    `clustering_dt_ns=None` in `clusterize()`, `override_clustering_dt_ns=None`
    in `clusterize_all()` and `intersect()`, and `None` values in
    `clustering_map`.

    The default, 0, gives one cluster from the first match to the last. The value
    is read at each call, so setting `QueryResponseItemTopic.DEFAULT_CLUSTERING_DT`
    changes it for all topics. Setting it on a single topic raises
    `AttributeError`.
    """

    def __init__(self, core: _core.ResponseTopic) -> None:
        """
        Internal constructor.

        **Do not call this directly.** Topics are returned by
        [`MosaicoClient.query()`][mosaicolabs.comm.MosaicoClient.query].
        """
        self._core = core
        self.locator: str = core.locator
        self.ontology_tag: str = core.ontology_tag
        self.name: str = core.name
        self.sequence_name: str = core.sequence_name

    def clusterize(
        self,
        clustering_dt_ns: Optional[int] = None,
        timestamp_range: Optional[TimestampRange] = None,
        *,
        timeout: Optional[float] = None,
    ) -> List[TopicCluster]:
        """
        Computes the time intervals where the data expressions of the query hold
        on this topic.

        It uses the data expressions of the query on the ontology tag of the
        topic. Aggregated expressions (such as `.max()`) are left out, because
        they describe the whole topic and not single samples. The matching
        samples, in time order, form the clusters: a new cluster starts wherever
        two consecutive matches are more than `clustering_dt_ns` apart. A smaller
        value gives more clusters, and a larger one merges them. The value 0 is an
        exception: it gives a single cluster, from the first match to the last.

        Args:
            clustering_dt_ns (Optional[int]): The largest gap, in nanoseconds,
                between two consecutive matches of the same cluster, from 0 to
                2**64 - 1. 0 gives a single cluster. `None` uses
                `DEFAULT_CLUSTERING_DT` (0). For visual examples of how this
                parameter influences the output visit
                [the main documentation](https://docs.mosaico.dev/python-sdk/SDK/query/#topic-clusterize).
            timestamp_range (Optional[TimestampRange]): A time window that limits
                the search, start included and end excluded, as in reads. The
                start must be before the end.
            timeout (Optional[float]): Maximum time in seconds for the call, or
                `None` for no limit.

        Returns:
            List[TopicCluster]: The clusters; the first and last timestamps of
                each are both included.

        Raises:
            InvalidArgumentError: If the query has no simple expression (one
                without an aggregator, such as `.max()`) on the ontology tag of
                this topic, if the topic is still being written, or if an
                argument is out of range.
            TypeError: If an argument is of the wrong type.
            TopicNotFoundError: If the topic no longer exists.
            QueryTimeoutError: If the call takes longer than `timeout`.
            StreamClosedError: If the client is closed.

        Example: clusterize topics returning from `Query` object
            ```python
            from mosaicolabs import QueryOntologyCatalog, QuerySequence, Query, IMU, MosaicoClient

            with MosaicoClient.connect("localhost", 6726) as client:
                query = Query(
                    QuerySequence()
                    .with_user_metadata("environment.visibility", lt=50)
                    .with_name_match("test_drive"),
                    QueryOntologyCatalog()
                    .with_expression(IMU.Q.acceleration.x.gt(5.0))
                    .with_expression(IMU.Q.timestamp_ns.gt(1700134567)),
                )
                qresponse = client.query(query=query)
                for item in qresponse:
                    print(f"Sequence: {item.sequence.name}")
                    for topic in item.topics:
                        spans = [
                            (cluster.timerange.start, cluster.timerange.end)
                            for cluster in topic.clusterize()
                        ]
                        print(f"{topic.name}: {spans}")
            ```
        """
        start, end = _bounds(timestamp_range)
        raw = self._core.clusterize(
            _cluster_dt("clustering_dt_ns", clustering_dt_ns),
            start,
            end,
            _timeout(timeout),
        )
        return _clusters(raw)

    def intersect(
        self,
        *query_response_item_topics: QueryResponseItemTopic,
        intersect_dt_ns: int = 0,
        clustering_map: Optional[Mapping[str, int]] = None,
        override_clustering_dt_ns: Optional[int] = None,
        timeout: Optional[float] = None,
    ) -> List[TopicCluster]:
        """
        Computes the time intervals where this topic and the others all match.

        Each topic is clustered as by
        [`clusterize()`][mosaicolabs.query.response.QueryResponseItemTopic.clusterize],
        over its whole time span, with the gap that `clustering_map` or
        `override_clustering_dt_ns` gives for its ontology tag. Each returned
        interval stands for one cluster of every topic, all overlapping, and is
        the time they have in common. With `intersect_dt_ns` above 0, clusters
        that are at most that far apart also count as overlapping. When they do
        not actually overlap, the interval is centered on the gap between them and
        lasts `intersect_dt_ns` minus the gap, so it may contain no match at all. A
        topic without any match gives an empty list. The topics must come from one
        sequence and one client. Their order does not change the result, a topic
        given twice with the same data expressions counts once, and a single topic
        gives its own clusters.

        Args:
            *query_response_item_topics (QueryResponseItemTopic): The other topics
                to intersect with this one.
            intersect_dt_ns (int): Max allowed distance (in nanoseconds) between
                clusters to be considered overlapped. 0 (the default) requires
                them to overlap. For visual examples of how this parameter
                influences the output visit the
                [main documentation](https://docs.mosaico.dev/python-sdk/SDK/query/#topics-intersect).
            clustering_map (Optional[Mapping[str, int]]): The clustering gap of
                each ontology tag, in nanoseconds. A topic whose tag is missing
                uses `override_clustering_dt_ns`.
            override_clustering_dt_ns (Optional[int]): The clustering gap of the
                topics missing from `clustering_map`. `None` uses
                `DEFAULT_CLUSTERING_DT` (0).
            timeout (Optional[float]): Maximum time in seconds for the call, or
                `None` for no limit.

        Returns:
            List[TopicCluster]: The intervals, with both bounds included.

        Raises:
            InvalidArgumentError: If the topics come from different sequences or
                clients, if the query has no simple expression (one without an
                aggregator, such as `.max()`) on the ontology tag of a topic, if a
                topic is still being written, or if an argument is out of range.
            TypeError: If a topic is not a `QueryResponseItemTopic`, or an
                argument is of the wrong type.
            TopicNotFoundError: If a topic no longer exists.
            QueryTimeoutError: If the call takes longer than `timeout`.
            StreamClosedError: If the client is closed.

        Example: intersect topics returning from `Query` object
            ```python
            from mosaicolabs import QueryOntologyCatalog, QuerySequence, Query, IMU, MosaicoClient, Temperature

            with MosaicoClient.connect("localhost", 6726) as client:
                qresponse = client.query(
                    QuerySequence().with_name("robot-1"),
                    QueryOntologyCatalog()
                    .with_expression(IMU.Q.acceleration.x.gt(5.0))
                    .with_expression(Temperature.Q.value.gt(130.0)),
                )
                for item in qresponse:
                    imu_topic = next(t for t in item.topics if t.ontology_tag == IMU.ontology_tag())
                    others = [t for t in item.topics if t is not imu_topic]

                    # Set the clustering gap of each queried type, or leave it
                    # out to use the default value (0)
                    clustering_map = {IMU.ontology_tag(): 1000, Temperature.ontology_tag(): 4000}
                    clusters = imu_topic.intersect(*others, clustering_map=clustering_map)
                    for cluster in clusters:
                        print(cluster.id, cluster.timerange.start, cluster.timerange.end)
            ```
        """
        return _intersect(
            [self, *query_response_item_topics],
            intersect_dt_ns,
            clustering_map,
            override_clustering_dt_ns,
            timeout,
        )

    def __eq__(self, other: object) -> bool:
        """
        Compares two topics: same client, locator and data expressions.

        Args:
            other (object): The object to compare with.

        Returns:
            bool: True if the topics are equal.
        """
        if not isinstance(other, QueryResponseItemTopic):
            return NotImplemented
        return (
            self.locator == other.locator
            and self.ontology_tag == other.ontology_tag
            and self.name == other.name
            and self._core == other._core
        )

    def __repr__(self) -> str:
        """
        Shows the locator, the ontology tag and the name of the topic.

        Returns:
            str: The representation of the topic.
        """
        return (
            f"QueryResponseItemTopic(locator={self.locator!r}, "
            f"ontology_tag={self.ontology_tag!r}, name={self.name!r})"
        )


class QueryResponseItem:
    """
    A sequence that matched a query, with its matching topics.

    `clusterize_all()` and `intersect()` use the `topics` list as it is when they
    are called. If you remove topics from it, for example to keep only the `IMU`
    ones, they work on the topics that are left.

    Attributes:
        sequence (QueryResponseItemSequence): The sequence.
        topics (List[QueryResponseItemTopic]): The topics of the sequence that
            matched the query.
    """

    __slots__ = ("sequence", "topics")

    def __init__(
        self, sequence: QueryResponseItemSequence, topics: List[QueryResponseItemTopic]
    ) -> None:
        """
        Creates an item. Items are returned by
        [`MosaicoClient.query()`][mosaicolabs.comm.MosaicoClient.query].

        Args:
            sequence (QueryResponseItemSequence): The sequence.
            topics (List[QueryResponseItemTopic]): The matching topics of the
                sequence.
        """
        self.sequence = sequence
        self.topics = topics

    def clusterize_all(
        self,
        clustering_map: Optional[Mapping[str, int]] = None,
        override_clustering_dt_ns: Optional[int] = None,
        *,
        timeout: Optional[float] = None,
    ) -> Dict[str, List[TopicCluster]]:
        """
        Calls [`clusterize()`][mosaicolabs.query.response.QueryResponseItemTopic.clusterize]
        on every topic of the item.

        Before any clustering request is sent, every topic is checked: the query
        must have a simple expression (one without an aggregator, such as
        `.max()`) on its ontology tag, and the topic must be finalized, not still
        being written. If one topic fails a check, the whole call raises. The
        requests then run a few at a time, and the first one that fails stops the
        others. An item with no topics returns an empty dict without contacting
        the server, even if the client is closed.

        Args:
            clustering_map (Optional[Mapping[str, int]]): The clustering gap of
                each ontology tag, in nanoseconds. A topic whose tag is missing
                uses `override_clustering_dt_ns`.
            override_clustering_dt_ns (Optional[int]): The clustering gap of the
                topics missing from `clustering_map`. `None` uses
                `DEFAULT_CLUSTERING_DT` (0).
            timeout (Optional[float]): Maximum time in seconds for the whole
                call, or `None` for no limit.

        Returns:
            Dict[str, List[TopicCluster]]: The clusters of each topic, by topic
                name. With two topics of the same name, the last one wins.

        Raises:
            InvalidArgumentError: If the query has no simple expression (one
                without an aggregator, such as `.max()`) on the ontology tag of a
                topic, if a topic is still being written, or if an argument is out
                of range.
            TypeError: If `topics` holds something else than
                `QueryResponseItemTopic` objects, or an argument is of the wrong
                type.
            TopicNotFoundError: If a topic no longer exists.
            QueryTimeoutError: If the call takes longer than `timeout`.
            StreamClosedError: If the client is closed.

        Example: clusterize all topics belonging to the sequence returning from `Query` object
            ```python
            from mosaicolabs import IMU, MosaicoClient, Query, QueryOntologyCatalog, QuerySequence

            with MosaicoClient.connect("localhost", 6726) as client:
                query = Query(
                    QuerySequence().with_name_match("robot-1"),
                    QueryOntologyCatalog().with_expression(IMU.Q.acceleration.x.gt(5.0)),
                )
                for item in client.query(query=query):
                    # Merge the matches closer than 5 ms into one cluster
                    clusters_dict = item.clusterize_all(override_clustering_dt_ns=int(5e6))
                    for t_name, clusters in clusters_dict.items():
                        print(f"{t_name}:", ", ".join(str(cluster) for cluster in clusters))
            ```
        """
        pairs = _core.clusterize_topics(
            _handles(self.topics, "topics"),
            _cluster_dt("override_clustering_dt_ns", override_clustering_dt_ns),
            _clustering_map(clustering_map),
            _timeout(timeout),
        )
        return {name: _clusters(raw) for name, raw in pairs}

    def intersect(
        self,
        *query_response_item: QueryResponseItem,
        intersect_dt_ns: int = 0,
        clustering_map: Optional[Mapping[str, int]] = None,
        override_clustering_dt_ns: Optional[int] = None,
        timeout: Optional[float] = None,
    ) -> List[TopicCluster]:
        """
        Computes the time intervals where all the topics of this item, and of the
        items given, match at once.

        It is [`QueryResponseItemTopic.intersect()`][mosaicolabs.query.response.QueryResponseItemTopic.intersect]
        on the topics of all the items, which must come from one sequence.

        Args:
            *query_response_item (QueryResponseItem): Other items of the same
                sequence whose topics join the intersection.
            intersect_dt_ns (int): Max allowed distance (in nanoseconds) between
                clusters to be considered overlapped. 0 (the default) requires
                them to overlap. For visual examples of how this parameter
                influences the output visit the
                [main documentation](https://docs.mosaico.dev/python-sdk/SDK/query/#sequences-intersect).
            clustering_map (Optional[Mapping[str, int]]): The clustering gap of
                each ontology tag, in nanoseconds. A topic whose tag is missing
                uses `override_clustering_dt_ns`.
            override_clustering_dt_ns (Optional[int]): The clustering gap of the
                topics missing from `clustering_map`. `None` uses
                `DEFAULT_CLUSTERING_DT` (0).
            timeout (Optional[float]): Maximum time in seconds for the call, or
                `None` for no limit.

        Returns:
            List[TopicCluster]: The intervals, with both bounds included.

        Raises:
            InvalidArgumentError: If there are no topics, if the topics come from
                different sequences or clients, if the query has no simple
                expression (one without an aggregator, such as `.max()`) on the
                ontology tag of a topic, if a topic is still being written, or if
                an argument is out of range.
            TypeError: If an item is not a `QueryResponseItem`, or an argument is
                of the wrong type.
            TopicNotFoundError: If a topic no longer exists.
            QueryTimeoutError: If the call takes longer than `timeout`.
            StreamClosedError: If the client is closed.

        Example: intersect among all topics belonging to the same sequence returning from `Query` object
            ```python
            from mosaicolabs import IMU, MosaicoClient, Pressure, Query, QueryOntologyCatalog, QuerySequence, Temperature

            with MosaicoClient.connect("localhost", 6726) as client:
                query = Query(
                    QuerySequence().with_name_match("robot-1"),
                    QueryOntologyCatalog()
                    .with_expression(IMU.Q.acceleration.z.gt(5.0))  # Multi ontology query
                    .with_expression(Pressure.Q.value.lt(1.0))
                    .with_expression(Temperature.Q.value.eq(500.0)),
                )
                for item in client.query(query=query):
                    intersected = item.intersect(override_clustering_dt_ns=2000)
                    for cluster in intersected:
                        print(cluster.id, cluster.timerange.start, cluster.timerange.end)
            ```
        """
        topics = list(self.topics)
        for item in query_response_item:
            if not isinstance(item, QueryResponseItem):
                raise TypeError(
                    f"intersect takes QueryResponseItem objects, not {type(item).__name__}"
                )
            topics.extend(item.topics)
        return _intersect(
            topics, intersect_dt_ns, clustering_map, override_clustering_dt_ns, timeout
        )

    def __eq__(self, other: object) -> bool:
        """
        Compares two items: same sequence and equal topics, in order.

        Args:
            other (object): The object to compare with.

        Returns:
            bool: True if the items are equal.
        """
        if not isinstance(other, QueryResponseItem):
            return NotImplemented
        return self.sequence == other.sequence and self.topics == other.topics

    def __repr__(self) -> str:
        """
        Shows the sequence and the topics of the item.

        Returns:
            str: The representation of the item.
        """
        return f"QueryResponseItem(sequence={self.sequence!r}, topics={self.topics!r})"


class QueryResponse:
    """
    The results of a query: the matching sequences, sorted by name, each with its
    matching topics, also sorted by name.

    A response is never `None`: it is empty when nothing matches. It supports
    `len()`, iteration, indexing and slicing, and equality (the same query run
    twice on the same client gives equal responses, if the data has not changed).
    It cannot be hashed. Its methods turn the results back into query builders,
    for multi-stage filtering.

    Example:
        ```python
        from mosaicolabs import MosaicoClient, IMU, Floating64, QueryOntologyCatalog

        with MosaicoClient.connect("localhost", 6726) as client:
            # Filter IMU data by a specific acquisition second
            qresponse = client.query(
                QueryOntologyCatalog(IMU.Q.timestamp_ns.lt(1770282868))
            )
            # Results are grouped by sequence
            for item in qresponse:
                print(f"Sequence: {item.sequence.name}")
                print(f"Topics: {[topic.name for topic in item.topics]}")

            # Filter primitive Floating64 telemetry by value
            qresponse = client.query(
                QueryOntologyCatalog(Floating64.Q.data.gt(100.0))
            )
            print(f"{len(qresponse)} sequences match")
        ```

    Attributes:
        items (List[QueryResponseItem]): The items matching the query.
    """

    __slots__ = ("items",)

    def __init__(self, items: Optional[List[QueryResponseItem]] = None) -> None:
        """
        Creates a response. Responses are returned by
        [`MosaicoClient.query()`][mosaicolabs.comm.MosaicoClient.query].

        Args:
            items (Optional[List[QueryResponseItem]]): The items, copied into a
                new list. `None` gives an empty response.
        """
        self.items: List[QueryResponseItem] = [] if items is None else list(items)

    def __len__(self) -> int:
        """
        Returns the number of items in the response.

        Returns:
            int: The number of matching sequences.
        """
        return len(self.items)

    def __iter__(self) -> Iterator[QueryResponseItem]:
        """
        Iterates over the items of the response.

        Returns:
            Iterator[QueryResponseItem]: An iterator over the items.
        """
        return iter(self.items)

    @overload
    def __getitem__(self, index: int) -> QueryResponseItem: ...

    @overload
    def __getitem__(self, index: slice) -> List[QueryResponseItem]: ...

    def __getitem__(
        self, index: Union[int, slice]
    ) -> Union[QueryResponseItem, List[QueryResponseItem]]:
        """
        Returns an item by its index, or a list of items by a slice.

        Args:
            index (Union[int, slice]): The index or the slice.

        Returns:
            Union[QueryResponseItem, List[QueryResponseItem]]: The item, or the
                list of items of the slice.

        Raises:
            IndexError: If the index is out of range.
        """
        return self.items[index]

    def is_empty(self) -> bool:
        """
        Checks if the response has no results.

        Returns:
            bool: True if no sequence matched the query.
        """
        return not self.items

    def to_query_sequence(self) -> QuerySequence:
        """
        Converts the response into a `QuerySequence` builder that matches its
        sequences.

        This allows for further filtering on the set of sequences returned in this
        response. Chaining two queries this way is needed when the `QueryTopic`
        part and the other conditions concern different topics of the same
        sequences: in a single query, every topic of the response satisfies the
        `QueryTopic` part, and the expressions of the `QueryOntologyCatalog` part
        are searched only in these topics. In the example below, the GPS condition
        and the name of the log topic concern two different topics, so a single
        query with both would match nothing. Expressions on different ontology tags
        in one `QueryOntologyCatalog` need no chaining: a sequence matches when
        each tag has a matching topic in it.

        Example:
            ```python
            from mosaicolabs import GPS, MosaicoClient, QueryOntologyCatalog, QueryTopic, String

            with MosaicoClient.connect("localhost", 6726) as client:
                # Broad Search: Find sequences with high-precision GPS
                initial_response = client.query(QueryOntologyCatalog(GPS.Q.status.status.eq(2)))

                # Chaining: Use results to "lock" the domain and find specific data in those sequences
                # on a different topic
                if not initial_response.is_empty():
                    final_response = client.query(
                        initial_response.to_query_sequence(),  # The "locked" sequence domain
                        QueryTopic().with_name("/localization/log_string"),  # Target a specific log topic
                        QueryOntologyCatalog(String.Q.data.match("*[ERR]*")),  # Filter by content substring
                    )
            ```

        Returns:
            QuerySequence: A builder that matches the names of the sequences of
                the response.

        Raises:
            InvalidArgumentError: If the response is empty.
        """
        if not self.items:
            raise InvalidArgumentError(
                "Cannot create a 'QuerySequence' builder from an empty response"
            )
        names = sorted({item.sequence.name for item in self.items})
        return QuerySequence._from_expressions(
            _QuerySequenceExpression(full_path="name", op="in", value=names)
        )

    def to_query_topic(self) -> QueryTopic:
        """
        Converts the response into a `QueryTopic` builder that matches its topic
        names.

        Useful for narrowing down a search to the topics found in this response.
        A topic name matches in every sequence, so combine it with
        [`to_query_sequence()`][mosaicolabs.query.response.QueryResponse.to_query_sequence]
        to stay within the sequences of the response. Even then, a topic name
        found in one of these sequences also matches the topics with that name in
        the other ones.

        Example:
            ```python
            from mosaicolabs import MosaicoClient, QueryOntologyCatalog, QuerySequence, QueryTopic, String

            with MosaicoClient.connect("localhost", 6726) as client:
                initial_response = client.query(
                    QueryTopic().with_name("/localization/log_string"),  # Target a specific log topic
                    QuerySequence().with_name_match("test_winter_2025_*"),  # Filter by sequence name
                )

                # Chaining: Use results to "lock" the domain and find specific log-patterns in those topics
                if not initial_response.is_empty():
                    final_response = client.query(
                        initial_response.to_query_sequence(),  # Stay in these sequences
                        initial_response.to_query_topic(),  # The "locked" topic domain
                        QueryOntologyCatalog(String.Q.data.match("*[ERR]*")),  # Filter by content substring
                    )
            ```

        Returns:
            QueryTopic: A builder that matches the names of the topics of the
                response.

        Raises:
            InvalidArgumentError: If the response is empty.
        """
        if not self.items:
            raise InvalidArgumentError(
                "Cannot create a 'QueryTopic' builder from an empty response"
            )
        names = sorted({topic.name for item in self.items for topic in item.topics})
        return QueryTopic._from_expressions(
            _QueryTopicExpression(full_path="name", op="in", value=names)
        )

    def __eq__(self, other: object) -> bool:
        """
        Compares two responses: equal items, in order.

        Args:
            other (object): The object to compare with.

        Returns:
            bool: True if the responses are equal.
        """
        if not isinstance(other, QueryResponse):
            return NotImplemented
        return self.items == other.items

    def __repr__(self) -> str:
        """
        Shows the items of the response.

        Returns:
            str: The representation of the response.
        """
        return f"QueryResponse(items={self.items!r})"
