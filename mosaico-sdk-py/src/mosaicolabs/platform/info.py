"""
Descriptions of sequences, sessions and topics returned by the server.

`SequenceInfo`, `SessionInfo` and `TopicInfo` are the payloads of the `sequence_info` and
`topic_info` actions. `TopicEndpoint` is a topic endpoint of `get_flight_info`: the ticket to
read the topic data within the requested time window, with the statistics of that data.
"""

from dataclasses import dataclass
from typing import List, Optional

from pyarrow.flight import FlightEndpoint, Ticket

from mosaicolabs.enum.serialization_format import SerializationFormat
from mosaicolabs.proto.v1 import flight_pb2, responses_pb2

from ..helpers.helpers import unpack_topic_full_path
from . import _proto_format
from ._proto_time import from_proto as timestamp_range_from_proto


class TopicEndpointError(Exception):
    """Raised when a `get_flight_info` endpoint cannot be decoded."""


class ResourceItemError(Exception):
    """
    Raised when the server can't return the information of a sequence or a topic, for
    example because it doesn't exist.

    Use [`not_found`][mosaicolabs.platform.ResourceItemError.not_found] to tell a missing
    sequence or topic apart from the other errors.

    Attributes:
        locator (str): The name of the sequence or topic.
        code (int): The error code returned by the server.
        message (str): Why the server couldn't return the information.
    """

    def __init__(self, locator: str, code: int, message: str):
        super().__init__(f"'{locator}': {message}")
        self.locator: str = locator
        self.code: int = code
        self.message: str = message

    @property
    def not_found(self) -> bool:
        """Whether the resource does not exist."""
        return self.code == responses_pb2.BatchItemError.CODE_NOT_FOUND

    @property
    def unauthorized(self) -> bool:
        """Whether the caller is not allowed to access the resource."""
        return self.code == responses_pb2.BatchItemError.CODE_UNAUTHORIZED


@dataclass(frozen=True)
class SessionInfo:
    """
    Description of a writing session, as returned by the `sequence_info` action.

    Attributes:
        locator (str): The session locator, '`sequence_name`:`session_identifier`'.
        created_timestamp (int): When the session was created, in Unix nanoseconds.
        completed_timestamp (Optional[int]): When the session was finalized, in Unix
            nanoseconds. None while the session is open.
        topics (List[str]): The full locators ('`sequence_name`/`topic_name`') of the topics
            written in the session.
    """

    locator: str
    created_timestamp: int
    completed_timestamp: Optional[int]
    topics: List[str]

    @classmethod
    def _from_proto(cls, msg: responses_pb2.SessionInfo) -> "SessionInfo":
        return cls(
            locator=msg.locator,
            created_timestamp=msg.created_at_ns,
            completed_timestamp=(
                msg.completed_at_ns if msg.HasField("completed_at_ns") else None
            ),
            topics=list(msg.topics),
        )


@dataclass(frozen=True)
class SequenceInfo:
    """
    Description of a sequence, as returned by the `sequence_info` action.

    Attributes:
        created_timestamp (int): When the sequence was created, in Unix nanoseconds.
        sessions (List[SessionInfo]): The writing sessions of the sequence.
    """

    created_timestamp: int
    sessions: List[SessionInfo]

    @classmethod
    def _from_proto(cls, msg: responses_pb2.SequenceInfo) -> "SequenceInfo":
        return cls(
            created_timestamp=msg.created_at_ns,
            sessions=[SessionInfo._from_proto(s) for s in msg.sessions],
        )


@dataclass(frozen=True)
class TopicInfo:
    """
    Description of a topic, as returned by the `topic_info` action.

    Attributes:
        created_timestamp (int): When the topic was created, in Unix nanoseconds.
        completed_timestamp (Optional[int]): When the topic upload was finalized, in Unix
            nanoseconds. None while the topic is being uploaded.
        session_locator (str): The locator of the session the topic was written in.
        ontology_tag (str): The ontology tag of the topic data.
        serialization_format (SerializationFormat): The serialization format of the topic data.
        timestamp_ns_min (Optional[int]): The lowest timestamp of the topic data. None if
            the topic has no data.
        timestamp_ns_max (Optional[int]): The highest timestamp of the topic data. None if
            the topic has no data.
        row_count (int): The number of rows of the topic data.
        size_bytes (int): The size of the topic data, in bytes.
        chunk_count (int): The number of chunks the topic data is stored in.
    """

    created_timestamp: int
    completed_timestamp: Optional[int]
    session_locator: str
    ontology_tag: str
    serialization_format: SerializationFormat
    timestamp_ns_min: Optional[int]
    timestamp_ns_max: Optional[int]
    row_count: int
    size_bytes: int
    chunk_count: int

    @classmethod
    def _from_proto(cls, msg: responses_pb2.TopicInfo) -> "TopicInfo":
        """
        Builds a `TopicInfo` from its protobuf message.

        Raises:
            ValueError: If the serialization format is unspecified or unknown, or the
                data info is missing.
        """
        if not msg.HasField("data_info"):
            raise ValueError("missing mandatory field 'data_info'")

        tmin, tmax = timestamp_range_from_proto(
            msg.data_info.interval if msg.data_info.HasField("interval") else None
        )
        return cls(
            created_timestamp=msg.created_at_ns,
            completed_timestamp=(
                msg.completed_at_ns if msg.HasField("completed_at_ns") else None
            ),
            session_locator=msg.session_locator,
            ontology_tag=msg.ontology_tag,
            serialization_format=_proto_format.from_proto(msg.serialization_format),
            timestamp_ns_min=tmin,
            timestamp_ns_max=tmax,
            row_count=msg.data_info.row_count,
            size_bytes=msg.data_info.size_bytes,
            chunk_count=msg.data_info.chunk_count,
        )


@dataclass(frozen=True)
class TopicEndpoint:
    """
    A topic endpoint of `get_flight_info`: the ticket to read the topic data within the
    requested time window, how that data is encoded, and its statistics. Without a time
    window, the statistics cover the whole topic.

    Attributes:
        sequence_name (str): The name of the sequence the topic belongs to.
        topic_name (str): The name of the topic.
        ticket (Ticket): The ticket to pass to `do_get` to read the data.
        ontology_tag (str): The ontology tag of the topic data.
        serialization_format (SerializationFormat): The serialization format of the topic data.
        row_count (int): The number of rows within the window.
        timestamp_ns_min (Optional[int]): The lowest timestamp within the window. None if
            the window holds no data.
        timestamp_ns_max (Optional[int]): The highest timestamp within the window. None if
            the window holds no data.
    """

    sequence_name: str
    topic_name: str
    ticket: Ticket
    ontology_tag: str
    serialization_format: SerializationFormat
    row_count: int
    timestamp_ns_min: Optional[int]
    timestamp_ns_max: Optional[int]

    @property
    def has_data(self) -> bool:
        """Whether the window holds any data."""
        return self.timestamp_ns_min is not None and self.timestamp_ns_max is not None

    @classmethod
    def _from_flight_endpoint(cls, endpoint: FlightEndpoint) -> "TopicEndpoint":
        """
        Decodes a topic endpoint of `get_flight_info`.

        Args:
            endpoint (FlightEndpoint): The endpoint, whose `app_metadata` is a
                `TopicEndpointAppMetadata` message.

        Returns:
            TopicEndpoint: The decoded endpoint.

        Raises:
            TopicEndpointError: If the app metadata cannot be decoded, misses the time
                window, or carries an invalid topic locator or serialization format.
        """
        try:
            msg = flight_pb2.TopicEndpointAppMetadata.FromString(endpoint.app_metadata)
        except Exception as e:
            raise TopicEndpointError(
                f"Unable to decode the endpoint app metadata: {e}"
            ) from e

        if not msg.HasField("time_window"):
            raise TopicEndpointError("Missing mandatory field 'time_window'.")

        locator_tuple = unpack_topic_full_path(msg.locator)
        if locator_tuple is None:
            raise TopicEndpointError(
                f"Invalid topic locator '{msg.locator}': cannot deduce sequence and topic name."
            )
        sequence_name, topic_name = locator_tuple

        try:
            serialization_format = _proto_format.from_proto(msg.serialization_format)
        except ValueError as e:
            raise TopicEndpointError(
                f"Invalid serialization format for topic '{msg.locator}': {e}"
            ) from e

        tmin, tmax = timestamp_range_from_proto(
            msg.time_window.interval if msg.time_window.HasField("interval") else None
        )
        return cls(
            sequence_name=sequence_name,
            topic_name=topic_name,
            ticket=endpoint.ticket,
            ontology_tag=msg.ontology_tag,
            serialization_format=serialization_format,
            row_count=msg.time_window.row_count,
            timestamp_ns_min=tmin,
            timestamp_ns_max=tmax,
        )
