from dataclasses import dataclass
from typing import List, Optional

from mosaicolabs.enum.serialization_format import SerializationFormat
from mosaicolabs.logging_config import get_logger

# Set the hierarchical logger
logger = get_logger(__name__)


@dataclass(frozen=True)
class TopicAppMetadata:
    """
    Metadata container for a specific data topic resource.

    This class acts as a Value Object, standardizing topic and sequence
    identifiers extracted from Arrow Flight app_metadata. Being 'frozen'
    ensures the metadata remains immutable and hashable throughout its lifecycle.

    Attributes:
        name (str): The standardized name of the resource.
        sequence_name (str): The name of the sequence the resource belongs to.
        created_timestamp (int): The creation timestamp of the resource in nanoseconds.
        locked (bool): Whether the resource is locked.
        total_size_bytes (int): The aggregate size of all data chunks in bytes.
        total_chunks_count (int): The total count of data partitions (chunks)
            stored on the server.
        ontology_tag (str): The ontology tag associated with the resource.
        serialization_format (SerializationFormat): The serialization format of the resource.
        user_metadata (dict): User-defined metadata associated with the resource.
        completed_timestamp (Optional[int]): The completion timestamp of the resource in nanoseconds.
        timestamp_ns_min (Optional[int]): The minimum timestamp of the data in the topic.
        timestamp_ns_max (Optional[int]): The maximum timestamp of the data in the topic.
        total_row_count (int): The total number of rows in the topic.
    """

    name: str
    sequence_name: str
    created_timestamp: int
    locked: bool
    total_size_bytes: int
    total_chunks_count: int
    ontology_tag: str
    serialization_format: SerializationFormat
    user_metadata: dict
    completed_timestamp: Optional[int]
    timestamp_ns_min: Optional[int]
    timestamp_ns_max: Optional[int]
    total_row_count: int


@dataclass
class SessionAppMetadata:
    """
    Metadata and structural information for a Mosaico Session resource.

    This Data Transfer Object summarizes the physical and logical state of a
    session on the server, retrieved via the get_fligh_info enpoint (for a sequence).

    Attributes:
        locator (str): The locator of the session.
            The locator format is: '`sequence_name`:`session_identifier`'.
        created_timestamp (int): The UTC timestamp of when the
            resource was first initialized.
        locked (bool): Whether the session is locked.
        completed_timestamp (int): The UTC timestamp of when the
            resource was completed.
        topics (list[str]): The list of topics in the session.
    """

    locator: str
    created_timestamp: int
    locked: bool
    completed_timestamp: Optional[int]
    topics: list[str]


@dataclass(frozen=True)
class SequenceAppMetadata:
    """
    Metadata container for a specific data sequence resource.

    This class acts as a Value Object, standardizing topic and sequence
    identifiers extracted from Arrow Flight transport layers. Being 'frozen'
    ensures the metadata remains immutable and hashable throughout its lifecycle.

    Attributes:
        locator (str): The standardized name of the sequence resource.
        created_timestamp (int): The creation timestamp of the sequence in nanoseconds.
        user_metadata (dict): User-defined metadata associated with the sequence.
        sessions (List[SessionAppMetadata]): The list of session metadata objects composing the sequence.
    """

    locator: str
    created_timestamp: int
    user_metadata: dict
    sessions: List[SessionAppMetadata]
