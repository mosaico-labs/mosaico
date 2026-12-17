"""
Topic Handling Module.

This module provides the `TopicHandler`, which serves as a client-side handle
for an *existing* topic on the server. It allows users to inspect metadata
and create readers (`TopicDataStreamer`).
"""

from typing import Any, Dict, Optional

import pyarrow as pa
import pyarrow.flight as fl

from mosaicolabs.enum.serialization_format import SerializationFormat
from mosaicolabs.models.core.message import Message
from mosaicolabs.proto.v1 import flight_pb2

from ..comm.connection import ConnectionContext
from ..comm.resource_info import _topic_info, _topic_user_metadata
from ..helpers import (
    pack_topic_resource_name,
    sanitize_sequence_name,
    sanitize_topic_name,
)
from ..logging_config import get_logger
from ..models.platform import Topic
from .topic_reader import TopicDataStreamer

# Set the hierarchical logger
logger = get_logger(__name__)


class TopicHandler:
    """
    Represents an existing topic on the Mosaico platform.

    The `TopicHandler` provides a client-side interface for interacting with an individual
    data stream (topic). It allows users to inspect static metadata and system diagnostics (via the [`Topic`][mosaicolabs.models.platform.Topic] model),
    and access the raw message stream through a dedicated [`TopicDataStreamer`][mosaicolabs.handlers.TopicDataStreamer].

    Important: Obtaining a Handler
        Direct instantiation of this class is discouraged. Use the
        [`MosaicoClient.topic_handler()`][mosaicolabs.comm.MosaicoClient.topic_handler]
        factory method to retrieve an initialized handler.

    """

    def __init__(
        self,
        *,
        connection: ConnectionContext,
        topic_model: Topic,
        timestamp_ns_min: Optional[int],
        timestamp_ns_max: Optional[int],
    ):
        """
        Internal constructor for TopicHandler.

        **Do not call this directly.** Users should retrieve instances via
        [`MosaicoClient.topic_handler()`][mosaicolabs.comm.MosaicoClient.topic_handler],
        or by using the [`get_topic_handler()`][mosaicolabs.handlers.SequenceHandler.get_topic_handler] method from the
        [`SequenceHandler`][mosaicolabs.handlers.SequenceHandler] instance of the parent senquence.
        Internal modules should use the `TopicHandler._connect()` factory.

        Args:
            connection (ConnectionContext): The active FlightClient, bundled with the server config, for remote operations.
            topic_model (Topic): The underlying metadata and system info model for the topic.
            timestamp_ns_min (Optional[int]): The lowest timestamp (in ns) available in this topic.
            timestamp_ns_max (Optional[int]): The highest timestamp (in ns) available in this topic.
        """
        self._connection: ConnectionContext = connection
        """The FlightClient (and server config) used for remote operations."""
        self._topic: Topic = topic_model
        """The topic metadata model"""
        self._data_streamer_instance: Optional[TopicDataStreamer] = None
        """The instance of the spawned data streamer handler"""
        self._timestamp_ns_min: Optional[int] = timestamp_ns_min
        """Lowest timestamp [ns] in the sequence (among all the topics)"""
        self._timestamp_ns_max: Optional[int] = timestamp_ns_max
        """Highest timestamp [ns] in the sequence (among all the topics)"""
        self._arrow_schema: Optional[pa.StructType] = None
        """The Arrow schema of the data ontology, lazily fetched via `get_schema`"""
        self._user_metadata: Optional[Dict[str, Any]] = None
        """The user metadata of the topic, lazily fetched on first access"""

    @classmethod
    def _connect(
        cls,
        sequence_name: str,
        topic_name: str,
        connection: ConnectionContext,
    ) -> Optional["TopicHandler"]:
        """
        Internal factory method to initialize a TopicHandler from the server.
        This method reads the topic description (size, creation dates, etc.) to populate
        the `Topic` data model. The user metadata is read on first access.


        Important: **Do not call this directly**
            Users should retrieve instances via
            [`MosaicoClient.topic_handler()`][mosaicolabs.comm.MosaicoClient.topic_handler],
            or by using the [`get_topic_handler()`][mosaicolabs.handlers.SequenceHandler.get_topic_handler] method from the
            [`SequenceHandler`][mosaicolabs.handlers.SequenceHandler] instance of the parent senquence.


        Args:
            sequence_name (str): Name of the parent sequence.
            topic_name (str): Name of the topic.
            connection (ConnectionContext): An established PyArrow Flight connection, bundled with the server config.

        Returns:
            TopicHandler: An initialized handler instance, or `None` if the
                resource cannot be found or initialized.
        """
        _stzd_sequence_name = sanitize_sequence_name(sequence_name)
        _stzd_topic_name = sanitize_topic_name(topic_name)
        topic_locator = pack_topic_resource_name(_stzd_sequence_name, _stzd_topic_name)
        try:
            topic_info = _topic_info(connection.flight_client, topic_locator)
        except fl.FlightUnauthorizedError as e:
            raise e
        except Exception as e:
            logger.error(
                f"Server error while asking for the description of topic '{topic_locator}', '{e}'"
            )
            return None

        topic_model = Topic._from_info(
            sequence_name=_stzd_sequence_name,
            name=_stzd_topic_name,
            info=topic_info,
        )

        # The ontology schema is not fetched here: `get_schema` requires the server
        # to read the topic data from the store, so it is deferred to `ontology_schema`.
        return cls(
            connection=connection,
            topic_model=topic_model,
            timestamp_ns_min=topic_info.timestamp_ns_min,
            timestamp_ns_max=topic_info.timestamp_ns_max,
        )

    # -------------------- Public methods --------------------
    @property
    def name(self) -> str:
        """
        The relative name of the topic (e.g., "/front_cam/image_raw").

        Returns:
            str: The relative name of the topic.
        """
        return self._topic.name

    @property
    def sequence_name(self) -> str:
        """
        The name of the parent sequence containing this topic.

        Returns:
            str: The name of the parent sequence.
        """
        return self._topic.sequence_name

    @property
    def user_metadata(self) -> Dict[str, Any]:
        """
        The user-defined metadata dictionary associated with this topic.

        The metadata is read from the server on first access and then cached.

        Returns:
            Dict[str, Any]: The user-defined metadata dictionary.

        Raises:
            ResourceItemError: If the server cannot return the metadata, e.g. the topic has
                been deleted.

        ### Querying with **Query Builders**
        Querying topics by their user metadata can be made using the
        [`QueryTopic.with_user_metadata()`][mosaicolabs.query.builders.QueryTopic.with_user_metadata]
        query builder.

        Example:
            ```python
            from mosaicolabs import MosaicoClient, QueryTopic

            with MosaicoClient.connect("localhost", 6726) as client:
                # Filter for a specific data value (using constructor)
                qresponse = client.query(
                    QueryTopic()
                    .with_user_metadata("update_rate_hz", gt=100) # (1)!
                    .with_user_metadata("interface.type", eq="canbus")
                )

                # Inspect the response
                if qresponse is not None:
                    # Results are automatically grouped by Sequence for easier data management
                    for item in qresponse:
                        print(f"Sequence: {item.sequence.name}")
                        print(f"Topics: {[topic.name for topic in item.topics]}")
            ```

            1. Query the (key, value) in the `user_metadata` JSON
        """
        if self._user_metadata is None:
            self._user_metadata = _topic_user_metadata(
                self._connection.flight_client,
                pack_topic_resource_name(self._topic.sequence_name, self.name),
            )
        return self._user_metadata

    @property
    def created_timestamp(self) -> int:
        """
        The UTC timestamp indicating when the entity was created on the server.

        Returns:
            int: The UTC timestamp indicating when the entity was created on the server.
        """
        return self._topic.created_timestamp

    @property
    def locked(self) -> bool:
        """
        Indicates if the resource is currently locked.

        A locked state typically occurs during active writing or maintenance operations,
        preventing deletion or structural modifications.

        Returns:
            bool: True if the resource is currently locked, False otherwise.
        """
        return self._topic.locked

    @property
    def chunks_number(self) -> Optional[int]:
        """
        The number of physical data chunks stored for this topic.

        Returns:
            Optional[int]: The number of physical data chunks stored for this topic, or `None` if the server did not provide detailed storage statistics.
        """
        return self._topic.chunks_number

    @property
    def ontology_tag(self) -> str:
        """
        The ontology type identifier (e.g., 'imu', 'gnss').

        This corresponds to the `__ontology_tag__` defined in the
        [`Serializable`][mosaicolabs.models.core.Serializable] class registry.

        Returns:
            str: The ontology type identifier.
        """
        return self._topic.ontology_tag

    @property
    def serialization_format(self) -> SerializationFormat:
        """
        The format used to serialize the topic data (e.g., 'arrow', 'image').

        This corresponds to the [`SerializationFormat`][mosaicolabs.enum.SerializationFormat] enum.

        Returns:
            str: The serialization format.
        """
        return self._topic.serialization_format

    @property
    def total_size_bytes(self) -> int:
        """
        The total physical storage footprint of the entity on the server in bytes.

        Returns:
            int: The total physical storage footprint of the entity on the server in bytes.
        """
        return self._topic.total_size_bytes

    @property
    def timestamp_ns_min(self) -> Optional[int]:
        """
        The lowest timestamp (nanoseconds) recorded in this topic.

        Returns:
            Optional[int]: The lowest timestamp (nanoseconds) recorded in this topic, or `None` if the topic is empty or timestamps are unavailable.
        """
        return self._timestamp_ns_min

    @property
    def timestamp_ns_max(self) -> Optional[int]:
        """
        The highest timestamp (nanoseconds) recorded in this topic.

        Returns:
            Optional[int]: The highest timestamp (nanoseconds) recorded in this topic, or `None` if the topic is empty or timestamps are unavailable.
        """
        return self._timestamp_ns_max

    @property
    def ontology_schema(self) -> pa.StructType:
        """
        The Arrow Schema of the ontology type handled by this topic

        The schema is fetched from the server on first access and then cached.
        Unlike the other metadata properties, retrieving it requires the server
        to read the topic data from the storage.

        Returns:
            pa.StructType: The Arrow Schema as a pa.StructType
        """
        if self._arrow_schema is None:
            pyschema = self._get_schema(
                client=self._connection.flight_client,
                sequence_name=self._topic.sequence_name,
                topic_name=self.name,
            )
            self._arrow_schema = Message._extract_data_schema(pyschema.schema)
        return self._arrow_schema

    def get_data_streamer(
        self,
        start_timestamp_ns: Optional[int] = None,
        end_timestamp_ns: Optional[int] = None,
    ) -> TopicDataStreamer:
        """
        Opens a high-performance reading channel for iterating over this topic's data.

        ### Stream Lifecycle Policy: Single-Active-Streamer
        To optimize resource utilization and prevent backend socket exhaustion, this handler
        maintains at most **one active stream** at a time.

        Args:
            start_timestamp_ns (Optional[int]): The **inclusive** lower bound (t >= start) in nanoseconds.
                The stream begins at the first message with a timestamp >= this value.
            end_timestamp_ns (Optional[int]): The **exclusive** upper bound (t < end) in nanoseconds.
                The stream terminates before reaching any message with a timestamp >= this value.

        Returns:
            TopicDataStreamer: A chronological iterator for the requested data window.

        Raises:
            ValueError: If the topic contains no data or the handler is in an invalid state.

        Example:
            ```python
            from mosaicolabs import MosaicoClient, IMU

            with MosaicoClient.connect("localhost", 6726) as client:
                # Retrieve the topic handler using (e.g.) MosaicoClient
                top_handler = client.topic_handler("mission_alpha", "/front/imu")
                if top_handler:
                    imu_stream = top_handler.get_data_streamer(
                        # Optionally set the time window to extract
                        start_timestamp_ns=1738508778000000000,
                        end_timestamp_ns=1738509618000000000
                    )

                    # Peek at the start time (without consuming data)
                    print(f"Recording starts at: {streamer.next_timestamp()}")

                    # Direct, low-overhead loop
                    for imu_msg in imu_stream:
                        process_sample(imu_msg.get_data(IMU)) # Some custom process function

                    # Once done, close the reading channel (recommended)
                    top_handler.close()

            ```

        Important:
            Every call to `get_data_streamer()` will automatically invoke
            `close()` on any previously spawned `TopicDataStreamer` instance and its associated
            Apache Arrow Flight channel before initializing the new stream.

            Example:
                ```python
                top_handler = client.topic_handler("mission_alpha", "/front/imu")

                # Opens first stream
                streamer_v1 = top_handler.get_data_streamer(start_timestamp_ns=T1)

                # Calling this again automatically CLOSES streamer_v1 and opens a new channel
                streamer_v2 = top_handler.get_data_streamer(start_timestamp_ns=T2)

                # Using `streamer_v1` will raise a ValueError
                for msg in streamer_v1 # raises here!
                    pass
                ```

        """
        self._validate_timestamps_info()

        if self._data_streamer_instance is not None:
            self._data_streamer_instance.close()
            self._data_streamer_instance = None

        # Spawn via connection (calls get_flight_info)
        self._data_streamer_instance = TopicDataStreamer._connect(
            connection=self._connection,
            topic_name=self.name,
            sequence_name=self._topic.sequence_name,
            start_timestamp_ns=start_timestamp_ns,
            end_timestamp_ns=end_timestamp_ns,
        )

        return self._data_streamer_instance

    def close(self):
        """
        Terminates the active data streamer associated with this topic and releases
        allocated system resources.

        In the Mosaico architecture, a `TopicHandler` acts as a factory for
        `TopicDataStreamers`. Calling `close()` ensures that any background data
        fetching, buffering, or network sockets held by an active streamer are
        immediately shut down.

        Note:
            - If no streamer has been spawned (via `get_data_streamer`), this
              method performs no operation and returns safely.
            - Explicitly closing handlers is a best practice when iterating through
              large datasets to prevent resource accumulation.

        Example:
            ```python
            from mosaicolabs import MosaicoClient

            with MosaicoClient.connect("localhost", 6726) as client:
                # Access a specific sensor topic (e.g., IMU)
                top_handler = client.topic_handler("mission_alpha", "/front/imu")

                if top_handler:
                    # Initialize a high-performance data stream
                    imu_stream = top_handler.get_data_streamer(
                        start_timestamp_ns=1738508778000000000,
                        end_timestamp_ns=1738509618000000000
                    )

                    # Consume data for ML training or analysis
                    # for msg in imu_stream: ...

                    # Release the streaming channel and backend resources
                    top_handler.close()
            ```
        """
        if self._data_streamer_instance is not None:
            self._data_streamer_instance.close()
        self._data_streamer_instance = None

    @staticmethod
    def _get_schema(
        sequence_name: str,
        topic_name: str,
        client: fl.FlightClient,
    ) -> fl.SchemaResult:
        """Performs the get_schema call. Raises if flight function does"""
        _stzd_sequence_name = sanitize_sequence_name(sequence_name)
        _stzd_topic_name = sanitize_topic_name(topic_name)

        topic_resrc_name = pack_topic_resource_name(
            _stzd_sequence_name, _stzd_topic_name
        )
        descriptor = fl.FlightDescriptor.for_command(
            flight_pb2.GetSchemaCmd(locator=topic_resrc_name).SerializeToString()
        )

        # Get Schema
        return client.get_schema(descriptor)

    def _validate_timestamps_info(self):
        if self._timestamp_ns_min is None or self._timestamp_ns_max is None:
            raise ValueError(
                f"Unable to get the data-stream for topic {self.name}. "
                "The topic might contain no data or could not derive 'min' and 'max' timestamps."
            )
