"""
Topic Writing Module.

This module handles the buffered writing of data to a specific topic.
It abstracts the PyArrow Flight `DoPut` stream, handling batching,
serialization, and connection management.
"""

from typing import Any, Optional, Type

import pyarrow as pa
import pyarrow.flight as fl

from mosaicolabs.enum.topic_level_error_policy import TopicLevelErrorPolicy
from mosaicolabs.models.core import Message, Serializable
from mosaicolabs.proto.v1 import flight_pb2, requests_pb2

from ..comm.connection import ConnectionContext
from ..comm.do_action import _do_action
from ..enum import FlightAction, TopicWriterStatus
from ..helpers import pack_topic_resource_name
from ..logging_config import get_logger
from .config import TopicWriterConfig
from .helpers import _make_exception
from .internal.topic_write_state import _TopicWriteState

# Set the hierarchical logger
logger = get_logger(__name__)


class TopicWriter:
    """
    Manages a high-performance data stream for a single Mosaico topic.

    The `TopicWriter` abstracts the complexity of the PyArrow Flight `DoPut` protocol,
    handling internal buffering, serialization, and network transmission.
    It accumulates records in memory and automatically flushes them to the server
    once the buffered size approaches the server's message-size limit.

    Note:
        A single record whose size alone exceeds that limit cannot be split any
        further: [`push()`][mosaicolabs.handlers.TopicWriter.push] drops it and
        raises a `ValueError`.

    Important: Obtaining a Writer
        End-users should not instantiate this class directly. Use the
        [`SequenceWriter.topic_create()`][mosaicolabs.handlers.SequenceWriter.topic_create]
        factory method to obtain an active writer.
    """

    def __init__(
        self,
        *,
        topic_name: str,
        sequence_name: str,
        connection: ConnectionContext,
        state: _TopicWriteState,
        config: TopicWriterConfig,
    ):
        """
        Internal constructor for TopicWriter.

        **Do not call this directly.** Internal library modules should use the
        `_create()` factory. Users must call
        [`SequenceWriter.topic_create()`][mosaicolabs.handlers.SequenceWriter.topic_create]
        to obtain an initialized writer.

        Example:
            ```python
            with MosaicoClient.connect("localhost", 6726) as client:
                # Start the Sequence Orchestrator
                with client.sequence_create(...) as seq_writer: # (1)!
                    # Create individual Topic Writers
                    imu_writer = seq_writer.topic_create( # (2)!
                        topic_name="sensors/imu", # The univocal topic name
                        metadata={ # The topic/sensor custom metadata
                            "vendor": "inertix-dynamics",
                            "model": "ixd-f100",
                            "firmware_version": "1.2.0",
                            "serial_number": "IMUF-9A31D72X",
                            "calibrated":"false",
                        },
                        ontology_type=IMU, # The ontology type stored in this topic
                    )

                    # Push data...
                    imu_writer.push( # (3)!
                        message=Message(
                            data=IMU(acceleration=Vector3d(x=0, y=0, z=9.81), ...),
                            timestamp_ns=1700000000000,
                        )
                    )
                # Exiting the seq_writer `with` block, the `_finalize()` method of all topic writers is called.
            ```

            1. See also: [`MosaicoClient.sequence_create()`][mosaicolabs.comm.MosaicoClient.sequence_create]
            2. See also: [`SequenceWriter.topic_create()`][mosaicolabs.handlers.SequenceWriter.topic_create]
            3. See also: [`TopicWriter.push()`][mosaicolabs.handlers.TopicWriter.push]

        Args:
            topic_name (str): The name of the specific topic.
            sequence_name (str): The name of the parent sequence.
            connection (ConnectionContext): The FlightClient, bundled with the server config, used for data transmission.
            state (_TopicWriteState): The internal state object managing buffers and streams.
            config (TopicWriterConfig): Operational configuration for batching and error handling.
        """
        self._connection: ConnectionContext = connection
        """The FlightClient (and server config) used for writing operations."""
        self._sequence_name: str = sequence_name
        """The name of the created sequence"""
        self._name: str = topic_name
        """The name of the new topic"""
        self._config: TopicWriterConfig = config
        """The config of the writer"""
        self._wrstate: _TopicWriteState = state
        """The actual writer object"""
        self._status: TopicWriterStatus = TopicWriterStatus.Active
        """The status of the writer"""
        self._last_err: Optional[str] = None
        """The last error message, if any, or None if no error has occurred."""

    @classmethod
    def _create(
        cls,
        sequence_name: str,
        topic_name: str,
        topic_uuid: str,
        connection: ConnectionContext,
        ontology_type: Type[Serializable],
        config: TopicWriterConfig,
    ) -> "TopicWriter":
        """
        Internal Factory method to initialize an active TopicWriter.

        This method performs the underlying handshake with the Mosaico server to
        open a `DoPut` stream and initializes the memory buffers based on the
        provided ontology type.

        Important: **Do not call this directly**
            Users must call
            [`SequenceWriter.topic_create()`][mosaicolabs.handlers.SequenceWriter.topic_create]
            to obtain an initialized writer.

        Args:
            sequence_name (str): Name of the parent sequence.
            topic_name (str): Unique name for this topic stream.
            topic_uuid (str): authorization key provided by the server during creation.
            connection (ConnectionContext): The connection to use for the data stream, bundled with the server config.
            ontology_type (Type[Serializable]): The data model class defining the record schema.
            config (TopicWriterConfig): Batching limits and error policies.

        Returns:
            TopicWriter: An active `TopicWriter` instance ready for data ingestion.

        Raises:
            ValueError: If the ontology type is not a valid `Serializable` subclass.
            Exception: If the Flight stream fails to open on the server.
        """
        # Validate Ontology Class requirements (must have tags and serialization format)
        cls._validate_ontology_type(ontology_type)

        # Create Flight Descriptor: Tells server where to route the data
        descriptor = fl.FlightDescriptor.for_command(
            flight_pb2.DoPutCmd(
                locator=pack_topic_resource_name(sequence_name, topic_name),
                topic_uuid=topic_uuid,
            ).SerializeToString()
        )

        # Open Flight Stream (DoPut)
        try:
            writer, _ = connection.flight_client.do_put(
                descriptor, Message._get_schema(ontology_type)
            )
        except Exception as e:
            raise _make_exception(
                f"Failed to open Flight stream for topic '{topic_name}'", e
            )

        # Initialize Internal Write State (manages the buffer and flushing logic)
        wrstate = _TopicWriteState(
            topic_name=topic_name,
            data_schema=ontology_type.__msco_pyarrow_struct__,
            writer=writer,
            max_batch_size_bytes=connection.default_max_batch_size_bytes(),
        )

        return cls(
            topic_name=topic_name,
            sequence_name=sequence_name,
            connection=connection,
            state=wrstate,
            config=config,
        )

    # --- Context Manager ---
    def __enter__(self) -> "TopicWriter":
        """Context manager entry."""
        return self

    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc_val: Optional[BaseException],
        exc_tb: Optional[Any],
    ):
        """
        Context manager exit.

        Guarantees correct error handling and Flight stream management. If an exception occurred within
        the block, it triggers the configured `TopicLevelErrorPolicy` (e.g., reporting the error), otherwise does nothing.
        Exceptions from the with-block are propagated if the error policy is set to `Raise`.
        """
        if exc_type is not None:
            # Handle the error according to the configured policy
            err = str(exc_val)
            self._last_err = err
            try:
                if (
                    self.is_active
                    and self._config.on_error == TopicLevelErrorPolicy.Finalize
                ):
                    # Attempt to flush remaining data and close stream. This reports also
                    self._finalize(error=exc_val)
                    return True  # suppress exception
                elif self._config.on_error == TopicLevelErrorPolicy.Ignore:
                    self._error_report(err)
                    self._status = TopicWriterStatus.IgnoredLastError
                    return True  # suppress exception
                elif self._config.on_error == TopicLevelErrorPolicy.Raise:
                    self._status = TopicWriterStatus.RaisedException
                    return False  # propagate exception
            except Exception as e:
                logger.exception(
                    f"Error handling topic '{self._name}' after exception: '{e}'"
                )
                # Important: do NOT suppress this exception (happened while handling the error policy)
                return False

    def __del__(self):
        """Destructor check to ensure `_finalize()` was called."""
        name = getattr(self, "_name", "__not_initialized__")
        if hasattr(self, "is_active") and self.is_active:
            logger.warning(
                f"TopicWriter '{name}' destroyed without calling _finalize(). "
                "Resources may not have been released properly."
            )

    @classmethod
    def _validate_ontology_type(cls, ontology_type: Type[Serializable]) -> None:
        if not issubclass(ontology_type, Serializable):
            raise ValueError(
                f"Ontology class '{ontology_type.__name__}' is not serializable."
            )

    def _error_report(self, err: str):
        """Sends an 'error' notification to the server regarding this topic."""
        ACTION = FlightAction.TOPIC_NOTIFICATION_CREATE
        try:
            _do_action(
                client=self._connection.flight_client,
                action=ACTION,
                request=requests_pb2.NotificationCreate(
                    locator=pack_topic_resource_name(self._sequence_name, self._name),
                    notification_type="error",
                    msg=str(err),
                ),
                expected_type=None,
            )
            logger.warning(f"TopicWriter '{self._name}' reported error: '{err}'.")
        except Exception as e:
            logger.error(
                _make_exception(
                    f"Error sending '{ACTION}' action for sequence '{self._name}'.",
                    e,
                )
            )

    # --- Writing Logic ---
    def push(
        self,
        message: Message,
    ) -> None:
        """
        Adds a new record to the internal write buffer.

        Records are accumulated in memory. If a push triggers a batch limit,
        the buffer is automatically serialized and transmitted to the server.

        Note: Oversized Single Records
            If a single record's serialized size alone exceeds the transport's
            message-size limit, it cannot be split any further: it is dropped and
            a `ValueError` is raised. Inside a `with` block of this writer, the error
            is handled by the topic's
            [`TopicLevelErrorPolicy`][mosaicolabs.enum.TopicLevelErrorPolicy]: use
            `Ignore` to drop such records and carry on, while `Finalize` closes the
            topic and discards the records not sent yet. The number of dropped records
            is available as
            [`dropped_record_count`][mosaicolabs.handlers.TopicWriter.dropped_record_count].

        Note: Timestamp Ordering
            The `timestamp_ns` of the records written to a topic must be non-decreasing:
            a message may share the timestamp of the last accepted record, but a lower timestamp is
            rejected. A record dropped for being oversized is not taken into account.
            Records with equal timestamps have no guaranteed relative order once stored,
            since the storage optimizer sorts each topic by timestamp with a non-stable sort.

        Args:
            message (Message): A pre-constructed Message object.

        Raises:
            ValueError: If `message.timestamp_ns` is lower than the last timestamp
                accepted on this topic, or if the record is too large to be sent.
            Exception: If a buffer flush fails during the operation.

        Example:
            ```python
            with MosaicoClient.connect("localhost", 6726) as client:
                # Start the Sequence Orchestrator
                with client.sequence_create(...) as seq_writer: # (1)!
                    # Create individual Topic Writers
                    imu_writer = seq_writer.topic_create( # (2)!
                        topic_name="sensors/imu", # The univocal topic name
                        metadata={ # The topic/sensor custom metadata
                            "vendor": "inertix-dynamics",
                            "model": "ixd-f100",
                            "firmware_version": "1.2.0",
                            "serial_number": "IMUF-9A31D72X",
                            "calibrated":"false",
                        },
                        ontology_type=IMU, # The ontology type stored in this topic
                    )

                    # Another individual topic writer for the GPS device
                    gps_writer = seq_writer.topic_create(
                        topic_name="sensors/gps", # The univocal topic name
                        metadata={ # The topic/sensor custom metadata
                            "role": "primary_gps",
                            "vendor": "satnavics",
                            "model": "snx-g500",
                            "firmware_version": "3.2.0",
                            "serial_number": "GPS-7C1F4A9B",
                            "interface": {
                                "type": "UART",
                                "baudrate": 115200,
                                "protocol": "NMEA",
                            },
                        }, # The topic/sensor custom metadata
                        ontology_type=GPS, # The ontology type stored in this topic
                    )

                    gps_msg = Message(timestamp_ns=1700000000100, data=GPS(...))
                    gps_writer.push(message=gps_msg)
                # Exiting the seq_writer `with` block, the `_finalize()` method of all topic writers is called.
            ```

            1. See also: [`MosaicoClient.sequence_create()`][mosaicolabs.comm.MosaicoClient.sequence_create]
            2. See also: [`SequenceWriter.topic_create()`][mosaicolabs.handlers.SequenceWriter.topic_create]
        """
        try:
            self._wrstate.push_record(message)
        except Exception as e:
            logger.error(f"Error during TopicWriter.push: '{e}'")
            self._status = TopicWriterStatus.RaisedException
            self._last_err = str(e)
            raise e

        # If everything ok, reset any previous status
        self._status = TopicWriterStatus.Active
        self._last_err = None

    def push_batch(self, timestamp_ns: pa.Array, data: pa.RecordBatch) -> None:
        """
        Sends a whole batch of records to the server in a single transmission.

        This is the columnar counterpart of [`push()`][mosaicolabs.handlers.TopicWriter.push],
        meant for data that is already in Arrow format (e.g. read from Parquet files): the
        records are never converted into [`Message`][mosaicolabs.models.core.Message] objects.

        Following the `Message` envelope pattern, `data` holds only the payload columns of the
        topic's ontology, while the `timestamp_ns` column is prepended by this method right
        before sending. Any record buffered via `push()` is flushed first, so ordering is kept.

        Note: Batch Size
            Each call is transmitted as a single Flight message, and the server stores it as a
            single chunk: the batch is not split nor merged with other batches. Its serialized
            size must not exceed
            [`MosaicoClient.max_batch_size_bytes`][mosaicolabs.comm.MosaicoClient.max_batch_size_bytes],
            and batches close to that limit make the most efficient use of storage.

        Note: Timestamp Ordering
            `timestamp_ns` must be non-decreasing, both within the batch and with respect to
            the records already written to the topic: consecutive records may share the same timestamp,
            but a timestamp lower than the previous one is rejected, and the whole batch with it.
            Records with equal timestamps have no guaranteed relative order once stored,
            since the storage optimizer sorts each topic by timestamp with a non-stable sort.

        Args:
            timestamp_ns (pa.Array): The non-decreasing `int64` record timestamps in nanoseconds,
                one per row of `data`, none lower than the last timestamp written to the topic.
            data (pa.RecordBatch): The payload columns, whose schema must match the ontology schema
                of the topic (the fields of `__msco_pyarrow_struct__`, in the same order).

        Raises:
            ValueError: If `data` does not match the ontology schema, if `timestamp_ns` is not a
                null-free, non-decreasing `int64` array as long as `data`, if its first value is
                lower than the last timestamp written to the topic, or if the batch is too large.
            Exception: If the transmission fails.

        Example:
            ```python
            import pyarrow as pa

            with MosaicoClient.connect("localhost", 6726) as client:
                with client.sequence_create(...) as seq_writer:
                    floating_writer = seq_writer.topic_create(
                        topic_name="sensors/temperature",
                        metadata={},
                        ontology_type=Floating64,
                    )

                    floating_writer.push_batch(
                        timestamp_ns=pa.array([1700000000000, 1700000001000], pa.int64()),
                        data=pa.RecordBatch.from_pydict(
                            {"data": [21.5, 21.7]},
                            schema=pa.schema(list(Floating64.__msco_pyarrow_struct__)),
                        ),
                    )
            ```
        """
        try:
            self._wrstate.push_batch(timestamp_ns, data)
        except Exception as e:
            logger.error(f"Error during TopicWriter.push_batch: '{e}'")
            self._status = TopicWriterStatus.RaisedException
            self._last_err = str(e)
            raise e

        # If everything ok, reset any previous status
        self._status = TopicWriterStatus.Active
        self._last_err = None

    @property
    def name(self) -> str:
        """
        The name of the topic.

        Returns:
            str: The name of the topic.
        """
        return self._name

    @property
    def last_error(self) -> Optional[str]:
        """
        The last cached error, if any. The value is reset after a new successful push

        Returns:
            Optional[str]: The last cached error message, or `None` if no error has occurred

        Example:
            ```python
            with twriter: # (1)!
                mosaico_msg = custom_translator(twriter.name, raw_data) # Example helper function
                twriter.push(message=mosaico_msg)
            # Inspect failed processing/ingestion
            if twriter.status == TopicWriterStatus.IgnoredLastError # (2)!
                print(f"Error raised during last ingestion operation for topic {twriter.name}. Inner err: '{twriter.last_error}'")
            ```

        1. `twriter` is a `TopicWriter` instance, created with `on_error=TopicLevelErrorPolicy.Ignore`
        2. **Important**: this check must be done outside the `with` block: any exception inside the context would
            exit the context prematurely.
        """
        return self._last_err

    @property
    def is_active(self) -> bool:
        """
        The writing stream is open and the writer accepts new messages or it is not.

        Returns:
            bool: `True` if the writer is active, `False` if it has been finalized or closed due to an error.
        """
        return self._wrstate.writer is not None

    @property
    def dropped_record_count(self) -> int:
        """
        The number of records dropped so far by
        [`push()`][mosaicolabs.handlers.TopicWriter.push] because a single record's
        size alone exceeded the transport's message-size limit. The value is kept
        after the writer is finalized.

        Returns:
            int: The number of dropped records.
        """
        return self._wrstate._oversized_records

    @property
    def written_record_count(self) -> int:
        """
        The number of records written to the server so far, by
        [`push()`][mosaicolabs.handlers.TopicWriter.push] and
        [`push_batch()`][mosaicolabs.handlers.TopicWriter.push_batch]. A record that
        [`push()`][mosaicolabs.handlers.TopicWriter.push] only buffered counts once the
        buffer is flushed. A record that was rejected, dropped or discarded when the writer
        was closed because of an error never counts. The value is kept after the writer
        is finalized, so comparing it with the number of records handed to the writer tells
        how many were lost, whatever the cause (see also
        [`dropped_record_count`][mosaicolabs.handlers.TopicWriter.dropped_record_count],
        which covers only oversized records).

        Returns:
            int: The number of written records.
        """
        return self._wrstate._written_records

    @property
    def status(self) -> TopicWriterStatus:
        """
        The current status of the writer.

        Returns:
            TopicWriterStatus: The current status of the writer, indicating whether it is active,
                finalized successfully, finalized with an error, or has raised an exception.
        """
        return self._status

    def _finalize(self, error: Optional[BaseException] = None) -> None:
        """
        Flushes all remaining buffered data and closes the remote Flight stream.

        This method ensures that any data residing in the local memory buffer is sent to the
        server before the connection is severed. It transitions the individual topic stream
        into a terminal state, allowing the platform to catalog the ingested data.

        In advanced ingestion workflows, `_finalize()` is the primary mechanism for **sensor-level
        resilience**. If an error occurs during the preparation or pushing of data for a
        *specific* topic, you can catch the exception locally, call `_finalize(error=...)`
        for that topic, and allow other healthy sensors to continue their injection without
        triggering a global sequence-wide failure.

        ### Error Reporting
        When called with a non-null `error` object, this method automatically:

        * **Reports the Failure**: Sends a server-side notification containing the
            exception string.
        * **Aborts the Buffer**: Closes the state machine immediately without
            attempting to flush potentially corrupted data.

        Note: Automatic Finalization
            In typical workflows, you do not need to call this manually. It is
            **automatically invoked** by the `__exit__` method of the parent
            [`SequenceWriter`][mosaicolabs.handlers.SequenceWriter] when the `with`
            block scope is closed.

        Args:
            error (Optional[BaseException]): If provided, the writer generates an error report and closes the
                stream without attempting a final buffer flush.

        Raises:
            Exception: If the server fails to acknowledge the stream closure or if the
                internal state machine encounters a terminal error.
        """
        with_error = error is not None
        try:
            if with_error:
                self._error_report(str(error))
            self._wrstate.close(with_error=with_error)
        except Exception as e:
            raise _make_exception(
                exc_msg=e,
                msg=f"Error finalizing TopicWriter '{self._name}'.",
            )
        finally:
            if with_error:
                self._status = TopicWriterStatus.FinalizedWithError
                self._last_err = str(error)
            else:
                self._status = TopicWriterStatus.Finalized
                self._last_err = None

        logger.info(
            f"TopicWriter '{self._name}' finalized {'WITH ERROR' if error is not None else ''} successfully."
        )
