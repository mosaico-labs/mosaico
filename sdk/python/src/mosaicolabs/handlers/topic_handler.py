"""
Topic Handling Module.

This module provides the `TopicHandler`, the client-side handle of an
*existing* topic on the server. It exposes the metadata of the topic and opens
its reads: message streamers, batch streamers, Arrow tables and DataFrames.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, Dict, Generic, Literal, Optional, Tuple, Type, TypeVar

import pandas as pd
import pyarrow as pa

from mosaicolabs import _core, telemetry
from mosaicolabs.enum import SerializationFormat
from mosaicolabs.errors import (
    InvalidArgumentError,
    OntologyMismatchError,
    SchemaError,
    ServerError,
)
from mosaicolabs.handlers.helpers import _user_metadata
from mosaicolabs.handlers.internal.arrow import detached
from mosaicolabs.handlers.internal.generic import class_for, spec_for
from mosaicolabs.handlers.internal.schema import (
    SPECS,
    check_ontology,
    conform,
    extra_field,
    fill,
    schema_problem,
    served_schema,
)
from mosaicolabs.handlers.topic_reader import (
    TopicBatchStreamer,
    TopicDataStreamer,
    _TopicReader,
)
from mosaicolabs.models.core.internal.helpers import _optional_int64
from mosaicolabs.models.core.serializable import Serializable
from mosaicolabs.models.core.unmodeled import Unmodeled

T = TypeVar("T", bound=Serializable)


def _tag_class(tag: str) -> Type[Serializable]:
    ontology = Serializable._get_class_type(tag)
    if ontology is None or issubclass(ontology, Unmodeled):
        return Unmodeled
    return ontology


def _open_topic(
    open_core: Callable[[], _core.TopicHandler], ontology_type: Type[T]
) -> TopicHandler[T]:
    if ontology_type is Serializable:
        core = open_core()
        return TopicHandler(core, _tag_class(core.ontology_tag), explicit=False)  # pyright: ignore[reportReturnType]
    ontology = check_ontology(ontology_type)
    core = open_core()
    tag = core.ontology_tag
    if ontology is Unmodeled:
        registered = Serializable._get_class_type(tag)
        if registered is not None and not issubclass(registered, Unmodeled):
            raise OntologyMismatchError(
                f"topic '{core.sequence_name}{core.name}' holds {tag!r} data, which has its own class: "
                f"pass ontology_type={registered.__name__}"
            )
    elif tag != ontology.__ontology_tag__:
        raise OntologyMismatchError(
            f"topic '{core.sequence_name}{core.name}' holds {tag!r} data, not {ontology.__ontology_tag__!r}"
        )
    return TopicHandler(core, ontology_type)


class TopicHandler(Generic[T]):
    """
    Represents an existing topic on the Mosaico platform.

    Opening a handler reads the metadata of the topic once: its properties are a
    snapshot of that moment, so a topic still being written keeps the values it
    had then. To see newer ones, get a new handler from
    [`MosaicoClient.topic_handler()`][mosaicolabs.comm.MosaicoClient.topic_handler],
    or call [`SequenceHandler.reload()`][mosaicolabs.handlers.SequenceHandler.reload]
    before
    [`SequenceHandler.topic_handler()`][mosaicolabs.handlers.SequenceHandler.topic_handler].

    The [`user_metadata`][mosaicolabs.handlers.TopicHandler.user_metadata] and the
    [`ontology_schema`][mosaicolabs.handlers.TopicHandler.ontology_schema] are not
    part of that snapshot: the handler reads them from the server at the first
    access. The handler opens the reads of the topic, each within an optional time
    window, start included and end excluded:

    * [`get_data_streamer()`][mosaicolabs.handlers.TopicHandler.get_data_streamer]:
      one [`Message`][mosaicolabs.models.core.Message] per row, whose `data` is a
      read-only view.
    * [`get_batch_streamer()`][mosaicolabs.handlers.TopicHandler.get_batch_streamer]:
      plain Arrow record batches.
    * [`to_arrow()`][mosaicolabs.handlers.TopicHandler.to_arrow] and
      [`to_pandas()`][mosaicolabs.handlers.TopicHandler.to_pandas]: the whole
      window in memory.

    Reads are independent: several can run at once on the same handler. A topic
    with no data gives an empty read; a topic still being written cannot be read
    and raises `InvalidArgumentError`.

    Important: Obtaining a Handler
        Do not instantiate this class directly. Use
        [`MosaicoClient.topic_handler()`][mosaicolabs.comm.MosaicoClient.topic_handler]
        or [`SequenceHandler.topic_handler()`][mosaicolabs.handlers.SequenceHandler.topic_handler].
    """

    def __init__(
        self, core: _core.TopicHandler, ontology: Type[T], *, explicit: bool = True
    ) -> None:
        """
        Internal constructor.

        **Do not call this directly.** Use
        [`MosaicoClient.topic_handler()`][mosaicolabs.comm.MosaicoClient.topic_handler]
        or [`SequenceHandler.topic_handler()`][mosaicolabs.handlers.SequenceHandler.topic_handler]
        to obtain a handler.
        """
        self._core = core
        self._ontology = ontology
        self._explicit = explicit
        self._resolved: Optional[Type[Serializable]] = None
        self._metadata: Optional[Dict[str, Any]] = None

    def __repr__(self) -> str:
        """
        Shows the sequence, the name and the ontology class of the topic.

        Returns:
            str: The representation of the handler.
        """
        return f"TopicHandler({self.sequence_name!r}, {self.name!r}, {self._ontology.__name__})"

    def __str__(self) -> str:
        """
        Returns the name of the topic, so `f"{topic}"` shows it.

        Returns:
            str: The name of the topic.
        """
        return self.name

    @property
    def name(self) -> str:
        """
        The name of the topic (e.g., "/front_cam/image_raw").

        Returns:
            str: The name of the topic.
        """
        return self._core.name

    @property
    def sequence_name(self) -> str:
        """
        The name of the parent sequence containing this topic.

        Returns:
            str: The name of the parent sequence.
        """
        return self._core.sequence_name

    @property
    def ontology_tag(self) -> str:
        """
        The ontology tag of the topic data (e.g., "IMU").

        This corresponds to the `__ontology_tag__` of the
        [`Serializable`][mosaicolabs.models.core.Serializable] classes.

        Returns:
            str: The ontology tag.
        """
        return self._core.ontology_tag

    @property
    def ontology_type(self) -> Type[T]:
        """
        The ontology class of the topic data, as the reads use it.

        It is the class given or found at open when the schema of the topic
        matches it; otherwise it is the
        [`Unmodeled`][mosaicolabs.models.core.unmodeled.Unmodeled] variant made
        from the schema of the topic (see
        [`resolve_ontology_class`][mosaicolabs.models.core.helpers.resolve_ontology_class]).
        When the class given at open is `IMU`, `Image` or `CompressedImage` and
        the topic lacks one of its required fields or has a field of another
        type, it stays that class, and
        [`get_data_streamer()`][mosaicolabs.handlers.TopicHandler.get_data_streamer]
        raises `SchemaError`. Before the first read it comes from
        [`ontology_schema`][mosaicolabs.handlers.TopicHandler.ontology_schema],
        which asks the server. For a topic with no data it is the class given or
        found at open.

        Returns:
            Type[T]: The ontology class of the topic data.
        """
        resolved = self._resolved
        if resolved is None:
            payload = self.ontology_schema
            if len(payload) == 0:
                return self._ontology
            try:
                resolved = self._pick(
                    pa.schema([pa.field("timestamp_ns", pa.int64(), False), *payload])
                )
            except SchemaError:
                return self._ontology
            self._resolved = resolved
        return resolved  # pyright: ignore[reportReturnType]

    @property
    def user_metadata(self) -> Dict[str, Any]:
        """
        The user-defined metadata of the topic, given at its creation.

        The first access reads it from the server. The handler then keeps it, also
        after the client is closed.

        Note:
            If using the Authorization middleware (via an API-Key), the first
            access requires the `read` permission.

        Returns:
            Dict[str, Any]: The user metadata, or `{}` when there is none.

        Raises:
            TopicNotFoundError: If the topic no longer exists at the first access.
            StreamClosedError: If the client of the handler is closed before the
                first access.
            ServerError: If the stored metadata is not a JSON object.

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
        value = self._metadata
        if value is None:
            value = self._metadata = _user_metadata(self._core.user_metadata())
        return value

    @property
    def timestamp_ns_min(self) -> Optional[int]:
        """
        The lowest timestamp (nanoseconds) of the topic, as of open.

        Returns:
            Optional[int]: The lowest timestamp, or `None` if the topic has no
                data or was not finalized at open.
        """
        return self._core.timestamp_ns_min

    @property
    def timestamp_ns_max(self) -> Optional[int]:
        """
        The highest timestamp (nanoseconds) of the topic, as of open.

        Returns:
            Optional[int]: The highest timestamp, or `None` if the topic has no
                data or was not finalized at open.
        """
        return self._core.timestamp_ns_max

    @property
    def msg_count(self) -> int:
        """
        The number of messages in the whole topic, as of open.

        Returns:
            int: The number of messages.
        """
        return self._core.msg_count

    @property
    def created_timestamp(self) -> int:
        """
        The UTC timestamp (nanoseconds) when the topic was created on the server.

        Returns:
            int: The creation timestamp.
        """
        return self._core.created_timestamp

    @property
    def completed_timestamp(self) -> Optional[int]:
        """
        The UTC timestamp (nanoseconds) when the topic was finalized.

        Returns:
            Optional[int]: The finalization timestamp, or `None` if the topic was
                still being written at open.
        """
        return self._core.completed_timestamp

    @property
    def locked(self) -> bool:
        """
        Indicates if the topic is locked on the server.

        A topic is locked once it is finalized: its data can no longer change.

        Returns:
            bool: True if the topic is locked, False otherwise.
        """
        return self._core.locked

    @property
    def serialization_format(self) -> SerializationFormat:
        """
        The format used to serialize the topic data.

        Returns:
            SerializationFormat: The
                [`SerializationFormat`][mosaicolabs.enum.SerializationFormat] of
                the topic.

        Raises:
            ServerError: If the server reports a format the SDK does not know.
        """
        return SerializationFormat(self._core.serialization_format)

    @property
    def chunks_number(self) -> int:
        """
        The number of data chunks stored for this topic.

        Returns:
            int: The number of chunks.
        """
        return self._core.chunks_number

    @property
    def total_size_bytes(self) -> int:
        """
        The total storage footprint of the topic on the server, in bytes.

        Returns:
            int: The size of the topic in bytes.
        """
        return self._core.total_size_bytes

    @property
    def ontology_schema(self) -> pa.StructType:
        """
        The Arrow schema of the topic data, without `timestamp_ns`.

        Unlike the other properties, it is not part of the metadata read at
        open: the first access asks the server, which reads the first chunk of
        the topic. The result is then kept, except the empty schema of a topic
        with no data, which is asked again at the next access.

        Returns:
            pa.StructType: The fields of the topic data, as a struct type.

        Raises:
            StreamClosedError: If the client of the handler is closed.
        """
        return pa.struct(pa.schema(self._core.ontology_schema()))  # pyright: ignore[reportArgumentType]

    def get_data_streamer(
        self,
        start_timestamp_ns: Optional[int] = None,
        end_timestamp_ns: Optional[int] = None,
    ) -> TopicDataStreamer[T]:
        """
        Opens a stream of the messages of the topic, in time order.

        Each message holds a read-only view of its row as `data`;
        [`get_data()`][mosaicolabs.models.core.Message.get_data] builds the
        ontology object. The schema of the topic is compared with the class of
        the handler when the stream opens. If they do not match, the messages
        are read with the
        [`Unmodeled`][mosaicolabs.models.core.unmodeled.Unmodeled] variant made
        from the schema of the topic (see
        [`ontology_type`][mosaicolabs.handlers.TopicHandler.ontology_type]), and
        `get_data()` returns an object of that variant. When the class given at
        open is `IMU`, `Image` or `CompressedImage`, a missing required field or
        a field of another type raises `SchemaError` instead, as listed below. A
        topic with no data gives an empty stream.

        Args:
            start_timestamp_ns (Optional[int]): The **inclusive** lower bound
                (t >= start) in nanoseconds, or `None` for the start of the topic.
            end_timestamp_ns (Optional[int]): The **exclusive** upper bound
                (t < end) in nanoseconds, or `None` for the end of the topic.

        Returns:
            TopicDataStreamer[T]: A single-pass iterator over the messages of the
                window.

        Raises:
            InvalidArgumentError: If a bound is not an int64, the start is not
                before the end, or the topic is still being written.
            SchemaError: If the class given at open is `IMU`, `Image` or
                `CompressedImage` and the schema of the topic lacks one of its
                required fields or has a field of another type.
            StreamClosedError: If the client of the handler is closed.

        Example:
            ```python
            from mosaicolabs import MosaicoClient, IMU

            with MosaicoClient.connect("localhost", 6726) as client:
                top_handler = client.topic_handler("mission_alpha", "/front/imu", ontology_type=IMU)
                with top_handler.get_data_streamer(
                    # Optionally set the time window to extract
                    start_timestamp_ns=1738508778000000000,
                    end_timestamp_ns=1738509618000000000,
                ) as imu_stream:
                    # Peek at the start time (without consuming data)
                    print(f"Recording starts at: {imu_stream.next_timestamp()}")

                    for imu_msg in imu_stream:
                        print(imu_msg.data.acceleration.x)  # Read one field
                        process_sample(imu_msg.get_data())  # Build the IMU object
            ```
        """
        stream = self._stream(start_timestamp_ns, end_timestamp_ns, join=True)
        try:
            reader = self._reader(pa.schema(stream.schema))  # pyright: ignore[reportArgumentType]
        except BaseException:
            stream.close()
            raise
        return telemetry.tag(
            TopicDataStreamer(stream, reader.spec, reader.received, reader.schema),
            sequence=self.sequence_name,
            topic=self.name,
        )

    def get_batch_streamer(
        self,
        start_timestamp_ns: Optional[int] = None,
        end_timestamp_ns: Optional[int] = None,
    ) -> TopicBatchStreamer:
        """
        Opens a stream of the Arrow record batches of the topic.

        The batches come as the server sends them: `timestamp_ns` first, then the
        fields of the ontology. They are not checked against the ontology class,
        so a topic whose schema no longer matches its class can still be read.
        The streamer is also an Arrow stream that DuckDB, Polars, `pyarrow` or
        [`TopicWriter.push_stream()`][mosaicolabs.handlers.TopicWriter.push_stream]
        read directly.

        Args:
            start_timestamp_ns (Optional[int]): The **inclusive** lower bound
                (t >= start) in nanoseconds, or `None` for the start of the topic.
            end_timestamp_ns (Optional[int]): The **exclusive** upper bound
                (t < end) in nanoseconds, or `None` for the end of the topic.

        Returns:
            TopicBatchStreamer: A single-pass iterator over the record batches of
                the window.

        Raises:
            InvalidArgumentError: If a bound is not an int64, the start is not
                before the end, or the topic is still being written.
            StreamClosedError: If the client of the handler is closed.

        Example:
            ```python
            from mosaicolabs import MosaicoClient

            with MosaicoClient.connect("localhost", 6726) as client:
                top_handler = client.topic_handler("mission_alpha", "/front/imu")
                with top_handler.get_batch_streamer() as batches:
                    for batch in batches:
                        print(batch.num_rows, batch.schema.names)
            ```
        """
        stream, received, _ = self._open(start_timestamp_ns, end_timestamp_ns)
        return telemetry.tag(
            TopicBatchStreamer(stream, received),
            sequence=self.sequence_name,
            topic=self.name,
        )

    def to_arrow(
        self,
        start_timestamp_ns: Optional[int] = None,
        end_timestamp_ns: Optional[int] = None,
    ) -> pa.Table:
        """
        Reads the topic, or a time window of it, into one Arrow table.

        The table holds the batches received, without copies: `timestamp_ns`
        first, then the fields of the ontology, nested as in the ontology, with
        top-level strings and binaries as Arrow view types. For `IMU`, `Image`
        and `CompressedImage`, optional fields missing from the stored data are
        added as null columns. A read with no data has the same schema as one
        with data.

        Important: Memory
            The whole window is loaded into memory. For large topics, read it in
            parts with
            [`get_batch_streamer()`][mosaicolabs.handlers.TopicHandler.get_batch_streamer].

        Args:
            start_timestamp_ns (Optional[int]): The **inclusive** lower bound
                (t >= start) in nanoseconds, or `None` for the start of the topic.
            end_timestamp_ns (Optional[int]): The **exclusive** upper bound
                (t < end) in nanoseconds, or `None` for the end of the topic.

        Returns:
            pa.Table: The rows of the window, in time order.

        Raises:
            InvalidArgumentError: If a bound is not an int64, the start is not
                before the end, or the topic is still being written.
            StreamClosedError: If the client of the handler is closed during the
                read.

        Example:
            ```python
            from mosaicolabs import MosaicoClient

            with MosaicoClient.connect("localhost", 6726) as client:
                table = client.topic_handler("mission_alpha", "/front/imu").to_arrow()
                print(table.num_rows, table.schema)
            ```
        """
        stream, received, schema = self._open(start_timestamp_ns, end_timestamp_ns)
        with telemetry.tag(
            TopicBatchStreamer(stream, received),
            sequence=self.sequence_name,
            topic=self.name,
        ) as batches:
            collected = list(batches)
        if not received.equals(schema):
            collected = [fill(b, schema) for b in collected]
        return pa.Table.from_batches(collected, schema=schema)

    def to_pandas(
        self,
        start_timestamp_ns: Optional[int] = None,
        end_timestamp_ns: Optional[int] = None,
        *,
        dtype_backend: Optional[Literal["pyarrow"]] = None,
    ) -> pd.DataFrame:
        """
        Reads the topic, or a time window of it, into one pandas DataFrame.

        Nested fields become columns with dotted names, such as
        `acceleration.x`, next to `timestamp_ns`.

        Important: Memory
            The whole window is loaded into memory, as by
            [`to_arrow()`][mosaicolabs.handlers.TopicHandler.to_arrow]; with the
            default backend the data is then converted to numpy.

        Args:
            start_timestamp_ns (Optional[int]): The **inclusive** lower bound
                (t >= start) in nanoseconds, or `None` for the start of the topic.
            end_timestamp_ns (Optional[int]): The **exclusive** upper bound
                (t < end) in nanoseconds, or `None` for the end of the topic.
            dtype_backend (Optional[Literal["pyarrow"]]): `None` (the default)
                gives numpy-backed columns, with string and list columns copied
                out of the Arrow buffers; `"pyarrow"` gives `pd.ArrowDtype`
                columns that share the Arrow buffers.

        Returns:
            pd.DataFrame: The rows of the window, in time order.

        Raises:
            InvalidArgumentError: If `dtype_backend` is neither `None` nor
                `"pyarrow"`, a bound is not an int64, the start is not before the
                end, or the topic is still being written.
            StreamClosedError: If the client of the handler is closed during the
                read.

        Example:
            ```python
            from mosaicolabs import MosaicoClient

            with MosaicoClient.connect("localhost", 6726) as client:
                df = client.topic_handler("mission_alpha", "/front/imu").to_pandas()
                print(df[["timestamp_ns", "acceleration.x"]].head())
            ```
        """
        if dtype_backend not in (None, "pyarrow"):
            raise InvalidArgumentError(
                f"dtype_backend must be None or 'pyarrow', not {dtype_backend!r}"
            )
        table = self.to_arrow(start_timestamp_ns, end_timestamp_ns)
        while any(isinstance(f.type, pa.StructType) for f in table.schema):
            table = table.flatten()
        if dtype_backend == "pyarrow":
            return table.to_pandas(types_mapper=pd.ArrowDtype)
        return detached(table).to_pandas()

    def close(self) -> None:
        """
        Closes every stream opened from this handler.

        The streams then raise `StreamClosedError`, and a
        [`SequenceDataStreamer`][mosaicolabs.handlers.SequenceDataStreamer] that
        was opened with this handler, or that yields it, stops as a whole. Other
        handlers of the same topic, and their streams, are not affected. A closed
        handler stays usable: new reads can be opened. Closing the client closes
        its handlers too, and so does closing the
        [`SequenceHandler`][mosaicolabs.handlers.SequenceHandler] that returned
        them.

        Example:
            ```python
            from mosaicolabs import MosaicoClient

            with MosaicoClient.connect("localhost", 6726) as client:
                top_handler = client.topic_handler("mission_alpha", "/front/imu")
                imu_stream = top_handler.get_data_streamer()
                # for msg in imu_stream: ...

                # Stop every stream of this topic
                top_handler.close()
            ```
        """
        self._core.close()

    def _stream(
        self, start: Optional[int], end: Optional[int], join: bool = False
    ) -> _core.BatchStream:
        return self._core.get_batch_streamer(
            _optional_int64("start_timestamp_ns", start),
            _optional_int64("end_timestamp_ns", end),
            join,
        )

    def _open(
        self, start: Optional[int], end: Optional[int]
    ) -> Tuple[_core.BatchStream, pa.Schema, pa.Schema]:
        stream = self._stream(start, end)
        try:
            received, schema = self._batch_schemas(pa.schema(stream.schema))  # pyright: ignore[reportArgumentType]
        except BaseException:
            stream.close()
            raise
        return stream, received, schema

    def _batch_schemas(self, schema: pa.Schema) -> Tuple[pa.Schema, pa.Schema]:
        if len(schema) == 0:
            expected = served_schema(self._resolved or self._ontology)
            return expected, expected
        spec = SPECS.get(self._ontology)
        if spec is None or schema_problem(spec, schema) is not None:
            return schema, schema
        return schema, conform(spec.schema, schema)

    def _reader(self, schema: pa.Schema) -> _TopicReader:
        if len(schema) == 0:
            ontology = self._resolved or self._ontology
            expected = served_schema(ontology)
            return _TopicReader(spec_for(ontology), expected, expected)
        ontology = self._resolved = self._pick(schema)
        spec = SPECS.get(ontology)
        if spec is not None:
            return _TopicReader(spec, schema, conform(spec.schema, schema))
        return _TopicReader(spec_for(ontology), schema, schema)

    def _pick(self, schema: pa.Schema) -> Type[Serializable]:
        spec = SPECS.get(self._ontology)
        if spec is not None:
            problem = schema_problem(spec, schema)
            if problem is None and extra_field(spec, schema) is None:
                return self._ontology
            if problem is not None and self._explicit:
                raise SchemaError(
                    f"topic '{self.sequence_name}{self.name}' does not match {self._ontology.__name__}: {problem}"
                )
        payload = pa.struct([f for f in schema if f.name != "timestamp_ns"])
        return class_for(self.ontology_tag, payload, self._format())

    def _format(self) -> Optional[SerializationFormat]:
        try:
            return SerializationFormat(self._core.serialization_format)
        except ServerError:
            return None
