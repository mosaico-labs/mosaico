"""
Topic Streamers.

This module provides the two streamers that read one topic:

* `TopicDataStreamer`, returned by
  [`TopicHandler.get_data_streamer()`][mosaicolabs.handlers.TopicHandler.get_data_streamer],
  yields one [`Message`][mosaicolabs.models.core.Message] per row, whose `data`
  is a read-only view of the row.
* `TopicBatchStreamer`, returned by
  [`TopicHandler.get_batch_streamer()`][mosaicolabs.handlers.TopicHandler.get_batch_streamer],
  yields plain `pyarrow.RecordBatch` objects and is also an Arrow stream.

Both are single pass and are not created directly.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Generic, List, Optional, Tuple, TypeVar

import pyarrow as pa

from mosaicolabs import _core
from mosaicolabs.errors import SchemaError, StreamClosedError
from mosaicolabs.handlers.internal.arrow import _fetch, _import, _timed_import
from mosaicolabs.handlers.internal.columns import Usage, columns
from mosaicolabs.handlers.internal.schema import fill
from mosaicolabs.models.core.message import Message
from mosaicolabs.models.core.serializable import Serializable

if TYPE_CHECKING:
    from mosaicolabs.handlers.internal.schema import OntologySpec

T = TypeVar("T", bound=Serializable)

_new = object.__new__


class TopicBatchStreamer:
    """
    An iterator over the Arrow record batches of one topic.

    Each item is a plain `pyarrow.RecordBatch`, as the server sends it: the first
    column is `timestamp_ns`, the others are the fields of the ontology, with
    top-level strings and binaries as Arrow view types. Batches with no rows are
    skipped. The batches are not checked against the ontology class, so a topic
    whose schema no longer matches its class can still be read.

    The streamer is also an Arrow stream (the Arrow PyCapsule interface): DuckDB,
    Polars, `pyarrow.RecordBatchReader.from_stream()` or
    [`TopicWriter.push_stream()`][mosaicolabs.handlers.TopicWriter.push_stream]
    read it directly, and its schema can be read before the stream starts.

    Important: Scope
        * **Single pass**: each batch is read once. A loop stopped by `break` or
          by `KeyboardInterrupt` goes on with the next batch when iterated again,
          with no batch lost or repeated.
        * After `close()`, after an error, or once its topic handler or client is
          closed, every call raises `StreamClosedError`.
        * The streamer has no metadata of its own: the name, message count and
          time bounds of the topic are on the
          [`TopicHandler`][mosaicolabs.handlers.TopicHandler].

    Important: Obtaining a Streamer
        Do not create this class directly: use
        [`TopicHandler.get_batch_streamer()`][mosaicolabs.handlers.TopicHandler.get_batch_streamer].

    Example:
        ```python
        import pyarrow as pa
        from mosaicolabs import MosaicoClient

        with MosaicoClient.connect("localhost", 6726) as client:
            topic = client.topic_handler("mission_alpha", "/front/imu")

            # Iterate the batches
            with topic.get_batch_streamer() as batches:
                for batch in batches:
                    print(batch.num_rows)

            # Or hand the whole stream to another Arrow consumer
            reader = pa.RecordBatchReader.from_stream(topic.get_batch_streamer())
            print(reader.read_all().num_rows)
        ```
    """

    def __init__(self, stream: _core.BatchStream, schema: pa.Schema) -> None:
        """
        Internal constructor.

        **Do not call this directly.** Use
        [`TopicHandler.get_batch_streamer()`][mosaicolabs.handlers.TopicHandler.get_batch_streamer]
        to obtain a streamer.

        Args:
            stream (_core.BatchStream): The batch stream opened by the Rust core.
            schema (pa.Schema): The Arrow schema of the batches.
        """
        self._stream = stream
        self._schema = schema
        self._seen = 0

    @property
    def schema(self) -> pa.Schema:
        """
        The Arrow schema of the batches.

        It is known before the first batch is read. For a topic with no data it is
        the schema of the ontology class, in the form the server uses.

        Returns:
            pa.Schema: The schema of every batch of the stream.
        """
        return self._schema

    def __iter__(self) -> TopicBatchStreamer:
        """
        Returns the streamer itself as the iterator.

        Returns:
            TopicBatchStreamer: This streamer.
        """
        return self

    def __next__(self) -> pa.RecordBatch:
        """
        Reads the next record batch of the stream.

        Returns:
            pa.RecordBatch: The next batch, with at least one row.

        Raises:
            StopIteration: At the end of the data, also on later calls.
            StreamClosedError: If the stream was closed, failed before, or was
                exported with `__arrow_c_stream__`.
            ConnectError: If the connection to the server is lost.
            ServerError: If the server fails the read.
            StreamError: If a batch cannot be decoded.
        """
        seq = self._seen + 1
        batch = _fetch(
            self._stream.next_batch,
            seq,
            lambda raw: _import(raw, self._schema),
            self.close,
        )
        self._seen = seq
        if batch is None:
            raise StopIteration
        return batch

    def __arrow_c_stream__(self, requested_schema: Optional[object] = None) -> object:
        """
        Exports the batches not read yet as an Arrow C stream.

        This is the Arrow PyCapsule interface: the consumer (DuckDB, Polars,
        `pyarrow.RecordBatchReader.from_stream()`, C code) reads the rest of the
        stream, and the streamer can no longer be iterated. A stream can be
        exported once.

        Args:
            requested_schema (Optional[object]): A schema capsule the consumer
                asks for. It is a request only: the batches keep the schema of
                the stream.

        Returns:
            object: A PyCapsule named `arrow_array_stream`.

        Raises:
            StreamClosedError: If the stream is closed or was already exported.
        """
        if len(pa.schema(self._stream.schema)) == 0:  # pyright: ignore[reportArgumentType]
            self._stream.close()
            empty = pa.RecordBatchReader.from_batches(self._schema, [])
            return empty.__arrow_c_stream__(requested_schema)  # pyright: ignore[reportArgumentType]
        return self._stream.export(self._seen)

    def __arrow_c_schema__(self) -> object:
        """
        Exports the schema of the stream as an Arrow C schema.

        It can be read before the stream starts, without reading any batch.

        Returns:
            object: A PyCapsule named `arrow_schema`.
        """
        if len(pa.schema(self._stream.schema)) == 0:  # pyright: ignore[reportArgumentType]
            return self._schema.__arrow_c_schema__()
        return self._stream.schema.__arrow_c_schema__()

    def close(self) -> None:
        """
        Closes the stream and stops the request to the server.

        Later calls on the streamer raise `StreamClosedError`. Calling `close()`
        again does nothing.
        """
        self._stream.close()

    def __enter__(self) -> TopicBatchStreamer:
        """
        Enters a `with` block that closes the streamer at its end.

        Returns:
            TopicBatchStreamer: This streamer.
        """
        return self

    def __exit__(self, *exc: object) -> None:
        """
        Closes the streamer at the end of the `with` block.

        Args:
            *exc (object): The exception type, value and traceback, if any.
                Exceptions are not suppressed.
        """
        self.close()


class TopicDataStreamer(Generic[T]):
    """
    An iterator over the messages of one topic, in time order.

    Each item is a [`Message`][mosaicolabs.models.core.Message] whose `data` is a
    read-only view of the row: it reads a field only when the field is accessed.
    [`Message.get_data()`][mosaicolabs.models.core.Message.get_data] builds the
    ontology object. Batches with no rows are skipped.

    `next_timestamp()` reads the timestamp of the next message without consuming
    it.

    Important: Scope
        * **Single pass**: each message is read once. A loop stopped by `break` or
          by `KeyboardInterrupt` goes on with the next message when iterated
          again, with no message lost or repeated.
        * After `close()`, after an error, or once its topic handler or client is
          closed, every call raises `StreamClosedError`.
        * The streamer has no metadata of its own: the name, message count and
          time bounds of the topic are on the
          [`TopicHandler`][mosaicolabs.handlers.TopicHandler].
        * A view keeps the columns of its batch in memory as long as it is
          referenced: keep the object of `get_data()` to hold on to a row.

    Important: Obtaining a Streamer
        Do not create this class directly: use
        [`TopicHandler.get_data_streamer()`][mosaicolabs.handlers.TopicHandler.get_data_streamer].

    Example:
        ```python
        from mosaicolabs import MosaicoClient, IMU

        with MosaicoClient.connect("localhost", 6726) as client:
            topic = client.topic_handler("mission_alpha", "/front/imu", ontology_type=IMU)
            with topic.get_data_streamer(
                # Optionally set the time window to read
                start_timestamp_ns=1738508778000000000,
                end_timestamp_ns=1738509618000000000,
            ) as streamer:
                # Peek at the first timestamp without consuming the message
                print(f"Recording starts at: {streamer.next_timestamp()}")

                for msg in streamer:
                    print(msg.timestamp_ns, msg.data.acceleration.x)
        ```
    """

    def __init__(
        self,
        stream: _core.BatchStream,
        spec: OntologySpec,
        received: pa.Schema,
        schema: pa.Schema,
    ) -> None:
        """
        Internal constructor.

        **Do not call this directly.** Use
        [`TopicHandler.get_data_streamer()`][mosaicolabs.handlers.TopicHandler.get_data_streamer]
        to obtain a streamer.

        Args:
            stream (_core.BatchStream): The batch stream opened by the Rust core.
            spec (OntologySpec): How the rows of the ontology become views and
                objects.
            received (pa.Schema): The Arrow schema of the batches, as the server
                sends them.
            schema (pa.Schema): The Arrow schema the views read: the received one,
                with the optional fields it lacks added as nulls.
        """
        self._stream = stream
        self._spec = spec
        self._received = received
        self._schema = schema
        self._view = spec.view
        self._closed = stream.is_closed
        self._ts: List[int] = []
        self._cols: Any = None
        self._i = 0
        self._n = 0
        self._seen = 0
        self._contended = False
        self._usage = Usage()

    def __iter__(self) -> TopicDataStreamer[T]:
        """
        Returns the streamer itself as the iterator.

        Returns:
            TopicDataStreamer[T]: This streamer.
        """
        return self

    def __next__(self) -> Message[T]:
        """
        Reads the next message of the stream.

        Returns:
            Message[T]: The next message, whose `data` is a read-only view of the
                row.

        Raises:
            StopIteration: At the end of the data, also on later calls.
            StreamClosedError: If the stream was closed or failed before.
            SchemaError: If a batch holds a null timestamp.
            ConnectError: If the connection to the server is lost.
            ServerError: If the server fails the read.
            StreamError: If a batch cannot be decoded.
        """
        if self._closed():
            self.close()
            raise StreamClosedError("stream closed")
        i = self._i
        if i >= self._n:
            self._load()
            i = 0
        view = _new(self._view)
        view._c = self._cols
        view._i = i
        msg = _new(Message)
        msg.timestamp_ns = self._ts[i]
        msg.data = view
        msg._spec = self._spec
        self._i = i + 1
        return msg

    def next_timestamp(self) -> Optional[int]:
        """
        Peeks at the timestamp of the next message without consuming it.

        Returns:
            Optional[int]: The timestamp of the next message in nanoseconds, or
                `None` at the end of the data.

        Raises:
            StreamClosedError: If the stream was closed or failed before.
            SchemaError: If a batch holds a null timestamp.
            ConnectError: If the connection to the server is lost.
            ServerError: If the server fails the read.
            StreamError: If a batch cannot be decoded.
        """
        self._ensure_open()
        if self._i >= self._n:
            try:
                self._load()
            except StopIteration:
                return None
        return self._ts[self._i]

    def close(self) -> None:
        """
        Closes the stream and stops the request to the server.

        Later calls on the streamer raise `StreamClosedError`. Calling `close()`
        again does nothing. Closing the
        [`TopicHandler`][mosaicolabs.handlers.TopicHandler] or the client closes
        the streamer too.
        """
        self._stream.close()
        self._drop()

    def __enter__(self) -> TopicDataStreamer[T]:
        """
        Enters a `with` block that closes the streamer at its end.

        Returns:
            TopicDataStreamer[T]: This streamer.
        """
        return self

    def __exit__(self, *exc: object) -> None:
        """
        Closes the streamer at the end of the `with` block.

        Args:
            *exc (object): The exception type, value and traceback, if any.
                Exceptions are not suppressed.
        """
        self.close()

    def _ensure_open(self) -> None:
        if self._closed():
            self.close()
            raise StreamClosedError("stream closed")

    def _drop(self) -> None:
        self._ts, self._cols, self._i, self._n = [], None, 0, 0

    def _load(self) -> None:
        seq = self._seen + 1
        loaded = _fetch(
            lambda s: self._stream.next_batch(s, self._contended),
            seq,
            self._build,
            self.close,
        )
        if loaded is None:
            self._seen = seq
            self._drop()
            raise StopIteration
        ts, cols = loaded
        self._ts, self._cols, self._i, self._n, self._seen = ts, cols, 0, len(ts), seq

    def _build(self, raw: _core.RawBatch) -> Tuple[List[int], Any]:
        batch, self._contended = _timed_import(raw, self._received)
        timestamps = batch.column("timestamp_ns")
        if timestamps.null_count:
            raise SchemaError("null in required field timestamp_ns")
        ts = timestamps.to_numpy().tolist()
        return ts, columns(fill(batch, self._schema), ts, self._usage)


@dataclass(frozen=True)
class _TopicReader:
    spec: OntologySpec
    received: pa.Schema
    schema: pa.Schema
