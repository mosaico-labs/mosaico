"""
Topic Writing Module.

This module provides the `TopicWriter`, which writes the messages of one topic
during a write session. The messages are buffered and sent to the server in the
background, in batches below its message size limit.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from types import TracebackType
from typing import Any, Optional, Type, Union

import pyarrow as pa

from mosaicolabs import _core, telemetry
from mosaicolabs.enum import TopicWriterStatus
from mosaicolabs.errors import InvalidArgumentError
from mosaicolabs.handlers.internal.columns import (
    _SAFE_EXPORT,
    LISTS,
    _no_null_variadic,
)
from mosaicolabs.handlers.internal.schema import encodes_by_fields
from mosaicolabs.handlers.topic_reader import TopicBatchStreamer
from mosaicolabs.logging_config import get_logger
from mosaicolabs.models.core.internal.helpers import (
    _INT64_MAX,
    _INT64_MIN,
    _is_int64,
    _optional_int64,
)
from mosaicolabs.models.core.message import Message
from mosaicolabs.models.core.serializable import Serializable

logger = get_logger(__name__)


_TERMINAL = (TopicWriterStatus.Finalized, TopicWriterStatus.FinalizedWithError)


def _timestamps(value: Any) -> pa.Array:
    if isinstance(value, pa.Array):
        array = value
    else:
        try:
            array = pa.array(value)
        except Exception as e:
            raise InvalidArgumentError(
                f"'timestamp_ns' must be an int64 array: {e}"
            ) from e
    if array.type != pa.int64():
        raise InvalidArgumentError(f"'timestamp_ns' must be int64, got '{array.type}'")
    return array


_EMPTY = pa.py_buffer(b"")


def _filled(array: pa.Array) -> pa.Array:
    if _no_null_variadic(array):
        return array
    t = array.type
    if isinstance(t, pa.StructType):
        fields = [_filled(array.field(i)) for i in range(t.num_fields)]
        mask = array.is_null() if array.null_count else None
        return pa.StructArray.from_arrays(fields, fields=list(t), mask=mask)
    if isinstance(t, (pa.MapType, *LISTS)):
        return pa.Array.from_buffers(
            t,
            len(array),
            array.buffers()[: t.num_buffers],
            array.null_count,
            array.offset,
            [_filled(array.values)],
        )
    if not (pa.types.is_string_view(t) or pa.types.is_binary_view(t)):
        return array
    buffers = array.buffers()
    data = [_EMPTY if buffer is None else buffer for buffer in buffers[2:]]
    return pa.Array.from_buffers(
        t, len(array), [*buffers[:2], *data], array.null_count, array.offset
    )


def _exportable_batch(batch: pa.RecordBatch) -> pa.RecordBatch:
    if _SAFE_EXPORT or all(_no_null_variadic(column) for column in batch.columns):
        return batch
    return pa.RecordBatch.from_arrays(
        [_filled(column) for column in batch.columns], schema=batch.schema
    )


def _exportable_stream(stream: Any) -> Any:
    if _SAFE_EXPORT:
        return stream
    if isinstance(stream, pa.Table):
        batches: Iterable[pa.RecordBatch] = stream.to_batches()
    elif isinstance(stream, pa.RecordBatch):
        batches = [stream]
    elif isinstance(stream, pa.RecordBatchReader):
        batches = stream
    else:
        return stream
    return pa.RecordBatchReader.from_batches(
        stream.schema, map(_exportable_batch, batches)
    )


class TopicWriter:
    """
    Writes the messages of one topic during a write session.

    The writer buffers the messages in memory and sends them to the server in the
    background, joined into batches below the message size limit of the server
    (see [`MosaicoClient.max_batch_size_bytes`][mosaicolabs.comm.MosaicoClient.max_batch_size_bytes]),
    or earlier on the limits of
    [`set_flush_policy()`][mosaicolabs.handlers.TopicWriter.set_flush_policy].
    Errors of the server surface at a later call or when the session ends.

    The topic lives until [`finalize()`][mosaicolabs.handlers.TopicWriter.finalize]
    or the end of its session. Used as a context manager, the writer applies the
    [`TopicLevelErrorPolicy`][mosaicolabs.enum.TopicLevelErrorPolicy] given to
    `topic_create()` when its `with` block raises.

    Note:
        A single message whose size alone exceeds the server limit cannot be
        split: [`push()`][mosaicolabs.handlers.TopicWriter.push] drops it and
        raises an `InvalidArgumentError`, a `ValueError`.

    Important: Obtaining a Writer
        Do not instantiate this class directly. Use the
        [`SequenceWriter.topic_create()`][mosaicolabs.handlers.SequenceWriter.topic_create]
        factory method to obtain an active writer.
    """

    def __init__(
        self,
        core: _core.TopicWriter,
        ontology: Type[Serializable],
        schema: pa.Schema,
    ) -> None:
        """
        Internal constructor.

        **Do not call this directly.** Use
        [`SequenceWriter.topic_create()`][mosaicolabs.handlers.SequenceWriter.topic_create]
        to obtain a writer.
        """
        self._core = core
        self._ontology = ontology
        self._schema = schema
        self._payload = pa.schema(list(ontology.__msco_pyarrow_struct__))
        self._generic = core.generic
        self._by_fields = (
            ontology if self._generic and encodes_by_fields(ontology, schema) else None
        )
        self._dropped_warned = False
        self._telemetry = telemetry.StreamStats("write")

    def __enter__(self) -> TopicWriter:
        """
        Enters a `with` block that applies the topic error policy.

        Returns:
            TopicWriter: This writer.
        """
        return self

    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc: Optional[BaseException],
        tb: Optional[TracebackType],
    ) -> bool:
        """
        Applies the topic error policy when the `with` block raises an
        `Exception`.

        With `Raise` the exception propagates to the session. With `Ignore` the
        error is reported to the server, the exception is suppressed and the
        writer keeps accepting messages. With `Finalize` the topic is finalized
        with the error, as
        [`finalize(error)`][mosaicolabs.handlers.TopicWriter.finalize] does: the
        messages that the writer still buffers are sent, the error is
        reported to the server and the exception is suppressed. A
        `KeyboardInterrupt` or `SystemExit` is never suppressed and leaves the
        topic as it is. If the policy cannot be applied, the error is logged and
        the exception propagates.

        Args:
            exc_type (Optional[Type[BaseException]]): The type of the exception
                raised in the block, if any.
            exc (Optional[BaseException]): The exception raised in the block, if
                any.
            tb (Optional[TracebackType]): The traceback of the exception, if any.

        Returns:
            bool: True if the exception is suppressed, False otherwise.
        """
        if not isinstance(exc, Exception):
            return False
        try:
            return self._core.handle_error(str(exc) or type(exc).__name__)
        except Exception as e:
            logger.error(
                "cannot apply the error policy of topic '%s': %s", self.name, e
            )
            return False

    @property
    def name(self) -> str:
        """
        The name of the topic, normalized like a path (`imu` becomes `/imu`).

        Returns:
            str: The name of the topic.
        """
        return self._core.name

    @property
    def ontology_tag(self) -> str:
        """
        The ontology tag of the topic, such as `"IMU"`.

        Returns:
            str: The ontology tag.
        """
        return self._core.ontology_tag

    @property
    def ontology_type(self) -> Type[Serializable]:
        """
        The ontology class given to `topic_create()`.

        Returns:
            Type[Serializable]: The class of the messages of the topic.
        """
        return self._ontology

    @property
    def status(self) -> TopicWriterStatus:
        """
        The current status of the writer.

        Returns:
            TopicWriterStatus: Whether the writer is active, finalized (with or
                without an error), or its last call failed.
        """
        return TopicWriterStatus(self._core.status)

    @property
    def last_error(self) -> Optional[str]:
        """
        The message of the error behind the current
        [`status`][mosaicolabs.handlers.TopicWriter.status].

        While the topic is open, it is set when a push or a flush fails, or when
        the `with` block of the writer raises an `Exception`, and it is cleared
        by the next successful push. It is also set when the topic is finalized
        with an error.

        Returns:
            Optional[str]: The error message, or `None` while the status is
                `Active` or `Finalized`.

        Example:
            ```python
            with twriter:  # (1)!
                mosaico_msg = custom_translator(twriter.name, raw_data)  # Example helper function
                twriter.push(message=mosaico_msg)
            # Inspect failed processing/ingestion
            if twriter.status == TopicWriterStatus.IgnoredLastError:  # (2)!
                print(f"Last error of topic {twriter.name}: '{twriter.last_error}'")
            ```

            1. `twriter` is a `TopicWriter` created with
                `on_error=TopicLevelErrorPolicy.Ignore`.
            2. **Important**: this check must be done outside the `with` block:
                any exception inside it ends the block early.
        """
        return self._core.last_error

    @property
    def is_active(self) -> bool:
        """
        Whether the topic is still open, that is, not finalized.

        `True` does not guarantee that a push succeeds: after Ctrl+C interrupted
        the session the pushes raise `StreamClosedError` while the value stays
        `True`, and after the client is closed or the background upload failed,
        the value turns `False` only once a call on the writer fails or the
        session ends.

        Returns:
            bool: `True` until the topic is finalized, also after a call that
                failed or an error that the topic error policy ignored; `False`
                once it is finalized, with or without an error.
        """
        return self.status not in _TERMINAL

    def __del__(self) -> None:
        """
        Logs a warning when an active writer is garbage-collected.
        """
        try:
            active, name = self.is_active, self.name
        except Exception:
            return
        if active:
            logger.warning(
                "TopicWriter '%s' destroyed without calling finalize(). Resources may not have been released properly.",
                name,
            )

    @property
    def dropped_record_count(self) -> int:
        """
        The number of messages dropped because each alone was larger than
        [`max_batch_size_bytes`][mosaicolabs.comm.MosaicoClient.max_batch_size_bytes]
        (see [`push()`][mosaicolabs.handlers.TopicWriter.push]). The value is kept
        after the writer is finalized.

        Returns:
            int: The number of dropped messages.
        """
        return self._core.dropped_record_count

    @property
    def written_record_count(self) -> int:
        """
        The number of messages sent to the server so far, by
        [`push()`][mosaicolabs.handlers.TopicWriter.push],
        [`push_batch()`][mosaicolabs.handlers.TopicWriter.push_batch] and
        [`push_stream()`][mosaicolabs.handlers.TopicWriter.push_stream].

        The messages are sent in the background, so a pushed message counts
        only once it is sent, and the value is final once the topic is
        finalized. A message that was rejected, dropped or never sent does not
        count. The value is kept after the writer is finalized: if it was
        finalized without an error, comparing the value with the number of
        messages pushed tells how many were lost (see also
        [`dropped_record_count`][mosaicolabs.handlers.TopicWriter.dropped_record_count],
        which counts only the messages too large to be sent). After a failed
        upload the value does not tell how many of the messages sent the server
        kept.

        Returns:
            int: The number of messages sent.
        """
        return self._core.written_record_count

    def push(self, message: Message) -> None:
        """
        Adds a message to the topic.

        The message is converted at once and buffered; the buffer is sent to the
        server in the background. A message read from a streamer can be pushed
        as it is: its view is converted with
        [`get_data()`][mosaicolabs.models.core.Message.get_data]. The message is
        not modified.

        Note: Oversized Single Messages
            A message that alone is larger than
            [`max_batch_size_bytes`][mosaicolabs.comm.MosaicoClient.max_batch_size_bytes]
            cannot be split: it is dropped and an `InvalidArgumentError`, a
            `ValueError`, is raised. Inside a `with` block of this writer, the
            error is handled by the topic's
            [`TopicLevelErrorPolicy`][mosaicolabs.enum.TopicLevelErrorPolicy]:
            use `Ignore` to drop such messages and carry on, while `Finalize`
            closes the topic and drops the messages that the writer still
            buffers. The number of dropped messages is available as
            [`dropped_record_count`][mosaicolabs.handlers.TopicWriter.dropped_record_count].

        Note: Timestamp Ordering
            The `timestamp_ns` of the messages of a topic must not decrease: a
            message may share the timestamp of the previous one, but a lower
            timestamp is rejected. A message dropped for being too large is not
            taken into account. Messages with equal timestamps have no
            guaranteed relative order once stored.

        Args:
            message (Message): The message: an int64 `timestamp_ns` and, as
                `data`, an instance of the ontology class of the topic.

        Raises:
            InvalidArgumentError: If `message` is not a `Message`, its data is
                not of the ontology class of the topic, its timestamp is not an
                int64 or is lower than the previous one, the message cannot be
                converted (for example a required field is `None`), or it alone is
                larger than `MosaicoClient.max_batch_size_bytes`. The status
                becomes `RaisedException`.
            SchemaError: If a required field is `None` and the ontology has fields
                of some Arrow types, such as maps or timestamps; for the other
                ontologies this is an `InvalidArgumentError`. The status becomes
                `RaisedException`.
            StreamClosedError: If the topic is finalized, its session was
                interrupted with Ctrl+C, or its client was closed.
            MosaicoError: If the background upload of the topic failed: the
                first call after the failure raises the error of the upload
                (such as `ConnectError` or `ServerError`) and finalizes the topic
                with `FinalizedWithError`; later calls raise `StreamClosedError`.

        Example:
            ```python
            from mosaicolabs import IMU, Message, MosaicoClient, Vector3d

            with MosaicoClient.connect("localhost", 6726) as client:
                with client.sequence_create("mission_log_042", metadata=None) as seq_writer:  # (1)!
                    imu_writer = seq_writer.topic_create(  # (2)!
                        topic_name="sensors/imu",
                        metadata={"vendor": "inertix-dynamics"},
                        ontology_type=IMU,
                    )
                    imu_writer.push(
                        message=Message(
                            timestamp_ns=1700000000000,
                            data=IMU(acceleration=Vector3d(x=0, y=0, z=9.81), ...),
                        )
                    )
                # Exiting the block finalizes every topic of the session
            ```

            1. See also: [`MosaicoClient.sequence_create()`][mosaicolabs.comm.MosaicoClient.sequence_create]
            2. See also: [`SequenceWriter.topic_create()`][mosaicolabs.handlers.SequenceWriter.topic_create]
        """
        if not isinstance(message, Message):
            kind = type(message)
            raise self._core.reject(
                f"message must be a Message, not {kind.__module__}.{kind.__qualname__}"
            )
        if message._spec is None:
            data = message.data
        else:
            try:
                data = message.get_data()
            except Exception as e:
                raise self._core.reject(f"cannot convert the message: {e}") from e
        if not isinstance(data, self._ontology):
            raise self._core.reject(
                f"message data is {type(data).__name__}, but topic '{self.name}' stores {self._ontology.__name__}"
            )
        timestamp = message.timestamp_ns
        if type(timestamp) is not int or not _INT64_MIN <= timestamp <= _INT64_MAX:
            if not _is_int64(timestamp):
                raise self._core.reject(
                    f"'timestamp_ns' must be an int64, got {timestamp!r}"
                )
        if type(data) is self._by_fields and self._core.push_values(timestamp, data):
            return
        try:
            encoded = data._encode()
            if type(encoded) is not dict:
                encoded = dict(encoded)
        except Exception as e:
            raise self._core.reject(f"cannot convert the message: {e}") from e
        if self._generic:
            self._core.push_values(timestamp, encoded)
            return
        try:
            row = pa.RecordBatch.from_pylist(
                [{**encoded, "timestamp_ns": timestamp}], schema=self._schema
            )
        except Exception as e:
            raise self._core.reject(f"cannot convert the message: {e}") from e
        self._core.push_row(row)

    def push_batch(
        self, timestamp_ns: Union[pa.Array, Any], data: pa.RecordBatch
    ) -> None:
        """
        Adds a whole batch of messages to the topic.

        This is the columnar counterpart of
        [`push()`][mosaicolabs.handlers.TopicWriter.push], meant for data that is
        already in Arrow format (e.g. read from Parquet files): the rows are never
        converted into [`Message`][mosaicolabs.models.core.Message] objects. What
        `push()` buffered is sent first, so the order is kept. The batch is copied
        at the call, so its buffers can be reused. A batch larger than
        [`max_batch_size_bytes`][mosaicolabs.comm.MosaicoClient.max_batch_size_bytes]
        is split. A single row larger than that limit is dropped without an error:
        it is counted by
        [`dropped_record_count`][mosaicolabs.handlers.TopicWriter.dropped_record_count]
        and reported as a topic notification (see
        [`MosaicoClient.list_topic_notifications()`][mosaicolabs.comm.MosaicoClient.list_topic_notifications]).

        Note: Timestamp Ordering
            `timestamp_ns` must not decrease, within the batch or from the
            previous message of the topic: consecutive messages may share a
            timestamp, but a lower one is rejected, and the whole batch with it.

        Args:
            timestamp_ns (Union[pa.Array, Any]): The int64 timestamps in
                nanoseconds, one per row of `data`: a `pyarrow` array, or a list
                or numpy array that `pyarrow.array()` turns into an int64 array.
            data (pa.RecordBatch): The payload columns, whose schema must match
                the ontology schema of the topic (the fields of
                `__msco_pyarrow_struct__`, in the same order). Top-level fields
                may differ in nullability only, and string or binary view columns
                are accepted.

        Raises:
            InvalidArgumentError: If `data` is not a `pyarrow.RecordBatch`, or
                `timestamp_ns` is not an int64 array as long as `data` or is
                lower than the previous timestamp. The status becomes
                `RaisedException`.
            SchemaError: If `data` does not match the schema of the topic, or a
                required column holds nulls.
            StreamClosedError: If the topic is finalized, its session was
                interrupted with Ctrl+C, or its client was closed.
            MosaicoError: If the background upload of the topic failed: the
                first call after the failure raises the error of the upload
                (such as `ConnectError` or `ServerError`) and finalizes the topic
                with `FinalizedWithError`; later calls raise `StreamClosedError`.

        Example:
            ```python
            import pyarrow as pa
            from mosaicolabs import Floating64, MosaicoClient

            with MosaicoClient.connect("localhost", 6726) as client:
                with client.sequence_create("mission_log_042", metadata=None) as seq_writer:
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
            batch = self._wire_batch(timestamp_ns, data)
        except InvalidArgumentError as e:
            raise self._core.reject(str(e)) from e
        self._core.push_batch(_exportable_batch(batch))

    def _wire_batch(self, timestamp_ns: object, data: object) -> pa.RecordBatch:
        if not isinstance(data, pa.RecordBatch):
            raise InvalidArgumentError(
                f"data must be a pyarrow.RecordBatch, not {type(data).__name__}"
            )
        timestamps = _timestamps(timestamp_ns)
        if len(timestamps) != data.num_rows:
            raise InvalidArgumentError(
                f"'timestamp_ns' has {len(timestamps)} values, but the batch has {data.num_rows} rows"
            )
        columns = [timestamps, *data.columns]
        if data.schema.equals(self._payload, check_metadata=False):
            return pa.RecordBatch.from_arrays(columns, schema=self._schema)
        return pa.RecordBatch.from_arrays(
            columns, names=[self._schema.names[0], *data.schema.names]
        )

    def push_stream(self, stream: Any) -> None:
        """
        Adds every batch of an Arrow stream to the topic.

        Each batch must have the columns of the topic as stored: `timestamp_ns`
        first, then the payload columns. The batches are written as with
        [`push_batch()`][mosaicolabs.handlers.TopicWriter.push_batch], one at a
        time, until the stream ends. To copy a topic, pass the
        [`get_batch_streamer()`][mosaicolabs.handlers.TopicHandler.get_batch_streamer]
        of its handler: no message object is built.

        Args:
            stream (Any): An Arrow stream: an object with `__arrow_c_stream__`,
                such as a `TopicBatchStreamer`, a `pyarrow.RecordBatchReader` or
                a `pyarrow.Table`.

        Raises:
            InvalidArgumentError: If `stream` is not an Arrow stream, or a batch
                is refused as by `push_batch()`.
            SchemaError: If a batch does not match the schema of the topic.
            StreamClosedError: If the topic is finalized, its session was
                interrupted with Ctrl+C, or its client was closed.
            MosaicoError: If the background upload of the topic failed: the
                first call after the failure raises the error of the upload
                (such as `ConnectError` or `ServerError`) and finalizes the topic
                with `FinalizedWithError`; later calls raise `StreamClosedError`.
            Exception: An error raised while reading the stream propagates as it
                is (a `TopicBatchStreamer` raises `MosaicoError` subclasses,
                another Arrow stream its own errors, such as
                `pyarrow.ArrowInvalid`), and the status becomes
                `RaisedException`.

        Example:
            ```python
            from mosaicolabs import IMU, MosaicoClient

            with MosaicoClient.connect("localhost", 6726) as client:
                source = client.topic_handler("mission_log_041", "/sensors/imu", ontology_type=IMU)
                with client.sequence_create("mission_log_042", metadata=None) as seq_writer:
                    writer = seq_writer.topic_create("sensors/imu", None, IMU)
                    writer.push_stream(source.get_batch_streamer())
            ```
        """
        if not hasattr(stream, "__arrow_c_stream__"):
            kind = type(stream)
            raise self._core.reject(
                f"stream must be an Arrow stream (with __arrow_c_stream__), not {kind.__module__}.{kind.__qualname__}"
            )
        for batch in self._read_stream(stream):
            self._core.push_batch(_exportable_batch(batch))

    def _read_stream(self, stream: Any) -> Iterator[pa.RecordBatch]:
        try:
            if isinstance(stream, TopicBatchStreamer):
                yield from stream
            else:
                yield from pa.RecordBatchReader.from_stream(_exportable_stream(stream))
        except Exception as e:
            self._core.reject(str(e) or type(e).__name__)
            raise

    def finalize(self, error: Optional[BaseException] = None) -> None:
        """
        Closes the topic before its session ends.

        It sends the messages the writer still buffers, ends the upload and waits
        for the server to answer. The writer no longer accepts messages. Without
        an error, the status becomes `Finalized`. An error is also reported to the
        server as a notification of the topic, and the status becomes
        `FinalizedWithError`. If the upload fails, the status becomes
        `FinalizedWithError` and the call raises the error of the upload. When the
        call returns, the server has stored the messages that were sent. On a topic
        already finalized it sends nothing, and raises an error again if a failure
        closed the topic.

        This is the way to stop one topic, for example a failing sensor, while
        the other topics of the session go on. `_finalize()` is an alias, kept
        for compatibility.

        Note: Automatic Finalization
            In typical workflows, you do not need to call this manually: the
            session finalizes its topics when its `with` block ends.

        Args:
            error (Optional[BaseException]): The error that stops the topic, to
                report to the server, or `None` to finalize the topic normally.

        Raises:
            MosaicoError: If the topic cannot be closed, for example because its
                upload failed.
        """
        try:
            self._core.finalize(
                None if error is None else str(error) or type(error).__name__
            )
        finally:
            self._warn_dropped()
            self._report_telemetry(with_error=error is not None)

    def _report_telemetry(self, with_error: bool = False) -> None:
        if not telemetry.enabled():
            return
        try:
            topic: Optional[str] = self.name
            written, dropped = self.written_record_count, self.dropped_record_count
            status = self.status.value
        except Exception:
            topic = written = dropped = status = None
        self._telemetry.finish(
            topic=topic,
            rows=written,
            # Batching and encoding happen in the Rust core: the server's do_put has bytes.
            batches=None,
            bytes=None,
            dropped_oversized=dropped,
            status=status,
            with_error=with_error,
        )

    def _warn_dropped(self) -> None:
        if self._dropped_warned:
            return
        try:
            dropped = self._core.dropped_record_count
        except Exception:
            return
        if dropped:
            self._dropped_warned = True
            logger.warning(
                "%d record(s) dropped for topic '%s': each is larger alone than the server's message size limit",
                dropped,
                self.name,
            )

    _finalize = finalize

    def flush(self) -> None:
        """
        Sends what the topic holds now, without waiting for the flush policy.

        The call returns once the messages are passed to the background upload:
        it does not wait for the server to store them, so an error of the server
        surfaces at a later call or when the topic is finalized.

        Raises:
            StreamClosedError: If the topic is finalized, its session was
                interrupted with Ctrl+C, or its client was closed.
            MosaicoError: If the background upload of the topic failed: the
                first call after the failure raises the error of the upload
                (such as `ConnectError` or `ServerError`) and finalizes the topic
                with `FinalizedWithError`; later calls raise `StreamClosedError`.
        """
        self._core.flush()

    def set_flush_policy(
        self,
        max_bytes: Optional[int] = None,
        max_rows: Optional[int] = None,
        max_age: Optional[float] = None,
    ) -> None:
        """
        Sets when the buffered messages are sent to the server.

        The buffered data is sent as soon as one of the limits is reached, and
        always before it reaches
        [`max_batch_size_bytes`][mosaicolabs.comm.MosaicoClient.max_batch_size_bytes],
        which is the only limit by default. Each call replaces the previous
        policy. The limits are checked when the policy is set and at each push, not
        on a timer: if the messages already buffered reach one of the new limits,
        they are sent at once, and a topic that receives no more messages keeps its
        buffer until [`flush()`][mosaicolabs.handlers.TopicWriter.flush],
        [`finalize()`][mosaicolabs.handlers.TopicWriter.finalize] or the end of the
        session sends it. Ctrl+C, or a session closed by the `Delete` policy, drops
        it instead.

        Args:
            max_bytes (Optional[int]): Send once the buffer holds this many
                bytes, or `None` for `max_batch_size_bytes`; a value above that
                limit acts as the limit.
            max_rows (Optional[int]): Send once the buffer holds this many rows,
                or `None` for no row limit.
            max_age (Optional[float]): Send once the oldest buffered message is
                this many seconds old, or `None` for no age limit.

        Raises:
            InvalidArgumentError: If `max_bytes` or `max_rows` is negative or not
                an int64, or `max_age` is not a positive number of seconds.
            StreamClosedError: If the topic is finalized or its client was
                closed, or if its session was interrupted with Ctrl+C and
                messages buffered by `push()` reach one of the new limits.
            MosaicoError: If the background upload of the topic failed: the
                first call after the failure raises the error of the upload
                (such as `ConnectError` or `ServerError`) and finalizes the topic
                with `FinalizedWithError`; later calls raise `StreamClosedError`.
        """
        self._core.set_flush_policy(
            _optional_int64("max_bytes", max_bytes),
            _optional_int64("max_rows", max_rows),
            max_age,
        )
