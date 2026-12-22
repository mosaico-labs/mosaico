"""
Sequence Reading Module.

This module provides the `SequenceDataStreamer`, which reads several topics of a
sequence at once, merged into a single time-ordered iterator.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, List, Optional, Tuple

from mosaicolabs import _core, telemetry
from mosaicolabs.errors import StreamClosedError
from mosaicolabs.handlers.internal.arrow import _fetch, _timed_import
from mosaicolabs.handlers.internal.columns import Usage, columns
from mosaicolabs.handlers.internal.schema import fill
from mosaicolabs.models.core.message import Message

if TYPE_CHECKING:
    from mosaicolabs.handlers.topic_handler import TopicHandler
    from mosaicolabs.handlers.topic_reader import _TopicReader

_new = object.__new__


class SequenceDataStreamer:
    """
    A time-ordered iterator over the messages of several topics of a sequence.

    The topic streams are read side by side and merged by timestamp. Each item is
    a `(topic, message)` pair: `topic` is the
    [`TopicHandler`][mosaicolabs.handlers.TopicHandler] of the message, the same
    object for every message of that topic, and `message.data` is a read-only
    view of the row, as with a
    [`TopicDataStreamer`][mosaicolabs.handlers.TopicDataStreamer]. Messages with
    equal timestamps follow the order of the topics; within a topic, the stored
    order.

    `next_timestamp()` reads the timestamp of the next message without consuming
    it.

    Important: Scope
        * **Single pass**: each message is read once. A loop stopped by `break` or
          by `KeyboardInterrupt` goes on with the next message when iterated
          again.
        * After `close()`, after an error, or once its client, its sequence
          handler or one of the topic handlers it yields is closed (see
          [`TopicHandler.close()`][mosaicolabs.handlers.TopicHandler.close]),
          every call raises `StreamClosedError`. An error names the topic it came
          from and closes the streams of every topic.

    Tip: Obtaining a Streamer
        Do not instantiate this class directly. Use the
        [`SequenceHandler.get_data_streamer()`][mosaicolabs.handlers.SequenceHandler.get_data_streamer]
        method to obtain a configured instance.

    Example:
        ```python
        from mosaicolabs import MosaicoClient

        with MosaicoClient.connect("localhost", 6726) as client:
            seq_handler = client.sequence_handler("mission_alpha")
            with seq_handler.get_data_streamer(topics=["/gps", "/imu"]) as streamer:
                for topic, msg in streamer:
                    if topic.name == "/imu":
                        print(msg.timestamp_ns, msg.data.acceleration.x)
        ```
    """

    def __init__(
        self,
        stream: _core.WindowStream,
        handlers: List[TopicHandler[Any]],
        readers: List[_TopicReader],
    ) -> None:
        """
        Internal constructor.

        **Do not call this directly.** Use
        [`SequenceHandler.get_data_streamer()`][mosaicolabs.handlers.SequenceHandler.get_data_streamer]
        to obtain a streamer.
        """
        self._stream = stream
        self._handlers = handlers
        self._readers = readers
        self._specs = [r.spec for r in readers]
        self._views = [r.spec.view for r in readers]
        self._closed = stream.is_closed
        self._ts: List[List[int]] = [[] for _ in readers]
        self._cols: List[Any] = [None for _ in readers]
        self._rows = [0 for _ in readers]
        self._order: List[int] = []
        self._pos = 0
        self._end = 0
        self._seen = 0
        self._contended = False
        self._usages = [Usage() for _ in readers]
        self._telemetry = telemetry.StreamStats("read", kind="sequence")

    @property
    def topics(self) -> List[TopicHandler[Any]]:
        """
        The handlers of the topics read, in the order given to
        [`SequenceHandler.get_data_streamer()`][mosaicolabs.handlers.SequenceHandler.get_data_streamer]
        (the order of
        [`SequenceHandler.topics`][mosaicolabs.handlers.SequenceHandler.topics]
        when none was given), which is also the order of the messages with equal
        timestamps.

        Returns:
            List[TopicHandler[Any]]: The handlers yielded with the messages.
        """
        return list(self._handlers)

    @property
    def msg_count(self) -> int:
        """
        The total number of messages that the streamer gives over all its
        topics, including those already read.

        With a time window, only the messages within the window count. A topic
        still being written when the streamer opened is skipped and counts as
        zero.

        Returns:
            int: The total number of messages of the stream.
        """
        return self._stream.msg_count

    @property
    def timestamp_ns_min(self) -> Optional[int]:
        """
        The lowest timestamp (nanoseconds) of the messages the streamer yields,
        within the time window if one was given.

        Returns:
            Optional[int]: The lowest timestamp, or `None` if the streamer yields
                no message.
        """
        return self._stream.timestamp_ns_min

    @property
    def timestamp_ns_max(self) -> Optional[int]:
        """
        The highest timestamp (nanoseconds) of the messages the streamer yields,
        within the time window if one was given.

        Returns:
            Optional[int]: The highest timestamp, or `None` if the streamer yields
                no message.
        """
        return self._stream.timestamp_ns_max

    def __iter__(self) -> SequenceDataStreamer:
        """
        Returns the streamer itself as the iterator.

        Returns:
            SequenceDataStreamer: This streamer.
        """
        return self

    def __next__(self) -> Tuple[TopicHandler[Any], Message[Any]]:
        """
        Reads the next message, across all the topics, in time order.

        Returns:
            Tuple[TopicHandler[Any], Message[Any]]: The handler of the topic and
                the message, whose `data` is a read-only view of the row.

        Raises:
            StopIteration: At the end of the data, also on later calls.
            StreamClosedError: If the stream was closed or failed before.
            ConnectError: If the connection to the server is lost.
            ServerError: If the server fails the read.
            StreamError: If a batch cannot be decoded.
        """
        if self._closed():
            self.close()
            raise StreamClosedError("stream closed")
        pos = self._pos
        if pos >= self._end:
            self._load()
            pos = 0
        k = self._order[pos]
        i = self._rows[k]
        view = _new(self._views[k])
        view._c = self._cols[k]
        view._i = i
        msg = _new(Message)
        msg.timestamp_ns = self._ts[k][i]
        msg.data = view
        msg._spec = self._specs[k]
        self._pos = pos + 1
        self._rows[k] = i + 1
        return self._handlers[k], msg

    def next_timestamp(self) -> Optional[int]:
        """
        Peeks at the timestamp of the next message without consuming it.

        Returns:
            Optional[int]: The timestamp of the next message in nanoseconds,
                across all the topics, or `None` at the end of the data.

        Raises:
            StreamClosedError: If the stream was closed or failed before.
            ConnectError: If the connection to the server is lost.
            ServerError: If the server fails the read.
            StreamError: If a batch cannot be decoded.
        """
        self._ensure_open()
        if self._pos >= self._end:
            try:
                self._load()
            except StopIteration:
                return None
        k = self._order[self._pos]
        return self._ts[k][self._rows[k]]

    def close(self) -> None:
        """
        Closes the streams of every topic of the read.

        Later calls on the streamer raise `StreamClosedError`. Calling `close()`
        again does nothing.

        Note: Automatic Cleanup
            A `with` block closes the streamer at its end, and
            [`SequenceHandler.close()`][mosaicolabs.handlers.SequenceHandler.close]
            or closing the client closes it too.
        """
        self._telemetry.finish(exhausted=False)
        self._stream.close()
        self._drop()

    def __enter__(self) -> SequenceDataStreamer:
        """
        Enters a `with` block that closes the streamer at its end.

        Returns:
            SequenceDataStreamer: This streamer.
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
        k = len(self._readers)
        self._ts, self._cols, self._rows = [[] for _ in range(k)], [None] * k, [0] * k
        self._order, self._pos, self._end = [], 0, 0

    def _load(self) -> None:
        seq = self._seen + 1
        loaded = _fetch(
            lambda s: self._stream.next_window(s, self._contended),
            seq,
            self._build,
            self.close,
        )
        if loaded is None:
            self._seen = seq
            self._drop()
            self._telemetry.finish(exhausted=True)
            raise StopIteration
        updates, order = loaded
        for k, ts, cols in updates:
            self._ts[k], self._cols[k], self._rows[k] = ts, cols, 0
        self._order, self._pos, self._end, self._seen = order, 0, len(order), seq

    def _build(
        self, window: Tuple[List[Tuple[int, _core.RawBatch, List[int]]], List[int]]
    ) -> Tuple[List[Tuple[int, List[int], Any]], List[int]]:
        batches, order = window
        updates: List[Tuple[int, List[int], Any]] = []
        contended = False
        for k, raw, ts in batches:
            reader = self._readers[k]
            batch, slow = _timed_import(raw, reader.received)
            self._telemetry.add(batch.num_rows, batch.nbytes)
            contended = contended or slow
            updates.append(
                (k, ts, columns(fill(batch, reader.schema), ts, self._usages[k]))
            )
        self._contended = contended
        return updates, order
