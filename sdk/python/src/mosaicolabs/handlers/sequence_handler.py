"""
Sequence Handling Module.

This module provides the `SequenceHandler`, the client-side handle of an
*existing* sequence. It exposes the metadata of the sequence, opens handlers for
its topics, reads several topics at once in time order, and starts updates.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, Dict, List, Optional, Tuple, Type, TypeVar, Union, overload

import pyarrow as pa

from mosaicolabs import _core, telemetry
from mosaicolabs.enum import SessionLevelErrorPolicy
from mosaicolabs.errors import InvalidArgumentError
from mosaicolabs.handlers.helpers import _user_metadata
from mosaicolabs.handlers.sequence_reader import SequenceDataStreamer
from mosaicolabs.handlers.sequence_updater import SequenceUpdater
from mosaicolabs.handlers.topic_handler import TopicHandler, _open_topic, _tag_class
from mosaicolabs.logging_config import get_logger
from mosaicolabs.models.core.internal.helpers import _optional_int64
from mosaicolabs.models.core.serializable import Serializable
from mosaicolabs.models.platform import Session

T = TypeVar("T", bound=Serializable)
logger = get_logger(__name__)


def _log_skipped(core: _core.SequenceHandler) -> None:
    for error in core.skipped_topics:
        logger.error("Skipping a topic whose metadata cannot be read: '%s'", error)


class SequenceHandler:
    """
    Represents an existing sequence on the Mosaico platform.

    Opening a handler reads the metadata of the sequence and of all its topics:
    its properties are a snapshot of that moment, until
    [`reload()`][mosaicolabs.handlers.SequenceHandler.reload]. The
    [`user_metadata`][mosaicolabs.handlers.SequenceHandler.user_metadata] is not
    part of that snapshot: the handler reads it from the server at the first
    access. The handler opens the
    [`TopicHandler`][mosaicolabs.handlers.TopicHandler] of each topic without
    further requests, reads several topics at once in time order with
    [`get_data_streamer()`][mosaicolabs.handlers.SequenceHandler.get_data_streamer],
    and adds topics with [`update()`][mosaicolabs.handlers.SequenceHandler.update].

    A topic whose metadata cannot be read is skipped, with an error in the log:
    it is not in [`topics`][mosaicolabs.handlers.SequenceHandler.topics] and does
    not count in
    [`total_size_bytes`][mosaicolabs.handlers.SequenceHandler.total_size_bytes],
    [`timestamp_ns_min`][mosaicolabs.handlers.SequenceHandler.timestamp_ns_min] or
    [`timestamp_ns_max`][mosaicolabs.handlers.SequenceHandler.timestamp_ns_max],
    and the other topics stay readable.

    Important: Obtaining a Handler
        Do not instantiate this class directly. Use the
        [`MosaicoClient.sequence_handler()`][mosaicolabs.comm.MosaicoClient.sequence_handler]
        factory method.
    """

    def __init__(self, client: _core.Client, core: _core.SequenceHandler) -> None:
        """
        Internal constructor.

        **Do not call this directly.** Use
        [`MosaicoClient.sequence_handler()`][mosaicolabs.comm.MosaicoClient.sequence_handler]
        to obtain a handler.
        """
        self._client = client
        self._core = core
        self._metadata: Optional[Tuple[_core.SequenceHandler, Dict[str, Any]]] = None
        _log_skipped(core)

    @property
    def name(self) -> str:
        """
        The unique name of the sequence.

        Returns:
            str: The name of the sequence.
        """
        return self._core.name

    @property
    def topics(self) -> List[str]:
        """
        The names of the topics of the sequence, sorted by name.

        Returns:
            List[str]: The topic names, as of open or of the last `reload()`.
        """
        return self._core.topics

    @property
    def sessions(self) -> List[Session]:
        """
        The write sessions that produced this sequence, at creation and in
        later updates.

        Returns:
            List[Session]: A list of
                [`Session`][mosaicolabs.models.platform.Session] instances, with
                their locator, times, lock state and topics.
        """
        return [
            Session(
                locator=locator,
                created_timestamp=created,
                locked=locked,
                completed_timestamp=completed,
                topics=topics,
            )
            for locator, created, completed, topics, locked in self._core.sessions
        ]

    @property
    def user_metadata(self) -> Dict[str, Any]:
        """
        The user-defined metadata of the sequence, given at its creation.

        The first access reads it from the server. The handler then keeps it, also
        after the client is closed, until
        [`reload()`][mosaicolabs.handlers.SequenceHandler.reload].

        Note:
            If using the Authorization middleware (via an API-Key), the first
            access requires the `read` permission.

        Returns:
            Dict[str, Any]: The user metadata, or `{}` when there is none.

        Raises:
            SequenceNotFoundError: If the sequence no longer exists at the first
                access.
            StreamClosedError: If the client of the handler is closed before the
                first access.
            ServerError: If the stored metadata is not a JSON object.

        ### Querying with **Query Builders**
        Querying sequences by their user metadata can be made using the
        [`QuerySequence.with_user_metadata()`][mosaicolabs.query.builders.QuerySequence.with_user_metadata]
        query builder.

        Example:
            ```python
            from mosaicolabs import MosaicoClient, QuerySequence

            with MosaicoClient.connect("localhost", 6726) as client:
                # Filter for a specific data value (using constructor)
                qresponse = client.query(
                    QuerySequence()
                    .with_user_metadata("project", eq="Apollo") # (1)!
                    .with_user_metadata("vehicle.software_stack.planning", eq="plan-4.1.7")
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
        core = self._core
        cached = self._metadata
        if cached is not None and cached[0] is core:
            return cached[1]
        value = _user_metadata(core.user_metadata())
        self._metadata = (core, value)
        return value

    @property
    def created_timestamp(self) -> int:
        """
        The UTC timestamp (nanoseconds) when the sequence was created on the
        server.

        Returns:
            int: The creation timestamp.
        """
        return self._core.created_timestamp

    @property
    def updated_timestamps(self) -> List[int]:
        """
        The UTC timestamps (nanoseconds) when the write sessions of the sequence
        were created.

        Returns:
            List[int]: The creation timestamp of each session.
        """
        return [session.created_timestamp for session in self.sessions]

    @property
    def total_size_bytes(self) -> int:
        """
        The total storage footprint of the sequence on the server, in bytes: the
        sum over its topics.

        Returns:
            int: The size of the sequence in bytes.
        """
        return self._core.total_size_bytes

    @property
    def timestamp_ns_min(self) -> Optional[int]:
        """
        The lowest timestamp (nanoseconds) across the topics of the sequence
        that had data and were finalized when the metadata was read, at open or
        at the last [`reload()`][mosaicolabs.handlers.SequenceHandler.reload].

        Returns:
            Optional[int]: The lowest timestamp, or `None` if no topic had data
                and was finalized.
        """
        return self._core.timestamp_ns_min

    @property
    def timestamp_ns_max(self) -> Optional[int]:
        """
        The highest timestamp (nanoseconds) across the topics of the sequence
        that had data and were finalized when the metadata was read, at open or
        at the last [`reload()`][mosaicolabs.handlers.SequenceHandler.reload].

        Returns:
            Optional[int]: The highest timestamp, or `None` if no topic had data
                and was finalized.
        """
        return self._core.timestamp_ns_max

    @overload
    def topic_handler(self, topic_name: str) -> TopicHandler[Serializable]: ...
    @overload
    def topic_handler(
        self, topic_name: str, *, ontology_type: Type[T]
    ) -> TopicHandler[T]: ...
    def topic_handler(
        self, topic_name: str, *, ontology_type: Type[Serializable] = Serializable
    ) -> TopicHandler[Any]:
        """
        Returns a [`TopicHandler`][mosaicolabs.handlers.TopicHandler] for a topic
        of this sequence.

        The handler is built from the metadata read with the sequence, without a
        request, and is checked against `ontology_type` as by
        [`MosaicoClient.topic_handler()`][mosaicolabs.comm.MosaicoClient.topic_handler].

        Args:
            topic_name (str): The name of the topic (e.g., "/camera/front").
            ontology_type (Type[Serializable]): The ontology class of the topic
                data, such as `IMU`. The default, `Serializable`, takes the class
                registered for the tag of the topic, or
                [`Unmodeled`][mosaicolabs.models.core.unmodeled.Unmodeled] when
                the tag has none.

        Returns:
            TopicHandler[Any]: A handler for the topic.

        Raises:
            TopicNotFoundError: If the sequence has no topic of that name.
            OntologyMismatchError: If the topic holds data of another ontology
                than `ontology_type`.
            InvalidArgumentError: If `ontology_type` is not an ontology class
                with a tag.
            ServerError: If the topic was skipped because its metadata cannot be
                read.

        Example:
            ```python
            from mosaicolabs import MosaicoClient, IMU

            with MosaicoClient.connect("localhost", 6726) as client:
                seq_handler = client.sequence_handler("mission_alpha")
                top_handler = seq_handler.topic_handler("/front/imu", ontology_type=IMU)
                print(f"Topic: {top_handler.sequence_name}:{top_handler.name}")
                print(f"User metadata: {top_handler.user_metadata}")
                print(f"Timestamp span: {top_handler.timestamp_ns_min} - {top_handler.timestamp_ns_max}")
                print(f"Size (MB): {top_handler.total_size_bytes / (1024 * 1024)}")
            ```
        """
        return _open_topic(lambda: self._core.topic_handler(topic_name), ontology_type)

    def get_data_streamer(
        self,
        topics: Optional[Sequence[Union[str, TopicHandler[Any]]]] = None,
        start_timestamp_ns: Optional[int] = None,
        end_timestamp_ns: Optional[int] = None,
    ) -> SequenceDataStreamer:
        """
        Opens a stream of the messages of several topics, merged in time order.

        The returned [`SequenceDataStreamer`][mosaicolabs.handlers.SequenceDataStreamer]
        yields `(topic, message)` pairs, where `topic` is the
        [`TopicHandler`][mosaicolabs.handlers.TopicHandler] of the message (it
        prints as its name) and `message.data` is a read-only view of the row.
        Messages with equal timestamps follow the order of `topics`. A topic
        still being written is skipped; if no topic has data, the stream is
        empty.

        Args:
            topics (Optional[Sequence[Union[str, TopicHandler[Any]]]]): The topics
                to read, as names or `TopicHandler` objects of this sequence,
                mixed. Each must be in
                [`topics`][mosaicolabs.handlers.SequenceHandler.topics]: to read
                a topic added after this handler was opened, call
                [`reload()`][mosaicolabs.handlers.SequenceHandler.reload] first.
                A name is read with the class of its ontology tag, or with
                an `Unmodeled` variant when its schema does not match that class;
                a handler is read with its own
                [`ontology_type`][mosaicolabs.handlers.TopicHandler.ontology_type],
                as by its own reads: when the class given at its open is `IMU`,
                `Image` or `CompressedImage`, a topic that lacks a required field
                or has a field of another type raises `SchemaError` instead of
                falling back to an `Unmodeled` variant. `None` or an empty list
                reads every topic of
                [`topics`][mosaicolabs.handlers.SequenceHandler.topics].
            start_timestamp_ns (Optional[int]): The **inclusive** lower bound
                (t >= start) in nanoseconds, or `None` for no lower bound.
            end_timestamp_ns (Optional[int]): The **exclusive** upper bound
                (t < end) in nanoseconds, or `None` for no upper bound.

        Returns:
            SequenceDataStreamer: A single-pass iterator yielding
                `(TopicHandler, Message)` pairs.

        Raises:
            TopicNotFoundError: If a name or a handler is of a topic that is not
                in [`topics`][mosaicolabs.handlers.SequenceHandler.topics].
            InvalidArgumentError: If `topics` is a single string, holds a value
                that is neither a name nor a `TopicHandler`, names a topic twice,
                or holds a handler of another sequence or client; or if a bound
                is not an int64 or the start is not before the end.
            SchemaError: If the class given at the open of a handler is `IMU`,
                `Image` or `CompressedImage` and its topic lacks a required field
                or has a field of another type.
            StreamClosedError: If the client of the handler is closed.

        Example:
            ```python
            from mosaicolabs import MosaicoClient

            with MosaicoClient.connect("localhost", 6726) as client:
                seq_handler = client.sequence_handler("mission_alpha")
                with seq_handler.get_data_streamer(
                    topics=["/gps", "/imu"],  # Optionally filter topics
                    # Optionally set the time window to extract
                    start_timestamp_ns=1738508778000000000,
                    end_timestamp_ns=1738509618000000000,
                ) as streamer:
                    # Peek at the start time (without consuming data)
                    print(f"Recording starts at: {streamer.next_timestamp()}")

                    for topic, msg in streamer:
                        print(f"[{topic}] at {msg.timestamp_ns}: {topic.ontology_tag}")
            ```
        """
        if isinstance(topics, str):
            raise InvalidArgumentError(
                f"topics must be a list of names or TopicHandler objects, not {topics!r}"
            )
        start = _optional_int64("start_timestamp_ns", start_timestamp_ns)
        end = _optional_int64("end_timestamp_ns", end_timestamp_ns)
        handlers: List[TopicHandler[Any]] = []
        for topic in topics or self._core.topics:
            if isinstance(topic, TopicHandler):
                handlers.append(topic)
            elif isinstance(topic, str):
                core = self._core.topic_handler(topic)
                handlers.append(
                    TopicHandler(core, _tag_class(core.ontology_tag), explicit=False)
                )
            else:
                raise InvalidArgumentError(
                    f"topics must hold names or TopicHandler objects, not {topic!r}"
                )
        stream = self._core.get_window_streamer(
            [h._core for h in handlers], start, end, True
        )
        try:
            readers = [
                handler._reader(pa.schema(holder))  # pyright: ignore[reportArgumentType]
                for handler, holder in zip(handlers, stream.schemas, strict=True)
            ]
        except BaseException:
            stream.close()
            raise
        return telemetry.tag(
            SequenceDataStreamer(stream, handlers, readers),
            sequence=self.name,
            topics=[h.name for h in handlers],
        )

    def update(
        self, on_error: SessionLevelErrorPolicy = SessionLevelErrorPolicy.Report
    ) -> SequenceUpdater:
        """
        Returns a [`SequenceUpdater`][mosaicolabs.handlers.SequenceUpdater] that
        adds topics to this sequence.

        The update opens a new write session when the `with` block of the
        updater starts, and finalizes it when the block ends. Call
        [`reload()`][mosaicolabs.handlers.SequenceHandler.reload] afterwards to
        see the new topics.

        Important:
            The updater **must** be used in a `with` block, entered once.
            `topic_create()` raises `RuntimeError` outside of the block;
            `topic_writer()`, `topic_writer_exists()`, `list_topic_writers()` and
            `session_locator` raise it only before the block starts, and keep
            working after it ends.

        Args:
            on_error (SessionLevelErrorPolicy): What happens to the session when
                the `with` block raises. Defaults to
                [`SessionLevelErrorPolicy.Report`][mosaicolabs.enum.SessionLevelErrorPolicy.Report].

        Returns:
            SequenceUpdater: The updater of this sequence.

        Example:
            ```python
            from mosaicolabs import MosaicoClient, SessionLevelErrorPolicy

            with MosaicoClient.connect("localhost", 6726) as client:
                seq_handler = client.sequence_handler("mission_log_042")
                with seq_handler.update(
                    on_error=SessionLevelErrorPolicy.Delete
                ) as seq_updater:
                    # Start creating topics and pushing data
                    # (1)!
                    pass

                # Exiting the block sends what is still buffered and finalizes
                # the session on the server
            ```

            1. See also:
                * [`SequenceUpdater.topic_create()`][mosaicolabs.handlers.SequenceUpdater.topic_create]
                * [`TopicWriter.push()`][mosaicolabs.handlers.TopicWriter.push]
        """
        return SequenceUpdater(self._client, self.name, on_error)

    def reload(self) -> None:
        """
        Reads the metadata of the sequence and of its topics again from the server.

        Use it to see the latest state, e.g. after a
        [sequence update][mosaicolabs.handlers.SequenceHandler.update]: the
        topics, the sessions, the metadata and the snapshots of the topics are
        replaced. The user metadata is read again at its next access. Streams
        opened before keep running, and
        [`close()`][mosaicolabs.handlers.SequenceHandler.close] still closes
        them. Topic handlers taken before keep their old values: take them again
        to see the new ones. On an error nothing changes.

        Raises:
            SequenceNotFoundError: If the sequence no longer exists.
            StreamClosedError: If the client of the handler is closed.

        Example:
            ```python
            from mosaicolabs import MosaicoClient

            with MosaicoClient.connect("localhost", 6726) as client:
                seq_handler = client.sequence_handler("mission_alpha")
                # Typically, update the sequence on the server
                # ...
                # (1)!

                # Refresh the handler's data from the server
                seq_handler.reload()
                print(seq_handler.topics)
            ```

            1. See also: [`SequenceUpdater`][mosaicolabs.handlers.SequenceUpdater]
        """
        self._core = self._core.reload()
        _log_skipped(self._core)

    def close(self) -> None:
        """
        Closes every stream opened from this handler and its topic handlers.

        The streams then raise `StreamClosedError`. The handler stays usable: new
        reads can be opened. Closing the client closes its handlers too.

        Example:
            ```python
            from mosaicolabs import MosaicoClient

            with MosaicoClient.connect("localhost", 6726) as client:
                seq_handler = client.sequence_handler("mission_alpha")
                streamer = seq_handler.get_data_streamer()
                # for topic, msg in streamer: ...

                # Stop every stream of this sequence
                seq_handler.close()
            ```
        """
        self._core.close()
