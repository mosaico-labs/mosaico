"""
Write Session Base Module.

This module provides the base class of
[`SequenceWriter`][mosaicolabs.handlers.SequenceWriter] and
[`SequenceUpdater`][mosaicolabs.handlers.SequenceUpdater]. A write session is
opened on the server when its `with` block starts, creates the topics written
in the session, and is finalized, or handled by its error policy, when the block
ends.
"""

from __future__ import annotations

import os
import threading
from types import TracebackType
from typing import Any, Dict, List, Optional, Tuple, Type

from mosaicolabs import _core
from mosaicolabs.enum import (
    SessionLevelErrorPolicy,
    SessionStatus,
    TopicLevelErrorPolicy,
)
from mosaicolabs.errors import InvalidArgumentError, TopicNotFoundError
from mosaicolabs.handlers.helpers import _metadata_json
from mosaicolabs.handlers.internal.schema import check_ontology, wire_schema
from mosaicolabs.handlers.topic_writer import TopicWriter
from mosaicolabs.logging_config import get_logger
from mosaicolabs.models.core.serializable import Serializable
from mosaicolabs.models.core.unmodeled import Unmodeled

logger = get_logger(__name__)


class _BaseSessionWriter:
    """
    Base class of the write sessions of a sequence.

    A session is opened on the server when its `with` block starts. Inside the
    block it creates topics, each written by its own
    [`TopicWriter`][mosaicolabs.handlers.TopicWriter]. When the block ends, the
    session sends what its topics still hold and finalizes them and itself; when
    the block raises, it applies its
    [`SessionLevelErrorPolicy`][mosaicolabs.enum.SessionLevelErrorPolicy].

    Important: Scope
        * A session is used once, in a single `with` block.
        * [`topic_create()`][mosaicolabs.handlers.SequenceWriter.topic_create]
          works only inside the block; the other methods work once the block has
          started, also after it ends.
        * Ctrl+C during a call that waits for the server (the start of the
          block, `topic_create()`, a topic's `finalize()`, the end of the block)
          interrupts the whole session. The call still waits for the answer of
          the server, then raises `KeyboardInterrupt`; meanwhile the topics stop
          sending the messages they still buffer, and pushes raise
          `StreamClosedError`. The session is then closed per its error policy,
          as when the block raises, unless it was already being finalized. A
          second Ctrl+C stops the wait at once: the session may then stay open
          on the server, and an error in the log says so.
    """

    def __init__(
        self, client: _core.Client, name: str, on_error: SessionLevelErrorPolicy
    ) -> None:
        """
        Internal constructor.

        **Do not call this directly.** Use
        [`MosaicoClient.sequence_create()`][mosaicolabs.comm.MosaicoClient.sequence_create]
        to write a new sequence, and
        [`MosaicoClient.sequence_update()`][mosaicolabs.comm.MosaicoClient.sequence_update]
        or [`SequenceHandler.update()`][mosaicolabs.handlers.SequenceHandler.update]
        to add topics to an existing one.
        """
        self._client = client
        self._name = name
        self._on_error = SessionLevelErrorPolicy(on_error.value)
        self._core: Optional[_core.SequenceWriter] = None
        self._locator = ""
        self._status = SessionStatus.Null
        self._topics: Dict[str, TopicWriter] = {}
        self._lock = threading.RLock()
        self._pid = os.getpid()

    def _open(self) -> Tuple[Optional[_core.SequenceWriter], Optional[BaseException]]:
        raise NotImplementedError

    @property
    def name(self) -> str:
        """
        The name of the sequence written by this session.

        Returns:
            str: The name of the sequence.
        """
        return self._name

    @property
    def status(self) -> SessionStatus:
        """
        The state of the session, also before and after its `with` block.

        It is `Null` before the block, `Pending` inside it, and after it
        `Finalized`, `Discarded` (the block ended without an error and without
        topics, so the session was deleted) or `Error`.

        Returns:
            SessionStatus: The [`SessionStatus`][mosaicolabs.enum.SessionStatus]
                of the session.
        """
        return self._status

    @property
    def session_locator(self) -> str:
        """
        The locator of the session on the server.

        Its format is `sequence_name:session_identifier`, the same as
        [`Session.locator`][mosaicolabs.models.platform.Session.locator].

        Returns:
            str: The locator of the session.

        Raises:
            RuntimeError: If the `with` block of the session has not started.
        """
        self._started()
        return self._locator

    def __enter__(self) -> _BaseSessionWriter:
        """
        Opens the write session on the server.

        Returns:
            _BaseSessionWriter: This writer, ready to create topics.

        Raises:
            RuntimeError: If the session was already started.
            KeyboardInterrupt: If Ctrl+C arrives while the session opens: the new
                session is closed per the error policy and the block does not
                run.
        """
        if self._status is not SessionStatus.Null:
            raise RuntimeError(
                f"the write session of '{self._name}' was already started"
            )
        core, signal = self._open()
        if core is None:
            self._status = SessionStatus.Error
            logger.error(
                "the write session of '%s' may have been left open on the server%s",
                self._name,
                self._check(),
            )
            raise signal or KeyboardInterrupt()
        self._core = core
        self._locator = core.session_locator
        self._status = SessionStatus.Pending
        if signal is not None:
            self.__exit__(type(signal), signal, signal.__traceback__)
            raise signal
        return self

    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc: Optional[BaseException],
        tb: Optional[TracebackType],
    ) -> None:
        """
        Finishes the session at the end of its `with` block.

        Without an exception, it sends what the topics still hold, finalizes
        every topic and the session, and the status becomes `Finalized`. A
        session without topics is discarded instead: it is deleted rather than
        finalized, the status becomes `Discarded` and a warning is logged. With an
        exception, it applies the error policy, the status becomes `Error`, and
        the exception propagates: `Delete` deletes the session, and the sequence
        if this session created it; `Report` reports the error to the server and
        finalizes the session with the messages pushed until then (a session
        without topics is deleted instead). After Ctrl+C, the messages not sent
        yet are dropped.

        If the server cannot be reached, for example because it is restarting,
        the session keeps trying to close for about 30 seconds before it gives
        up. It does not wait after Ctrl+C.

        Args:
            exc_type (Optional[Type[BaseException]]): The type of the exception
                raised in the block, if any.
            exc (Optional[BaseException]): The exception raised in the block, if
                any.
            tb (Optional[TracebackType]): The traceback of the exception, if any.

        Raises:
            RuntimeError: If the session is not inside its `with` block.
            MosaicoError: If the session cannot be finalized, for example
                because the upload of a topic failed. The error policy is then
                applied, unless the server cannot be reached, and the status is
                `Error`.
        """
        core = self._entered()
        try:
            if exc is None:
                self._finish(core)
                return
            self._abort(core, exc)
        finally:
            with self._lock:
                topics = list(self._topics.values())
            for topic in topics:
                topic._warn_dropped()
            if core.left_open_uncertain:
                logger.error(
                    "the write session '%s' may have been left open on the server%s",
                    self._locator,
                    self._check(),
                )
            elif core.left_open:
                logger.error(
                    "the write session '%s' was left open on the server%s",
                    self._locator,
                    self._cleanup(),
                )

    def __del__(self) -> None:
        """
        Logs a warning when a session that was never finished is garbage-collected.

        A session entered without leaving its `with` block stays open on the
        server; the warning gives its locator.
        """
        if (
            getattr(self, "_status", None) is SessionStatus.Pending
            and getattr(self, "_pid", None) == os.getpid()
        ):
            logger.warning(
                "the write session '%s' was never closed and stays open on the server%s",
                self._locator,
                self._cleanup(),
            )

    def _abort(self, core: _core.SequenceWriter, exc: BaseException) -> None:
        self._status = SessionStatus.Error
        try:
            core.abort(
                str(exc) or type(exc).__name__, isinstance(exc, KeyboardInterrupt)
            )
        except Exception as e:
            if core.left_open:
                logger.error(
                    "cannot abort the write session of '%s': %s", self._name, e
                )
            else:
                logger.error(
                    "the write session of '%s' was closed, but its error was not reported: %s",
                    self._name,
                    e,
                )

    def _finish(self, core: _core.SequenceWriter) -> None:
        try:
            signal = core.finish()
        except BaseException:
            self._status = SessionStatus.Error
            raise
        if core.discarded:
            self._status = SessionStatus.Discarded
            logger.warning(
                "the write session '%s' has no topics: it was discarded instead of being finalized%s",
                self._locator,
                self._discarded(),
            )
        else:
            self._status = SessionStatus.Finalized
        if signal is not None:
            raise signal

    def _discarded(self) -> str:
        return ""

    def _cleanup(self) -> str:
        return ""

    def _check(self) -> str:
        return ""

    def _entered(self) -> _core.SequenceWriter:
        if self._core is None or self._status is not SessionStatus.Pending:
            raise RuntimeError(
                f"the write session of '{self._name}' must be used inside its 'with' block"
            )
        return self._core

    def _started(self) -> None:
        if self._core is None:
            raise RuntimeError(
                f"the write session of '{self._name}' must be used inside its 'with' block"
            )

    def topic_create(
        self,
        topic_name: str,
        metadata: Optional[Dict[str, Any]],
        ontology_type: Type[Serializable],
        on_error: TopicLevelErrorPolicy = TopicLevelErrorPolicy.Raise,
    ) -> TopicWriter:
        """
        Creates a new topic in the session and returns its writer.

        The name, the metadata and the schema of the ontology are checked before
        the topic is created on the server. An error of this call propagates to
        the `with` block of the session, so the session error policy applies.

        Note:
            If using the Authorization middleware (via an API-Key), this method
            requires the `write` permission.

        Args:
            topic_name (str): The name of the new topic: ASCII letters, digits,
                `-`, `_` and `/`, starting with a letter or a digit. It is
                normalized like a path, so `sensors/imu` becomes `/sensors/imu`.
            metadata (Optional[Dict[str, Any]]): Topic-specific user metadata, as
                a dict of JSON values, or `None` for no metadata. Every key, also
                in nested dicts and in the dicts inside lists, must be non-empty,
                must not contain `--`, and may use only ASCII letters, digits,
                spaces, `_` and `-` (so no `.` or `/`).
            ontology_type (Type[Serializable]): The ontology class of the data,
                such as `IMU`. `Unmodeled` itself is refused, since it has no
                fields. An `Unmodeled` variant, the class made from the schema of
                a topic that matches no ontology class, is accepted, so the class
                that `msg.ontology_type()` returns for a message read from
                another topic can always be passed, for example to copy that
                topic.
            on_error (TopicLevelErrorPolicy): What the `with` block of the topic
                writer does when it raises. Defaults to
                [`TopicLevelErrorPolicy.Raise`][mosaicolabs.enum.TopicLevelErrorPolicy.Raise].

        Returns:
            TopicWriter: The writer of the new topic.

        Raises:
            RuntimeError: If called outside of the `with` block of the session.
            InvalidArgumentError: If the name is invalid; if the metadata is not
                a dict, holds NaN or infinity, or holds a key that breaks the
                rules given for `metadata`; or if `ontology_type` is not an
                ontology class or is `Unmodeled`.
            TypeError: If a metadata value cannot be converted to JSON.
            AlreadyExistsError: If the topic was already created, in this session
                or in an earlier one.
            SchemaError: If a field name of the ontology, also in nested fields,
                is empty or uses characters other than ASCII letters, digits and
                `_`, if two fields of the same object have the same name, or if a
                top-level field is named `timestamp_ns`, the name of the column
                that holds the timestamps of the messages.

        Example:
            ```python
            from mosaicolabs import GPS, IMU, Message, MosaicoClient, Vector3d

            with MosaicoClient.connect("localhost", 6726) as client:
                with client.sequence_create("mission_log_042", metadata=None) as seq_writer:
                    imu_writer = seq_writer.topic_create(
                        topic_name="sensors/imu",
                        metadata={  # The topic/sensor custom metadata
                            "vendor": "inertix-dynamics",
                            "model": "ixd-f100",
                            "calibrated": "false",
                        },
                        ontology_type=IMU,  # The ontology type stored in this topic
                    )
                    gps_writer = seq_writer.topic_create(
                        topic_name="sensors/gps",
                        metadata={
                            "interface": {  # (1)!
                                "type": "UART",
                                "baudrate": 115200,
                            },
                        },
                        ontology_type=GPS,
                    )

                    imu_writer.push(  # (2)!
                        message=Message(
                            timestamp_ns=1700000000000,
                            data=IMU(acceleration=Vector3d(x=0, y=0, z=9.81), ...),
                        )
                    )

                # Exiting the block sends what is still buffered and finalizes
                # every topic and the session on the server
            ```

            1. The metadata fields are queryable, e.g.
                `QueryTopic().with_user_metadata("interface.type", eq="UART")`.
                See also [`QueryTopic`][mosaicolabs.query.builders.QueryTopic].
            2. See also: [`TopicWriter.push()`][mosaicolabs.handlers.TopicWriter.push]
        """
        core = self._entered()
        ontology = check_ontology(ontology_type)
        if ontology is Unmodeled:
            raise InvalidArgumentError(
                "Unmodeled has no fields, so its topic would keep only the timestamps: "
                "pass the class of the data, such as msg.ontology_type()"
            )
        schema = wire_schema(ontology)
        policy = TopicLevelErrorPolicy(on_error.value)
        tag = ontology.__ontology_tag__
        assert tag is not None
        writer = core.topic_create(
            topic_name,
            tag,
            ontology.__serialization_format__.value,
            schema,
            _metadata_json(metadata),
            policy.value,
        )
        topic = TopicWriter(writer, ontology, schema)
        with self._lock:
            self._topics[writer.name] = topic
        return topic

    def topic_writer(self, topic_name: str) -> TopicWriter:
        """
        Returns the writer of a topic created in this session.

        This is useful when the messages of several topics come interleaved from
        one recording (a ROS bag, an MCAP file, a custom log): each message is
        routed to the writer of its topic. The name is normalized like a path, so
        `imu` and `/imu` find the same topic.

        Args:
            topic_name (str): The name of the topic.

        Returns:
            TopicWriter: The writer returned by
                [`topic_create()`][mosaicolabs.handlers.SequenceWriter.topic_create]
                for this topic.

        Raises:
            TopicNotFoundError: If no topic of that name was created in this
                session.
            RuntimeError: If the `with` block of the session has not started.

        Example:
            ```python
            from mosaicolabs import Message, MosaicoClient

            # Topic to ontology mapping, e.g. {"/camera": Image, "/imu": IMU}
            topic_to_ontology = { ... }
            # Converts the raw payloads to ontology objects
            adapter = { ... }

            with MosaicoClient.connect("localhost", 6726) as client:
                with client.sequence_create("physical_ai_trial_01", metadata=None) as seq_writer:
                    # log_iterator yields the messages of all the topics, interleaved
                    for ts, topic, payload in log_iterator:
                        if seq_writer.topic_writer_exists(topic):
                            twriter = seq_writer.topic_writer(topic)
                        else:
                            twriter = seq_writer.topic_create(
                                topic_name=topic,
                                metadata=None,
                                ontology_type=topic_to_ontology[topic],
                            )
                        twriter.push(
                            message=Message(timestamp_ns=ts, data=adapter[topic](payload))
                        )
            ```
        """
        self._started()
        key = _core.topic_name(topic_name)
        with self._lock:
            topic = self._topics.get(key)
        if topic is None:
            raise TopicNotFoundError(f"topic '{key}' was not created in this session")
        return topic

    def topic_writer_exists(self, topic_name: str) -> bool:
        """
        Checks if a topic was created in this session.

        The name is normalized like a path, so `imu` and `/imu` are the same
        topic.

        Args:
            topic_name (str): The name of the topic.

        Returns:
            bool: True if the topic was created in this session, False otherwise.

        Raises:
            RuntimeError: If the `with` block of the session has not started.
        """
        self._started()
        with self._lock:
            return _core.topic_name(topic_name) in self._topics

    def list_topic_writers(self) -> List[str]:
        """
        Returns the names of the topics created in this session.

        Returns:
            List[str]: The normalized topic names (`imu` is listed as `/imu`), in
                order of creation, finalized topics included.

        Raises:
            RuntimeError: If the `with` block of the session has not started.
        """
        self._started()
        with self._lock:
            return list(self._topics)


AnySessionWriter = _BaseSessionWriter
"""
The type of any write session: a
[`SequenceWriter`][mosaicolabs.handlers.SequenceWriter] or a
[`SequenceUpdater`][mosaicolabs.handlers.SequenceUpdater].
"""
