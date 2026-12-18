"""
Sequence Writing Module.

This module provides the `SequenceWriter`, the write session that creates a new
sequence on the server, writes its topics and finalizes it.
"""

from __future__ import annotations

from typing import Any, Dict, Optional, Tuple

from mosaicolabs import _core
from mosaicolabs.enum import SessionLevelErrorPolicy
from mosaicolabs.handlers.base_session_writer import _BaseSessionWriter
from mosaicolabs.handlers.helpers import _metadata_json


class SequenceWriter(_BaseSessionWriter):
    """
    Creates a new sequence and writes its topics.

    The sequence is created on the server, with its first write session, when the
    `with` block starts. Inside the block,
    [`topic_create()`][mosaicolabs.handlers.SequenceWriter.topic_create] adds
    topics and returns their [`TopicWriter`][mosaicolabs.handlers.TopicWriter].
    When the block ends, the writer sends what the topics still hold and
    finalizes them and the session. If the block raises, the
    [`SessionLevelErrorPolicy`][mosaicolabs.enum.SessionLevelErrorPolicy] given
    to `sequence_create()` applies: `Delete` deletes the session and the sequence;
    `Report` reports the error and finalizes the session with the messages that
    the topic writers had already sent or started to send, while the messages
    they still buffer are dropped.

    Important: Usage Pattern
        This class **must** be used within a `with` statement, once. Its
        [`status`][mosaicolabs.handlers.SequenceWriter.status] tells the outcome,
        also after the block.

    Important: Scope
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

    Important: Obtaining a Writer
        Do not instantiate this class directly. Use the
        [`MosaicoClient.sequence_create()`][mosaicolabs.comm.MosaicoClient.sequence_create]
        factory method.

    Example:
        ```python
        from mosaicolabs import MosaicoClient, SessionLevelErrorPolicy

        with MosaicoClient.connect("localhost", 6726) as client:
            with client.sequence_create(  # (1)!
                sequence_name="mission_log_042",
                metadata={"driver": {"driver_id": "drv_sim_017", "role": "validation"}},
                on_error=SessionLevelErrorPolicy.Delete,
            ) as seq_writer:
                # Start creating topics and pushing data
                # (2)!
                pass

            # Exiting the block sends what is still buffered and finalizes the
            # sequence on the server
            print(seq_writer.status)
        ```

        1. See also: [`MosaicoClient.sequence_create()`][mosaicolabs.comm.MosaicoClient.sequence_create]
        2. See also:
            * [`SequenceWriter.topic_create()`][mosaicolabs.handlers.SequenceWriter.topic_create]
            * [`TopicWriter.push()`][mosaicolabs.handlers.TopicWriter.push]
    """

    def __init__(
        self,
        client: _core.Client,
        name: str,
        metadata: Optional[Dict[str, Any]],
        on_error: SessionLevelErrorPolicy,
    ) -> None:
        """
        Internal constructor.

        **Do not call this directly.** Use
        [`MosaicoClient.sequence_create()`][mosaicolabs.comm.MosaicoClient.sequence_create]
        to obtain a writer. The name and the metadata are checked here, before
        any request.

        Raises:
            InvalidArgumentError: If the name is invalid, or the metadata is not a
                dict, holds NaN or infinity, or holds a key, also in a nested dict
                or in a dict inside a list, that is empty, contains `--`, or uses
                characters other than ASCII letters, digits, spaces, `_` and `-`.
            TypeError: If a metadata value cannot be converted to JSON.
        """
        _core.check_sequence_name(name)
        super().__init__(client, name, on_error)
        self._metadata = _metadata_json(metadata)

    def __enter__(self) -> SequenceWriter:
        """
        Creates the sequence and opens its first write session.

        Returns:
            SequenceWriter: This writer, ready to create topics.

        Raises:
            RuntimeError: If the writer was already started.
            AlreadyExistsError: If a sequence with this name already exists.
            PermissionDeniedError: If the API key lacks the `write` permission.
            KeyboardInterrupt: If Ctrl+C arrives while the sequence is created:
                it is closed per the error policy and the block does not run.
        """
        super().__enter__()
        return self

    def _open(self) -> Tuple[Optional[_core.SequenceWriter], Optional[BaseException]]:
        return self._client.sequence_create(
            self._name, self._metadata, self._on_error.value
        )

    def _discarded(self) -> str:
        return f", and the sequence '{self._name}' is left empty"

    def _cleanup(self) -> str:
        return f": delete it with sequence_delete('{self._name}')"

    def _check(self) -> str:
        return (
            f"; if its sessions are not locked (sequence_handler('{self._name}').sessions), "
            f"delete it with sequence_delete('{self._name}')"
        )
