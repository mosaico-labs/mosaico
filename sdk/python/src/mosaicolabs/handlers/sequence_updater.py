"""
Sequence Updating Module.

This module provides the `SequenceUpdater`, the write session that adds topics
to an existing sequence.
"""

from __future__ import annotations

from typing import Optional, Tuple

from mosaicolabs import _core
from mosaicolabs.handlers.base_session_writer import _BaseSessionWriter


class SequenceUpdater(_BaseSessionWriter):
    """
    Adds topics to an existing sequence, in a new write session.

    The session is opened on the server when the `with` block starts. Inside the
    block, [`topic_create()`][mosaicolabs.handlers.SequenceUpdater.topic_create]
    adds topics and returns their
    [`TopicWriter`][mosaicolabs.handlers.TopicWriter]. When the block ends, the
    updater sends what the topics still hold and finalizes them and the session.
    If the block raises, the
    [`SessionLevelErrorPolicy`][mosaicolabs.enum.SessionLevelErrorPolicy]
    applies to this session only: the topics of earlier sessions are kept.

    Important: Usage Pattern
        This class **must** be used within a `with` statement, once. Its
        [`status`][mosaicolabs.handlers.SequenceUpdater.status] tells the
        outcome, also after the block.

    Important: Scope
        * [`topic_create()`][mosaicolabs.handlers.SequenceUpdater.topic_create]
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
        Do not instantiate this class directly. Use
        [`SequenceHandler.update()`][mosaicolabs.handlers.SequenceHandler.update]
        or [`MosaicoClient.sequence_update()`][mosaicolabs.comm.MosaicoClient.sequence_update].

    Example:
        ```python
        from mosaicolabs import MosaicoClient, SessionLevelErrorPolicy

        with MosaicoClient.connect("localhost", 6726) as client:
            seq_handler = client.sequence_handler("mission_log_042")
            with seq_handler.update(  # (1)!
                on_error=SessionLevelErrorPolicy.Delete
            ) as seq_updater:
                # Start creating topics and pushing data
                # (2)!
                pass

            # Exiting the block sends what is still buffered and finalizes the
            # session on the server
        ```

        1. See also: [`SequenceHandler.update()`][mosaicolabs.handlers.SequenceHandler.update]
        2. See also:
            * [`SequenceUpdater.topic_create()`][mosaicolabs.handlers.SequenceUpdater.topic_create]
            * [`TopicWriter.push()`][mosaicolabs.handlers.TopicWriter.push]
    """

    def __enter__(self) -> SequenceUpdater:
        """
        Opens a new write session of the existing sequence.

        Returns:
            SequenceUpdater: This updater, ready to create topics.

        Raises:
            RuntimeError: If the updater was already started.
            SequenceNotFoundError: If the sequence does not exist.
            PermissionDeniedError: If the API key lacks the `write` permission.
            KeyboardInterrupt: If Ctrl+C arrives while the session opens: it is
                closed per the error policy and the block does not run.
        """
        super().__enter__()
        return self

    def _open(self) -> Tuple[Optional[_core.SequenceWriter], Optional[BaseException]]:
        return self._client.sequence_update(self._name, self._on_error.value)
