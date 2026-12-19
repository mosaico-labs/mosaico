from enum import Enum


class SessionStatus(Enum):
    """
    Represents the operational lifecycle state of a Session upload for a Sequence during the ingestion process
    (see also [`SequenceWriter`][mosaicolabs.handlers.SequenceWriter]).

    This enumeration tracks the state of a session from its initial creation through
    data writing until it reaches a terminal state (Finalized, Discarded or Error).
    """

    Null = "null"
    """
    The initial state of a writer, before its `with` block.

    In this state, the local [`SequenceWriter`][mosaicolabs.handlers.SequenceWriter] instance
    has been created, but the session is not open on the server yet.
    """

    Pending = "pending"
    """
    The session is registered on the server and actively accepting data.
    
    This state is entered upon successful execution of the `__enter__` method
    of the [`SequenceWriter`][mosaicolabs.handlers.SequenceWriter] class.
    While pending, the session allows for the 
    creation of new topics and the ingestion of data batches.
    """

    Finalized = "finalized"
    """
    The session has been successfully closed and its data is now immutable.
    
    This terminal state is reached when the `with` block of the session ends without
    an error and the server confirms that the session is finalized. Its data can no
    longer change, but it can still be deleted with
    [`MosaicoClient.topic_delete()`][mosaicolabs.comm.MosaicoClient.topic_delete] or
    [`MosaicoClient.sequence_delete()`][mosaicolabs.comm.MosaicoClient.sequence_delete].
    """

    Discarded = "discarded"
    """
    The session was closed without topics, so it was deleted instead of being finalized.

    This terminal state is reached when the `with` block of the
    [`SequenceWriter`][mosaicolabs.handlers.SequenceWriter] or
    [`SequenceUpdater`][mosaicolabs.handlers.SequenceUpdater] ends without error and
    without any topic left to finalize: no data was uploaded, and the session no longer
    exists on the server. A sequence created by a `SequenceWriter` is left empty.
    """

    Error = "error"
    """
    The ingestion process failed or was explicitly aborted.
    
    This state is reached if an exception occurs within the `with` block or during 
    the finalization phase. Depending on the 
    [`SessionLevelErrorPolicy`][mosaicolabs.enum.SessionLevelErrorPolicy], the data may have been
    purged (`Delete`) or kept in a finalized session, where it stays readable for debugging
    (`Report`).
    """


# Set the same for now. Can be made different in the future
SequenceStatus = SessionStatus
"""
Represents the operational lifecycle state of a Sequence during the ingestion process

Alias for [`SessionStatus`][mosaicolabs.enum.SessionStatus].
"""
