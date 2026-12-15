from enum import Enum


class TopicWriterStatus(Enum):
    """
    Represents the operational lifecycle state of a Topic upload for a specific Session during the ingestion process
    (see also [`TopicWriter`][mosaicolabs.handlers.TopicWriter]).

    This enumeration tracks the state of a topic writer from its initial creation through
    data writing until it reaches a terminal state.
    """

    Active = "active"
    """
    The topic is open, and no error happened since its last successful push.

    A [`TopicWriter`][mosaicolabs.handlers.TopicWriter] is in this state when
    [`SequenceWriter.topic_create()`][mosaicolabs.handlers.SequenceWriter.topic_create]
    returns it, and again after each successful push.
    """

    Finalized = "finalized"
    """
    The topic writer has been successfully closed and its data is now immutable.
    
    This terminal state is reached when
    [`TopicWriter.finalize()`][mosaicolabs.handlers.TopicWriter.finalize] is called
    without an error, or when the session finalizes its topics at the end of its `with`
    block. Once finalized, the topic writer cannot be used to push records.
    """

    FinalizedWithError = "finalized_with_error"
    """
    The topic writer has been finalized with an error.

    This terminal state is reached when
    [`TopicWriter.finalize()`][mosaicolabs.handlers.TopicWriter.finalize] is called
    with an error, when the `with` block of the writer ends with an exception and its
    error policy is `TopicLevelErrorPolicy.Finalize`, when the upload of the topic fails
    (as found by a call on the writer, or when the session finalizes its topics at the end
    of its `with` block), when a call fails after the client was closed, or when the `with`
    block of the session ends with an exception. Once finalized, the topic writer cannot be
    used to push records.
    """

    IgnoredLastError = "ignored_last_error"
    """
    The topic writer is still active and can be used to push data on the platform.

    This state is reached when the TopicWriter is used in a context and 
    its error policy is set to `TopicLevelErrorPolicy.Ignore`.

    This temporary state indicates that the last time the `with` context exited,
    it was due to an error.
    """

    RaisedException = "raised_exception"
    """
    A call on the topic writer failed, or its `with` block ended with an exception
    under the `TopicLevelErrorPolicy.Raise` policy.

    This state is reached, inside or outside a `with` block, when a call such as
    [`TopicWriter.push()`][mosaicolabs.handlers.TopicWriter.push] or
    [`TopicWriter.flush()`][mosaicolabs.handlers.TopicWriter.flush] fails without
    finalizing the topic. Under `TopicLevelErrorPolicy.Raise`, the exception of the
    `with` block propagates to the outer
    [`SequenceWriter`][mosaicolabs.handlers.SequenceWriter] error handling policy
    ([`SessionLevelErrorPolicy`][mosaicolabs.enum.SessionLevelErrorPolicy]), or to any
    outer try-except block. The topic is still open and can be used to push data.
    """

    RecordTooLarge = "record_too_large"
    """
    Deprecated: no longer set.

    [`TopicWriter.push()`][mosaicolabs.handlers.TopicWriter.push] now raises a `ValueError` for a
    record too large to be sent, so the writer never reaches this state. This value will be removed
    in a future release.
    """
