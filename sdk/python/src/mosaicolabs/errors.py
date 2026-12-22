"""
SDK Exceptions.

Most errors of the SDK calls are subclasses of
[`MosaicoError`][mosaicolabs.errors.MosaicoError], one per cause, so a caller can
catch them all at once or tell the causes apart. The Rust core maps the errors of
the server and of the connection to these classes by their cause.

Several classes also subclass the builtin exception of their cause
(`ConnectionError`, `ValueError`, `PermissionError`, `TimeoutError`), so code that
catches the builtin keeps working.

Python's own errors stay builtins: a value of the wrong Python type raises
`TypeError`, a missing TLS certificate file `FileNotFoundError`, and a write
session used outside its `with` block `RuntimeError`. A few checks made in Python
raise a plain `ValueError`, such as a `Query` given two parts of the same class,
and building an ontology object can raise pydantic's `ValidationError`, also a
`ValueError`.
"""


class MosaicoError(Exception):
    """
    Base class of every SDK error.

    Catch it to handle the errors of the server, of the connection and of most
    argument checks. It does not catch Python's own errors, which stay builtins:
    `TypeError` for a value of the wrong Python type, `FileNotFoundError` for a
    missing TLS certificate file, `RuntimeError` for a write session used outside
    its `with` block, and the plain `ValueError` of a few checks made in Python,
    such as a [`Query`][mosaicolabs.query.builders.Query] given two parts of the
    same class. Nor does it catch pydantic's `ValidationError`, raised when a value
    is rejected by the validators of an ontology class, for example in
    [`Message.get_data()`][mosaicolabs.models.core.Message.get_data].

    It is also raised as itself where no subclass fits: when a Python signal
    handler, or a finalizer, calls the same write session or the same stream as a
    call that is waiting, and when a child process made with `os.fork()` uses an
    object of its parent.

    It subclasses only `Exception`.
    """


class ConnectError(MosaicoError, ConnectionError):
    """
    Raised when the connection to the server fails.

    The server cannot be reached at connect, or the connection drops or fails during
    a call. Also a `ConnectionError`.
    """


class NotFoundError(MosaicoError):
    """
    Base class of the errors raised when a resource does not exist.

    It is never raised as itself: a missing sequence or session raises
    [`SequenceNotFoundError`][mosaicolabs.errors.SequenceNotFoundError], a missing
    topic [`TopicNotFoundError`][mosaicolabs.errors.TopicNotFoundError]. Catch it to
    handle both at once.

    It subclasses no builtin exception other than `Exception`.
    """


class SequenceNotFoundError(NotFoundError):
    """
    Raised when a sequence or a session does not exist on the server.

    Raised by [`MosaicoClient.sequence_handler()`][mosaicolabs.comm.MosaicoClient.sequence_handler],
    [`sequence_delete()`][mosaicolabs.comm.MosaicoClient.sequence_delete],
    [`SequenceHandler.reload()`][mosaicolabs.handlers.SequenceHandler.reload], and
    a write session whose sequence or session does not exist, or no longer exists:
    for example, entering a [`SequenceUpdater`][mosaicolabs.handlers.SequenceUpdater]
    for a sequence that does not exist. The notification calls of a sequence raise
    it when the server reports that the sequence does not exist; the server can
    instead answer them with an empty list, or do nothing.

    It subclasses [`NotFoundError`][mosaicolabs.errors.NotFoundError] and no builtin
    exception other than `Exception`.
    """


class TopicNotFoundError(NotFoundError, ValueError):
    """
    Raised when a topic does not exist.

    Raised by the `topic_handler()` methods, a sequence read that names an unknown
    topic, and
    [`topic_writer()`][mosaicolabs.handlers.SequenceWriter.topic_writer] for a topic
    not created in the session. The notification calls of a topic raise it when
    the server reports that the topic, or its sequence, does not exist; the server
    can instead answer them with an empty list, or do nothing. Also a
    [`NotFoundError`][mosaicolabs.errors.NotFoundError] and a `ValueError`.
    """


class InvalidArgumentError(MosaicoError, ValueError):
    """
    Raised when an argument is not valid.

    Most arguments are checked before any call to the server: names, user metadata,
    time ranges (the start must be before the end), integers that must fit in an
    int64, ports, timeouts and limits. A read of a topic that is still being
    written raises it too, and so do the refusals of the server for an invalid
    argument. Also a `ValueError`.
    """


class AlreadyExistsError(MosaicoError):
    """
    Raised when a resource to create already exists.

    Raised when a write session starts for a sequence name that is already used, and
    by `topic_create()` for a topic that the sequence already has, created in this
    session or in an earlier one.

    It subclasses no builtin exception other than `Exception`.
    """


class StateError(MosaicoError):
    """
    Raised when the server refuses a call because of the state of a resource.

    For example a session or a topic that is already finalized, or a topic that
    is already receiving data. The message of the server says which case it is.

    It subclasses no builtin exception other than `Exception`.
    """


class UnauthenticatedError(MosaicoError):
    """
    Raised when the server cannot authenticate the client.

    The server needs credentials and none were given, or the ones given are
    malformed, unknown or expired. A client that is authenticated but not allowed
    to make a call gets
    [`PermissionDeniedError`][mosaicolabs.errors.PermissionDeniedError] instead.

    It subclasses no builtin exception other than `Exception`.
    """


class PermissionDeniedError(MosaicoError, PermissionError):
    """
    Raised when the client is not allowed to make the call.

    The server authenticated the client but refuses the call. A client that cannot
    be authenticated gets
    [`UnauthenticatedError`][mosaicolabs.errors.UnauthenticatedError] instead. Also a
    `PermissionError`.
    """


class OntologyMismatchError(MosaicoError):
    """
    Raised when a topic holds data of another ontology than the one requested.

    Raised by the `topic_handler()` methods when the `ontology_type` given does not
    match the ontology tag of the topic, or when `Unmodeled` is given for a tag that
    has its own class.

    It subclasses no builtin exception other than `Exception`.
    """


class ServerError(MosaicoError):
    """
    Raised for the server errors that no other class covers.

    For example an internal error of the server, an answer the SDK cannot decode
    (such as a serialization format it does not know, or user metadata that is not
    a JSON object), or a refusal of the server not covered by another class.

    It subclasses no builtin exception other than `Exception`.
    """


class StreamError(MosaicoError):
    """
    Raised when a data stream fails in the client.

    For example a batch that cannot be decoded or encoded, or a background task of
    a read or an upload that fails.

    It subclasses no builtin exception other than `Exception`.
    """


class SchemaError(MosaicoError, ValueError):
    """
    Raised when data does not match its schema.

    Raised when a topic schema does not match the ontology a read needs, when a row
    holds a null in a required field or an unknown enum value (reading a view or
    calling `get_data()`), when a pushed batch does not match the topic schema, and
    when the schema of a new topic breaks the rules of the server: every field name,
    also in nested fields, must be non-empty and use only ASCII letters, digits and
    `_`, two fields of the same object cannot have the same name, and a top-level
    field cannot be named `timestamp_ns`, the name of the column that holds the
    timestamps of the messages. Also a `ValueError`.
    """


class StreamClosedError(MosaicoError, ValueError):
    """
    Raised when a closed object is used.

    Raised by a streamer after `close()`, after an error, or once its handler or
    client is closed; by a closed client, and by the handlers and writers opened
    from it, at any call that sends a request or opens a handler or a stream; and by
    a topic writer that is finalized. The message names what was closed
    (`client closed`, `sequence handler closed`, `topic handler closed`,
    `stream closed`). Also a `ValueError`.
    """


class QueryTimeoutError(MosaicoError, TimeoutError):
    """
    Raised when a query call exceeds its `timeout`.

    Raised by [`MosaicoClient.query()`][mosaicolabs.comm.MosaicoClient.query] and by
    the `clusterize()`, `clusterize_all()` and `intersect()` methods of the items and
    topics of a [`QueryResponse`][mosaicolabs.query.response.QueryResponse]: past the
    timeout the call is cancelled. Also a `TimeoutError`.
    """
