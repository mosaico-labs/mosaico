"""
Mosaico Client Entry Point.

This module provides the `MosaicoClient`, the primary interface to the Mosaico
platform. It manages the connection to the server and creates the handlers that
read sequences and topics, the write sessions that create or update sequences,
and runs queries and catalog operations.
"""

from __future__ import annotations

import datetime
import operator
import os
from collections.abc import Iterator
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    List,
    Optional,
    Tuple,
    Type,
    TypeVar,
    Union,
    overload,
)

from mosaicolabs import _core
from mosaicolabs.comm.connection import GRPCCompression
from mosaicolabs.comm.notifications import Notification, NotificationType
from mosaicolabs.comm.sequence_page import SequencePage
from mosaicolabs.enum import (
    GRPCCompressionAlgorithm,
    SequenceOrder,
    SessionLevelErrorPolicy,
)
from mosaicolabs.errors import InvalidArgumentError
from mosaicolabs.handlers.sequence_handler import SequenceHandler
from mosaicolabs.handlers.sequence_updater import SequenceUpdater
from mosaicolabs.handlers.sequence_writer import SequenceWriter
from mosaicolabs.handlers.topic_handler import _open_topic
from mosaicolabs.logging_config import get_logger
from mosaicolabs.models.core.internal.helpers import _optional_int64
from mosaicolabs.models.core.serializable import Serializable
from mosaicolabs.platform.server_config import SemVerItem, ServerConfig, ServerInfo
from mosaicolabs.query.builders import (
    Query,
    QueryOntologyCatalog,
    QuerySequence,
    QueryTopic,
)
from mosaicolabs.query.internal.run import _run_query

if TYPE_CHECKING:
    from mosaicolabs.handlers.topic_handler import TopicHandler
    from mosaicolabs.query.response import QueryResponse

T = TypeVar("T", bound=Serializable)
logger = get_logger(__name__)


_TLS_CERT_ENV = "MOSAICO_TLS_CERT_FILE"


_API_KEY_ENV = "MOSAICO_API_KEY"


def _compression(value: object) -> Optional[str]:
    if isinstance(value, GRPCCompression):
        value = value.algorithm
    if value is None or value == GRPCCompressionAlgorithm.Null:
        return None
    if value == GRPCCompressionAlgorithm.StreamGzip:
        logger.warning(
            "StreamGzip compression is not supported: the connection is not compressed"
        )
        return None
    if value == GRPCCompressionAlgorithm.Gzip:
        return "gzip"
    if value in ("lz4", "zstd", "gzip"):
        return str(value)
    raise InvalidArgumentError(
        f"compression must be None, 'lz4', 'zstd' or 'gzip', not {value!r}"
    )


def _tls_cert(path: Optional[str]) -> Optional[bytes]:
    if path is None:
        return None
    if not path:
        raise InvalidArgumentError("tls_cert_path cannot be empty")
    try:
        with open(path, "rb") as file:
            return file.read()
    except FileNotFoundError as e:
        raise FileNotFoundError(f"tls certificate path '{path}' does not exist") from e
    except OSError as e:
        raise InvalidArgumentError(
            f"cannot read the tls certificate from {path}: {e}"
        ) from e


def _port(value: Any) -> int:
    if isinstance(value, bool):
        raise InvalidArgumentError("port must be an int, not bool")
    if isinstance(value, str):
        if not (value.isascii() and value.isdigit()):
            raise InvalidArgumentError(f"port must be an int, not {value!r}")
        port = int(value)
    else:
        try:
            port = operator.index(value)
        except TypeError as e:
            raise InvalidArgumentError(f"port must be an int, not {value!r}") from e
    if not 1 <= port <= 65535:
        raise InvalidArgumentError(f"invalid port {port}: expected 1-65535")
    return port


def _page_limit(label: str, value: Any) -> int:
    if isinstance(value, bool):
        raise InvalidArgumentError(f"{label} must be an int, not bool")
    try:
        limit = operator.index(value)
    except TypeError as e:
        raise InvalidArgumentError(
            f"{label} must be an int, not {type(value).__name__}"
        ) from e
    if limit < 0:
        raise InvalidArgumentError(f"{label} must be >= 0, got {limit}")
    if limit > 2**32 - 1:
        raise InvalidArgumentError(f"{label} must be at most {2**32 - 1}, got {limit}")
    return limit


_EPOCH = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)


def _notifications(
    items: List[Tuple[str, Optional[str], str, str, int]],
) -> List[Notification]:
    return [
        Notification(
            sequence_name=sequence,
            topic_name=topic,
            type=NotificationType(kind),
            message=message,
            created_datetime=_EPOCH + datetime.timedelta(microseconds=created // 1000),
        )
        for sequence, topic, kind, message, created in items
    ]


class MosaicoClient:
    """
    The gateway to the Mosaico Data Platform.

    A client holds the connection to a `mosaicod` server. It creates the handlers
    that read sequences and topics, the writers that create or update sequences,
    and runs queries, listings, deletes and notification calls.

    Calls are synchronous: while one waits for the server it releases the GIL,
    and Ctrl+C stops it. Most errors are subclasses of
    [`MosaicoError`][mosaicolabs.errors.MosaicoError]. Python's own errors stay
    builtins: a value of the wrong Python type raises `TypeError`, a missing TLS
    certificate file `FileNotFoundError`, a write session used outside its `with`
    block `RuntimeError`, and a few checks made in Python a plain `ValueError`,
    such as a [`Query`][mosaicolabs.query.builders.Query] given two parts of the
    same class. Building an ontology object, as
    [`Message.get_data()`][mosaicolabs.models.core.Message.get_data] does, can
    raise pydantic's `ValidationError`. Besides the errors listed by each method,
    a call that reaches the server can raise `ConnectError` when the connection
    fails, `PermissionDeniedError` when the API key does not allow the call, and
    `ServerError` when the server fails the request.

    Important: Scope
        * [`close()`][mosaicolabs.comm.MosaicoClient.close] is permanent: it closes
          every handler and stream opened from the client, and every later request
          raises `StreamClosedError`; what was already read, such as the name or
          the metadata of a handler, stays available.
        * Handlers are not cached: each call to
          [`sequence_handler()`][mosaicolabs.comm.MosaicoClient.sequence_handler]
          or [`topic_handler()`][mosaicolabs.comm.MosaicoClient.topic_handler]
          reads the current metadata from the server.
        * A client and its objects cannot be used in a child process created by
          `os.fork()`, where their calls raise `MosaicoError`: connect a new client
          in the child.

    Tip: Context Manager Usage
        The `MosaicoClient` is best used as a context manager, which closes it at
        the end of the block.

        ```python
        from mosaicolabs import MosaicoClient

        with MosaicoClient.connect(
            "localhost",
            6726,
            api_key="msco_s3l8gcdwuadege3pkhou0k0n2t5omfij_f9010b9e",
        ) as client:
            sequences = client.list_sequences()
            print(f"Available data: {sequences}")
        ```
    """

    def __init__(self, core: _core.Client) -> None:
        """
        Internal constructor.

        **Do not call this directly.** Use
        [`connect()`][mosaicolabs.comm.MosaicoClient.connect] or
        [`from_env()`][mosaicolabs.comm.MosaicoClient.from_env] to obtain a
        connected client.
        """
        self._core = core
        self._pid = os.getpid()
        self._closed = False

    @classmethod
    def connect(
        cls,
        host: str,
        port: int,
        timeout: float = 5,
        enable_tls: bool = False,
        compression: Optional[
            Union[GRPCCompressionAlgorithm, GRPCCompression, str]
        ] = None,
        tls_cert_path: Optional[str] = None,
        api_key: Optional[str] = None,
        read_window_size: Optional[int] = None,
        max_streams_per_connection: Optional[int] = None,
    ) -> MosaicoClient:
        """
        Connects to a Mosaico server.

        This factory method is the way to obtain a `MosaicoClient`. It opens the
        connection and reads the version and limits of the server once (see
        [`info()`][mosaicolabs.comm.MosaicoClient.info]). Every argument is
        checked before the connection is attempted.

        Note:
            If using the Authorization middleware (via an API-Key), this method
            requires no permission: any valid API key can connect.

        Args:
            host (str): The server host address (e.g., "127.0.0.1" or
                "mosaico.local"), without a scheme, a port or a path.
            port (int): The server port (e.g., 6726), between 1 and 65535. A
                string of digits is accepted too.
            timeout (float): Maximum time in seconds to wait for the connection.
                Defaults to 5.
            enable_tls (bool): Enable one-way TLS (the server is authenticated)
                with the certificates of the system. Defaults to False. A
                `tls_cert_path` enables TLS whatever this flag says.
            compression (Optional[Union[GRPCCompressionAlgorithm, GRPCCompression, str]]):
                The compression of the data exchanged with the server. `None` (the
                default) or `GRPCCompressionAlgorithm.Null` disables it.
                `GRPCCompressionAlgorithm.Gzip` or `"gzip"` compresses each gRPC
                message, in both directions; `"lz4"` and `"zstd"` compress the
                Arrow buffers of the data sent. The `level` of a `GRPCCompression`
                is ignored. `GRPCCompressionAlgorithm.StreamGzip` is not supported:
                the connection is left uncompressed, with a warning.
            tls_cert_path (Optional[str]): Path to the PEM certificate of the
                certificate authority (CA) that signed the server certificate,
                used to authenticate the server. Setting it enables TLS. Defaults
                to None.
            api_key (Optional[str]): The API key for authentication. Defaults to
                None.
            read_window_size (Optional[int]): The HTTP/2 flow-control window of
                every read stream, in bytes: how much data the server can send on
                the stream before the client reads it. It must be between 64 KiB
                and 1 GiB. When the streams of one read would add up to more than
                1 GiB, each gets a smaller window. A small window saves memory and
                slows reads from a distant server. Defaults to None: the client
                picks the window from the number of topics read at once and the
                latency to the server.
            max_streams_per_connection (Optional[int]): The maximum number of
                long-lived streams (reads, uploads and queries) on one
                connection, at least 1. Further streams open more connections.
                The other calls of the client share the first connection with
                these streams, so behind a proxy that limits the streams of one
                connection, keep this value well below that limit: the default
                suits a limit of 100 or more. Defaults to None, which means 64.

        Returns:
            MosaicoClient: A connected client ready for operations.

        Raises:
            ConnectError: If the server cannot be reached within `timeout`, or
                if the server certificate is not trusted, for example when
                `tls_cert_path` is the server certificate instead of the
                certificate of the CA that signed it.
            PermissionDeniedError: If the server requires an API key and none is
                given, or the key is unknown or expired. Connecting needs no
                permission.
            InvalidArgumentError: If an argument is invalid: a host that is not
                only a host name or an IPv4 address, such as a URL, a port outside
                1-65535, a timeout that is not positive, an unknown compression,
                a malformed API key, an empty `tls_cert_path`, a certificate
                file that cannot be read, holds a malformed PEM block or holds
                no valid PEM certificate (such as a DER file, or a PEM file with
                only a private key), or a
                `read_window_size` or `max_streams_per_connection` out of range.
            FileNotFoundError: If `tls_cert_path` does not exist.
            ServerError: If the server refuses the connection, for example
                `"gzip"` on a server without it.

        Example:
            ```python
            from mosaicolabs import MosaicoClient

            # Connect via one-way TLS and an API key
            with MosaicoClient.connect(
                "localhost",
                6726,
                enable_tls=True,
                api_key="msco_vy9lqa7u4lr7w3vimhz5t8bvvc0xbmk2_9c94a86",
            ) as client:
                # Perform operations using the client
                pass
            ```
        """
        core = _core.Client.connect(
            str(host),
            _port(port),
            float(timeout),
            bool(enable_tls),
            _tls_cert(tls_cert_path),
            api_key,
            _compression(compression),
            _optional_int64("read_window_size", read_window_size),
            _optional_int64("max_streams_per_connection", max_streams_per_connection),
        )
        return cls(core)

    @classmethod
    def from_env(cls, host: str, port: int, timeout: float = 5) -> MosaicoClient:
        """
        Connects to a Mosaico server with the settings of the environment.

        It calls [`connect()`][mosaicolabs.comm.MosaicoClient.connect] with:

        * `MOSAICO_TLS_CERT_FILE`: when set, the path of the certificate of the
          CA that signed the server certificate, which enables TLS.
        * `MOSAICO_API_KEY`: when set, the API key.

        Without them it is a plain `connect()`.

        Args:
            host (str): The server hostname or IP address.
            port (int): The port number of the Mosaico service.
            timeout (float): Maximum time in seconds to wait for the connection.
                Defaults to 5.

        Returns:
            MosaicoClient: A connected client configured from the environment.

        Raises:
            ConnectError: If the server cannot be reached within `timeout`, or
                if the server certificate is not trusted.
            PermissionDeniedError: If the server requires an API key and none is
                given, or the key is unknown or expired. Connecting needs no
                permission.
            InvalidArgumentError: If an argument is invalid, or
                `MOSAICO_TLS_CERT_FILE` is set but empty, or names a file that
                cannot be read, holds a malformed PEM block or holds no valid
                PEM certificate.
            FileNotFoundError: If the file named by `MOSAICO_TLS_CERT_FILE` does
                not exist.
            ServerError: If the server refuses the connection.

        Example:
            ```python
            from mosaicolabs import MosaicoClient

            # If MOSAICO_TLS_CERT_FILE is set in the shell, TLS is enabled
            with MosaicoClient.from_env("localhost", 6726) as client:
                print(client.list_sequences())
            ```
        """
        tls_cert = os.environ.get(_TLS_CERT_ENV)
        return cls.connect(
            host,
            port,
            timeout=timeout,
            enable_tls=tls_cert is not None,
            tls_cert_path=tls_cert,
            api_key=os.environ.get(_API_KEY_ENV),
        )

    def __enter__(self) -> MosaicoClient:
        """
        Enters a `with` block that closes the client at its end.

        Returns:
            MosaicoClient: This client.
        """
        return self

    def __exit__(self, *exc: object) -> None:
        """
        Closes the client at the end of the `with` block.

        Args:
            *exc (object): The exception type, value and traceback, if any.
                Exceptions raised within the block are propagated.
        """
        self.close()

    def info(self) -> ServerInfo:
        """
        Returns the version and the limits of the server.

        They are read once, when the client connects, so this call sends no
        request.

        Returns:
            ServerInfo: The version of the server and its gRPC message size
                limits.
        """
        version, (major, minor, patch, pre), (decode, encode, target) = (
            self._core.info()
        )
        return ServerInfo(
            version=version,
            semver=SemVerItem(major=major, minor=minor, patch=patch, pre=pre),
            config=ServerConfig(
                grpc_max_decode_message_size=decode,
                grpc_max_encode_message_size=encode,
                grpc_target_encode_message_size=target,
            ),
        )

    @property
    def max_batch_size_bytes(self) -> int:
        """
        The maximum size (in bytes) of a single `RecordBatch` the client sends.

        It is 10% below the largest message that the server accepts,
        `config.grpc_max_decode_message_size` in
        [`info()`][mosaicolabs.comm.MosaicoClient.info], rounded down. The
        [`TopicWriter`][mosaicolabs.handlers.TopicWriter] splits larger batches.
        A single message larger than this limit is dropped: given to
        [`push()`][mosaicolabs.handlers.TopicWriter.push] it raises an
        `InvalidArgumentError` (a `ValueError`), while a row of
        [`push_batch()`][mosaicolabs.handlers.TopicWriter.push_batch] is dropped
        without an error and reported as a topic notification.

        Returns:
            int: The maximum batch size in bytes.
        """
        return self._core.max_batch_size_bytes

    def sequence_handler(self, sequence_name: str) -> SequenceHandler:
        """
        Opens a [`SequenceHandler`][mosaicolabs.handlers.SequenceHandler] for a
        sequence.

        Reads the metadata of the sequence, then the metadata of all its
        topics. The handler keeps them as they are at this call. The user metadata
        is not read here: the handler reads it at the first access to its
        [`user_metadata`][mosaicolabs.handlers.SequenceHandler.user_metadata].

        Note:
            If using the Authorization middleware (via an API-Key), this method
            requires the `read` permission.

        Args:
            sequence_name (str): The name of the sequence.

        Returns:
            SequenceHandler: A handler to inspect and read the sequence.

        Raises:
            SequenceNotFoundError: If the sequence does not exist.
            InvalidArgumentError: If the name is invalid.
            StreamClosedError: If the client is closed.

        Example:
            ```python
            from mosaicolabs import MosaicoClient

            with MosaicoClient.connect("localhost", 6726) as client:
                seq_handler = client.sequence_handler("my_sequence")
                print(f"Sequence: {seq_handler.name}")
                print(f"Created: {seq_handler.created_timestamp}")
                print(f"Topic list: {seq_handler.topics}")
                print(f"User Metadata: {seq_handler.user_metadata}")
                print(f"Size (MB): {seq_handler.total_size_bytes / 1024 / 1024}")
            ```
        """
        return SequenceHandler(self._core, self._core.sequence_handler(sequence_name))

    @overload
    def topic_handler(
        self, sequence_name: str, topic_name: str
    ) -> TopicHandler[Serializable]: ...
    @overload
    def topic_handler(
        self, sequence_name: str, topic_name: str, *, ontology_type: Type[T]
    ) -> TopicHandler[T]: ...
    def topic_handler(
        self,
        sequence_name: str,
        topic_name: str,
        *,
        ontology_type: Type[Serializable] = Serializable,
    ) -> TopicHandler[Any]:
        """
        Opens a [`TopicHandler`][mosaicolabs.handlers.TopicHandler] for a topic.

        Reads the metadata of the topic from the server. The handler keeps the
        metadata as it is at this call: call `topic_handler()` again to see later
        changes. The user metadata is not read here: the handler reads it at the
        first access to its
        [`user_metadata`][mosaicolabs.handlers.TopicHandler.user_metadata].

        Note:
            If using the Authorization middleware (via an API-Key), this method
            requires the `read` permission.

        Args:
            sequence_name (str): The name of the sequence.
            topic_name (str): The name of the topic.
            ontology_type (Type[Serializable]): The ontology class of the topic
                data, such as `IMU`. A class given is checked against the
                ontology tag of the topic, and type checkers then know the type
                of `get_data()`. The default, `Serializable`, opens a topic of any
                tag with the class registered for its tag, or with
                [`Unmodeled`][mosaicolabs.models.core.unmodeled.Unmodeled] when
                the tag has none. `Unmodeled` opens a topic whose tag has no
                class.

        Returns:
            TopicHandler[Any]: A handler to inspect and read the topic.

        Raises:
            TopicNotFoundError: If the topic or its sequence does not exist.
            OntologyMismatchError: If the topic holds data of another ontology
                than `ontology_type`, or `ontology_type` is `Unmodeled` and the
                tag of the topic has its own class.
            InvalidArgumentError: If `ontology_type` is not an ontology class
                with a tag, or a name is invalid.
            StreamClosedError: If the client is closed.

        Example:
            ```python
            from mosaicolabs import MosaicoClient, Image

            with MosaicoClient.connect("localhost", 6726) as client:
                topic_handler = client.topic_handler(
                    "my_sequence", "/front/camera/image_raw", ontology_type=Image
                )
                print(f"Topic: {topic_handler.sequence_name}:{topic_handler.name}")
                print(f"Ontology Tag: {topic_handler.ontology_tag}")
                print(f"Created: {topic_handler.created_timestamp}")
                print(f"User Metadata: {topic_handler.user_metadata}")
                print(f"Size (MB): {topic_handler.total_size_bytes / 1024 / 1024}")
            ```
        """
        return _open_topic(
            lambda: self._core.topic_handler(sequence_name, topic_name), ontology_type
        )

    def sequence_create(
        self,
        sequence_name: str,
        metadata: Optional[Dict[str, Any]],
        on_error: SessionLevelErrorPolicy = SessionLevelErrorPolicy.Report,
    ) -> SequenceWriter:
        """
        Prepares a new sequence and returns a
        [`SequenceWriter`][mosaicolabs.handlers.SequenceWriter] to write it.

        The name and the metadata are checked at this call, before any request.
        The sequence is created on the server when the `with` block of the writer
        starts, and finalized when the block ends.

        Important:
            The writer **must** be used in a `with` block, entered once.
            `topic_create()` raises `RuntimeError` outside of the block;
            `topic_writer()`, `topic_writer_exists()`, `list_topic_writers()` and
            `session_locator` raise it only before the block starts, and keep
            working after it ends.

        Note:
            If using the Authorization middleware (via an API-Key), this method
            requires the `write` permission.

        Args:
            sequence_name (str): The name of the new sequence: ASCII letters,
                digits, `-` and `_`, starting with a letter or a digit. A `/` is
                refused even at the ends of the name, where the other methods
                ignore it.
            metadata (Optional[Dict[str, Any]]): User-defined metadata to attach,
                as a dict of JSON values, or `None` for no metadata. Every key,
                also in nested dicts and in the dicts inside lists, must be
                non-empty, must not contain `--`, and may use only ASCII letters,
                digits, spaces, `_` and `-` (so no `.` or `/`).
            on_error (SessionLevelErrorPolicy): What happens to the sequence when
                the `with` block raises. Defaults to
                [`SessionLevelErrorPolicy.Report`][mosaicolabs.enum.SessionLevelErrorPolicy.Report].

        Returns:
            SequenceWriter: The writer of the new sequence. Entering its `with`
                block raises `AlreadyExistsError` if a sequence with this name
                already exists.

        Raises:
            InvalidArgumentError: If the name is invalid, or the metadata is not
                a dict, holds NaN or infinity, or holds a key that breaks the
                rules given for `metadata`.
            TypeError: If a metadata value cannot be converted to JSON.

        Example:
            ```python
            from mosaicolabs import MosaicoClient, SessionLevelErrorPolicy

            with MosaicoClient.connect("localhost", 6726) as client:
                with client.sequence_create(
                    sequence_name="mission_log_042",
                    # Custom metadata for this data sequence.
                    metadata={
                        "driver": {
                            "driver_id": "drv_sim_017",
                            "role": "validation",
                        },
                        "location": {
                            "city": "Milan",
                            "gps": {"lat": 45.46481, "lon": 9.19201},
                        },
                    },
                    on_error=SessionLevelErrorPolicy.Delete,
                ) as seq_writer:
                    # Start creating topics and pushing data...
                    # (1)!
                    pass
            ```

            1. See also:
                * [`SequenceWriter.topic_create()`][mosaicolabs.handlers.SequenceWriter.topic_create]
                * [`TopicWriter.push()`][mosaicolabs.handlers.TopicWriter.push]
        """
        return SequenceWriter(self._core, sequence_name, metadata, on_error)

    def sequence_update(
        self,
        sequence_name: str,
        on_error: SessionLevelErrorPolicy = SessionLevelErrorPolicy.Report,
    ) -> SequenceUpdater:
        """
        Returns a [`SequenceUpdater`][mosaicolabs.handlers.SequenceUpdater] that
        adds topics to an existing sequence.

        The update opens a new write session of the sequence when the `with`
        block of the updater starts, and finalizes it when the block ends.

        Important:
            The updater **must** be used in a `with` block, entered once.
            `topic_create()` raises `RuntimeError` outside of the block;
            `topic_writer()`, `topic_writer_exists()`, `list_topic_writers()` and
            `session_locator` raise it only before the block starts, and keep
            working after it ends.

        Note:
            If using the Authorization middleware (via an API-Key), this method
            requires the `write` permission.

        Args:
            sequence_name (str): The name of the sequence to update. The
                sequence must already exist on the server.
            on_error (SessionLevelErrorPolicy): What happens to the session when
                the `with` block raises. Defaults to
                [`SessionLevelErrorPolicy.Report`][mosaicolabs.enum.SessionLevelErrorPolicy.Report].

        Returns:
            SequenceUpdater: The updater of the sequence. Entering its `with`
                block raises `SequenceNotFoundError` if the sequence does not
                exist.

        Example:
            ```python
            from mosaicolabs import MosaicoClient, SessionLevelErrorPolicy

            with MosaicoClient.connect("localhost", 6726) as client:
                # Resume writing into an existing sequence
                with client.sequence_update(
                    "mission_log_042", on_error=SessionLevelErrorPolicy.Delete
                ) as seq_updater:
                    # Start creating topics and pushing data
                    # (1)!
                    pass

                # Exiting the block sends what is still buffered and
                # finalizes the session on the server
            ```

            1. See also:
                * [`SequenceUpdater.topic_create()`][mosaicolabs.handlers.SequenceUpdater.topic_create]
                * [`TopicWriter.push()`][mosaicolabs.handlers.TopicWriter.push]
        """
        return SequenceUpdater(self._core, sequence_name, on_error)

    def list_sequences(self) -> List[str]:
        """
        Retrieves the names of all the sequences on the server, in one request.

        Returns:
            List[str]: The sequence names, in order of creation.

        Raises:
            StreamClosedError: If the client is closed.

        Example:
            ```python
            from mosaicolabs import MosaicoClient

            with MosaicoClient.connect("localhost", 6726) as client:
                sequences = client.list_sequences()
                print(f"Available sequences: {sequences}")
            ```
        """
        return self._core.list_sequences()

    def list_sequences_page(
        self,
        limit: int = 50,
        cursor: Optional[Union[bytes, bytearray, memoryview]] = None,
        order_by: Optional[SequenceOrder] = None,
    ) -> SequencePage:
        """
        Retrieves one page of sequence names.

        Pages are stateless: each page is a separate request, and the returned
        `next_cursor` is all that's needed to get the next one. The listing is
        live, not a snapshot: sequences created between requests appear if they
        sort after the cursor.

        Args:
            limit (int): Maximum number of sequences in the page, from 0 to
                2**32 - 1. `0` returns every remaining sequence.
            cursor (Optional[Union[bytes, bytearray, memoryview]]): The
                `next_cursor` of the previous page, or `None` for the first page.
            order_by (Optional[SequenceOrder]): The sort order of the first page,
                always ascending. `None` means `SequenceOrder.CreatedAt`. Leave it
                unset with a cursor, which carries its own order.

        Returns:
            SequencePage: The sequence names and the cursor of the next page,
                which is `None` on the last page. A page that is exactly full
                still has a cursor, and the next page is empty.

        Raises:
            InvalidArgumentError: If `limit` is not an int or is out of range,
                both `cursor` and `order_by` are set, `order_by` is not a
                `SequenceOrder`, or the cursor is invalid.
            TypeError: If `cursor` is not a bytes-like object.

        Example:
            ```python
            from mosaicolabs import MosaicoClient

            with MosaicoClient.connect("localhost", 6726) as client:
                page = client.list_sequences_page(limit=20)
                print(page.names)
                if page.next_cursor is not None:
                    page = client.list_sequences_page(limit=20, cursor=page.next_cursor)
            ```
        """
        limit = _page_limit("limit", limit)
        if cursor is not None:
            cursor = memoryview(cursor).tobytes()
        if cursor is not None and order_by is not None:
            raise InvalidArgumentError(
                "order_by can't be set with a cursor, which carries its order"
            )
        if order_by is not None and not isinstance(order_by, SequenceOrder):
            raise InvalidArgumentError(
                f"order_by must be a SequenceOrder or None, not {order_by!r}"
            )
        names, next_cursor = self._core.list_sequences_page(
            limit, cursor, None if order_by is None else order_by.value
        )
        return SequencePage(names=names, next_cursor=next_cursor)

    def iter_sequences(
        self,
        page_size: int = 50,
        order_by: SequenceOrder = SequenceOrder.CreatedAt,
    ) -> Iterator[str]:
        """
        Iterates over every sequence name, fetching pages lazily.

        Each page is fetched when the previous one has been consumed, so stopping
        early skips the remaining requests. This is a generator: nothing is sent,
        and no argument is checked, until the first name is requested.

        Note:
            If using the Authorization middleware (via an API-Key), this method
            requires the `read` permission.

        Args:
            page_size (int): Number of sequences fetched per request. `0` fetches
                every sequence in a single request.
            order_by (SequenceOrder): The sort order, always ascending.

        Yields:
            str: The sequence names, in the requested order.

        Raises:
            InvalidArgumentError: If `page_size` is not an int or is out of
                range, or `order_by` is not a `SequenceOrder`.

        Example:
            ```python
            from mosaicolabs import MosaicoClient, SequenceOrder

            with MosaicoClient.connect("localhost", 6726) as client:
                for name in client.iter_sequences(order_by=SequenceOrder.Name):
                    print(name)
            ```
        """
        page = self.list_sequences_page(limit=page_size, order_by=order_by)
        yield from page.names
        while page.next_cursor is not None:
            page = self.list_sequences_page(limit=page_size, cursor=page.next_cursor)
            yield from page.names

    def sequence_delete(self, sequence_name: str, only_if_empty: bool = False) -> None:
        """
        Permanently deletes a sequence, with all its sessions, topics and data.

        The server deletes only a sequence with no sessions. By default, the
        method first empties the sequence: it aborts every open session (an
        upload in progress or abandoned), which deletes the topics being
        uploaded, and deletes every topic of the finalized sessions, which
        removes each session together with its last topic. Then it deletes the
        sequence. These steps are not atomic: if one fails, or a session is
        opened meanwhile, the sequence is left partly emptied and the call can
        be repeated. Slashes at the ends of the name are ignored, so `"/run/"`
        deletes `run`.

        With `only_if_empty=True`, the method only asks the server to delete
        the sequence, which fails if the sequence still has sessions, open or
        finalized.

        This operation is destructive: deleted data cannot be recovered.

        Note:
            If using the Authorization middleware (via an API-Key), this method
            requires the `delete` permission. Unless `only_if_empty=True`, it
            also requires the `read` permission, to list the sessions of the
            sequence.

        Args:
            sequence_name (str): The name of the sequence to delete.
            only_if_empty (bool): If True, fail if the sequence still has
                sessions. If False, abort the open sessions and delete the
                topics of the sequence before deleting it. Defaults to False.

        Raises:
            SequenceNotFoundError: If the sequence does not exist.
            StateError: If the sequence still has sessions: with
                `only_if_empty=True`, or when a session was opened or finalized
                while the sequence was being emptied.
            InvalidArgumentError: If the name is invalid.
            PermissionDeniedError: If the API key lacks a needed permission.
            StreamClosedError: If the client is closed.

        Example:
            ```python
            from mosaicolabs import MosaicoClient

            with MosaicoClient.connect("localhost", 6726) as client:
                client.sequence_delete("mission_alpha")
                client.sequence_delete("mission_beta", only_if_empty=True)
            ```
        """
        self._core.sequence_delete(sequence_name, only_if_empty)

    def topic_delete(self, sequence_name: str, topic_name: str) -> None:
        """
        Permanently deletes a topic and all its data from the server.

        It works on the topics of open and finalized sessions. Deleting the
        last topic of a finalized session removes the session too. This
        operation is destructive: the data and the notifications of the topic
        cannot be recovered.

        Note:
            If using the Authorization middleware (via an API-Key), this method
            requires the `delete` permission.

        Args:
            sequence_name (str): The name of the sequence the topic belongs to.
            topic_name (str): The name of the topic to delete, such as
                `"/front/imu"`.

        Raises:
            TopicNotFoundError: If the topic or its sequence does not exist.
            InvalidArgumentError: If a name is invalid.
            PermissionDeniedError: If the API key lacks the `delete` permission.
            StreamClosedError: If the client is closed.

        Example:
            ```python
            from mosaicolabs import MosaicoClient

            with MosaicoClient.connect("localhost", 6726) as client:
                client.topic_delete("mission_alpha", "/front/imu")
            ```
        """
        self._core.topic_delete(sequence_name, topic_name)

    def sequence_exists(self, sequence_name: str) -> bool:
        """
        Checks if a sequence exists on the server.

        It sends one request and checks only that the sequence exists: it returns
        `True` even when the stored metadata of the sequence cannot be decoded, in
        which case
        [`sequence_handler()`][mosaicolabs.comm.MosaicoClient.sequence_handler], or
        the [`user_metadata`][mosaicolabs.handlers.SequenceHandler.user_metadata]
        of its handler, raises `ServerError`.

        Note:
            If using the Authorization middleware (via an API-Key), this method
            requires the `read` permission.

        Args:
            sequence_name (str): The name of the sequence.

        Returns:
            bool: True if the sequence exists, False if it does not.

        Raises:
            InvalidArgumentError: If the name holds a `/` other than at its ends,
                checked before any request, or if the server finds it invalid.
            StreamClosedError: If the client is closed.
        """
        return self._core.sequence_exists(sequence_name)

    def topic_exists(self, sequence_name: str, topic_name: str) -> bool:
        """
        Checks if a topic exists on the server.

        It sends one request and checks only that the topic exists: it returns
        `True` even when the stored metadata of the topic cannot be decoded, in
        which case [`topic_handler()`][mosaicolabs.comm.MosaicoClient.topic_handler],
        or the [`user_metadata`][mosaicolabs.handlers.TopicHandler.user_metadata]
        of its handler, raises `ServerError`.

        Note:
            If using the Authorization middleware (via an API-Key), this method
            requires the `read` permission.

        Args:
            sequence_name (str): The name of the sequence.
            topic_name (str): The name of the topic.

        Returns:
            bool: True if the topic exists, False if it does not.

        Raises:
            InvalidArgumentError: If the sequence name holds a `/` other than at
                its ends, checked before any request, or if the server finds a name
                invalid.
            StreamClosedError: If the client is closed.
        """
        return self._core.topic_exists(sequence_name, topic_name)

    def list_sequence_notifications(self, sequence_name: str) -> List[Notification]:
        """
        Retrieves the notifications stored on the server for a sequence.

        Notifications report events such as a failed write session or dropped
        records. The server can answer with an empty list, rather than with an
        error, for a sequence that does not exist: use
        [`sequence_exists()`][mosaicolabs.comm.MosaicoClient.sequence_exists]
        when the difference matters.

        Note:
            If using the Authorization middleware (via an API-Key), this method
            requires the `read` permission.

        Args:
            sequence_name (str): The name of the sequence.

        Returns:
            List[Notification]: The notifications of the sequence, empty if the
                sequence has none.

        Raises:
            InvalidArgumentError: If the name is invalid.
            SequenceNotFoundError: If the server reports that the sequence does
                not exist.
            StreamClosedError: If the client is closed.

        Example:
            ```python
            from mosaicolabs import MosaicoClient

            with MosaicoClient.connect("localhost", 6726) as client:
                sequence_notifications = client.list_sequence_notifications("my_sequence")
                for notification in sequence_notifications:
                    print(f"Notification Type: {notification.type}")
                    print(f"Notification Message: {notification.message}")
                    print(f"Notification Created: {notification.created_datetime}")
            ```
        """
        return _notifications(self._core.list_sequence_notifications(sequence_name))

    def clear_sequence_notifications(self, sequence_name: str) -> None:
        """
        Deletes the notifications of a sequence from the server.

        For a sequence that does not exist, the server can do nothing rather
        than fail.

        Note:
            If using the Authorization middleware (via an API-Key), this method
            requires the `delete` permission.

        Args:
            sequence_name (str): The name of the sequence.

        Raises:
            InvalidArgumentError: If the name is invalid.
            SequenceNotFoundError: If the server reports that the sequence does
                not exist.
            PermissionDeniedError: If the API key lacks the `delete` permission.
            StreamClosedError: If the client is closed.
        """
        self._core.clear_sequence_notifications(sequence_name)

    def list_topic_notifications(
        self, sequence_name: str, topic_name: str
    ) -> List[Notification]:
        """
        Retrieves the notifications stored on the server for a topic.

        Notifications report events such as a failed upload or dropped records.
        The server can answer with an empty list, rather than with an error, for
        a topic that does not exist or whose sequence does not exist: use
        [`topic_exists()`][mosaicolabs.comm.MosaicoClient.topic_exists] when the
        difference matters.

        Note:
            If using the Authorization middleware (via an API-Key), this method
            requires the `read` permission.

        Args:
            sequence_name (str): The name of the sequence.
            topic_name (str): The name of the topic.

        Returns:
            List[Notification]: The notifications of the topic, empty if the
                topic has none.

        Raises:
            InvalidArgumentError: If a name is invalid.
            TopicNotFoundError: If the server reports that the topic, or its
                sequence, does not exist.
            StreamClosedError: If the client is closed.

        Example:
            ```python
            from mosaicolabs import MosaicoClient

            with MosaicoClient.connect("localhost", 6726) as client:
                topic_notifications = client.list_topic_notifications("my_sequence", "my_topic")
                for notification in topic_notifications:
                    print(f"Notification Type: {notification.type}")
                    print(f"Notification Message: {notification.message}")
                    print(f"Notification Created: {notification.created_datetime}")
            ```
        """
        return _notifications(
            self._core.list_topic_notifications(sequence_name, topic_name)
        )

    def clear_topic_notifications(self, sequence_name: str, topic_name: str) -> None:
        """
        Deletes the notifications of a topic from the server.

        For a topic that does not exist, or whose sequence does not exist, the
        server can do nothing rather than fail.

        Note:
            If using the Authorization middleware (via an API-Key), this method
            requires the `delete` permission.

        Args:
            sequence_name (str): The name of the sequence.
            topic_name (str): The name of the topic.

        Raises:
            InvalidArgumentError: If a name is invalid.
            TopicNotFoundError: If the server reports that the topic, or its
                sequence, does not exist.
            PermissionDeniedError: If the API key lacks the `delete` permission.
            StreamClosedError: If the client is closed.
        """
        self._core.clear_topic_notifications(sequence_name, topic_name)

    def query(
        self,
        *queries: Union[QuerySequence, QueryTopic, QueryOntologyCatalog, Query],
        query: Optional[Query] = None,
        timeout: Optional[float] = None,
    ) -> QueryResponse:
        """
        Runs a query on the server and returns the matching sequences and topics.

        The parts of a query are joined with a logical **AND**. The whole query is
        checked before any request. A query whose parts hold no condition, such as
        `QuerySequence()` alone, returns an empty response, not every sequence, and
        sends no request.

        Note:
            If using the Authorization middleware (via an API-Key), this method
            requires the `read` permission.

        Args:
            *queries (Union[QuerySequence, QueryTopic, QueryOntologyCatalog, Query]):
                The query parts, at most one of each kind, or a single
                [`Query`][mosaicolabs.query.builders.Query].
            query (Optional[Query]): A pre-built `Query`, instead of the parts.
            timeout (Optional[float]): Maximum time in seconds for the whole
                call, or `None` for no limit. Past it the query is cancelled.

        Returns:
            QueryResponse: The matching sequences, each with its matching topics,
                sorted by name. Empty when nothing matches.

        Raises:
            InvalidArgumentError: If no query is given, both the parts and
                `query` are given, two parts of different classes are of the same
                kind (such as a `QueryTopic` and a subclass of it), the query is
                invalid, or `timeout` is not positive.
            ValueError: If two parts are of the same class, such as two
                `QuerySequence`; [`Query`][mosaicolabs.query.builders.Query]
                raises the same error.
            TypeError: If a part or `timeout` is of the wrong type.
            QueryTimeoutError: If the query takes longer than `timeout`.
            StreamClosedError: If the client is closed.

        Example: Query with variadic arguments
            ```python
            from mosaicolabs import QueryOntologyCatalog, QuerySequence, IMU, MosaicoClient

            with MosaicoClient.connect("localhost", 6726) as client:
                results = client.query(
                    # Append a filter for sequence metadata
                    QuerySequence()
                    .with_user_metadata("environment.visibility", lt=50)
                    .with_name_match("*test_drive*"),
                    # Append a filter on the time-series data
                    QueryOntologyCatalog()
                    .with_expression(IMU.Q.acceleration.x.gt(5.0))
                    .with_expression(IMU.Q.timestamp_ns.gt(1700134567)),
                )
                # Results are grouped by sequence
                for item in results:
                    print(f"Sequence: {item.sequence.name}")
            ```

        Example: Query with `Query` object
            ```python
            from mosaicolabs import QueryOntologyCatalog, QuerySequence, Query, IMU, MosaicoClient

            with MosaicoClient.connect("localhost", 6726) as client:
                query = Query(
                    QuerySequence()
                    .with_user_metadata("environment.visibility", lt=50)
                    .with_name_match("*test_drive*"),
                    QueryOntologyCatalog()
                    .with_expression(IMU.Q.acceleration.x.gt(5.0))
                    .with_expression(IMU.Q.timestamp_ns.gt(1700134567)),
                )
                results = client.query(query=query, timeout=30)
                for item in results:
                    print(f"Sequence: {item.sequence.name}")
            ```
        """
        return _run_query(self._core, queries, query, timeout)

    def clear_sequence_handlers_cache(self) -> None:
        """
        Does nothing: sequence handlers are not cached.

        Kept for compatibility. Each call to
        [`sequence_handler()`][mosaicolabs.comm.MosaicoClient.sequence_handler]
        reads the current metadata from the server.
        """
        return None

    def clear_topic_handlers_cache(self) -> None:
        """
        Does nothing: topic handlers are not cached.

        Kept for compatibility. Each call to
        [`topic_handler()`][mosaicolabs.comm.MosaicoClient.topic_handler] reads
        the current metadata from the server.
        """
        return None

    def close(self) -> None:
        """
        Closes the client and releases its resources.

        It closes every stream of the client and of its handlers, and ends every
        call still waiting for the server, also in other threads, with a
        `StreamClosedError`. A write session still open stops its uploads and is
        left open on the server.

        Closing is permanent: every later call that sends a request, or that opens
        a handler or a stream, raises `StreamClosedError`, on the client and on the
        handlers, writers and streamers opened from it. What was already read stays
        available: [`info()`][mosaicolabs.comm.MosaicoClient.info],
        [`max_batch_size_bytes`][mosaicolabs.comm.MosaicoClient.max_batch_size_bytes],
        and the properties of a handler that need no request, such as its name or
        its user metadata. Calling `close()` again does nothing.

        Note:
            If using the client as a context manager (via
            `with MosaicoClient.connect(...)`), this method is invoked
            automatically on exit.

        Example:
            ```python
            from mosaicolabs import MosaicoClient

            # Manual connection management
            client = MosaicoClient.connect("localhost", 6726)
            try:
                print(client.list_sequences())
            finally:
                client.close()
            ```
        """
        self._core.close()
        self._closed = True

    def __del__(self) -> None:
        """
        Logs a warning when the client is garbage-collected without `close()`.
        """
        if getattr(self, "_closed", True) or getattr(self, "_pid", None) != os.getpid():
            return
        logger.warning(
            "MosaicoClient destroyed without calling close(). Resources may not have been released properly."
        )
