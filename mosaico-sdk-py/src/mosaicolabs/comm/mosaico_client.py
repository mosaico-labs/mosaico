"""
Mosaico Client Entry Point.

This module provides the `MosaicoClient`, the primary interface for users to
interact with the Mosaico system. It manages the connection lifecycle,
and serves as a factory for creating resource handlers (sequences, topics)
and executing queries.
"""

import os
from collections.abc import Iterator
from typing import Any, Dict, List, Optional, Type, Union

import pyarrow.flight as fl

from mosaicolabs.helpers.helpers import sanitize_sequence_name, sanitize_topic_name

from ..enum import (
    FlightAction,
    GRPCCompressionAlgorithm,
    SequenceOrder,
    SessionLevelErrorPolicy,
)
from ..handlers.config import SessionWriterConfig
from ..handlers.sequence_handler import SequenceHandler
from ..handlers.sequence_updater import SequenceUpdater
from ..handlers.sequence_writer import SequenceWriter
from ..handlers.topic_handler import TopicHandler
from ..helpers import pack_topic_resource_name
from ..logging_config import get_logger
from ..platform.server_config import ServerInfo
from ..proto.v1 import flight_pb2, requests_pb2
from ..query import Query, QueryResponse
from ..query.protocols import QueryableProtocol
from .connection import (
    ConnectionContext,
    GRPCCompression,
    _check_call_timeout,
    _ConnectionStatus,
    _get_connection,
)
from .do_action import (
    _do_action,
    _DoActionNotificationList,
    _DoActionQueryResponse,
)
from .middlewares import MosaicoAuthMiddlewareFactory
from .notifications import Notification
from .sequence_page import (
    SequencePage,
    _list_flights_criteria,
    _page_from_flight_infos,
)

# Set the hierarchical logger
logger = get_logger(__name__)


class MosaicoClient:
    """
    The gateway to the Mosaico Data Platform.

    This class centralizes connection management, and serves as a
    factory for specialized handlers.

    Tip: Context Manager Usage
        The `MosaicoClient` is best used as a context manager to ensure
        the connection is gracefully closed.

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

    # --- Private Sentinel Value ---
    # Used to ensure the constructor is only called via the `connect()` factory.
    _CONNECT_SENTINEL = object()
    _MOSAICO_TLS_CERT_ENV_VAR: str = "MOSAICO_TLS_CERT_FILE"
    _MOSAICO_AUTH_API_KEY: str = "MOSAICO_API_KEY"

    def __init__(
        self,
        *,
        host: str,
        port: int,
        timeout: int,
        connection: ConnectionContext,
        sentinel: object,
        enable_tls: bool,
        compression: GRPCCompression,
        tls_cert: Optional[bytes],
        middlewares: dict[str, fl.ClientMiddlewareFactory],
    ):
        """
        **Internal Constructor** (do not call this directly): The `MosaicoClient` enforces a strict
        factory pattern for security and proper resource setup.
        Please use the [`connect()`][mosaicolabs.comm.MosaicoClient.connect] method
        instead to obtain an initialized client.

        Important: Sentinel Enforcement
            This constructor checks for a private internal sentinel.
            Attempting to instantiate this class manually will result in a
            `RuntimeError`.

        Args:
            host (str): The remote server host.
            port (int): The remote server port.
            timeout (int): The connection timeout.
            connection (ConnectionContext): The primary PyArrow Flight control client, bundled with the
                server configuration resolved at connection time.
            sentinel (object): Private object used to verify factory-based instantiation.
            enable_tls (bool): Enable TLS communication.
            compression (GRPCCompression): The compression configuration for gRPC.
            tls_cert (Optional[bytes]): The TLS certificate.
            middlewares (dict[str, fl.ClientMiddlewareFactory]): The middlewares to be used for the connection.
        """
        if sentinel is not MosaicoClient._CONNECT_SENTINEL:
            raise RuntimeError(
                "MosaicoClient must be instantiated using the classmethod MosaicoClient.connect()."
            )

        self._host = host
        """The remote server host"""
        self._port = port
        """The remote server port"""
        self._timeout = timeout
        """The connection timeout"""
        self._connection: ConnectionContext = connection
        """The Flight client and server-resolved config used for SDK-Server operations (e.g., creating layers, querying)."""
        self._status: _ConnectionStatus = _ConnectionStatus.Open
        """Tracks the current connection status (Open/Closed)."""
        self._tls_cert: Optional[bytes] = tls_cert
        """The path to the TLS certificate file."""
        self._enable_tls: bool = enable_tls
        """If True, enable the TLS commmunication protocol"""
        self._compression: GRPCCompression = compression
        """The compression configuration for gRPC"""
        self._middlewares: dict[str, fl.ClientMiddlewareFactory] = middlewares
        """The middlewares to be used for the connection."""

        # Initialize caches
        self._sequence_handlers_cache: Dict[str, SequenceHandler] = {}
        """Cache for SequenceHandler instances, keyed by sequence_name. Used to avoid re-connecting for known sequences."""
        self._topic_handlers_cache: Dict[str, TopicHandler] = {}
        """Cache for TopicHandler instances, keyed by their resource ('sequence_name/topic_name') name."""

    @classmethod
    def connect(
        cls,
        host: str,
        port: int,
        timeout: int = 5,
        enable_tls: bool = False,
        compression: Union[
            GRPCCompressionAlgorithm, GRPCCompression
        ] = GRPCCompressionAlgorithm.Null,
        tls_cert_path: Optional[str] = None,
        api_key: Optional[str] = None,
        call_timeout: Optional[float] = None,
    ) -> "MosaicoClient":
        """
        The primary entry point to the Mosaico Data Platform.

        This factory method is the **only recommended way** to obtain a valid
        `MosaicoClient` instance. It orchestrates the necessary handshake,
        and initializes the communication channel.

        Important: Factory Pattern
            Direct instantiation via `__init__` is restricted through a sentinel
            pattern and will raise a `RuntimeError`. This
            ensures that every client in use has been correctly configured with a
            valid network connection.

        Note:
            If using the Authorization middleware (via an API-Key), this method requires the
            `read` permission.

        Args:
            host (str): The server host address (e.g., "127.0.0.1" or "mosaico.local").
            port (int): The server port (e.g., 6726).
            timeout (int): Maximum time in seconds to wait for a connection response.
                Defaults to 5.
            enable_tls (bool): Enable the TLS standard one-way TLS (server authenticated only) communication protocol.
                Defaults to False. If `tls_cert_path` is provided (not None), this flag does not have any effect.
            compression (Union[GRPCCompressionAlgorithm, GRPCCompression]): Enable the compression of record batches sent via gRPC.
                Defaults to GRPCCompressionAlgorithm.Null (uncompressed).
            tls_cert_path (Optional[str]): Path to the TLS certificate file. Defaults to None.
                If `tls_cert_path=None` and `enable_tls=True`, a standard one-way TLS (server authenticated only) connection
                is established.
            api_key (Optional[str]): The API key for authentication. Defaults to None.
            call_timeout (Optional[float]): Maximum time in seconds to wait for each request to the
                server, such as a deletion, a query or a handler lookup. When it expires,
                `pyarrow.flight.FlightTimedOutError` is raised (finalizing a writer, at the end of
                its `with` block, wraps it in a plain `Exception`); the server may still have
                applied the operation.
                Data uploads and downloads are not limited. Defaults to None (no limit).

        Returns:
            MosaicoClient: An initialized and connected client ready for operations.

        Raises:
            ConnectionError: If the server is unreachable or the handshake fails.
            ValueError: If `call_timeout` is not positive, or the tls_cert_path is invalid or
                unable to read the certificate (if using TLS).
            FileNotFoundError: If the tls_cert_path does not exist (if using TLS).

        Example:
            ```python
            from mosaicolabs import MosaicoClient

            # Establish a connection to the Mosaico Data Platform via One-way TLS and an API-KEY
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

        _check_call_timeout(call_timeout)

        # Establish the Control Connection
        logger.debug(f"Opening a connection '{host}:{port}'")

        resolved_tls_cert = cls._resolve_tls_cert_path(tls_cert_path)

        enable_tls = enable_tls or tls_cert_path is not None

        middlewares = {}
        if api_key:
            auth_mware = MosaicoAuthMiddlewareFactory(api_key=api_key)
            middlewares["mosaico_auth"] = auth_mware

        if isinstance(compression, GRPCCompressionAlgorithm):
            compression = GRPCCompression(algorithm=compression)
        try:
            connection: ConnectionContext = _get_connection(
                host=host,
                port=port,
                timeout=timeout,
                enable_tls=enable_tls,
                compression=compression,
                tls_cert=resolved_tls_cert,
                middlewares=middlewares,
                call_timeout=call_timeout,
            )
        except Exception as e:
            raise ConnectionError(
                f"Connection to Flight server at '{host}:{port}' failed on startup.\nInner err: '{e}'"
            )

        # Call the private constructor
        return cls(
            host=host,
            port=port,
            timeout=timeout,
            connection=connection,
            sentinel=cls._CONNECT_SENTINEL,
            tls_cert=resolved_tls_cert,
            enable_tls=enable_tls,
            compression=compression,
            middlewares=middlewares,
        )

    @classmethod
    def from_env(
        cls,
        host: str,
        port: int,
        timeout: int = 5,
        call_timeout: Optional[float] = None,
    ) -> "MosaicoClient":
        """
        Creates a MosaicoClient instance by resolving configuration from environment variables.

        This method acts as a smart constructor that automatically discovers system
        settings. It currently focuses on security configurations, specifically
        resolving TLS settings and Auth API-Key if the required environment variables are present.

        As the SDK evolves, this method will be expanded to automatically detect
        additional parameters from the environment.

        Args:
            host (str): The server hostname or IP address.
            port (int): The port number of the Mosaico service.
            timeout (int): Maximum time in seconds to wait for a connection response.
                Defaults to 5.
            call_timeout (Optional[float]): Maximum time in seconds to wait for each request,
                see [`connect()`][mosaicolabs.comm.MosaicoClient.connect]. Defaults to None (no limit).

        Returns:
            MosaicoClient: A client instance pre-configured with discovered settings.
                If no specific environment variables are found, it returns a
                client with default settings.

        Example:
            ``` python
                # If MOSAICOD_TLS_CERT_FILE is set in the shell:
                client = MosaicoClient.from_env("localhost", 6276)
            ```
        """

        tls_cert = os.environ.get(MosaicoClient._MOSAICO_TLS_CERT_ENV_VAR)

        return cls.connect(
            host=host,
            port=port,
            timeout=timeout,
            enable_tls=tls_cert is not None,
            tls_cert_path=tls_cert,
            api_key=os.environ.get(MosaicoClient._MOSAICO_AUTH_API_KEY),
            call_timeout=call_timeout,
        )

    # --- Context Manager Protocol ---

    def __enter__(self) -> "MosaicoClient":
        """Context manager entry point."""
        return self

    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc_val: Optional[BaseException],
        exc_tb: Optional[Any],
    ) -> None:
        """
        Context manager exit point. Ensures resources are closed.

        Exceptions raised within the `with` block are propagated.
        """
        try:
            self.close()
        except Exception as e:
            logger.error(
                f"Error releasing resources allocated from MosaicoClient.\nInner err: '{e}'"
            )

    def __del__(self):
        """Destructor. Failsafe if close() is not explicitly called."""
        if self._status == _ConnectionStatus.Open:
            logger.warning(
                "MosaicoClient destroyed without calling close(). "
                "Resources may not have been released properly."
            )

    def _remove_from_sequence_handlers_cache(self, sequence_name: str):
        self._sequence_handlers_cache.pop(sequence_name, None)

    def _remove_from_topic_handlers_cache(self, topic_resource_name: str):
        # remove from cache
        self._topic_handlers_cache.pop(topic_resource_name, None)

    @staticmethod
    def _resolve_tls_cert_path(tls_cert_path: Optional[str]) -> Optional[bytes]:
        """
        Resolves the TLS certificate path.

        Args:
            tls_cert_path (Optional[str]): Path to the TLS certificate file.

        Returns:
            Optional[bytes]: The contents of the TLS certificate file, or None if the path is None.
        """

        logger.debug(f"Resolving Mosaico tls certificate path {tls_cert_path}")

        if tls_cert_path is None:
            return None

        if not tls_cert_path:
            raise ValueError("tls_cert_path cannot be empty")

        try:
            with open(tls_cert_path, "rb") as cert_file:
                return cert_file.read()
        except FileNotFoundError:
            raise FileNotFoundError(
                f"tls certificate path '{tls_cert_path}' does not exist"
            )
        except OSError as e:
            raise ValueError(
                f"Failed to read tls certificate from {tls_cert_path}: {e}"
            )

    # --- Handler Factory Methods ---

    def sequence_handler(self, sequence_name: str) -> Optional[SequenceHandler]:
        """
        Retrieves a [`SequenceHandler`][mosaicolabs.handlers.SequenceHandler] for the given sequence.

        Handlers are cached; subsequent calls for the same sequence return the existing
        object to avoid redundant handshakes.

        Note:
            If using the Authorization middleware (via an API-Key), this method requires the
            `read` permission.

        Args:
            sequence_name (str): The unique identifier of the sequence.

        Returns:
            Optional[SequenceHandler]: A handler for managing sequence operations,
                or None if not found.

        Raises:
            pyarrow.flight.FlightTimedOutError: If the server does not answer within
                `call_timeout`.

        Example:
            ```python
            from mosaicolabs import MosaicoClient

            # Establish a connection to the Mosaico Data Platform
            with MosaicoClient.connect("localhost", 6726) as client:
                # Retrieve a sequence handler
                sequence_handler = client.sequence_handler("my_sequence")
                if sequence_handler:
                    # Print sequence details
                    print(f"Sequence: {sequence_handler.name}")
                    print(f"Created: {sequence_handler.created_timestamp}")
                    print(f"Topic list: {sequence_handler.topics}")
                    print(f"User Metadata: {sequence_handler.user_metadata}")
                    print(f"Size (MB): {sequence_handler.total_size_bytes / 1024 / 1024}")
            ```
        """
        sh = self._sequence_handlers_cache.get(sequence_name)
        if sh is None:
            sh = SequenceHandler._connect(
                sequence_name=sequence_name,
                connection=self._connection,
            )
            if not sh:
                return None

            self._sequence_handlers_cache[sequence_name] = sh
        return sh

    def sequence_exists(self, sequence_name: str) -> bool:
        """
        Checks if a sequence exists on the server.

        Note:
            If using the Authorization middleware (via an API-Key), this method requires the
            `read` permission.

        Args:
            sequence_name (str): The unique identifier of the sequence.

        Returns:
            bool: True if the sequence exists, False otherwise.

        Raises:
            pyarrow.flight.FlightTimedOutError: If the server does not answer within
                `call_timeout`.
        """
        descriptor = fl.FlightDescriptor.for_command(
            flight_pb2.GetFlightInfoCmd(
                locator=sanitize_sequence_name(sequence_name)
            ).SerializeToString()
        )
        # Get FlightInfo
        try:
            self._connection.flight_client.get_flight_info(descriptor)
        except fl.FlightTimedOutError:
            raise
        except Exception:
            return False
        return True

    def topic_handler(
        self,
        sequence_name: str,
        topic_name: str,
    ) -> Optional[TopicHandler]:
        """
        Retrieves a [`TopicHandler`][mosaicolabs.handlers.TopicHandler] for a specific data channel.

        Note:
            If using the Authorization middleware (via an API-Key), this method requires the
            `read` permission.

        Args:
            sequence_name (str): The parent sequence name.
            topic_name (str): The specific topic name.

        Returns:
            Optional[TopicHandler]: A handler for managing topic operations,
                or None if not found.

        Raises:
            pyarrow.flight.FlightTimedOutError: If the server does not answer within
                `call_timeout`.

        Example:
            ```python
            from mosaicolabs import MosaicoClient

            # Establish a connection to the Mosaico Data Platform
            with MosaicoClient.connect("localhost", 6726) as client:
                # Retrieve a topic handler
                topic_handler = client.topic_handler("my_sequence", "/front/camera/image_raw")
                if topic_handler:
                    # Print topic details
                    print(f"Topic: {topic_handler.sequence_name}:{topic_handler.name}")
                    print(f"Ontology Tag: {topic_handler.ontology_tag}")
                    print(f"Created: {topic_handler.created_timestamp}")
                    print(f"User Metadata: {topic_handler.user_metadata}")
                    print(f"Size (MB): {topic_handler.total_size_bytes / 1024 / 1024}")

            ```
        """
        # normalize inputs to a unique resource string
        topic_resource_name = pack_topic_resource_name(sequence_name, topic_name)

        th = self._topic_handlers_cache.get(topic_resource_name)
        if th is None:
            th = TopicHandler._connect(
                sequence_name=sequence_name,
                topic_name=topic_name,
                connection=self._connection,
            )
            if not th:
                return None

            self._topic_handlers_cache[topic_resource_name] = th
        return th

    def topic_exists(self, sequence_name: str, topic_name: str) -> bool:
        """
        Checks if a topic exists on the server.

        Note:
            If using the Authorization middleware (via an API-Key), this method requires the
            `read` permission.

        Args:
            sequence_name (str): The parent sequence name.
            topic_name (str): The specific topic name.

        Returns:
            bool: True if the topic exists, False otherwise.

        Raises:
            pyarrow.flight.FlightTimedOutError: If the server does not answer within
                `call_timeout`.
        """
        descriptor = fl.FlightDescriptor.for_command(
            flight_pb2.GetFlightInfoCmd(
                locator=pack_topic_resource_name(
                    sanitize_sequence_name(sequence_name),
                    sanitize_topic_name(topic_name),
                ),
            ).SerializeToString()
        )
        # Get FlightInfo
        try:
            self._connection.flight_client.get_flight_info(descriptor)
        except fl.FlightTimedOutError:
            raise
        except Exception:
            return False
        return True

    # --- Main API Methods ---

    def sequence_create(
        self,
        sequence_name: str,
        metadata: dict[str, Any],
        on_error: SessionLevelErrorPolicy = SessionLevelErrorPolicy.Report,
    ) -> SequenceWriter:
        """
        Creates a new sequence on the platform and returns a [`SequenceWriter`][mosaicolabs.handlers.SequenceWriter] for ingestion.

        Important:
            The function **must** be called inside a with context, otherwise a
            RuntimeError is raised.

        Note:
            If using the Authorization middleware (via an API-Key), this method requires the
            `write` permission.

        Args:
            sequence_name (str): Unique name for the sequence.
            metadata (dict[str, Any]): User-defined metadata to attach.
            on_error (SessionLevelErrorPolicy): Behavior on write failure. Defaults to
                [`SessionLevelErrorPolicy.Report`][mosaicolabs.enum.SessionLevelErrorPolicy.Report].

        Returns:
            SequenceWriter: An initialized writer instance.

        Raises:
            RuntimeError: If the method is called outside a `with` context.
            Exception: If any error occurs during sequence injection.

        Example:
            ```python
            from mosaicolabs import MosaicoClient, SessionLevelErrorPolicy

            # Open the connection with the Mosaico Client
            with MosaicoClient.connect("localhost", 6726) as client:
                # Start the Sequence Orchestrator
                with client.sequence_create(
                    sequence_name="mission_log_042",
                    # Custom metadata for this data sequence.
                    metadata={
                        "driver": {
                            "driver_id": "drv_sim_017",
                            "role": "validation",
                            "experience_level": "senior",
                        },
                        "location": {
                            "city": "Milan",
                            "country": "IT",
                            "facility": "Downtown",
                            "gps": {
                                "lat": 45.46481,
                                "lon": 9.19201,
                            },
                        },
                    },
                    on_error = SessionLevelErrorPolicy.Delete
                    ) as seq_writer:
                        # Start creating topics and pushing data...
                        # (1)!
            ```

            1. See also:
                * [`SequenceWriter.topic_create()`][mosaicolabs.handlers.SequenceWriter.topic_create]
                * [`TopicWriter.push()`][mosaicolabs.handlers.TopicWriter.push]
        """
        # Safely convert to the right type
        on_error = SessionLevelErrorPolicy(on_error.value)

        return SequenceWriter(
            sequence_name=sequence_name,
            connection=self._connection,
            metadata=metadata,
            config=SessionWriterConfig(
                on_error=on_error,
            ),
        )

    def sequence_update(
        self,
        sequence_name: str,
        on_error: SessionLevelErrorPolicy = SessionLevelErrorPolicy.Report,
    ) -> SequenceUpdater:
        """
        Update the sequence on the platform and returns a [`SequenceUpdater`][mosaicolabs.handlers.SequenceUpdater] for ingestion.

        Important:
            The function **must** be called inside a with context, otherwise a
            RuntimeError is raised.

        Note:
            If using the Authorization middleware (via an API-Key), this method requires the
            `write` permission.

        Args:
            sequence_name (str): The sequence to be updated. The sequence must be already present
                on the server.
            on_error (SessionLevelErrorPolicy): Behavior on write failure. Defaults to
                [`SessionLevelErrorPolicy.Report`][mosaicolabs.enum.SessionLevelErrorPolicy.Report].

        Returns:
            SequenceUpdater: An initialized updater instance.

        Raises:
            RuntimeError: If the method is called outside a `with` context.
            Exception: If any error occurs during sequence injection.

        Example:
            ```python
            from mosaicolabs import MosaicoClient, SessionLevelErrorPolicy

            # Open the connection with the Mosaico Client
            with MosaicoClient.connect("localhost", 6726) as client:
                # Resume writing into an existing sequence
                with client.sequence_update("mission_log_042",
                        on_error = SessionLevelErrorPolicy.Delete
                    ) as seq_updater:
                        # Start creating topics and pushing data
                        # (1)!

                # Exiting the block automatically flushes all topic buffers and finalizes the sequence on the server
            ```

            1. See also:
                * [`SequenceUpdater.topic_create()`][mosaicolabs.handlers.SequenceUpdater.topic_create]
                * [`TopicWriter.push()`][mosaicolabs.handlers.TopicWriter.push]
        """
        return SequenceUpdater(
            sequence_name=sequence_name,
            connection=self._connection,
            config=SessionWriterConfig(
                on_error=on_error,
            ),
        )

    def sequence_delete(self, sequence_name: str, only_if_empty: bool = False):
        """
        Permanently deletes a sequence, with all its sessions and topics, from the server.

        The server deletes only a sequence with no sessions. By default, the method first
        empties the sequence: it aborts every open session (an upload in progress or
        abandoned), which deletes the topics being uploaded, and deletes every topic of the
        finalized sessions, which removes each session together with its last topic. Then it
        deletes the sequence, together with its notifications. These steps are not atomic:
        if one fails, or a new session is started meanwhile, the sequence is left partially
        emptied and the call can be repeated.

        With `only_if_empty=True`, the method only asks the server to delete the sequence,
        which fails if the sequence still has sessions, open or finalized.

        This operation is destructive: deleted data cannot be recovered.

        Note:
            If using the Authorization middleware (via an API-Key), this method requires the
            `delete` permission. Unless `only_if_empty=True`, it also requires the `read`
            permission, to list the sessions of the sequence.

        Args:
            sequence_name (str): The unique name of the sequence to remove.
            only_if_empty (bool): If True, fail if the sequence still has sessions. If
                False, abort the open sessions and delete the topics of the sequence before
                deleting it. Defaults to False.

        Raises:
            Exception: If the sequence does not exist, still has sessions (with
                `only_if_empty=True`), or any other error occurs during deletion.

        Example:
            ```python
            from mosaicolabs import MosaicoClient

            with MosaicoClient.connect("localhost", 6726) as client:
                # Deletes the sessions and topics first, then the sequence
                client.sequence_delete("mission_alpha")

                # Fails if the sequence still has sessions
                client.sequence_delete("mission_beta", only_if_empty=True)
            ```
        """
        if not only_if_empty:
            self._sequence_empty(sequence_name)

        try:
            _do_action(
                client=self._connection.flight_client,
                action=FlightAction.SEQUENCE_DELETE,
                request=requests_pb2.ResourceLocator(locator=sequence_name),
                expected_type=None,
            )

            self._remove_from_sequence_handlers_cache(sequence_name=sequence_name)

        except Exception as e:
            logger.error(
                f"Server error (do_action) while asking for Sequence deletion, '{e}'"
            )
            raise

    def _sequence_empty(self, sequence_name: str):
        """
        Internal: aborts the open sessions of the sequence and deletes the topics of its
        finalized sessions. Does nothing if the sequence does not exist.
        """
        # Read the sessions from the server, not from a possibly stale cached handler.
        self._remove_from_sequence_handlers_cache(sequence_name=sequence_name)
        sequence = SequenceHandler._connect(
            sequence_name=sequence_name,
            connection=self._connection,
        )
        if sequence is None:
            return

        for session in sequence.sessions:
            if session.completed_timestamp is None:
                try:
                    _do_action(
                        client=self._connection.flight_client,
                        action=FlightAction.SESSION_ABORT,
                        request=requests_pb2.SessionAbort(
                            session_locator=session.locator
                        ),
                        expected_type=None,
                    )
                except Exception as e:
                    logger.error(
                        f"Server error (do_action) while aborting session '{session.locator}', '{e}'"
                    )
                    raise
            else:
                for topic_name in session.topics:
                    self.topic_delete(sequence_name, topic_name)

    def topic_delete(self, sequence_name: str, topic_name: str):
        """
        Permanently deletes a topic and all its data from the server.

        This operation is destructive: the topic's data chunks and notifications are removed
        and cannot be recovered. It works on topics of both open and finalized sessions.
        Deleting the last topic of a finalized session removes the session too.

        Note:
            If using the Authorization middleware (via an API-Key), this method requires the
            `delete` permission.

        Args:
            sequence_name (str): The name of the sequence the topic belongs to.
            topic_name (str): The name of the topic to delete (e.g., "/front/imu").

        Raises:
            Exception: If the topic does not exist or any other error occurs during deletion.

        Example:
            ```python
            from mosaicolabs import MosaicoClient

            with MosaicoClient.connect("localhost", 6726) as client:
                client.topic_delete("mission_alpha", "/front/imu")
            ```
        """
        topic_resource_name = pack_topic_resource_name(sequence_name, topic_name)
        try:
            _do_action(
                client=self._connection.flight_client,
                action=FlightAction.TOPIC_DELETE,
                request=requests_pb2.ResourceLocator(locator=topic_resource_name),
                expected_type=None,
            )

            # The cached handlers of the topic and of its sequence are now stale.
            self._remove_from_topic_handlers_cache(
                topic_resource_name=topic_resource_name
            )
            self._remove_from_sequence_handlers_cache(sequence_name=sequence_name)

        except Exception as e:
            logger.error(
                f"Server error (do_action) while asking for Topic '{topic_resource_name}' deletion, '{e}'"
            )
            raise

    def list_sequences(self) -> List[str]:
        """
        Retrieves a list of all sequence names available on the server.

        Returns:
            List[str]: The list of sequence identifiers.

        Example:
            ```python
            from mosaicolabs import MosaicoClient

            with MosaicoClient.connect("localhost", 6726) as client:
                sequences = client.list_sequences()
                print(f"Available sequences: {sequences}")
            ```
        """
        return self.list_sequences_page(limit=0).names

    def list_sequences_page(
        self,
        limit: int = 50,
        cursor: bytes | None = None,
        order_by: SequenceOrder | None = None,
    ) -> SequencePage:
        """
        Retrieves one page of sequence names.

        Pages are stateless: each page is a separate request, and the returned
        `next_cursor` is all that's needed to get the next one. The listing is
        live, not a snapshot: sequences created between requests appear if they
        sort after the cursor.

        Args:
            limit (int): Maximum number of sequences in the page. `0` returns every
                remaining sequence.
            cursor (bytes | None): The `next_cursor` of the previous page, or `None`
                for the first page.
            order_by (SequenceOrder | None): The sort order of the first page, always
                ascending. `None` means `SequenceOrder.CreatedAt`. Leave it unset with a
                cursor, which carries its own order.

        Returns:
            SequencePage: The sequence names and the cursor of the next page, which is
                `None` when there are no more pages.

        Raises:
            ValueError: If `limit` is negative, or both `cursor` and `order_by` are set.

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
        criteria = _list_flights_criteria(limit, cursor, order_by)
        infos = list(self._connection.flight_client.list_flights(criteria=criteria))
        return _page_from_flight_infos(infos, limit)

    def iter_sequences(
        self,
        page_size: int = 50,
        order_by: SequenceOrder = SequenceOrder.CreatedAt,
    ) -> Iterator[str]:
        """
        Iterates over every sequence name, fetching pages lazily.

        Each page is fetched when the previous one has been consumed, so stopping
        early skips the remaining requests.

        Note:
            If using the Authorization middleware (via an API-Key), this method requires the
            `read` permission.

        Args:
            page_size (int): Number of sequences fetched per request. `0` fetches
                every sequence in a single request.
            order_by (SequenceOrder): The sort order, always ascending.

        Yields:
            str: The sequence names, in the requested order.

        Raises:
            ValueError: If `page_size` is negative.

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

    def list_sequence_notifications(self, sequence_name: str) -> List[Notification]:
        """
        Retrieves a list of all notifications available on the server for a specific sequence.

        Note:
            If using the Authorization middleware (via an API-Key), this method requires the
            `read` permission.

        Args:
            sequence_name (str): The name of the sequence to list notifications for.

        Returns:
            List[Notification]: The list of sequence notifications.

        Raises:
            Exception: If any error occurs during sequence notification listing.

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
        ACTION = FlightAction.SEQUENCE_NOTIFICATION_LIST

        try:
            act_resp = _do_action(
                client=self._connection.flight_client,
                action=ACTION,
                request=requests_pb2.ResourceLocator(locator=sequence_name),
                expected_type=_DoActionNotificationList,
            )

            if act_resp is None:
                logger.error(f"Action '{ACTION}' returned no response.")
                return []

            return act_resp.notifications

        except Exception as e:
            logger.error(f"Query returned an internal error: '{e}'")
            raise

    def clear_sequence_notifications(self, sequence_name: str):
        """
        Clears the notifications for a specific sequence from the server.

        Note:
            If using the Authorization middleware (via an API-Key), this method requires the
            `delete` permission.

        Args:
            sequence_name (str): The name of the sequence.

        Raises:
            Exception: If any error occurs during sequence notification clearing.
        """
        ACTION = FlightAction.SEQUENCE_NOTIFICATION_PURGE

        try:
            _do_action(
                client=self._connection.flight_client,
                action=ACTION,
                request=requests_pb2.ResourceLocator(locator=sequence_name),
                expected_type=None,
            )

        except Exception as e:
            logger.error(f"Query returned an internal error: '{e}'")
            raise

    def list_topic_notifications(
        self, sequence_name: str, topic_name: str
    ) -> List[Notification]:
        """
        Retrieves a list of all notifications available on the server for a specific topic

        Note:
            If using the Authorization middleware (via an API-Key), this method requires the
            `read` permission.

        Args:
            sequence_name (str): The name of the sequence to list notifications for.
            topic_name (str): The name of the topic to list notifications for.

        Returns:
            List[Notification]: The list of topic notifications.

        Raises:
            Exception: If any error occurs during topic notification listing.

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
        ACTION = FlightAction.TOPIC_NOTIFICATION_LIST

        try:
            act_resp = _do_action(
                client=self._connection.flight_client,
                action=ACTION,
                request=requests_pb2.ResourceLocator(
                    locator=pack_topic_resource_name(
                        sequence_name=sequence_name,
                        topic_name=topic_name,
                    )
                ),
                expected_type=_DoActionNotificationList,
            )

            if act_resp is None:
                logger.error(f"Action '{ACTION}' returned no response.")
                return []

            return act_resp.notifications

        except Exception as e:
            logger.error(f"Query returned an internal error: '{e}'")
            raise

    def clear_topic_notifications(self, sequence_name: str, topic_name: str):
        """
        Clears the notifications for a specific topic from the server.

        Note:
            If using the Authorization middleware (via an API-Key), this method requires the
            `delete` permission.

        Args:
            sequence_name (str): The name of the sequence.
            topic_name (str): The name of the topic.

        Raises:
            Exception: If any error occurs during topic notification clearing.
        """
        ACTION = FlightAction.TOPIC_NOTIFICATION_PURGE

        try:
            _do_action(
                client=self._connection.flight_client,
                action=ACTION,
                request=requests_pb2.ResourceLocator(
                    locator=pack_topic_resource_name(
                        sequence_name=sequence_name,
                        topic_name=topic_name,
                    )
                ),
                expected_type=None,
            )

        except Exception as e:
            logger.error(f"Query returned an internal error: '{e}'")
            raise

    def query(
        self,
        *queries: QueryableProtocol,
        query: Optional[Query] = None,
    ) -> Optional[QueryResponse]:
        """
        Executes one or more queries against the Mosaico database.

        Multiple provided queries are joined using a logical **AND** condition.

        Note:
            If using the Authorization middleware (via an API-Key), this method requires the
            `read` permission.

        Args:
            *queries (QueryableProtocol): Variable arguments of query builder objects (e.g., `QuerySequence`).
            query (Optional[Query]): An alternative pre-constructed Query object.

        Returns:
            Optional[QueryResponse]: The query results, or None if an error occurs.

        Raises:
            ValueError: If conflicting query types are passed or no queries are provided.
            Exception: If any error occurs during query execution.

        Example: Query with variadic arguments
            ```python
            from mosaicolabs import QueryOntologyCatalog, QuerySequence, Query, IMU, MosaicoClient

            # Establish a connection to the Mosaico Data Platform
            with MosaicoClient.connect("localhost", 6726) as client:
                # Perform the server side query
                results = client.query(
                    # Append a filter for sequence metadata
                    QuerySequence()
                    .with_user_metadata("environment.visibility", lt=50)
                    .with_name_match("*test_drive*"),
                    # Append a filter with deep time-series data discovery and measurement time windowing
                    QueryOntologyCatalog()
                    .with_expression(IMU.Q.acceleration.x.gt(5.0))
                    .with_expression(IMU.Q.timestamp_ns.gt(1700134567))
                )
                # Inspect the results
                if results is not None:
                    # Results are automatically grouped by Sequence for easier data management
                    for item in results:
                        print(f"Sequence: {item.sequence.name}")
            ```

        Example: Query with `Query` object
            ```python
            from mosaicolabs import QueryOntologyCatalog, QuerySequence, Query, IMU, MosaicoClient

            # Establish a connection to the Mosaico Data Platform
            with MosaicoClient.connect("localhost", 6726) as client:
                # Build a filter with name pattern and metadata-related expression
                query = Query(
                    # Append a filter for sequence metadata
                    QuerySequence()
                    .with_user_metadata("environment.visibility", lt=50)
                    .with_name_match("*test_drive*"),
                    # Append a filter with deep time-series data discovery and measurement time windowing
                    QueryOntologyCatalog()
                    .with_expression(IMU.Q.acceleration.x.gt(5.0))
                    .with_expression(IMU.Q.timestamp_ns.gt(1700134567))
                )
                # Perform the server side query
                results = client.query(query=query)
                # Inspect the results
                if results is not None:
                    # Results are automatically grouped by Sequence for easier data management
                    for item in results:
                        print(f"Sequence: {item.sequence.name}")
            ```
        """
        if queries:
            # Validates duplicate query types
            query = Query(*queries)
        elif query is None:
            raise ValueError("Expected input queries or a 'Query' object")
        self._queries = query._queries

        ACTION = FlightAction.QUERY

        try:
            act_resp = _do_action(
                client=self._connection.flight_client,
                action=ACTION,
                request=requests_pb2.Query(filter=query._to_proto()),
                expected_type=_DoActionQueryResponse,
            )

            if act_resp is None:
                logger.error(f"Action '{ACTION}' returned no response.")
                return None

            # inject flight client and user queries
            act_resp.query_response._set_client(self._connection.flight_client)
            act_resp.query_response._set_queries(self._queries)

            return act_resp.query_response

        except Exception as e:
            logger.error(f"Query returned an internal error: '{e}'")
            raise

    def info(self) -> ServerInfo:
        """
        Get the info of the Mosaico server.

        Note:
            If using the Authorization middleware (via an API-Key), this method requires no
            specific permission.

        Returns:
            ServerInfo: The info of the Mosaico server.

        Raises:
            Exception: If any error occurs during info retrieval.
        """

        return self._connection.server_info

    @property
    def max_batch_size_bytes(self) -> int:
        """
        The maximum size (in bytes) of a single `RecordBatch` the client can send to the server.

        It is derived from the server's gRPC message-size limit (see
        [`info()`][mosaicolabs.comm.MosaicoClient.info]), reduced by a safety margin, and it is the
        same limit enforced by [`TopicWriter`][mosaicolabs.handlers.TopicWriter] when flushing data.
        Use it to size the batches passed to
        [`TopicWriter.push_batch()`][mosaicolabs.handlers.TopicWriter.push_batch].

        Returns:
            int: The maximum batch size in bytes.
        """
        return self._connection.default_max_batch_size_bytes()

    def clear_sequence_handlers_cache(self):
        """
        Clears the internal cache of [`SequenceHandler`][mosaicolabs.handlers.SequenceHandler] objects.
        """
        self._sequence_handlers_cache = {}

    def clear_topic_handlers_cache(self):
        """
        Clears the internal cache of [`TopicHandler`][mosaicolabs.handlers.TopicHandler] objects.
        """
        self._topic_handlers_cache = {}

    def close(self):
        """
        Gracefully shuts down the Mosaico client and releases all underlying resources.

        This method ensures a clean termination of the client's lifecycle by:

        * **Closing Handlers:** Invalidates and closes all cached `SequenceHandlers` and `TopicHandlers` to prevent stale data access.
        * **Network Cleanup:** Closes the connection to the `mosaicod` backend.

        Note:
            If using the client as a context manager (via `with MosaicoClient.connect(...)`),
            this method is invoked automatically on exit. Explicit calls are required
            only for manual lifecycle management.

        Example:
            ```python
            from mosaicolabs import MosaicoClient

            # Manual connection management
            client = MosaicoClient.connect("localhost", 6726)
            # High-performance streaming or ML extraction
            qresp = client.query(...)
            # Do something else...

            # Ensure resources are consistently freed.
            client.close()
            ```
        """
        if self._status == _ConnectionStatus.Open:
            # Close cached handlers
            for seq_inst in self._sequence_handlers_cache.values():
                seq_inst.close()
            for top_inst in self._topic_handlers_cache.values():
                top_inst.close()

            self.clear_sequence_handlers_cache()
            self.clear_topic_handlers_cache()

            # Close main connection
            self._connection.flight_client.close()

        self._status = _ConnectionStatus.Closed
