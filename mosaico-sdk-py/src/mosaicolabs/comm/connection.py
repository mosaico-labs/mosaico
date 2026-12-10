"""
Connection Management Module.

This module handles the creation and management of PyArrow Flight network connections.
"""

import time
from dataclasses import dataclass
from enum import Enum
from typing import Any, Optional

import pyarrow.flight as fl

from ..enum.flight_action import FlightAction
from ..enum.grpc_compression import GRPCCompressionAlgorithm, GRPCCompressionLevel
from ..logging_config import get_logger
from ..platform.server_config import ServerInfo
from ..proto.v1 import core_pb2
from .do_action import _do_action, _DoActionInfoResponse

# Set the hierarchical logger
logger = get_logger(__name__)


# Shortest deadline of a single probe, so that a `timeout` that is used up (or 0)
# still leaves one attempt that can succeed
_MIN_PROBE_TIMEOUT_S = 0.1


def _check_call_timeout(call_timeout: Optional[float]) -> None:
    """
    Raises:
        ValueError: If `call_timeout` is set but not positive.
    """
    if call_timeout is not None and not call_timeout > 0:
        raise ValueError(f"call_timeout must be positive, got {call_timeout}")


class _FlightClient(fl.FlightClient):
    """
    Flight client that gives its request/response calls a default deadline.

    `do_put` and `do_get` are left without one: a deadline covers a whole call, so it
    would limit how long an upload or a download may take.
    """

    _call_timeout: Optional[float] = None

    @classmethod
    def _create(
        cls, location: str, call_timeout: Optional[float], **kwargs: Any
    ) -> "_FlightClient":
        client = cls(location, **kwargs)
        client._call_timeout = call_timeout
        return client

    def _with_deadline(
        self, options: Optional[fl.FlightCallOptions]
    ) -> Optional[fl.FlightCallOptions]:
        if options is not None or self._call_timeout is None:
            return options
        return fl.FlightCallOptions(timeout=self._call_timeout)

    def do_action(self, action, options=None):
        return super().do_action(action, self._with_deadline(options))

    def get_flight_info(self, descriptor, options=None):
        return super().get_flight_info(descriptor, self._with_deadline(options))

    def get_schema(self, descriptor, options=None):
        try:
            return super().get_schema(descriptor, self._with_deadline(options))
        except OSError as e:
            # Unlike the other calls, pyarrow reports an expired deadline of
            # `get_schema` as a plain OSError
            if "Flight returned timeout error" in str(e):
                raise fl.FlightTimedOutError(str(e)) from e
            raise

    def list_flights(self, criteria=None, options=None):
        return super().list_flights(criteria, self._with_deadline(options))


def _wait_for_available(client: fl.FlightClient, timeout: int) -> ServerInfo:
    """
    Probe the server with a INFO action until it responds or the timeout expires.
    """
    deadline = time.monotonic() + timeout
    last_exc: Optional[Exception] = None
    while True:
        try:
            act_resp = _do_action(
                client=client,
                action=FlightAction.INFO,
                request=core_pb2.Empty(),
                expected_type=_DoActionInfoResponse,
                options=fl.FlightCallOptions(
                    timeout=max(deadline - time.monotonic(), _MIN_PROBE_TIMEOUT_S)
                ),
            )
            if act_resp is None:
                raise ConnectionError(
                    f"Action '{FlightAction.INFO}' returned no response."
                )
            return act_resp.info
        except Exception as e:
            last_exc = e
            if time.monotonic() >= deadline:
                raise ConnectionError(
                    f"Server did not become available within {timeout}s (\nLast error: {last_exc})"
                ) from last_exc
            time.sleep(0.025)


class _ConnectionStatus(Enum):
    """Enumeration representing the lifecycle state of a connection object."""

    Open = "open"
    Closed = "closed"


@dataclass(frozen=True)
class ConnectionContext:
    """
    Bundles a live Flight client together with the server configuration resolved
    at connection time (via the 'info' DoAction).

    Every internal factory that used to receive a bare `fl.FlightClient` now receives
    this object instead, so any class holding a connection for its lifetime (handlers,
    writers, readers) can derive its own defaults from the specific server it is talking
    to, and new server-driven settings can be threaded through without touching every
    call site again. Being per-connection (not global), it also keeps configuration
    correctly isolated when a single script talks to multiple Mosaico servers at once.

    Args:
        flight_client (fl.FlightClient): The active PyArrow Flight client.
        server_info (ServerInfo): The server metadata/config resolved via the 'info' DoAction.
    """

    flight_client: fl.FlightClient
    server_info: ServerInfo

    def default_max_batch_size_bytes(self, size_reduction_ratio: float = 0.9) -> int:
        """
        Returns the default maximum batch size (in bytes) based on the server configuration.

        Args:
            size_reduction_ratio (float): A multiplier to reduce the server's max message size.
                Defaults to 0.9 (90% of the server's max message size).

        Returns:
            int: The calculated maximum batch size in bytes.
        """
        return int(
            self.server_info.config.grpc_max_decode_message_size * size_reduction_ratio
        )


@dataclass
class GRPCCompression:
    """
    Represents the gRPC compression configuration.

    Args:
        algorithm (GRPCCompressionAlgorithm): The compression algorithm to use
        level (Optional[GRPCCompressionLevel]): The compression level to use

    Example:
        ```python
        from mosaicolabs import GRPCCompression, GRPCCompressionAlgorithm, GRPCCompressionLevel

        compression = GRPCCompression(
            algorithm=GRPCCompressionAlgorithm.Gzip,
            level=GRPCCompressionLevel.High,
        )
        ```

    """

    algorithm: GRPCCompressionAlgorithm
    """The compression algorithm to use"""
    level: Optional[GRPCCompressionLevel] = None
    """The compression level to use"""


def _get_connection(
    host: str,
    port: int,
    timeout: int,
    enable_tls: bool,
    compression: GRPCCompression,
    tls_cert: Optional[bytes],
    middlewares: Optional[dict[str, fl.ClientMiddlewareFactory]],
    call_timeout: Optional[float] = None,
) -> ConnectionContext:
    """
    Factory function to establish a single PyArrow Flight client connection.

    Args:
        host (str): The hostname or IP address of the server.
        port (int): The port number to connect to.
        timeout (int): The waiting-for-connection timeout in seconds (default = 2s)
        enable_tls (bool): Enable TLS communication.
        compression (GRPCCompression): The gRPC compression configuration.
        tls_cert (Optional[bytes]): The contents of the TLS certificate file.
        middlewares (Optional[dict[str, fl.ClientMiddlewareFactory]]): The middlewares to be used for the connection.
        call_timeout (Optional[float]): The deadline in seconds of every request/response call. None means no limit.

    Returns:
        ConnectionContext: The current connection context with active Flight client instance.

    Raises:
        ConnectioError: If the connection cannot be established
    """

    protocol = "grpc+tls" if enable_tls else "grpc"
    kwargs: dict[str, Any] = (
        {"tls_root_certs": tls_cert} if tls_cert is not None else {}
    )
    if middlewares is not None:
        kwargs.update({"middleware": [midwr for midwr in middlewares.values()]})

    if compression.algorithm != GRPCCompressionAlgorithm.Null:
        opts = [
            ("grpc.default_compression_algorithm", compression.algorithm.value),
            ("grpc.compression_enabled", 1),
        ]
        if compression.level is not None:
            opts += [("grpc.default_compression_level", compression.level.value)]
        kwargs.update({"generic_options": opts})

    try:
        client = _FlightClient._create(
            f"{protocol}://{host}:{port}", call_timeout, **kwargs
        )
    except fl.FlightUnavailableError as e:
        raise ConnectionError(f"Failed to connect to {host}:{port}") from e
    except fl.FlightInternalError as e:
        if "cert" in str(e).lower() or "ssl" in str(e).lower():
            raise ConnectionError(
                f"Error to validate certificate for {host}:{port}"
            ) from e
        raise ConnectionError(f"Error to connect to {host}:{port}") from e

    return ConnectionContext(
        flight_client=client,
        server_info=_wait_for_available(client, timeout),
    )
