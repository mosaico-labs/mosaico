"""
gRPC Compression Settings.

This module defines the gRPC compression configuration that
[`MosaicoClient.connect`][mosaicolabs.comm.MosaicoClient.connect] takes.
"""

from dataclasses import dataclass
from typing import Optional

from ..enum.grpc_compression import GRPCCompressionAlgorithm, GRPCCompressionLevel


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
