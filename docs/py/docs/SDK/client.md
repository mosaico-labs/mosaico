---
title: Client
description: Architecture and design of the MosaicoClient.
---

??? question "API Reference"
    [`mosaicolabs.comm.MosaicoClient`][mosaicolabs.comm.MosaicoClient].

The `MosaicoClient` is a resource manager designed to orchestrate distinct **Layers** of communication and processing. 
This layered architecture ensures that high-throughput sensor data does not block critical control operations or application logic.

Creating a new client is done via the [`MosaicoClient.connect()`][mosaicolabs.comm.MosaicoClient.connect] factory method. It is recommended to always use the client inside a `with` context to ensure resources in all layers are cleanly released: leaving the block closes the client and every stream opened from it, and a closed client cannot be used again.

```python
from mosaicolabs import MosaicoClient

with MosaicoClient.connect("localhost", 6726) as client:
    # Logic goes here
    pass
# The connection with the server is closed automatically

```

## Control Layer
A main connection is maintained for metadata operations, schema management, and lifecycle control. This layer handles lightweight tasks such as creating, listing and deleting sequences, reading notifications and querying the catalog. The server version and limits are read once, when the client connects. Every call travels as its own stream on the connection, so critical state commands (like finalizing a writing session) remain responsive while data is being transferred.

## Data Layer
Data ingestion and retrieval are handled through **independent streams**: every read, every topic upload and every query runs as its own stream, multiplexed over HTTP/2 on the client's connections. Several reads can run at the same time, even on the same topic, alongside the uploads of a writing session. When a connection holds the maximum number of long-running streams, the client opens another connection, so that many parallel streams do not slow each other down.

Two optional parameters of [`MosaicoClient.connect()`][mosaicolabs.comm.MosaicoClient.connect] tune this layer:

* `read_window_size`: the HTTP/2 flow-control window of every read stream, in bytes, between 64 KiB and 1 GiB: how much data the server can send on the stream before the client reads it. By default the client chooses it from the number of topics read at once and the latency to the server.
* `max_streams_per_connection`: the maximum number of long-running streams (reads, uploads and queries) on one connection, 64 by default. The other calls of the client share the first connection with these streams, so behind a proxy that limits the number of streams of a connection, keep this value well below that limit: the default suits a limit of 100 or more.

```python
with MosaicoClient.connect(
    "localhost",
    6726,
    read_window_size=8 * 1024 * 1024,  # 8 MiB for every read stream
    max_streams_per_connection=32,
) as client:
    # ... Perform operations
```

## Processing Layer
The SDK is built on a Rust core, and its calls are **synchronous** for your code: each call returns when its work is done. While a call waits, it releases the Python GIL, so other Python threads keep running, and it can be interrupted with Ctrl+C. Serialization, compression and transmission run in the background inside the core: a streamer keeps receiving data from the server while your code processes the messages already received, and a topic writer joins the pushed records into batches, encodes them and sends them while your code keeps pushing.

## Security Layer
The Security Layer manages the confidentiality and integrity of the communication channel. It is composed of two primary mechanisms that work in tandem to harden the connection.

### 1. Encryption (TLS)
For deployments over public or shared networks, the client supports [**Transport Layer Security (TLS)**](https://docs.mosaico.dev/daemon/tls). Two connection modes are available via SDK, depending on the configuration of the Mosaico server:

* **One-way TLS**, server authenticated only, using the system CA bundle
  ```python
  MosaicoClient.connect("localhost", 6726, enable_tls=True)
  ```
* **One-way TLS with a custom CA certificate**, via providing the certificate of the certificate authority (CA) that signed the server certificate
  ```python
  MosaicoClient.connect("localhost", 6726, tls_cert_path="/etc/mosaico/certs/ca.pem")
  ```

In both modes, the client automatically switches from an insecure channel to an encrypted one via the `grpc+tls` protocol. Note that both remain server-authenticated only: the client never presents a certificate of its own, so there is no mutual TLS (mTLS) mode. When `tls_cert_path` is set, there is no need to also set `enable_tls=True`.

`tls_cert_path` must be the CA certificate, not the server certificate: a server certificate signed by a CA is refused when it is passed there. The file must hold the certificate in PEM format: a file with a malformed PEM block or with no valid PEM certificate, such as a DER file or a PEM file with only a private key, raises an [`InvalidArgumentError`][mosaicolabs.errors.InvalidArgumentError] when connecting, before the server is contacted. The rules that the server certificate must follow are in [Secure Connection](https://docs.mosaico.dev/learn/secure_connection).

### 2. Authentication (API Key)
Mosaico uses an [**API Key** system](https://docs.mosaico.dev/daemon/api_key) to authorize every operation. When a key is provided, the client automatically attaches your unique credentials to the metadata of every gRPC and Flight call. This ensures that even if your endpoint is public, only requests with a valid, non-revoked key are processed by the server.

```python
from mosaicolabs import MosaicoClient

# The client handles the handshake and credential injection automatically
with MosaicoClient.connect(
    host="mosaico.production.cluster",
    port=6726,
    api_key="<msco_secret_key>",
) as client:
    print(client.info().version)
```

A wrong or missing API key raises an [`UnauthenticatedError`][mosaicolabs.errors.UnauthenticatedError] when the client connects (see [Connection Errors](#connection-errors)).

!!! warning "API-Key and TLS"
    TLS is not mandatory for connecting via API-keys. It is recommended to enable the support for TLS in the server, to avoid sensitive credentials being sent over unencrypted channels.

### Recommended Patterns

#### Explicit Connection
Ideal for local development or scripts where credentials are managed by a secrets manager. Same as the API Key example above, with a `tls_cert_path` added to also enable TLS:

```python
with MosaicoClient.connect(
    host="mosaico.production.cluster",
    port=6726,
    api_key="<msco_secret_key>",
    tls_cert_path="/etc/mosaico/certs/ca.pem"
) as client:
    print(client.info().version)
```

#### Environment-Based Configuration (`from_env`)
As a best practice for production and containerized environments (Docker/Kubernetes), the `MosaicoClient` supports **Zero-Config Discovery** via [`MosaicoClient.from_env`][mosaicolabs.comm.MosaicoClient.from_env]. This prevents sensitive keys from ever being hardcoded in your source files.

The client automatically searches for:
* `MOSAICO_API_KEY`: Your authentication token.
* `MOSAICO_TLS_CERT_FILE`: The path to your CA certificate.

```python
import os
from mosaicolabs import MosaicoClient

# Standardize your deployment by using environment variables
# export MOSAICO_API_KEY=... 
# export MOSAICO_TLS_CERT_FILE=...

with MosaicoClient.from_env(host="mosaico.internal", port=6726) as client:
    # Security is initialized automatically from the environment
    print(client.info().version)
```

## Compression

The `MosaicoClient` supports **compression** to reduce bandwidth usage when transmitting data over the network.

Compression is configured via the `compression` parameter of [`MosaicoClient.connect()`][mosaicolabs.comm.MosaicoClient.connect]. It accepts the name of an algorithm (`"gzip"`, `"lz4"` or `"zstd"`), a [`GRPCCompressionAlgorithm`][mosaicolabs.enum.GRPCCompressionAlgorithm] value, or a [`GRPCCompression`][mosaicolabs.comm.GRPCCompression] dataclass.

The library supports the following compression algorithms:

| Algorithm | Description |
| :--- | :--- |
| `None`, [`GRPCCompressionAlgorithm.Null`][mosaicolabs.enum.GRPCCompressionAlgorithm.Null] | No compression (default). Data is transmitted uncompressed. |
| `"gzip"`, [`GRPCCompressionAlgorithm.Gzip`][mosaicolabs.enum.GRPCCompressionAlgorithm.Gzip] | Standard GZIP compression of every gRPC message, in both directions. The server must support it: otherwise the connection fails with a [`ServerError`][mosaicolabs.errors.ServerError]. |
| `"lz4"` | LZ4 compression of the Arrow buffers of the record batches the client uploads, applied while the batches are encoded. |
| `"zstd"` | ZSTD compression of the Arrow buffers of the record batches the client uploads, applied while the batches are encoded. |
| [`GRPCCompressionAlgorithm.StreamGzip`][mosaicolabs.enum.GRPCCompressionAlgorithm.StreamGzip] | Not supported, kept for compatibility: the client logs a warning and the connection is not compressed. |

`"gzip"` compresses whole messages on the threads that move data on the network, while `"lz4"` and `"zstd"` compress the batches as they are encoded, before they reach those threads: they are the better choice for heavy uploads.

!!! note "Compression level"
    The `level` of a [`GRPCCompression`][mosaicolabs.comm.GRPCCompression], a [`GRPCCompressionLevel`][mosaicolabs.enum.GRPCCompressionLevel], is accepted for compatibility and ignored: every algorithm uses its default level.

#### By enum value

Pass a [`GRPCCompressionAlgorithm`][mosaicolabs.enum.GRPCCompressionAlgorithm] value directly.

```python
from mosaicolabs import MosaicoClient
from mosaicolabs.enum import GRPCCompressionAlgorithm

with MosaicoClient.connect(
    "localhost",
    6726,
    compression=GRPCCompressionAlgorithm.Gzip,
) as client:
    # ... Perform operations
```

#### By name

Pass the name of the algorithm as a string.

```python
from mosaicolabs import MosaicoClient

with MosaicoClient.connect(
    "localhost",
    6726,
    compression="zstd",
) as client:
    # ... Perform operations
```

!!! tip "When to enable compression"
    Compression is most beneficial when the network link is the bottleneck (e.g., remote deployments over WAN or metered connections). For local or LAN deployments, the CPU overhead of compression may outweigh the bandwidth savings, so the default (no compression) is recommended.

!!! warning "StreamGzip is not supported"
    `GRPCCompressionAlgorithm.StreamGzip` is kept only for compatibility: the client logs a warning and connects without compression. Use `GRPCCompressionAlgorithm.Gzip` (or `"gzip"`) instead.

## Connection Errors

The errors of the connection and of the server are subclasses of [`MosaicoError`][mosaicolabs.errors.MosaicoError], one subclass per cause (see the [Errors Module](API_reference/errors.md)). When connecting, the client raises:

| Error | Raised when |
| :--- | :--- |
| [`ConnectError`][mosaicolabs.errors.ConnectError] | The server cannot be reached within `timeout`, or its certificate is not trusted; the second case is raised at once, with a message that says what to change. It is also a `ConnectionError`. |
| [`UnauthenticatedError`][mosaicolabs.errors.UnauthenticatedError] | The server cannot authenticate the client: the credentials are missing, malformed, unknown or expired. It is not a `ConnectionError`. |
| [`InvalidArgumentError`][mosaicolabs.errors.InvalidArgumentError] | An argument is invalid, such as a port outside 1-65535, an API key with characters other than visible ASCII, an unknown compression or a certificate file that is not a valid PEM certificate. It is raised before any call to the server, and it is also a `ValueError`. |
| [`ServerError`][mosaicolabs.errors.ServerError] | The server refuses the connection settings, for example `"gzip"` compression on a server without it. |
| `FileNotFoundError` | The certificate file given as `tls_cert_path` does not exist. |
