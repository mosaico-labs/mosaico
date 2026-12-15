---
title: Health Checks
sidebar_position: 4
description: "How mosaicod reports liveness and readiness through the gRPC health checking protocol. Covers the two health service names, what each one depends on, and authentication."
---

`mosaicod` serves the [gRPC health checking protocol](https://github.com/grpc/grpc/blob/master/doc/health-checking.md) on the same port as the Arrow Flight service.
With [`MOSAICOD_HEALTH_PORT`](env.md#mosaicod-health-port) set, it also serves the health service on that port, alone and always without TLS, for health checks that cannot use TLS.

## Service Names

| Service | Purpose | `SERVING` | `NOT_SERVING` |
| --- | --- | --- | --- |
| `""` (empty) | Liveness | The server is up. | The server is shutting down. |
| `mosaicod` | Readiness | The last heartbeat reached the database. | The last heartbeat failed to reach the database, or the server is shutting down. |

**Liveness** never depends on the database or the object store, so that an outage of either doesn't restart every replica.

**Readiness** follows the heartbeat that `mosaicod` sends to the database every 30 seconds, so it can lag an outage by up to about a minute. It doesn't check the object store.

## Shutdown

When the server receives `SIGTERM` or `SIGINT`, it shuts down in steps:

1. Readiness turns `NOT_SERVING` at once, so the load balancer stops sending new connections to the server. Liveness stays `SERVING`, and the server keeps serving calls as usual.
2. After [`MOSAICOD_SHUTDOWN_DELAY`](env.md#mosaicod-shutdown-delay) seconds, the server stops accepting new calls and waits for the ones in progress to finish, then exits.

A second `SIGTERM` or `SIGINT` skips what is left of the delay, but the calls in progress still finish first.

## Authentication

Health checks never require an API key, even with [API key management](api_key.md) enabled, since probes can't send credentials.
