---
title: Environment Variables
sidebar_position: 12
description: "Complete reference for all environment variables accepted by mosaicod. Covers storage path, gRPC port, TLS certificate paths, log level, retention policy, and other runtime configuration options."
---

import Link from '@docusaurus/Link';

Here we provide a complete list of environment variables that can be used to configure the daemon. These variables allow you to customize various aspects of the daemon's behavior, including database connections, storage options and more.

A variable set to an empty value (e.g. `MOSAICOD_STORE_BUCKET=`) is treated as unset: it does not override the [config file](config.md) value, and falls through to it or to the default instead.

## General

- <Link id="mosaicod-grpc-max-decode-message-size" />`MOSAICOD_GRPC_MAX_DECODE_MESSAGE_SIZE`: The maximum allowed size, in bytes, of an incoming [gRPC](https://grpc.io/) message (the server's decode limit). If a message exceeds this size, a protocol error will be returned. Default is `50 MiB`. Must be between `4 MiB` and `512 MiB`. If you need to update this value be aware that it is tipically smaller than `MOSAICOD_PARQUET_IN_MEMORY_ENCODING_BUFFER_SIZE`. The server's outgoing message size is fixed independently of this value, so lowering it later never affects the retrievability of previously-accepted data.

- <Link id="mosaicod-grpc-target-encode-message-size" />`MOSAICOD_GRPC_TARGET_ENCODE_MESSAGE_SIZE`: Target message size in bytes used during data streaming. The daemon will try to aggregate a number of [`RecordBatches`](https://arrow.apache.org/docs/python/generated/pyarrow.RecordBatch.html) to create a sufficiently large message. If the resulting batch size exceeds the limit, it will be capped by `MOSAICOD_MAX_BATCH_SIZE`. Defaults to `25 MiB`.

- <Link id="mosaicod-max-concurrent-writes" />`MOSAICOD_MAX_CONCURRENT_WRITES`: The maximum number of concurrent encoding and serialization operations. This setting controls how many data batches can be processed and sent to the object store simultaneously. It is important to note that this does not limit the number of topics the server can handle; rather, it constrains the parallel execution of the encoding/serialization pipeline. Each operation runs in a dedicated thread to handle CPU-bound compression and I/O-bound storage tasks. This value should be tuned based on available RAM and CPU. Excessive parallelism may lead to scheduler thrashing or memory exhaustion. Must be greater than `0`. Defaults to `MOSAICOD_DEFAULT_PARALLELISM`.

- <Link id="mosaicod-max-concurrent-chunk-queries" />`MOSAICOD_MAX_CONCURRENT_CHUNK_QUERIES`: Maximum number of concurrent queries that can be executed against data chunks. Must be greater than `0`. Default is `4`.

- <Link id="mosaicod-max-batch-size" />`MOSAICOD_MAX_BATCH_SIZE`: Maximum batch size (number of elements inside an Arrow `RecordBatch`) used during data streaming. Must be greater than `0`. Defaults to [DataFusion default batch size](https://datafusion.apache.org/user-guide/configs.html#via-sql) `8192`.

- <Link id="mosaicod-default-parallelism" />`MOSAICOD_DEFAULT_PARALLELISM`: Sets the default degree of parallelism. While this is typically detected automatically based on available hardware, this field allows for a manual override in environments where automatic detection might fail or be inaccurate. Must be greater than `0`. Defaults to the number of CPUs available to the process; if it is not set and detection fails, `mosaicod` fails to start. Currently it only affects [`MOSAICOD_MAX_CONCURRENT_WRITES`](#mosaicod-max-concurrent-writes) default fallback.

- <Link id="mosaicod-query-engine-memory-pool-size" />`MOSAICOD_QUERY_ENGINE_MEMORY_POOL_SIZE`: Defines the amount of memory (in bytes) used by the query engine. Set this value to a number greater than 0 to enforce a hard limit on the memory allocated by the query engine. Use this setting if mosaicod encounters OOM (Out Of Memory) errors or you plan to use `mosaicod` in a memory constrained environment. Defaults to `0` (no limit).

- <Link id="mosaicod-parquet-in-memory-encoding-buffer-size" />`MOSAICOD_PARQUET_IN_MEMORY_ENCODING_BUFFER_SIZE`: Size (in bytes) of the in-memory buffer used for encoding parquet data. Defaults to `70 MiB`.

- <Link id="mosaicod-max-size-plain-list-eq" />`MOSAICOD_MAX_SIZE_PLAIN_LIST_EQ`: Maximum number of elements unrolled when decomposing a list `eq`/`neq` filter into per-element scalar comparisons. Queries with a filter whose value array exceeds this limit are rejected with a bad request error, to avoid generating pathologically large query expressions. Must be greater than `0`. Defaults to `1024`.

## Logging

- <Link id="mosaicod-log-level" />`MOSAICOD_LOG_LEVEL`: Log verbosity level. One of `warning`, `info`, `debug`. Defaults to `warning`. Overridden by the `--log-level` CLI argument if set. [`RUST_LOG`](#rust-log) can show more logs, for example those of a dependency. A `RUST_LOG` level without a crate name never shows fewer mosaicod logs than this level.

- <Link id="mosaicod-log-format" />`MOSAICOD_LOG_FORMAT`: Log output format. One of `json`, `pretty`, `plain`. Defaults to `pretty`. Overridden by the `--log-format` CLI argument if set.

- <Link id="rust-log" />`RUST_LOG`: Shows more logs, for debugging. It takes a comma-separated list of levels, each one optionally preceded by a crate name, such as `RUST_LOG=mosaicod_store=trace,sqlx=debug`. It adds to the [`MOSAICOD_LOG_LEVEL`](#mosaicod-log-level) rather than replacing it. For example, with `MOSAICOD_LOG_LEVEL=info` and `RUST_LOG=sqlx=debug`, mosaicod keeps logging at `info` and the `debug` logs of the `sqlx` dependency are shown as well. When `RUST_LOG` names a mosaicod crate, that crate uses the level from `RUST_LOG`. With `RUST_LOG=mosaicod_store=trace`, the `mosaicod_store` crate logs at `trace` and the rest of mosaicod keeps logging at `info`. A level without a crate name, such as `RUST_LOG=debug`, is the level of all the dependencies. For mosaicod, that level is used only if it shows more logs than `MOSAICOD_LOG_LEVEL`. Otherwise, mosaicod keeps logging at `MOSAICOD_LOG_LEVEL`. With `MOSAICOD_LOG_LEVEL=info` and `RUST_LOG=debug`, both mosaicod and its dependencies log at `debug`, because `debug` shows more logs than `info`. With `MOSAICOD_LOG_LEVEL=info` and `RUST_LOG=off`, the dependencies log nothing, while mosaicod keeps logging at `info`. If the value of `RUST_LOG` is invalid, mosaicod ignores it and logs a warning.

## Usage reporting

- <Link id="mosaicod-usage-reporting-enabled" />`MOSAICOD_USAGE_REPORTING_ENABLED`: Whether mosaicod sends usage reports. Defaults to `true`. Ignored by binaries [built without usage reporting](install.md#build-without-usage-reporting), which never send reports.

- <Link id="mosaicod-usage-reporting-endpoint" />`MOSAICOD_USAGE_REPORTING_ENDPOINT`: The URL to which Mosaico sends its usage reports. To receive them in your own OpenTelemetry Collector, configure this URL to point to the Collector's OTLP/HTTP logs endpoint, for example, `http://localhost:4318/v1/logs`. The URL must start with `http://` or `https://` and include the `/v1/logs` path. Note that the standard `OTEL_EXPORTER_OTLP_*` endpoint and header environment variables do not apply to usage reports. Defaults to the Mosaico telemetry service: `https://telemetry.mosaico.dev/v1/logs`.

## Server

- <Link id="mosaicod-host" />`MOSAICOD_HOST`: Host address the server listens on. Defaults to the loopback address `127.0.0.1`. Overridden by the `--host` CLI argument of the `server` command if set.

- <Link id="mosaicod-port" />`MOSAICOD_PORT`: Port the server listens on. Must be greater than `0`. Defaults to `6726`. Overridden by the `--port` CLI argument of the `server` command if set.

- <Link id="mosaicod-gzip-enabled" />`MOSAICOD_GZIP_ENABLED`: Whether gzip compression is enabled for gRPC requests and responses. Default is `false`.

- <Link id="mosaicod-api-key-enabled" />`MOSAICOD_API_KEY_ENABLED`: Whether API key enforcement is enabled. See the `mosaicod api-key` command. Default is `false`.

- <Link id="mosaicod-health-port" />`MOSAICOD_HEALTH_PORT`: A second port that serves only the gRPC health service, always without TLS. Use it when TLS is enabled and your health checks can't use TLS: they can't reach the main port, but they can reach this one. With TLS disabled you don't need it, because the main port also serves the health service. To enable it, set any free port other than the main one, for example `6727`, the port after the default main port `6726`. `0` disables it. Defaults to `0`.

- <Link id="mosaicod-connect-timeout" />`MOSAICOD_CONNECT_TIMEOUT`: How long, in seconds, the server waits at startup for the object store and the database to become reachable. This time covers both of them together, not each one. After a failed attempt, the server waits 5 seconds before it tries again. If one of them is still unreachable when the time runs out, the server exits with an error that names it. Some errors can't be solved by waiting, such as wrong credentials, so they stop the startup at once. `0` waits without a limit. The server accepts connections only after both are reachable. Defaults to `60`.

- <Link id="mosaicod-shutdown-delay" />`MOSAICOD_SHUTDOWN_DELAY`: Seconds between a termination signal and the start of the drain. During the delay, the health service already reports the server as not ready, so a load balancer can stop sending it new connections. A second signal stops the server at once. Defaults to `0`.

- <Link id="mosaicod-max-connection-age" />`MOSAICOD_MAX_CONNECTION_AGE`: Maximum lifetime of a connection, in seconds. When it ends, the server closes the connection and the client reconnects, which lets a load balancer spread the clients across the instances again. The calls in progress finish first. `0` keeps connections open. Defaults to `0`.

- <Link id="mosaicod-max-connection-age-grace" />`MOSAICOD_MAX_CONNECTION_AGE_GRACE`: Seconds that the calls in progress get to finish once their connection reaches [`MOSAICOD_MAX_CONNECTION_AGE`](#mosaicod-max-connection-age). It must be at least as long as the longest upload, or the upload fails. `0` waits for them without a limit. Defaults to `0`.

## TLS

- <Link id="mosaicod-tls-enabled" />`MOSAICOD_TLS_ENABLED`: Whether TLS is enabled for the server. Requires `MOSAICOD_TLS_CERT_FILE` and `MOSAICOD_TLS_PRIVATE_KEY_FILE` to be set. Default is `false`.

- <Link id="mosaicod-tls-cert-file" />`MOSAICOD_TLS_CERT_FILE`: Path to the TLS certificate file used for secure communication. Default is an empty string.

- <Link id="mosaicod-tls-private-key-file" />`MOSAICOD_TLS_PRIVATE_KEY_FILE`: Path to the TLS private key file used for secure communication. Default is an empty string.

## DBMS

- <Link id="mosaicod-db-url" />`MOSAICOD_DB_URL`: Database connection URL, without credentials or query parameters (e.g. `postgresql://host:port/dbname`). Use `MOSAICOD_DB_USER` and `MOSAICOD_DB_PASSWORD` to provide credentials, and the `MOSAICOD_DB_TLS_*` variables below to configure TLS. Any user, password or query parameter in the URL is silently ignored. **Required**.

- <Link id="mosaicod-db-user" />`MOSAICOD_DB_USER`: Database user used to establish the connection. Default is an empty string, as some databases do not require a user to be specified.

- <Link id="mosaicod-db-password" />`MOSAICOD_DB_PASSWORD`: Database password used to establish the connection. Default is an empty string, as some databases do not require a password to be specified. May also be provided via `MOSAICOD_DB_PASSWORD_FILE`, set to the path of a file containing the password, instead of setting it directly; setting both `MOSAICOD_DB_PASSWORD` and `MOSAICOD_DB_PASSWORD_FILE` is an error. Trailing newlines in the file are ignored; any other whitespace is kept and considered part of the password.

- <Link id="mosaicod-max-db-connections" />`MOSAICOD_MAX_DB_CONNECTIONS`: Maximum number of database connections that can be established. Must be greater than `0`. Default is `10`. When all of these connections are in use, new requests wait until one is free. To log how long each request waits for a connection, set [`RUST_LOG=sqlx::pool::acquire=debug`](#rust-log). If requests wait too long, increase `MOSAICOD_MAX_DB_CONNECTIONS`.

- <Link id="mosaicod-db-tls-mode" />`MOSAICOD_DB_TLS_MODE`: TLS negotiation mode for database connections. Accepted values (case-insensitive) are `disable`, `allow`, `prefer`, `require`, `verify-ca` and `verify-full`. If unset, the driver uses `PGSSLMODE` or defaults to `prefer`, which permits an unencrypted connection. Both `disable` and `allow` currently connect without TLS. Use `require` for encryption, `verify-ca` to also verify the server certificate, or `verify-full` to verify the hostname as well.

- <Link id="mosaicod-db-tls-root-cert-file" />`MOSAICOD_DB_TLS_ROOT_CERT_FILE`: Path to a Certificate Authority (CA) certificate file used to verify the database server's certificate in `verify-ca` and `verify-full` modes.

- <Link id="mosaicod-db-tls-cert-file" />`MOSAICOD_DB_TLS_CERT_FILE`: Path to the client TLS certificate file presented to the database server. Must be set together with `MOSAICOD_DB_TLS_PRIVATE_KEY_FILE`.

- <Link id="mosaicod-db-tls-private-key-file" />`MOSAICOD_DB_TLS_PRIVATE_KEY_FILE`: Path to the client TLS private key file matching `MOSAICOD_DB_TLS_CERT_FILE`. Must be set together with `MOSAICOD_DB_TLS_CERT_FILE`.

## Store

- <Link id="mosaicod-store-endpoint" />`MOSAICOD_STORE_ENDPOINT`: Endpoint URL for the object storage service (e.g., S3). Use `file:///some/absolute/path` to set up a local storage directory. **Required**.

- <Link id="mosaicod-store-bucket" />`MOSAICOD_STORE_BUCKET`: Name of the bucket in the object storage service where data will be stored. When using the local filesystem endpoint, the system creates a new directory named after the bucket within the endpoint path. May only contain ASCII letters, digits, `.` and `-`, and cannot be `.` or `..`. **Required**.

- <Link id="mosaicod-store-region" />`MOSAICOD_STORE_REGION`: Region where the bucket is located (e.g. `eu-south-1`). Region is a general concept shared by many cloud storage services. For example, an S3 store uses it to sign requests, so on AWS it must match the region of the bucket. It is ignored when using the local filesystem endpoint. When empty, the object store client default (`us-east-1`) is used. Must not contain whitespace, control characters or `/`. Default is an empty string.

- <Link id="mosaicod-store-access-key" />`MOSAICOD_STORE_ACCESS_KEY`: Access key for the object storage service. Optional with S3-compatible endpoints: when omitted (along with the secret key), the daemon uses the credentials of the EC2 instance role. If static keys are used, both `MOSAICOD_STORE_ACCESS_KEY` and `MOSAICOD_STORE_SECRET_KEY` must be set. Must not contain whitespace, control characters or `,`. Default is an empty string.

- <Link id="mosaicod-store-secret-key" />`MOSAICOD_STORE_SECRET_KEY`: Secret key for the object storage service. Optional with S3-compatible endpoints: when omitted (along with the access key), the daemon uses the credentials of the EC2 instance role. Must not start or end with whitespace. Default is an empty string. May also be provided via `MOSAICOD_STORE_SECRET_KEY_FILE`, set to the path of a file containing the secret key, instead of setting it directly; setting both `MOSAICOD_STORE_SECRET_KEY` and `MOSAICOD_STORE_SECRET_KEY_FILE` is an error. Trailing newlines in the file are ignored.

- <Link id="mosaicod-store-connection-timeout" />`MOSAICOD_STORE_CONNECTION_TIMEOUT`: How long, in seconds, a single attempt to reach the object store at startup may last. Each attempt also checks the credentials and the bucket. When an attempt runs out of time, the server tries again until [`MOSAICOD_CONNECT_TIMEOUT`](#mosaicod-connect-timeout) runs out. Must be greater than `0`. Defaults to `5`.

## Cleanup

- <Link id="mosaicod-cleanup-time-interval" />`MOSAICOD_CLEANUP_TIME_INTERVAL`: Minimum interval, in seconds, that must pass between a cleanup run and the next one. When set to `0` a single cleanup is performed and then the process terminates; any value greater than `0` runs the cleanup routine in a loop. Defaults to `0`. Overridden by the `--time-interval` CLI argument of the `cleanup` command if set.

- <Link id="mosaicod-cleanup-retention-duration" />`MOSAICOD_CLEANUP_RETENTION_DURATION`: Maximum period, in seconds, an obsolete file is kept in the store before being permanently deleted. Defaults to `86400`. Overridden by the `--retention-duration` CLI argument of the `cleanup` command if set.

## Store Optimizer

- <Link id="mosaicod-store-optimizer-memory-pool-size" />`MOSAICOD_STORE_OPTIMIZER_MEMORY_POOL_SIZE`: Defines the amount of memory (in bytes) used by the [store optimizer](store_optimizer.md) routine. Set this value to a number greater than 0 to enforce a hard limit on the memory it allocates. Use this setting if `mosaicod store-optimizer` encounters OOM (Out Of Memory) errors or you plan to run it in a memory constrained environment. Defaults to `0` (no limit).

- <Link id="mosaicod-store-optimizer-time-interval" />`MOSAICOD_STORE_OPTIMIZER_TIME_INTERVAL`: Minimum interval, in seconds, that must pass between a store optimization run and the next one. When set to `0` a single run is performed and then the process terminates; any value greater than `0` runs the routine in a loop. Defaults to `0`. Overridden by the `--time-interval` CLI argument of the `store-optimizer` command if set.

- <Link id="mosaicod-store-optimizer-max-chunk-size" />`MOSAICOD_STORE_OPTIMIZER_MAX_CHUNK_SIZE`: Maximum size (in bytes) for an output chunk after optimization. This is a soft limit, actual files on store may exceed this value slightly. Must be greater than `0`. Defaults to `256 MiB`. Overridden by the `--max-chunk-size` CLI argument of the `store-optimizer` command if set.
