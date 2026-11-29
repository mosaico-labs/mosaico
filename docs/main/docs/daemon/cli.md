---
title: CLI Reference
sidebar_position: 11
description: "Complete CLI reference for the mosaicod binary. Documents all subcommands (server, cleanup, key management, and others) with their flags, default values, and usage examples."
---

## mosaicod server

Start the server locally.

```bash
mosaicod server [OPTIONS]
```

### Options

| Option | Default | Description |
| :--- | --- | :--- |
| `--host <HOST>` | `MOSAICOD_HOST`, then `127.0.0.1` |  IP address to bind to. Must be a valid IP address, e.g. `0.0.0.0` to listen on every network interface. |
| `--port <PORT>` | `MOSAICOD_PORT`, then `6726` | Port to listen on. |


## mosaicod cleanup

Run the store [cleanup routine](cleanup.md), which permanently purges orphaned files from the object store.

```bash
mosaicod cleanup [OPTIONS]
```

### Options

| Option | Default | Description |
| :--- | --- | :--- |
| `--time-interval <TIME_INTERVAL>` | `MOSAICOD_CLEANUP_TIME_INTERVAL`, then `0` | Minimum interval, in seconds, between a cleanup run and the next one. When set to `0` a single cleanup is performed and then the process terminates. Any value greater than `0` runs the cleanup routine in a loop, sleeping `time_interval` seconds between runs. |
| `--retention-duration <RETENTION_DURATION>` | `MOSAICOD_CLEANUP_RETENTION_DURATION`, then `86400` | Maximum period, in seconds, an obsolete file is kept in the store before being permanently deleted. Set it to `0` to delete obsolete files right away. |

#### Examples

Perform a single cleanup and exit (one-shot):

```bash
mosaicod cleanup
```

Run the cleanup routine continuously, every hour:

```bash
mosaicod cleanup --time-interval 3600
```

Run the cleanup routine every hour, keeping obsolete files for 24 hours before purging them:

```bash
mosaicod cleanup --time-interval 3600 --retention-duration 86400
```

Perform a single cleanup that deletes obsolete files immediately, without any retention period:

```bash
mosaicod cleanup --retention-duration 0
```

## mosaicod store-optimizer

Run the [store optimization routine](store_optimizer.md), which rewrites a topic's small chunks into fewer, larger ones.

```bash
mosaicod store-optimizer [OPTIONS]
```

### Options

| Option | Default | Description |
| :--- | --- | :--- |
| `--time-interval <TIME_INTERVAL>` | `MOSAICOD_STORE_OPTIMIZER_TIME_INTERVAL`, then `0` | Minimum interval, in seconds, between an optimization run and the next one. When set to `0` a single run is performed and then the process terminates. Any value greater than `0` runs the routine in a loop, sleeping `time_interval` seconds between each. |
| `--max-chunk-size <MAX_CHUNK_SIZE>` | `MOSAICOD_STORE_OPTIMIZER_MAX_CHUNK_SIZE`, then `256 MiB` | Maximum size (in bytes) for an output chunk after optimization. This is a soft limit, actual files on store may exceed this value slightly. |

#### Examples

Perform a single optimization run and exit (one-shot):

```bash
mosaicod store-optimizer
```

Run the optimization routine continuously, every hour:

```bash
mosaicod store-optimizer --time-interval 3600
```

Run the optimization routine every hour, capping output chunks at 128 MiB:

```bash
mosaicod store-optimizer --time-interval 3600 --max-chunk-size 134217728
```

## mosaicod ps

List registered `mosaicod` instances (`server`, `cleanup`, and `store-optimizer` processes) and summarize the cleanup routine's current status.

```bash
mosaicod ps [OPTIONS]
```

### Options

| Option | Default | Description |
| :--- | --- | :--- |
| `-a`, `--all` | `false` | Also show instances with a "dead" status (no heartbeat for a long time). By default these are hidden. |
| `-v`, `--verbose` | `false` | Also show the `STARTED` and `LAST HEARTBEAT` columns as full UTC timestamps. By default only a relative `UPTIME`/`LAST HEARTBEAT` is shown. |

Each instance is listed with its process kind (`server`, `cleanup`, `store-optimizer`), instance ID, hostname, PID, uptime, time since its last heartbeat, and derived status (`alive`, `stale`, or `dead`, the latter only shown with `--all`). Underneath the instance table, a `Cleanup:` line reports the outcome of the most recent cleanup run: `no run recorded yet`, `RUNNING`, `INTERRUPTED` (the owning instance died before the run completed), or `IDLE` with the start/end timestamps of the last completed run.

#### Examples

```bash
mosaicod ps
```

Include dead instances and full timestamps:

```bash
mosaicod ps --all --verbose
```

## mosaicod migrate

Manage the database migrations. `mosaicod` doesn't apply migrations when it starts: after installing or upgrading it, run `mosaicod migrate apply` before starting any other command.

### apply

Apply the pending migrations, in version order. It stops at the first migration that fails: the migrations applied before it stay applied.

```bash
mosaicod migrate apply
```

### status

List every migration, embedded in `mosaicod` or applied to the database, with its status:

| Status | Description |
| :--- | :--- |
| `applied` | Applied to the database. |
| `pending` | Not applied yet: run `mosaicod migrate apply`. |
| `unknown` | Applied to the database but unknown to this `mosaicod` version: the database is newer than `mosaicod`. |
| `modified` | Applied to the database, but different from the one in this `mosaicod` version. |
| `failed` | Started but never completed. |

```bash
mosaicod migrate status
```

It exits with a non-zero code if the database is not up to date, see [exit codes](#exit-codes).

### show

Print the SQL of the pending migrations, without applying them. Only SQL is printed on the standard output, so it can be saved to a file and reviewed before running `mosaicod migrate apply`.

```bash
mosaicod migrate show > pending.sql
```

### Exit codes

Every command checks the database migrations right after connecting, and fails with a dedicated exit code if the database doesn't match `mosaicod`:

| Exit code | Description |
| :--- | :--- |
| `3` | There are pending migrations: run `mosaicod migrate apply`. |
| `4` | The database doesn't match this `mosaicod` version: it has `unknown`, `modified` or `failed` migrations. |

## mosaicod api-key

Manage API keys.

### create

Create a new API key and print it.

```bash
mosaicod api-key create --permissions <PERMISSIONS> [OPTIONS]
```

`<PERMISSIONS>` is one or more of `read`, `write`, `delete`, combined with `|` (e.g. `read` or `read|write`).

| Option | Default | Description |
| :--- | --- | :--- |
| `-d, --description` | | Set a description for the API key to make it easily recognizable. |
| `--expires-in <EXPIRES_IN>` | | Define a time duration, using the ISO8601 format, after which the key in no longer valid (e.g. `P1Y2M3D` 1 year 2 months and 3 days) |
| `--expires-at <EXPIRES_AT>` | | Define a datetime, using the rfc3339 format, after which the key in no longer valid (e.g `2026-03-27T12:20:00Z`) |

#### Examples

Read-only key:

```bash
mosaicod api-key create --permissions "read"
```

Read and write:

```bash
mosaicod api-key create --permissions "read|write"
```

Full access:

```bash
mosaicod api-key create --permissions "read|write|delete"
```

### revoke

Revoke an existing API key.

```bash
mosaicod api-key revoke <FINGERPRINT>
```
The [fingerprint](api_key.md#token-structure) are the last 8 digits of the API key.

### status

Check the status of an API key.

```bash
mosaicod api-key status <FINGERPRINT>
```

The [fingerprint](api_key.md#token-structure) are the last 8 digits of the API key.

### list

List all API keys.

```bash
mosaicod api-key list
```

### purge
Remove API keys in bulk. By default, only expired keys are removed; use the `--all` flag to remove every key, regardless of its expiration status.

```bash
mosaicod api-key purge [OPTIONS]
```

| Option          |  Description                                                        |
| --------------- |  ------------------------------------------------------------------ |
| `-A`, `--all`   |  Remove **all** API keys, including those that have not yet expired. |

#### Examples

Remove only expired keys:

```bash
mosaicod api-key purge
```

Remove all API key:

```bash
mosaicod api-key purge --all
```

or, equivalently:

```bash
mosaicod api-key purge -A
```

:::warning
    Using `--all` is irreversible: every API key will be permanently revoked, including keys currently in use by services or integrations. Make sure you have a way to reissue the keys before running this command.
:::

## mosaicod hook

Manage [hooks](hooks.md), the HTTP endpoints `mosaicod` sends events to.

### create

Register a hook and print its id.

```bash
mosaicod hook create <URL>
```

`<URL>` is the `http` or `https` URL `mosaicod` sends events to.

#### Examples

```bash
mosaicod hook create http://hooks.internal:8080/
```

### ls

List all hooks, with their id, creation time and URL. `list` is an alias.

```bash
mosaicod hook ls
```

### rm

Delete one or more hooks, by the ids `mosaicod hook ls` shows. Fails with an error if any id is unknown. `remove` is an alias.

```bash
mosaicod hook rm <ID>...
```

#### Examples

```bash
mosaicod hook rm 3 4
```

## Common Options

Each `mosaicod` command shares the following common options:

| Options| Default | Description |
| :--- | --- | :--- |
| `--config <PATH>` | See [config file](config.md#locating-the-file) | Path to a `config.toml` file. |
| `--log-format <LOG_FORMAT>` | `MOSAICOD_LOG_FORMAT`, then `pretty` | Set the log output format. Available values are: `json`, `pretty`, `plain`|
| `--log-level <LOG_LEVEL>` | `MOSAICOD_LOG_LEVEL`, then `warning` | Set the log level. Possible values: warning, info, debug |
