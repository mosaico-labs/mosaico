---
title: Migration Guide
sidebar_position: 14
toc_max_heading_level: 2
description: "Step-by-step instructions for upgrading mosaicod between versions."
---

import CollapsibleSection from '@site/src/components/CollapsibleSection';

This page collects the steps required to upgrade `mosaicod` from one version to the next. Each section covers a single upgrade path; if you are skipping versions, apply the sections in order.

From 0.10, `mosaicod` doesn't apply database migrations when it starts, and every `mosaicod` command refuses to run while migrations are pending. To upgrade:

1. Stop every `mosaicod` instance. A running instance doesn't check the migrations again, so it would keep working on a database it doesn't match.
2. Back up your database. Migrations are not reversible: to go back to a previous version you need this backup.
3. Run [`mosaicod migrate apply`](cli.md#mosaicod-migrate) with the new version. To review the SQL first, print it with `mosaicod migrate show`.
4. Start the new version.

When you skip versions, a single `mosaicod migrate apply` applies the migrations of every skipped version. Read the sections below in order and run their manual steps, such as the 0.7 checksum fix, before it. Up to 0.9, `mosaicod` applied the migrations when it started, and the sections for those versions say so.

<CollapsibleSection>

## From 0.6 to 0.7

### Database schema changes

This release changes the database schema. The new migrations are applied automatically on the first startup of `mosaicod` 0.7, but a database created with `mosaicod` 0.6 or earlier needs a manual fix first.

`mosaicod` 0.7 ships an already released migration, `20251110134258_data_catalog.sql`, with a changed comment. The SQL it runs is the same, but the checksum recorded in the `_sqlx_migrations` table no longer matches. Because of this, `mosaicod` refuses to start and reports a migration error with this cause:

```
migration 20251110134258 was previously applied but has been modified
```

Databases created from scratch with `mosaicod` 0.7 are not affected.

To fix it, run the following script against your database **before** starting `mosaicod` 0.7. It replaces the old checksum with the new one only if the database still holds the 0.6 checksum, so it is safe to run more than once and on databases that don't need it.

```sql title="fix_migration_checksum_0.7.sql"
DO $$
DECLARE
    v_version  CONSTANT bigint := 20251110134258;
    v_old      CONSTANT bytea  := decode('1180e69f10ad0e6de1631831c506f33a8373de04ce382ab39ddb5c4da6134fbd7376974ef99c938380b21cbc1bf4ff79', 'hex');
    v_new      CONSTANT bytea  := decode('9b32757639cc56e0d7badef1cca6366696bb2c4dfdaf7d8bfe59731ea6e6c4ad33f44f8ffa94a979983b26d321525de6', 'hex');
    v_current  bytea;
BEGIN
    IF to_regclass('_sqlx_migrations') IS NULL THEN
        RAISE NOTICE '_sqlx_migrations not found: nothing to fix (fresh database?)';
        RETURN;
    END IF;

    SELECT checksum INTO v_current FROM _sqlx_migrations WHERE version = v_version;

    IF NOT FOUND THEN
        RAISE NOTICE 'migration % not applied yet: nothing to fix', v_version;
    ELSIF v_current = v_new THEN
        RAISE NOTICE 'migration % already has the 0.7 checksum: nothing to fix', v_version;
    ELSIF v_current = v_old THEN
        UPDATE _sqlx_migrations SET checksum = v_new WHERE version = v_version;
        RAISE NOTICE 'migration % checksum updated to 0.7', v_version;
    ELSE
        RAISE EXCEPTION 'migration % has an unknown checksum (%): not touching it', v_version, encode(v_current, 'hex');
    END IF;
END
$$;
```

Save it to a file and run it with `psql`, using the same database and credentials configured for `mosaicod`:

```bash
psql "postgresql://<user>:<password>@<host>:<port>/<database>" -f fix_migration_checksum_0.7.sql
```

The script prints a `NOTICE` describing what it did. If it stops with an `unknown checksum` error, the recorded checksum doesn't match any `mosaicod` release and nothing is changed: don't start `mosaicod` and [open an issue](https://github.com/mosaico-labs/mosaico/issues/new).

### Database credentials

Credentials are no longer part of `MOSAICOD_DB_URL`. Move the user and password to the dedicated [environment variables](env.md#dbms):

```diff
- MOSAICOD_DB_URL=postgresql://postgres:password@localhost:5432/mosaico
+ MOSAICOD_DB_URL=postgresql://localhost:5432/mosaico
+ MOSAICOD_DB_USER=postgres
+ MOSAICOD_DB_PASSWORD=password
```

The password can also be read from a file by setting `MOSAICOD_DB_PASSWORD_FILE` in place of `MOSAICOD_DB_PASSWORD`.

### Server flags

The `--tls`, `--gzip` and `--api-key` options of `mosaicod server` have been removed. Use the corresponding environment variables instead:

| 0.6 | 0.7 |
| :--- | :--- |
| `--tls` | `MOSAICOD_TLS_ENABLED=true` |
| `--gzip` | `MOSAICOD_GZIP_ENABLED=true` |
| `--api-key` | `MOSAICOD_API_KEY_ENABLED=true` |

The `--host` and `--port` options are unchanged. See the [CLI reference](cli.md#mosaicod-server) for details.

### Environment Variables

#### gRPC message size configuration

`MOSAICOD_MAX_GRPC_MESSAGE_SIZE` has been replaced by two independently configurable limits, decoupling the incoming (decode) and outgoing (encode) message size:

```diff
- MOSAICOD_MAX_GRPC_MESSAGE_SIZE=52428800
+ MOSAICOD_GRPC_MAX_DECODE_MESSAGE_SIZE=52428800
+ MOSAICOD_GRPC_TARGET_ENCODE_MESSAGE_SIZE=26214400
```

`MOSAICOD_TARGET_MESSAGE_SIZE` is removed. In 0.6 it was not configurable (always derived as half of `MOSAICOD_MAX_GRPC_MESSAGE_SIZE`); in 0.7 it is replaced by `MOSAICOD_GRPC_TARGET_ENCODE_MESSAGE_SIZE`, which is independently configurable and defaults to `25 MiB`.

The allowed range for the decode limit also widened from `4 MiB`-`128 MiB` to `4 MiB`-`512 MiB`. The corresponding `config.toml` keys are `server.grpc.max_decode_message_size` and `server.grpc.target_encode_message_size`. See the [environment variables reference](env.md#general).

### Actions

#### `info`

The `VERSION` action has been replaced by `INFO`, which, in addition to the version string, reports the server's configured gRPC message size limits:

* `grpc_max_decode_message_size`
* `grpc_max_encode_message_size`
* `grpc_target_encode_message_size`

### Store optimizer

Version 0.7 introduces the [store optimization routine](store_optimizer.md), which rewrites a topic's small chunks into fewer, larger ones. Topics ingested before the upgrade are optimized as well. It is recommended to run it periodically, alongside the [cleanup routine](cleanup.md):

```bash
mosaicod store-optimizer --time-interval 3600
```

### What's new

* **Config file**: `mosaicod` can now be configured through a [`config.toml` file](config.md), as an alternative to environment variables.
* **`mosaicod ps`**: lists the running `server`, `cleanup` and `store-optimizer` instances. See the [CLI reference](cli.md#mosaicod-ps).

</CollapsibleSection>

<CollapsibleSection>

## From 0.7 to 0.8

### Database schema changes

This release changes the database schema. The migrations are applied automatically on the first startup of `mosaicod` 0.8.

### Aggregator statistics

The [aggregators](query.md#aggregators) need per-chunk statistics that `mosaicod` 0.7 didn't record. The migration drops the old statistics and queues every topic for the [store optimizer](store_optimizer.md), which rewrites the data and computes them again. **Until a topic is rewritten, it is not returned by the queries on [ontology](query.md) fields.** Reading its data is not affected.

Run the store optimizer once after the upgrade:

```bash
mosaicod store-optimizer
```

It rewrites the whole store, so it can take a while on large deployments. The previous files are removed by the [cleanup routine](cleanup.md). A topic that fails is retried on the next run.

:::warning
If the store optimizer crashes or is killed abruptly (e.g. out of memory, `kill -9`, host crash), the topic it was rewriting stays locked for 7 days and is not returned by the ontology queries until then. To unlock it, make sure no store optimizer is running and run the following with `psql`, using the same database and credentials configured for `mosaicod`:

```bash
psql "postgresql://<user>:<password>@<host>:<port>/<database>" \
  -c "DELETE FROM topic_optimization_t WHERE start_unix_tstamp IS NOT NULL;"
```

It prints the number of unlocked topics (e.g. `DELETE 1`). Then start `mosaicod store-optimizer` again.

Stopping it with `SIGTERM` or `Ctrl+C` doesn't lock any topic.
:::

### Flight endpoints

#### `list_flights`

`list_flights` can now return sequences one page at a time, and `Criteria.expression` must be a serialized `ListFlightsCmd`. See [Sequence List](retrieval.md#sequence-list) for the request format and pagination.

An empty or raw `"/"` expression is now rejected with `InvalidArgument`, like any expression that is not a valid `ListFlightsCmd`. To keep listing every sequence:

```diff
- flight_info = list_flights("")
+ cmd = ListFlightsCmd(order_by=SEQUENCE_ORDER_CREATED_AT)
+ flight_info = list_flights(cmd.SerializeToString())
```

Upgrade the Python SDK together with the server. Older SDK versions send an empty expression from `MosaicoClient.list_sequences()`, which a 0.8 server rejects.

</CollapsibleSection>

## From 0.9 to 0.10

### Database migrations

`mosaicod` 0.10 no longer applies the database migrations when it starts: run [`mosaicod migrate apply`](cli.md#mosaicod-migrate) instead. While migrations are pending, every other `mosaicod` command exits with code `3`. If the database doesn't match the `mosaicod` version, for example because a newer version migrated it, they exit with code `4`. See [exit codes](cli.md#exit-codes).

Unlike `mosaicod server`, `mosaicod migrate apply` doesn't wait for the database to become reachable, so run it once the database is up.

This release also changes the database schema, and its migrations can't be undone. Upgrade with these steps:

1. Stop every `mosaicod` instance, including `mosaicod api-key` commands. After the migrations, 0.9 refuses to start on the database, so don't run 0.9 and 0.10 against the same database.
2. Back up your database. To go back to 0.9 you need to restore this backup, which also undoes every other database change made after the upgrade. Keys revoked after the upgrade would be valid again, so after a restore, and before letting clients connect, revoke every key with the `mosaicod` 0.9 `api-key revoke` command and create new ones.
3. Run `mosaicod migrate apply` with `mosaicod` 0.10. To review the SQL first, run `mosaicod migrate show`.
4. Start `mosaicod` 0.10.
5. Rotate your API keys, as described in [API keys](#api-keys).

Wherever you start `mosaicod` from a script, a container or a service manager, add a step that runs `mosaicod migrate apply` and finishes before any other `mosaicod` command starts. Run it with exactly the same version as the other commands, and pin that version with an `x.y.z` [image tag](install.md#container-tags): if `mosaicod migrate apply` runs a newer version, the other commands exit with `4` and only a backup can bring the database back.

#### Docker Compose

Add a service that runs `mosaicod migrate apply`, and make every other `mosaicod` service depend on it:

```yaml
services:
  mosaicod-migrate:
    image: ghcr.io/mosaico-labs/mosaicod:0.10.0
    # Add the same `environment` as the other `mosaicod` services.
    command: migrate apply
    depends_on:
      database:
        condition: service_healthy

  mosaicod-server:
    image: ghcr.io/mosaico-labs/mosaicod:0.10.0
    command: server --host 0.0.0.0
    depends_on:
      mosaicod-migrate:
        condition: service_completed_successfully
```

For a complete setup, see the [compose file in the installation guide](install.md#running-with-containers).

`docker compose up -d` runs `mosaicod-migrate` while the 0.9 containers are still running. Stop them first, without removing the volumes, then back up the database:

```bash
docker compose stop mosaicod-server mosaicod-cleanup mosaicod-store-optimizer
```

#### Kubernetes

If you run `mosaicod migrate apply` in an init container or a Job, a rolling update keeps 0.9 pods running against the migrated database. Scale the `mosaicod` deployments to zero, or use the `Recreate` strategy, before you migrate.

### API keys

`mosaicod` 0.10 no longer stores the secret part of API keys. It keeps only a hash of it, which can't be used to authenticate. A migration replaces the secret of every existing key with its hash, so existing valid keys keep working and clients don't need any change.

Rotate your API keys after the upgrade. It is optional but recommended: backups and archived write-ahead logs taken before the upgrade, including the one from step 2 of the upgrade, still contain the secrets, so anyone who can read them can still use the old keys. `mosaicod api-key list` shows every key. For each old key that hasn't expired:

1. Check its permissions and expiration with `mosaicod api-key status <FINGERPRINT>`.
2. Create a new key with the same permissions with `mosaicod api-key create`. If the old key expires, set an expiration with `--expires-at` in RFC 3339 format: for an old key that expires at `2027-01-15 12:30 UTC`, pass `--expires-at 2027-01-15T12:30:00Z`. A key created without an expiration never expires.
3. Switch every client that uses the old key to the new one.
4. Revoke the old key with `mosaicod api-key revoke <FINGERPRINT>`.
