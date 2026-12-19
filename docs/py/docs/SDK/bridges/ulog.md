---
title: ULog
description: ULog-Mosaico Bridge
---

The **ULog Bridge** converts PX4 ULog (`.ulg`) files to Mosaico sequences and back. `ULogInjector` reads a file with `pyulog` and creates one sequence. `ULogSequenceExtractor` writes a sequence back to a `.ulg` file.

!!! info "API-Keys"
    When the server requires an [API key](../client.md#2-authentication-api-key), the key needs `write` permission for ingestion and at least `read` permission for export.

!!! warning "Supported files"
    The loader accepts PX4 ULog files with the lowercase `.ulg` extension. Any other extension raises `ValueError`. Export requires a sequence ingested with the ULog bridge.

## Architecture

### The Loaders (`ULogLoader` & `MosaicoToULogLoader`)

* **`ULogLoader`** opens a `.ulg` file on first access, resolves its topics and yields their rows as Arrow batches. `pyulog` loads the whole file into memory. The loader makes one pass over the topics, builds one batch at a time and releases a topic's columns when the next topic is requested. The expected peak memory is roughly the file size plus one batch.
* **`MosaicoToULogLoader`** reads a Mosaico sequence and streams Arrow batches in order of their first timestamp. It resolves each topic's adapter from its `_ulog_` metadata. A topic with missing or invalid `_ulog_` metadata is rejected as `MALFORMED_METADATA`, and one whose user metadata cannot be read from the server as `UNREADABLE_METADATA`.

#### Timestamps

The ULog `timestamp` counts microseconds since the vehicle booted. The loader multiplies it by 1,000 and stores it in `timestamp_ns`, preserving that time origin. Each sequence starts near zero. Time-based queries remain valid and use the sequence's own clock, for example to select rows a given number of nanoseconds after boot.

When a GPS topic supplies `time_utc_usec`, the bridge stores `utc_offset_ns` in the sequence's `_ulog_` block. Add it to `timestamp_ns` to get UTC nanoseconds since the Unix epoch. The `time_ref_utc` info record is the configured vehicle time-zone offset and stays in `info`.

Rows with `timestamp == 0` or whose timestamp would overflow a signed 64-bit integer after conversion are dropped and counted. The remaining rows are sorted by timestamp. The ingestion dry run reports the following topic rejection statuses.

| Status | Reason |
| :--- | :--- |
| `NO_VALID_TIMESTAMP` | The topic lacks a top-level `timestamp` field or has no valid rows left. |
| `EMPTY_TOPIC` | The topic has no payload fields after conversion. |
| `UNRESOLVED_ADAPTER` | The schema or adapter could not be resolved. |
| `FILTERED` | The topic was excluded by the topic filter. |

### The Orchestrator (`ULogInjector`)

`ULogInjector` is the Python entry point for ingestion. It takes a `ULogInjectionConfig`.

#### Core Workflow Execution: `run()`

1. Connect to Mosaico and resolve the topics in the file with `ULogLoader`.
2. Create the sequence and attach its `_ulog_` metadata. Create each accepted topic with its own `_ulog_` metadata.
3. Translate each batch with the topic's adapter and write it with `TopicWriter.push_batch`, within `MosaicoClient.max_batch_size_bytes`. Topic errors follow `topics_on_error`.

`run()` returns `COMPLETED` when ingestion finishes, `PARTIAL` if some rows were not written, `CANCELLED` if the user interrupts it, or `DRY_RUN` after a report that requires no server connection. Fatal errors are logged and re-raised.

A write error (e.g. a batch larger than the server's message-size limit, or a batch that cannot be translated) is handled by the topic's error policy (`topics_on_error`). With the default `Raise` policy the injection fails. With `Ignore` only the batch is dropped. With `Finalize` the topic is closed at its first error, so the rest of its rows are lost too. In both cases the injection goes on, then logs each incomplete topic with its number of rows not written, and returns `InjectionStatus.PARTIAL`. A run where no row at all was written, but the topics were created, is `PARTIAL` too: its sequence is kept. The standalone `ulog_injector` command then exits with code `1`.

#### Configuring the Ingestion

`ULogInjectionConfig` shares `host`, `port`, `mosaico_api_key`, `tls_cert_path`, `enable_tls` and `log_level` with the other bridges.

| Field | Default | Description |
| :--- | :--- | :--- |
| `file_path` | required | Path to the `.ulg` file. |
| `sequence_name` | required | Name of the sequence to create. |
| `topics` | `None` | Topic names or glob patterns. A leading `!` excludes matches. Patterns apply in order. With exclusions only, all other topics are kept. |
| `metadata` | `{}` | User metadata for the sequence. |
| `topic_metadata` | `None` | User metadata keyed by exact topic name, for example `/sensor_accel/0`. |
| `topics_on_error` | `TopicLevelErrorPolicy.Raise` | One error policy for all topics or a mapping keyed by exact topic name. |
| `on_error` | `SessionLevelErrorPolicy.Report` | Sequence error policy. Use `Delete` to remove a partial sequence on failure. |
| `serialization_formats` | `None` | Serialization formats for `Unmodeled` topics, keyed by ULog format name, for example `sensor_accel`. |
| `update_if_exists` | `False` | Each file creates a new sequence. Setting this to `True` raises `ValueError` in `run()`. |
| `dry_run` | `False` | Report accepted and rejected topics without connecting to Mosaico. |

#### Practical Example: Programmatic Usage

```python
from pathlib import Path

from mosaicolabs.bridges.ulog import ULogInjectionConfig, ULogInjector

config = ULogInjectionConfig(
    file_path=Path("flight.ulg"),
    sequence_name="flight_01",
    metadata={"vehicle": "px4"},
)
ULogInjector(config).run()
```

### The Adaptation Layer (`ULogBridge` & Adapters)

Each pair of ULog format name and `multi_id` becomes one topic named `/{format}/{multi_id}`, for example `/sensor_accel/0`. If the file subscribes to the same pair again, the loader merges its rows into that topic.

The loader also creates fixed-schema topics for the following ULog records when present.

| Topic | Fields |
| :--- | :--- |
| `/ulog/logging` | `level`, `tag`, `message`. The `tag` is null for `L` records and set for `C` records. The `level` is the raw ULog byte containing the ASCII code for a syslog level, from `'0'` (48) to `'7'` (55). |
| `/ulog/changed_parameters` | `name`, `value_int`, `value_float`. |
| `/ulog/dropouts` | `duration_ms`. |

Dropouts and in-flight parameter changes inherit the last data timestamp read before them, or the header's start timestamp if they precede all data rows. Their `_ulog_` metadata includes `timestamp_estimated`.

`ULogSchemaConverter` preserves the sign and width of numeric types and keeps `bool` as a boolean. The `char` and `char[N]` types become strings, other arrays `T[N]` become fixed-size lists, and nested formats become structs. Padding fields (`_padding*`) are omitted from the payload. The top-level `timestamp` becomes `timestamp_ns`.

#### Extending the Bridge (Custom Adapters)

`ULogBridge` is the registry for typed adapters and ships with no entries. To map a format to a Mosaico ontology, subclass `ULogAdapterBase`, set `__mosaico_ontology_type__`, and register the class with `@register_default_adapter("<format>")`. Implement `translate_batch` to convert a ULog batch to the ontology schema and `to_native_batch` to convert it back for export.

#### Extending the Bridge (Unmodeled Adapters)

A format without a registered adapter uses an `Unmodeled` ontology with the converted ULog schema and the format name as its tag. The generated `UnmodeledAdapter` passes the batches through in both directions. See [Class-Free Queries](../query.md#class-free-queries) for how to query the data.

#### Metadata: Reserved Keys & Custom Fields

!!! info "Internal behavior"
    This section documents implementation detail useful for interpreting or querying ingested metadata, not something you need to configure to use the bridge.

The bridge stores the format and file details needed for export under the reserved `_ulog_` key, in the sequence and in each topic metadata:

* **Sequence (`ULogSequenceMetadata`)**. `start_timestamp_ns`, `info`, `info_types`, `info_multiple`, `info_multiple_types`, `initial_parameters`, `default_parameters`, and `utc_offset_ns` when available. The `ingestion` block contains `source_file`, `file_corruption`, `first_timestamp_ns`, `last_timestamp_ns`, `rows_dropped_zero_ts` and `rows_dropped_overflow_ts`. The time range and counts cover accepted topics.
* **Topic (`ULogSchemaMetadata`)**. `message_name`, `multi_id`, `format_def` (the original `F` format definition, including padding), `nested_formats`, `source_file`, `rows_dropped_zero_ts`, `rows_dropped_overflow_ts`, and `timestamp_estimated` where applicable.

The bridge's `_ulog_` block takes precedence over a user-supplied key of the same name. Other keys belong to the user. ULog metadata values are made safe for the server. Bytes become base64 strings, NaN and infinite values become null, NUL characters are removed from strings, and keys with unsupported characters are renamed with a warning.

!!! tip "Querying these keys"
    `QuerySequence` and `QueryTopic` can filter on `_ulog_` fields with `with_user_metadata()`. For example, `QueryTopic().with_user_metadata("_ulog_.message_name", eq="sensor_accel")` finds topics with that format name. See the [Query Workflow](../query.md).

#### CLI Usage

`mosaico inject ulog` uses the active [connection profile](https://docs.mosaico.dev/cli/profiles) for ingestion. A dry run needs no profile and makes no connection. See the [CLI reference](https://docs.mosaico.dev/cli/commands#ulog) or run `mosaico inject ulog --help` for the full options.

```bash
# Basic Usage
mosaico inject ulog --name flight_01 ./flight.ulg

# Dry Run: report accepted and rejected topics, here only the accelerometers,
# without connecting to the server (no connection profile needed)
mosaico inject ulog --name flight_01 --topics "/sensor_accel/*" --dry-run ./flight.ulg
```

!!! note "Development script"
    `mosaicolabs.ulog_injector` takes `--host`, `--port`, `--api-key` (or `MOSAICO_API_KEY`) and `--tls-cert` for the connection. Run `mosaicolabs.ulog_injector -h` for details.

### The Extractor (`ULogSequenceExtractor`)

`ULogSequenceExtractor` reads a sequence ingested by the ULog bridge and writes `<saving_path>/<sequence_name>/<sequence_name>.ulg`. It takes a `ULogExtractorConfig`.

#### Core Workflow Execution: `run()`

1. Prepare the output directory and connect to Mosaico.
2. Resolve the topics with `MosaicoToULogLoader` and stream their batches through each adapter's `to_native_batch`.
3. Rebuild the file with `ULogFileWriter`. It writes a `.ulg.tmp` file and renames it once writing finishes, so an incomplete export has no final `.ulg` file.

`ULogFileWriter` restores the saved format definitions, including padding, and interleaves rows by timestamp. It writes one sync record per half-second interval containing rows, and writes dropouts and in-flight parameter changes after the data rows with the same timestamp. A full export preserves the valid rows and rebuilds subscriptions and sync records.

#### Configuring the Extraction

`ULogExtractorConfig` uses the shared `ExtractorConfig` settings, including `host`, `port`, `mosaico_api_key`, `tls_cert_path`, `enable_tls` and `log_level`.

| Field | Default | Description |
| :--- | :--- | :--- |
| `saving_path` | required | Parent directory of the sequence's output directory. |
| `sequence_name` | required | Name of the sequence to extract. |
| `topics` | `None` | Topic names or ordered glob patterns, with `!` for exclusions. |
| `start_timestamp_ns` | `None` | Inclusive start, in nanoseconds since vehicle boot. |
| `end_timestamp_ns` | `None` | Exclusive end, in nanoseconds since vehicle boot. |
| `overwrite` | `False` | Replace the sequence's file if it already exists. It is replaced only once the new file is complete: a failed export leaves it untouched. |
| `dry_run` | `False` | Connect and report accepted and rejected topics and whether the output directory exists, without writing or deleting files. |

#### Practical Example: Programmatic Usage

```python
from pathlib import Path

from mosaicolabs.bridges.ulog import ULogExtractorConfig, ULogSequenceExtractor

config = ULogExtractorConfig(
    saving_path=Path("exports"),
    sequence_name="flight_01",
)
ULogSequenceExtractor(config).run()
```

#### CLI Usage

`mosaico extract ulog` uses the active connection profile, including for a dry run. The time bounds use the sequence's boot-relative clock. See the [CLI reference](https://docs.mosaico.dev/cli/commands#ulog-1) or run `mosaico extract ulog --help` for the full options.

```bash
# Basic Usage: writes ./exports/flight_01/flight_01.ulg
mosaico extract ulog --ulog-path ./exports flight_01

# Advanced Usage: only the rows from 1 s to 2 s after the vehicle boot
mosaico extract ulog --start-timestamp-ns 1000000000 --end-timestamp-ns 2000000000 flight_01
```

!!! note "Development script"
    `mosaicolabs.ulog_sequence_extractor` uses `--ulog_path` for the output directory and takes `--host`, `--port`, `--mosaico_api_key`, `--tls_cert_path` and `--enable_tls` for the connection. Run `mosaicolabs.ulog_sequence_extractor -h` for details.

### Known Issues & Limitations

* Ingestion loads the whole file into memory and requires a lowercase `.ulg` extension.
* Rows dropped at ingestion, including rows with timestamp zero, do not appear in the export. Topics rejected at ingestion (see the rejection statuses above) are absent as well.
* Dropout and in-flight parameter change timestamps are estimated from the surrounding data.
* Timestamps count from the vehicle boot, so the same `timestamp_ns` in two sequences does not refer to the same moment. To compare sequences, add each sequence's `utc_offset_ns`, when available.
* The bridge ships with no typed adapters and exports only sequences ingested with the ULog bridge.
* An export interrupted with `Ctrl+C` ends with no new file but exit code `0`.
* A topic that fails to be written is dropped with an error log while the file is still written without it, also with exit code `0`.
