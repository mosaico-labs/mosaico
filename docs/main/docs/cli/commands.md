---
title: Commands
sidebar_position: 1
description: "Reference for every mosaico CLI command: sequence, topic, and extension listings, stats, streaming, ROS, MCAP, LeRobot, and PX4 ULog injection and extraction, the Watchdog's automatic ingestion of a folder, and the SDK examples, with the handler format used to pipe results between them."
---

The `mosaico` command line tool gives you terminal access to the platform catalog: listing and inspecting sequences and topics, and streaming raw message data, without writing any Python.

Install it with

```bash
pip install "mosaicolabs"
```

:::note
The commands below need a connection profile to reach a `mosaicod` instance. If you haven't configured one yet, start with [Connection Profiles](profiles.md), then come back here.
:::


## `mosaico sequence`

### `ls`

Lists sequences matching a search pattern.

```bash
mosaico sequence ls [OPTIONS]
```

| Option | Default | Description |
| :--- | --- | :--- |
| `--locator <PATTERN>` | `*` | Glob-style search pattern on the sequence name. |
| `--created-after <TIMESTAMP>` | | Only sequences created after this epoch-nanosecond timestamp. |
| `--created-before <TIMESTAMP>` | | Only sequences created before this epoch-nanosecond timestamp. |
| `-m`, `--metadata <KEY=VALUE>` | | Filter by user metadata. Repeatable; repeated filters are combined with a logical AND. |
| `--limit <N>` | | Cap the number of results returned. |
| `-l`, `--long` | | Print every field instead of `locator`, `timestamp_ns_min` and `timestamp_ns_max`. `csv` always has these three. |
| `-o`, `--output <FORMAT>`, `--no-header` | | See [Output](#output). |

| Field | Type | Unit | Description |
| :--- | --- | --- | :--- |
| `locator` | str | | Sequence name. |
| `timestamp_ns_min` | int | ns | Timestamp of the first message. |
| `timestamp_ns_max` | int | ns | Timestamp of the last message. |
| `size_bytes` | int | bytes | Size of the stored data. Only with `--long`. |
| `created_ns` | int | ns | Creation time. Only with `--long`. |
| `topics` | list | | Names of the topics. Only with `--long`. |
| `user_metadata` | object | | User metadata, or `null` if it can't be read: a warning on stderr says why. Only with `--long`. |

#### Examples

List every sequence whose name starts with `drive_`:

```bash
mosaico sequence ls --locator "drive_*"
```

Filter on creation time and on two user metadata fields at once:

```bash
mosaico sequence ls --created-after 1704067200000000000 --metadata "vehicle=truck" --metadata "region=eu"
```

Sum the size of every sequence, skipping the header row:

```bash
mosaico sequence ls -l -o tsv | awk -F'\t' 'NR>1 {s+=$4} END {print s}'
```

### `stat`

Prints every field of one or more sequences, one record per line, with the same fields as `sequence ls --long`.

```bash
mosaico sequence stat [-o FORMAT] [--no-header] [HANDLER...]
```

Handlers can be passed as positional arguments or piped in via stdin, as `csv` lines or as `tsv` with a header row; at least one source is required. A sequence that doesn't exist is reported on stderr, and the command exits with `1` after printing the others. See [Output](#output) for the options; `csv` prints the handler triplet.

#### Examples

```bash
mosaico sequence stat "alpha_sequence,1700000000000000000,1700003600000000000"
```

```bash
mosaico sequence ls --locator "alpha_*" | mosaico sequence stat
mosaico sequence ls -o tsv --locator "alpha_*" | mosaico sequence stat -o json
```

### `notification ls`

Lists the notifications of one or more sequences, such as the ones left by a failed ingestion.

```bash
mosaico sequence notification ls [OPTIONS] [SEQUENCE...]
```

| Option | Description |
| --- | --- |
| `-o, --output [table\|csv]` | Force the output format. Defaults to a table in a terminal and CSV when piped. |

Sequences can be passed as positional arguments or piped in via stdin. Piped lines may be handlers, as printed by `sequence ls`: only the name is used. The CSV output is `<locator>,<type>,<created>,<message>`.

### `notification purge`

Deletes all notifications of one or more sequences.

```bash
mosaico sequence notification purge [OPTIONS] [SEQUENCE...]
```

| Option | Description |
| --- | --- |
| `-f, --force` | Skip the confirmation prompt. Required when sequences are read from stdin, since there is no terminal to confirm on. |

#### Examples

```bash
mosaico sequence ls --locator "run_*" | mosaico sequence notification ls
```

```bash
mosaico sequence notification purge run_1 run_2
```

## `mosaico topic`

### `ls`

Lists topics matching a search pattern.

```bash
mosaico topic ls [OPTIONS]
```

| Option | Default | Description |
| :--- | --- | :--- |
| `--locator <PATTERN>` | `*` | Glob-style search pattern on the topic name (e.g. `/camera/front`, `/imu*`). |
| `-m`, `--metadata <KEY=VALUE>` | | Filter by user metadata. Repeatable; repeated filters are combined with a logical AND. |
| `--limit <N>` | | Cap the number of results returned. |
| `-l`, `--long` | | Print every field instead of `locator`, `timestamp_ns_min` and `timestamp_ns_max`. `csv` always has these three. |
| `-o`, `--output <FORMAT>`, `--no-header` | | See [Output](#output). |

| Field | Type | Unit | Description |
| :--- | --- | --- | :--- |
| `locator` | str | | Topic path, as `<sequence>/<topic>`. |
| `timestamp_ns_min` | int | ns | Timestamp of the first message. |
| `timestamp_ns_max` | int | ns | Timestamp of the last message. |
| `size_bytes` | int | bytes | Size of the stored data. Only with `--long`. |
| `created_ns` | int | ns | Creation time. Only with `--long`. |
| `ontology` | str | | Ontology tag of the messages. Only with `--long`. |
| `user_metadata` | object | | User metadata, or `null` if it can't be read: a warning on stderr says why. Only with `--long`. |

The pattern is matched against the topic name only, so **do not prefix it with the sequence name** (`my_sequence/imu*` matches nothing). Topic names always begin with `/`, so the pattern must begin with `/` too: `/camera*` matches `/camera_front` and `/camera/left`, while `camera*` matches nothing.

#### Examples

```bash
mosaico topic ls --locator "/imu/*"
```

### `stat`

Prints every field of one or more topics, one record per line, with the same fields as `topic ls --long`.

```bash
mosaico topic stat [-o FORMAT] [--no-header] [HANDLER...]
```

Same handler resolution, error handling and output options as [`sequence stat`](#stat).

#### Examples

```bash
mosaico topic ls --locator "/camera*" | mosaico topic stat
```

### `mcat`

Streams the raw messages of one or more topics to stdout as JSON Lines, one message per line. Because different topics can follow different ontologies (different fields entirely), this output is JSONL only; there is no tabular or CSV mode here.

```bash
mosaico topic mcat [OPTIONS] [HANDLER...]
```

| Option | Description |
| :--- | :--- |
| `--from-index <N>` | 0-based index of the first message to emit. |
| `--count <N>` | Number of messages to emit. Omit to stream everything from the starting index onward. |

Handlers are read like in [`sequence stat`](#stat): as arguments, or from stdin as `csv` lines or `tsv` with a header row. Each emitted line carries the ontology fields plus `_timestamp` (epoch nanoseconds), `_topic`, and `_ontology`; any binary field is base64-encoded. If you pass several handlers that share the same topic locator but different time ranges, they're merged into a single stream covering the widest range (minimum start, maximum end) before reading begins. A topic that doesn't exist is reported on stderr, and the command exits with code 1 after streaming the others.

#### Examples

Read the first 15 messages of a topic:

```bash
mosaico topic mcat --from-index 0 --count 15 "my_sequence/imu,1700000000000000000,1700003600000000000"
```

Chain a search straight into a read, with either `csv` or `tsv` in between:

```bash
mosaico topic ls --locator "/imu*" | mosaico topic mcat --count 15
mosaico topic ls -o tsv --locator "/imu*" | mosaico topic mcat --count 15
```

Extract a single field with `jq`:

```bash
mosaico topic mcat "my_sequence/imu,1700000000000000000,1700003600000000000" | jq '.x'
```

### `notification ls`

Lists the notifications of one or more topics.

```bash
mosaico topic notification ls [OPTIONS] [SEQUENCE/TOPIC...]
```

Same rules as `sequence notification ls`: topics as positional arguments or piped via stdin (handlers from `topic ls` are accepted), and `-o table|csv`.

### `notification purge`

Deletes all notifications of one or more topics.

```bash
mosaico topic notification purge [OPTIONS] [SEQUENCE/TOPIC...]
```

Asks for confirmation unless `-f, --force` is given; `--force` is required when topics are read from stdin.

#### Examples

```bash
mosaico topic notification ls my_sequence/imu
```

```bash
mosaico topic ls --locator "/imu*" | mosaico topic notification purge -f
```

## `mosaico inject`

Injects a ROS bag, an MCAP file, a LeRobot dataset, or a PX4 ULog file. A ROS bag, an MCAP file, or a ULog file becomes one new sequence. A LeRobot dataset becomes one new sequence per episode. The server is reached through the active connection profile, except with `--dry-run`, which never connects.

### `ros`

Injects a ROS 1 (`.bag`) or ROS 2 (`.mcap` / `.db3`) bag into a new sequence.

```bash
mosaico inject ros --name SEQUENCE_NAME [OPTIONS] BAG_PATH
```

| Option | Default | Description |
| :--- | --- | :--- |
| `-n`, `--name <NAME>` | required | Name of the target sequence. |
| `--ros-distro <DISTRO>` | from the bag | ROS distribution used to parse the messages (e.g. `ros1_noetic`, `ros2_humble`). |
| `-t`, `--topics <PATTERN>` | all topics | Topic filter, glob-style. Prefix with `!` to exclude. Repeatable; patterns are evaluated in order. |
| `--metadata <JSON\|FILE>` | | Sequence metadata, as a JSON object or the path to a JSON file. |
| `--topic-metadata <JSON\|FILE>` | | Mapping of exact topic name to metadata, as a JSON object or the path to a JSON file. |
| `--update-if-exists` | | Append the bag's topics to the sequence if it already exists, instead of failing. |
| `--dry-run` | | Print which topics would be ingested or rejected, without connecting to the server. |
| `-l`, `--log <LEVEL>` | `INFO` | Logging verbosity. |

The bag's file name is added to the sequence metadata under the `rosbag_injection` key, for traceability.

The injection fails if a message is larger than the server's message-size limit.

#### Examples

```bash
mosaico inject ros \
  --name "Test_Run_01" \
  --topics "/camera/front/*" --topics /gps/fix \
  --metadata ./metadata.json \
  --ros-distro ros2_humble \
  ./data.db3
```

### `mcap`

Injects an MCAP file into a new sequence.

```bash
mosaico inject mcap --name SEQUENCE_NAME [OPTIONS] MCAP_PATH
```

Takes the same options as [`inject ros`](#ros), except `--ros-distro`, and filters by MCAP channel name with `-c`, `--channels <PATTERN>` instead of `--topics`. The file name is added to the sequence metadata under the `mcap_injection` key. As with `inject ros`, the injection fails if a message is larger than the server's message-size limit.

#### Examples

```bash
mosaico inject mcap --name "Test_Run_01" --dry-run ./data.mcap
```

### `lerobot`

Injects a LeRobot v3.0 dataset, one sequence per episode. Each episode becomes the sequence `<NAME>_episode_<INDEX>`, with the episode index zero-padded to 6 digits (e.g. `pusht_episode_000042`).

```bash
mosaico inject lerobot [OPTIONS] DATASET_PATH
```

| Option | Default | Description |
| :--- | --- | :--- |
| `-n`, `--name <NAME>` | dataset folder name | Prefix of the sequence names. |
| `-c`, `--column-names <PATTERN>` | all columns | Filter on the image, video and timeseries features of `meta/info.json`, glob-style. Prefix with `!` to exclude. Repeatable; patterns are evaluated in order. |
| `--episodes <INDEX>` | all episodes | Index of an episode to ingest. Repeatable. The other episodes are not checked or ingested. An index that is not in the dataset stops the command before any upload. |
| `--metadata <JSON\|FILE>` | | Metadata attached to every sequence, as a JSON object or the path to a JSON file. |
| `--topic-metadata <JSON\|FILE>` | | Mapping of exact topic name (e.g. `/timeseries`, `/observation/images/front`) to metadata, as a JSON object or the path to a JSON file. |
| `--dry-run` | | Print which columns, topics and sequences would be ingested, the quality flags and which episodes would be skipped, without connecting to the server. |
| `--min-duration-s <SECONDS>` | `1.0` | Flag an episode shorter than this as `short_episode`. A value of `0` never flags. |
| `--placeholder-task-pattern <REGEX>` | a bare number, or `task`, `default`, `test`, `none`, `null` or `todo` with an optional number | Regular expression that a task must fully match to be a placeholder, ignoring case. No task, or an empty one, is always a placeholder. |
| `--black-camera-max <VALUE>` | `0.02` | Flag a camera as `black_camera` when the maximum of every channel is below this value. Channel values are in `[0, 1]`. |
| `--blank-camera-std <VALUE>` | `0.005` | Flag a camera as `blank_camera` when the standard deviation of every channel is below this value. |
| `-l`, `--log <LEVEL>` | `INFO` | Logging verbosity. |

Each image or video feature becomes its own `CompressedImage` topic (e.g. `observation.images.front` becomes `/observation/images/front`), and every other feature goes into a single `/timeseries` topic. A few columns are handled differently:

- `timestamp` gives the time of every message, in nanoseconds from the start of the episode.
- `index`, `frame_index` and `episode_index` are not ingested, and cannot be selected with `--column-names`.
- `task_index` is ingested as a `task` column holding the task text from `meta/tasks.parquet` (e.g. `task_index=0` becomes `task="Pick up a sharpie"`). A dataset that has `task_index` and also a `task` (or `task.*`) feature cannot be opened: exclude one of them with `--column-names`.
- Video features (`dtype: video`, LeRobot's default for cameras) are decoded from the `.mp4` files under `videos/`, and each frame is pushed as a `png` image: Mosaico has no video ontology yet.

Every episode is checked before the first upload (timestamps present, increasing, `1 / fps` apart and starting at `0`, row count matching `meta/episodes`). An episode that fails a check is skipped with a warning, and its sequence is not created. An episode that fails to upload has its partial sequence deleted, and the injection continues with the next episode.

Each sequence carries the episode length, tasks and statistics, and the dataset `meta/info.json`, under the reserved `_lerobot_` metadata key. See the [LeRobot Bridge](https://docs.mosaico.dev/python-sdk/SDK/bridges/lerobot/) page for the full mapping.

Before the first upload, every episode is also assessed for quality: an episode that is too short, has no task or a placeholder task, a black or blank camera, or a frozen signal is flagged, but still ingested. Its flags are stored under the `quality` field of the reserved `_lerobot_` metadata key, and a per-flag count is printed (e.g. `Quality flags: short_episode: 3 episode(s)`), also in dry-run mode. The `--min-duration-s`, `--placeholder-task-pattern`, `--black-camera-max` and `--blank-camera-std` options tune the thresholds; the [Quality Flags](https://docs.mosaico.dev/python-sdk/SDK/bridges/lerobot/#quality-flags) section lists every flag and the default of each threshold.

The command exits with `0` once every episode is ingested, `1` if any episode was skipped or failed (after processing every other episode, and listing the failed ones at the end of the log) or on a fatal error (e.g. the server is unreachable or the dataset cannot be opened), and `130` when interrupted.

#### Examples

```bash
mosaico inject lerobot \
  --name pusht \
  --column-names 'observation.*' --column-names '!observation.images.*' \
  --dry-run \
  ./datasets/pusht
```

### `ulog`

Injects a PX4 ULog file with a lowercase `.ulg` extension into one new sequence.

```bash
mosaico inject ulog --name SEQUENCE_NAME [OPTIONS] ULOG_PATH
```

| Option | Default | Description |
| :--- | --- | :--- |
| `-n`, `--name <NAME>` | required | Name of the target sequence. |
| `-t`, `--topics <PATTERN>` | all topics | Topic filter, glob-style. Prefix with `!` to exclude. Repeatable; patterns are evaluated in order. |
| `--metadata <JSON\|FILE>` | | Sequence metadata, as a JSON object or the path to a JSON file. |
| `--topic-metadata <JSON\|FILE>` | | Mapping of exact topic name to metadata, as a JSON object or the path to a JSON file. |
| `--dry-run` | | Report which topics would be ingested or rejected. No connection profile is required. |
| `-l`, `--log <LEVEL>` | `INFO` | Logging verbosity. |

Each pair of a ULog format and instance ID becomes a topic such as `/sensor_accel/0`. Timestamps are stored in nanoseconds since the vehicle booted. See the [ULog Bridge](https://docs.mosaico.dev/python-sdk/SDK/bridges/ulog/) page for the full mapping and UTC offset.

The command exits with `0` on completion or after a dry run, `1` on a fatal error, and `130` when interrupted.

#### Examples

```bash
mosaico inject ulog --name flight_01 --topics '/sensor_accel/*' --dry-run ./flight_01.ulg
```

## `mosaico extract`

Extracts one sequence as a ROS bag, an MCAP file, or a PX4 ULog file. It can also export a set of sequences as a LeRobot dataset. The server is reached through the active connection profile.

### `ros`

Extracts a sequence and encodes it as a ROS 1 or ROS 2 bag, written under `<ROSBAG_PATH>/<SEQUENCE_NAME>`.

```bash
mosaico extract ros [OPTIONS] SEQUENCE_NAME
```

| Option | Default | Description |
| :--- | --- | :--- |
| `--rosbag-path <PATH>` | `.` | Directory where to save the bag. |
| `--ros-distro <DISTRO>` | `ROS2_JAZZY` | Target ROS distribution (e.g. `ROS1_NOETIC`, `ROS2_HUMBLE`). |
| `--storage-plugin <MCAP\|SQLITE3>` | `MCAP` | Storage plugin used for ROS 2 bags. |
| `-t`, `--topics <PATTERN>` | all topics | Topic filter, glob-style. Prefix with `!` to exclude. Repeatable; patterns are evaluated in order. |
| `--start-timestamp-ns <TIMESTAMP>` | | Inclusive lower bound (epoch ns) of the extracted window. |
| `--end-timestamp-ns <TIMESTAMP>` | | Exclusive upper bound (epoch ns) of the extracted window. |
| `--overwrite` | | Delete and recreate the output path if it already exists. |
| `--dry-run` | | Print which topics would be extracted or rejected, without writing anything. |
| `-l`, `--log <LEVEL>` | `INFO` | Logging verbosity. |

#### Examples

```bash
mosaico extract ros \
  --rosbag-path ./exports \
  --ros-distro ROS2_HUMBLE \
  --topics "/cam/*" --topics "!/cam/debug*" \
  on_track_experiment
```

### `mcap`

Extracts a sequence and rebuilds it as an MCAP file at `<MCAP_PATH>/<SEQUENCE_NAME>/<SEQUENCE_NAME>.mcap`.

```bash
mosaico extract mcap [OPTIONS] SEQUENCE_NAME
```

Takes `--mcap-path <PATH>` (default `.`) for the output directory, plus the same `--topics`, `--start-timestamp-ns`, `--end-timestamp-ns`, `--overwrite`, `--dry-run` and `--log` options as [`extract ros`](#ros-1).

#### Examples

```bash
mosaico extract mcap --mcap-path ./exports --dry-run on_track_experiment
```

### `lerobot`

Extracts sequences ingested with [`inject lerobot`](#lerobot) and writes them as a LeRobot v3.0 dataset under `<SAVING_PATH>/<NAME>`. Each sequence becomes one episode, in the order given.

```bash
mosaico extract lerobot [OPTIONS] SEQUENCE_NAME...
```

| Option | Default | Description |
| :--- | --- | :--- |
| `--saving-path <PATH>` | `.` | Directory where to save the dataset. |
| `-n`, `--name <NAME>` | `LeRobotDataset` | Name of the dataset folder created under the saving path. |
| `--overwrite` | | Replace the dataset folder if it already exists. The folder must be empty or hold a LeRobot dataset, and is replaced only once the new dataset is complete: a failed extraction leaves it untouched. |
| `--chunks-size <N>` | `1000` | Maximum number of data or video files of each `chunk-XXX` folder. |
| `--data-files-size-in-mb <MB>` | `100` | Size, in MB, beyond which a new data file is started. The limit is approximate: a data file can end up slightly larger. |
| `--video-files-size-in-mb <MB>` | `200` | Size, in MB, beyond which a new video file is started. The limit is approximate: a video file can end up slightly larger. |
| `-l`, `--log <LEVEL>` | `INFO` | Logging verbosity. |

A sequence that does not exist, was not ingested with `inject lerobot`, or cannot be merged with the previous ones is skipped with a warning, and the dataset is written with the remaining episodes. The command exits with code `1` if any sequence is skipped or the extraction fails.

Video features are exported as `.mp4` files under `videos/`. Their frames are encoded again with the codec and encoder settings of the source `meta/info.json`, or LeRobot's defaults where it has none, so they can differ slightly from those of the source video. The exported videos have no audio.

#### Examples

```bash
mosaico extract lerobot \
  --saving-path ./exports \
  --name pusht \
  pusht_episode_000000 pusht_episode_000001
```

### `ulog`

Extracts a sequence ingested with [`inject ulog`](#ulog) and writes it as a PX4 ULog file at `<ULOG_PATH>/<SEQUENCE_NAME>/<SEQUENCE_NAME>.ulg`.

```bash
mosaico extract ulog [OPTIONS] SEQUENCE_NAME
```

| Option | Default | Description |
| :--- | --- | :--- |
| `--ulog-path <PATH>` | `.` | Directory where to save the ULog file. |
| `-t`, `--topics <PATTERN>` | all topics | Topic filter, glob-style. Prefix with `!` to exclude. Repeatable; patterns are evaluated in order. |
| `--start-timestamp-ns <TIMESTAMP>` | | Inclusive lower bound in nanoseconds since the vehicle booted. |
| `--end-timestamp-ns <TIMESTAMP>` | | Exclusive upper bound in nanoseconds since the vehicle booted. |
| `--overwrite` | | Replace the ULog file if it already exists. It is replaced only once the new file is complete: a failed export leaves it untouched. |
| `--dry-run` | | Connect to the server and report which topics would be extracted or rejected, without changing the output path. |
| `-l`, `--log <LEVEL>` | `INFO` | Logging verbosity. |

Topics without valid `_ulog_` metadata are rejected. The output file is written under a temporary name and renamed on completion. See the [ULog Bridge](https://docs.mosaico.dev/python-sdk/SDK/bridges/ulog/) page for details.

The command exits with `0` on completion or after a dry run and `1` on errors such as a missing sequence or an existing output directory without `--overwrite`. An interrupted export, or one that dropped a topic after a write error, also exits with `0`.

#### Examples

```bash
mosaico extract ulog \
  --ulog-path ./exports \
  --start-timestamp-ns 1000000000 --end-timestamp-ns 3000000000 \
  flight_01
```

:::note
In a shell like zsh, `!` triggers history expansion, so quote exclusion patterns (`"!/cam/debug*"`).
:::

## `mosaico watchdog`

### `monitor`

Watches a folder, subfolders included, and injects every new `.mcap`, `.bag` and `.db3` file as a new sequence, choosing the ROS or the MCAP bridge for each file. The server is reached through the active connection profile. See [Automatic Ingestion with the Watchdog](../learn/watchdog.mdx) for an overview and typical use cases.

```bash
mosaico watchdog monitor [OPTIONS] FOLDER
```

| Option | Default | Description |
| :--- | --- | :--- |
| `--mode <MODE>` | `single-pass` | `single-pass` scans the folder once and exits, `daemon` keeps scanning it until stopped with Ctrl-C. |
| `--polling-interval <SECONDS>` | `5.0` | Seconds between the start of two scans. Daemon mode only. |
| `--glob-pattern <PATTERN>` | all supported files | Only inject the files matching this glob pattern, at any depth (e.g. `run_*/*.mcap`). |
| `--min-file-age <SECONDS>` | `30.0` | Skip the files modified less than this many seconds ago, since they may still be written. They are picked up at a later scan. |
| `--on-error <POLICY>` | `quarantine` | What to do when the injection of a file fails: `quarantine` skips the file, `retry` tries it again up to `--retry-number` times and then quarantines it, `raise` stops the watchdog. |
| `--retry-number <N>` | `2` | How many times a failed file is tried again, with `--on-error retry`. |
| `--max-queue-size <N>` | `100` | Maximum number of files waiting to be injected. Daemon mode only. |
| `-l`, `--log <LEVEL>` | `INFO` | Logging verbosity. |

Each sequence is named after the path of its file inside the folder, e.g. `run_01/drive.mcap` becomes `run_01-drive__mcap`. The files injected are listed in `.already_loaded.txt` and the quarantined ones in `.quarantine_file.txt`, both inside the folder, so the folder must be writable. A file listed in either is never injected again: remove its line from `.quarantine_file.txt` to try it again.

The command exits with `0` once the pass ends, `1` on a fatal error (e.g. a state file cannot be read, or an injection fails with `--on-error raise`), and `130` when interrupted. A quarantined file does not change the exit code.

#### Examples

```bash
mosaico watchdog monitor /data/recordings
mosaico --profile robot watchdog monitor --mode daemon --glob-pattern "*.mcap" /robot/logs
```

:::note
The `mosaicolabs.watchdog` script still works: it takes the same options, but reaches the server through its `--host`, `--port`, `--api-key`, `--tls-cert` and `--enable-tls` options instead of a profile.
:::

## `mosaico examples`

Runs the official SDK examples: small runnable programs for trying out the base features of Mosaico, such as ingesting a sample recording, querying the catalog and reading data back, against a quick-start Mosaico instance. The server is reached through the active connection profile.

### `ls`

Lists the available examples.

```bash
mosaico examples ls [-o FORMAT] [--no-header]
```

See [Output](#output) for the options.

| Field | Type | Description |
| :--- | --- | :--- |
| `name` | str | Example name, used as `mosaico examples <name>`. |
| `description` | str | What the example does. |

### `<EXAMPLE>`

Runs one example, e.g. `ros_injection`, `data_inspection` or `mujoco_vis`.

```bash
mosaico examples <EXAMPLE> [--log <LEVEL>]
```

| Option | Default | Description |
| :--- | --- | :--- |
| `-l`, `--log <LEVEL>` | `INFO` | Logging verbosity. |

The examples don't support a custom CA certificate yet, so a profile's certificate path is ignored.

#### Examples

```bash
mosaico examples ros_injection
mosaico --profile staging examples query_catalogs --log DEBUG
```

:::note
The `mosaicolabs.examples` script, which took `--host`, `--port`, `--tls` and `--api-key` options, is deprecated and will be removed in a future release.
:::

## `mosaico extension`

### `ls`

Lists every extension currently discoverable on `$PATH`, i.e. every executable named `mosaico-<name>`.

```bash
mosaico extension ls [-o FORMAT] [--no-header]
```

See [Output](#output) for the options.

| Field | Type | Description |
| :--- | --- | :--- |
| `name` | str | Extension name, used as `mosaico <name>`. |
| `binary` | str | Name of the executable. |
| `path` | str | Absolute path of the executable. |

If nothing is found, the command prints a hint on stderr. Extensions are third-party subcommands, see [Extending the CLI](extending.md) for how they're built and dispatched.

## `mosaico skills`

Instructions that teach an AI agent, such as Claude Code or Codex, how to use this CLI. They come with the CLI, so they always describe the installed version. An agent with a terminal finds them by itself through `mosaico --help`. To have them always available, install them as an [agent skill](https://agentskills.io).

```bash
mosaico skills [GUIDE]
```

Without a guide, it prints the main instructions, in Markdown. They tell the agent which guide to read for each task:

| Guide | Content |
| :--- | :--- |
| `profiles` | Profiles, TLS, API keys and connection errors. |
| `queries` | Finding sequences and topics, and reading their messages. |
| `ingestion` | Injecting recordings, and extracting them to files. |

### `install`

Copies the skill to the folder where an agent looks for it.

```bash
mosaico skills install [OPTIONS]
```

| Option | Default | Description |
| :--- | --- | :--- |
| `--agent <AGENT>` | `claude` | `claude`, `codex`, `copilot`, `cursor`, `gemini`, or `all` for every one of them. |
| `--scope <SCOPE>` | `user` | `user` installs the skill in your home folder, for every project. `project` installs it in the current project: the root of the Git repository, or the current folder outside a repository. |
| `-y`, `--yes` | | Replace an installed skill without asking. |

| Agent | Folder, in your home or in the project |
| :--- | :--- |
| `claude` | `.claude/skills/mosaico` |
| `codex`, `copilot`, `cursor`, `gemini` | `.agents/skills/mosaico`, which all of them read |

Run it again after you update the CLI, or to repair the skill:

- If the installed skill comes from another version of the CLI, the command shows the two versions and asks before it replaces the skill.
- If you changed the skill by hand, the command says so and asks. Your copy is kept next to the new one, in a folder called `mosaico.bak`, where its `SKILL.md` is renamed to `SKILL.md.bak` so that agents don't load it. If `mosaico.bak` already exists, the command fails without changing anything: move it or delete it first.

The command exits with `0` when the skill is installed or already up to date, `1` on an error, and `2` when it needs a confirmation but there is no terminal to ask on. In this case nothing is replaced: run it again with `--yes`.

When an installed skill comes from another version of the CLI, every command prints a one-line warning on stderr, with the command that updates the skill. Set `MOSAICO_NO_SKILL_CHECK` to any value to turn the warning off.

#### Examples

```bash
mosaico skills queries
mosaico skills install
mosaico skills install --agent all --scope project
```

## Output

The commands that print records share the same options:

| Option | Default | Description |
| :--- | --- | :--- |
| `-o`, `--output <FORMAT>` | inferred | `table`, `tsv`, `json`, `jsonl` or `csv`. Defaults to `table` on a terminal and `csv` when the output is redirected. |
| `--no-header` | | Omit the header row of `table` and `tsv`. |

- `table` is for reading in a terminal: column headers are the field names in uppercase, times and sizes are human-readable (`2026-11-30T10:02:11.123Z`, `12.3 MiB`, `about 2 days ago` for the creation time), and `ls` prints a `Showing N ...` line above the table. On a terminal, long values such as `topics` and `user_metadata` are cut with `...` to fit its width; identifiers are never cut.
- `tsv` prints one record per line, with a header row of field names. Tabs, newlines and backslashes inside a value are written as `\t`, `\n` and `\\`, lists are comma-separated, and objects are compact JSON.
- `json` prints a single JSON array of records, and `jsonl` one JSON record per line.
- `csv` prints the values without a header row (see [Piping](#piping)).

Field names are the same in every format, and each command lists its fields in its `--help` and on this page. Sizes are in bytes and times in nanoseconds since the Unix epoch (UTC), except in `table`.

Only data goes to stdout: messages, hints and progress go to stderr. With no results, `table` prints nothing, `tsv` only its header and `json` an empty array.

An unexpected error, such as a server that cannot be reached, is printed on one line with its cause, and the command exits with `1`. Set `MOSAICO_DEBUG` to any value to get the full traceback instead.

## Piping

Most commands exchange CSV-formatted lines rather than raw arguments in the form of:

```
<locator>,<timestamp_ns_min>,<timestamp_ns_max>
```

- `<locator>` is a sequence name (e.g. `my_sequence`) or a topic path within a sequence (e.g. `my_sequence/imu/acceleration`); 
- the two timestamps are the time range, in epoch nanoseconds. Both bounds are inclusive: they are the timestamps of the first and last message, so `topic mcat` emits the message at `<timestamp_ns_max>` too. A bound can be left empty, but the commas are required: `my_sequence/imu,,` is the whole topic.

This is exactly what `sequence ls`, `topic ls` and `stat` print in their CSV output, and exactly what `sequence stat`, `topic stat`, and `topic mcat` accept, so the typical flow is to pipe a listing straight into a follow-up command:

```bash
mosaico topic ls --locator "/camera*" | mosaico topic mcat --count 100
```

Attached to a terminal, every command that prints records renders a table. Piped into a file or another program, it switches to plain CSV, one record per line, so results can be fed straight into another command or into tools like `grep` or `awk`. `stat` and `mcat` also read the `tsv` output, which has a header row: `mosaico topic ls -o tsv | mosaico topic mcat`. See [Output](#output) for every format.

Chaining a search into a read this way turns each stage of the pipeline into a plain Unix filter: `topic ls` narrows the catalog down to a set of handlers by locator, `topic mcat` turns each handler into a stream of JSON messages, and a tool like `jq` reaches into those messages to pull out a single field. None of the three stages needs to know anything about the others beyond the line format they agree on, CSV handlers in, JSONL messages out.

For example, to read the X-axis linear acceleration reported by every `imu` topic across the catalog:

```bash
mosaico topic ls --locator "/imu*" | mosaico topic mcat | jq '.acceleration.x'
```

`topic ls` resolves the `/imu` pattern to one handler per matching topic, across every sequence, and prints them as CSV; `topic mcat` reads that CSV from stdin and streams every message from those topics as JSON Lines; `jq '.acceleration.x'` then picks out just the `x` component of the `acceleration` vector from each line. Narrow the search (e.g. with `--metadata` or `--limit`) or add `--count` to `mcat` to work on a smaller slice first.
