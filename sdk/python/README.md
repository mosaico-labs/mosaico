<p align="center">
  <img src="https://mosaico.dev/ext/logo/light.svg" width="300" alt="Mosaico Logo">
</p>

<p align="center">
  <a href="https://pypi.org/project/mosaicolabs/"><img src="https://img.shields.io/pypi/v/mosaicolabs.svg" alt="PyPI version"></a>
  <a href="https://www.python.org/downloads/"><img src="https://img.shields.io/badge/python-3.11%2B-blue" alt="Python 3.11+"></a>
  <a href="https://www.apache.org/licenses/LICENSE-2.0"><img src="https://img.shields.io/badge/License-Apache_2.0-blue.svg" alt="Apache 2.0 License"></a>
</p>

# Mosaico SDK

The **Mosaico SDK** is the primary Python interface for the **Mosaico Data Platform**, a high-performance system for ingesting, storing, and querying multi-modal robotics data (Physical AI, Robotics, IoT, and Computer Vision).

It treats robotics data as a first-class citizen instead of a bag of generic numbers: sensor streams are validated, typed, time-synchronized, and queryable — down to the physical value level (e.g. *"find every sequence where lateral acceleration exceeded 4 m/s²"*).

Under the Python API, connections, reads and writes run in a native core written in Rust, the same one the Rust crates of the SDK use.

For full documentation, see the [Mosaico Python SDK Documentation](https://docs.mosaico.dev/python-sdk/).

## Key Features

* **Typed Ontology** — [Pydantic](https://docs.pydantic.dev/) models for common sensors (IMU, GPS, Camera, LiDAR, Point Clouds, ...) with an automatically derived [Apache Arrow](https://arrow.apache.org/) schema, and a fluent `.Q` proxy for type-safe queries directly on model fields (`IMU.Q.acceleration.x.gt(9.8)`).
* **High-Performance I/O** — zero-copy Arrow transport, batched streaming, and optional gRPC compression, so datasets far larger than RAM can be pushed and pulled efficiently.
* **Deep Querying** — search across sequence/topic metadata *and* the physical content of sensor streams in a single request, with built-in temporal clustering and cross-sensor correlation.
* **ROS Bridge** — ingest ROS 1 `.bag` and ROS 2 `.mcap`/`.db3` files out of the box, with adapters for common message types and a clean extension path for custom/proprietary ones.
* **ML-Ready** — flatten nested sensor data into [`pandas`](https://pandas.pydata.org/) DataFrames and resample multi-rate sensors onto a uniform time grid for model training.
* **Secure by Default** — TLS, which authenticates the server, and API-key authentication are first-class options on every connection.

## Installation

Install the SDK via `pip`:

```bash
pip install mosaicolabs
```

*Requires Python 3.11 or higher.*

### Infrastructure Prerequisite

Before running any Mosaico service via the SDK, ensure your **Mosaico Infrastructure** is active and running. The easiest way is to follow the [installation guide](https://docs.mosaico.dev/daemon/install/).

```python
from mosaicolabs import MosaicoClient

# Connect to the Mosaico server
with MosaicoClient.connect(host="localhost", port=6726) as client:
    # Simple is-alive check
    print(client.info().version)
```

## Quick Start

### Reading Data

```python
from mosaicolabs import MosaicoClient

with MosaicoClient.connect(host="localhost", port=6726) as client:
    # List available sequences
    sequences = client.list_sequences()
    print(f"Connected! Found sequences: {sequences}")

    # Get a handle for a specific sequence
    if sequences:
        handler = client.sequence_handler(sequences[0])
        print(f"- Topics: {handler.topics}")
        print(f"- Created: {handler.created_timestamp}")
        print(f"- Updated: {handler.updated_timestamps}")
```

### Ingesting Data

```python
from mosaicolabs import MosaicoClient, Message, IMU, Vector3d

with MosaicoClient.connect(host="localhost", port=6726) as client:
    # A `with` block ensures buffers are flushed and the sequence is
    # committed on exit, even if the code inside raises.
    with client.sequence_create(
        sequence_name="demo_run", metadata={"robot": "demo"}
    ) as seq_writer:
        imu_writer = seq_writer.topic_create(
            topic_name="sensors/imu",
            metadata=None,
            ontology_type=IMU,
        )

        imu_writer.push(
            message=Message(
                timestamp_ns=1_700_000_000_000_000_000,
                data=IMU(
                    acceleration=Vector3d(x=0.1, y=0.0, z=9.81),
                    angular_velocity=Vector3d(x=0.0, y=0.0, z=0.0),
                ),
            )
        )
```

### Querying Data

```python
from mosaicolabs import MosaicoClient, QueryOntologyCatalog, IMU

with MosaicoClient.connect(host="localhost", port=6726) as client:
    # Find every sequence where the IMU registered a hard vertical impact
    qresponse = client.query(
        QueryOntologyCatalog().with_expression(IMU.Q.acceleration.z.gt(15.0))
    )

    for item in qresponse:
        print(f"Sequence: {item.sequence.name}")
        print(f"Topics: {[topic.name for topic in item.topics]}")
```

### Command Line

The `mosaico` CLI is installed with the SDK. Set up a connection profile (`mosaico profile add dev`), then move ROS bags and MCAP files in and out of the platform:

```bash
# Inject a ROS bag (MCAP, db3 or legacy .bag) or an MCAP file into a new sequence
mosaico inject ros path/to/your/data.mcap --name my_test_run
mosaico inject mcap path/to/your/data.mcap --name my_test_run

# Extract a sequence back to a ROS bag or an MCAP file
mosaico extract ros my_test_run --rosbag-path ./exports
mosaico extract mcap my_test_run --mcap-path ./exports
```

AI agents can learn how to use the CLI by running `mosaico skills`. To make these instructions always available to an agent such as Claude Code, run `mosaico skills install`.

### Interactive Examples

We provide pre-built examples to help you explore the SDK capabilities. They run through the `mosaico` CLI and connect to the server of your active connection profile, so create a profile first (see [Command Line](#command-line)):

```bash
mosaico profile add dev

# List all available examples
mosaico examples ls

# Run a specific example
mosaico examples ros_injection
```

The older `mosaicolabs.examples` script, with its `--host`/`--port`/`--tls`/`--api-key` options, still works but is deprecated and will be removed in a future release.

**Available Examples:**

  * `ros_injection`: Downloads a sample ROS bag and ingests it. **Run this first**: the ROS and query examples read the data it ingests.
  * `reconstruct_rosbags`: Rebuilds ROS bags from the sequences written by `ros_injection`.
  * `mcap_injection`: Downloads a sample MCAP file and ingests it.
  * `reconstruct_mcaps`: Rebuilds MCAP files from the sequences written by `mcap_injection`.
  * `data_inspection`: Lists the sequences in the catalog and inspects their topics.
  * `query_catalogs`: Advanced querying based on ontology tags and sensor values.
  * `mujoco_vis`: Retrieves a UR robot sequence, plots its joints and replays it in MuJoCo (requires `pip install mujoco`).

## Documentation

| Topic | Description |
| :--- | :--- |
| [Client](https://docs.mosaico.dev/python-sdk/SDK/client/) | Connecting to the platform: TLS, API-key auth, compression. |
| [Ontology](https://docs.mosaico.dev/python-sdk/SDK/ontology/) | Typed data models, custom ontologies, and the `.Q` query proxy. |
| [Data Handling](https://docs.mosaico.dev/python-sdk/SDK/handling/writing/) | Writing and reading sequences and topics. |
| [Query](https://docs.mosaico.dev/python-sdk/SDK/query/) | The full query DSL, temporal windows, and query chaining. |
| [ROS Bridge](https://docs.mosaico.dev/python-sdk/SDK/bridges/ros/) | Ingesting ROS 1/ROS 2 bags and writing custom adapters. |

## Changelog

The release notes of every version are on the [GitHub Releases](https://github.com/mosaico-labs/mosaico/releases) page.

## Contributing

We welcome contributions! Please refer to our [Development Guide](https://github.com/mosaico-labs/mosaico?tab=contributing-ov-file) for instructions on how to set up your environment using **uv**.

## License

This project is licensed under the Apache-2.0 license.
