---
title: The Writing Workflow
description: Data Writers.
---

The **Writing Workflow** in Mosaico is designed for high-throughput data ingestion, ensuring that your application remains responsive even when streaming high-bandwidth sensor data like 4K video or high-frequency IMU telemetry.

!!! info "API-Keys"
    When the client connects with an [API-Key](../client.md#2-authentication-api-key), the writing workflow is allowed only if the key has the `write` permission.


## `SequenceWriter`
??? question "API Reference"
    [`mosaicolabs.handlers.SequenceWriter`][mosaicolabs.handlers.SequenceWriter].

The `SequenceWriter` acts as the central controller for a recording session. It manages the high-level lifecycle of the data on the server and serves as the factory for individual sensor streams. 

Spawning a new sequence writer is done via the [`MosaicoClient.sequence_create()`][mosaicolabs.comm.MosaicoClient.sequence_create] factory method. The sequence name and the metadata are checked when the method is called, and an invalid one raises an [`InvalidArgumentError`][mosaicolabs.errors.InvalidArgumentError]. The sequence is created on the server when the `with` block starts: if a sequence with the same name already exists, an [`AlreadyExistsError`][mosaicolabs.errors.AlreadyExistsError] is raised.

**Key Roles:**

* **Lifecycle Management**: It handles the lifecycle of a new sequence resource and related writing Session, ensuring that it is either successfully committed as immutable data. In the event of a failure, the sequence and the written data are handled according to the configured [`SessionLevelErrorPolicy`][mosaicolabs.enum.SessionLevelErrorPolicy].
* **Context Safety**: The `SequenceWriter` must be used within a Python `with` block. When the block ends, the writer sends the data that its topics still buffer and finalizes the topics and the session. If the block raises, the session is handled according to the configured `SessionLevelErrorPolicy`: `Report` sends the buffered data before it finalizes the session, `Delete` deletes the session and the sequence. After a Ctrl+C, the data not sent yet is dropped. If the server cannot be reached when the block ends, for example because it is restarting, the writer keeps trying to close the session for about 30 seconds, except after a Ctrl+C. If it still cannot, it raises a [`ConnectError`][mosaicolabs.errors.ConnectError], or only logs the failure if the block had already raised.

```python
from mosaicolabs import MosaicoClient, SessionLevelErrorPolicy, TopicLevelErrorPolicy

# Open the connection with the Mosaico Client
with MosaicoClient.connect("localhost", 6726) as client:
    # Start the Sequence Orchestrator
    with client.sequence_create(
        sequence_name="mission_log_042", 
        # Custom metadata for this data sequence.
        metadata={"vehicle_id": "veh_sim_042", "driver_id": "drv_sim_017"}, # (1)!
        on_error = SessionLevelErrorPolicy.Delete
        ) as seq_writer:

        # `seq_writer` is the writing handler of the new 'mission_log_042' sequence
        # Data will be uploaded by spawning topic writers that will manage
        # the actual data stream push... See below.

```

1. Metadata can be arbitrarily nested (e.g. `{"vehicle": {"software_stack": {"planning": "plan-4.1.7"}}}`) and every field is queryable via the [`Query` mechanism](../query.md), including nested ones: `QuerySequence().with_user_metadata("vehicle.software_stack.planning", eq="plan-4.1.7")`

### Sequence-Level Error Handling
??? question "API Reference"
    [`mosaicolabs.enum.SessionLevelErrorPolicy`][mosaicolabs.enum.SessionLevelErrorPolicy].

Configured when instantiating a new [`SequenceWriter`][mosaicolabs.handlers.SequenceWriter] via the `on_error` parameter, these policies dictate how the server handles a sequence if an unhandled exception bubbles up to the `SequenceWriter` context manager. By default, this policy is set to [`SessionLevelErrorPolicy.Report`][mosaicolabs.enum.SessionLevelErrorPolicy.Report], which means an error notification is sent to the server, allowing the platform to flag the sequence as failed while retaining whatever records were successfully transmitted before the error occurred. Alternatively, the [`SessionLevelErrorPolicy.Delete`][mosaicolabs.enum.SessionLevelErrorPolicy.Delete] policy will signal the server to physically remove the incomplete sequence and its associated topic directories, if any errors occurred.

!!! info "Error Handling and API-Key"
    When the client connects with an [API-Key](../client.md#2-authentication-api-key), the [`SessionLevelErrorPolicy.Delete`][mosaicolabs.enum.SessionLevelErrorPolicy.Delete] policy is successfully executed by the server only if the API-Key has the `delete` permission. If this is not the case, the server will raise an error and the current writing Session will remain in an unlocked state.


An example schematic rationale for deciding between the two policies can be:

| Scenario | Recommended Policy | Rationale |
| --- | --- | --- |
| **Edge/Field Tests** | `SessionLevelErrorPolicy.Report` | Forensic value: "Partial data is better than no data" for crash analysis. |
| **Automated CI/CD** | `SessionLevelErrorPolicy.Delete` | Platform hygiene: Prevents cluttering the catalog with junk data from failed runs. |
| **Ground Truth Generation** | `SessionLevelErrorPolicy.Delete` | Integrity: Ensures only 100% verified, complete sequences enter the database. |

## `TopicWriter`
??? question "API Reference"
    [`mosaicolabs.handlers.TopicWriter`][mosaicolabs.handlers.TopicWriter].

Once a topic is created via [`SequenceWriter.topic_create`][mosaicolabs.handlers.SequenceWriter.topic_create], a `TopicWriter` is spawned to handle the actual transmission of data for that specific stream. It abstracts the underlying networking protocols, allowing you to simply "push" Python objects while it handles the heavy lifting.

A topic name can be created only once: a second `topic_create` with the same name, in the same session or in an earlier one, raises an [`AlreadyExistsError`][mosaicolabs.errors.AlreadyExistsError]. Like the other errors of `topic_create`, if your code does not catch it, it reaches the `with` block of the session, where the [Sequence-Level Error Policy](#sequence-level-error-handling) applies. A writer already created can be retrieved by name with [`SequenceWriter.topic_writer()`][mosaicolabs.handlers.SequenceWriter.topic_writer].

**Key Roles:**

* **Smart Buffering**: Instead of sending every single message over the network—which would be highly inefficient—the `TopicWriter` accumulates records in a memory buffer, then encodes and sends them in the background while your code keeps pushing.
* **Automated Flushing**: By default, the writer sends the buffered records to the server before they reach [`MosaicoClient.max_batch_size_bytes`][mosaicolabs.comm.MosaicoClient.max_batch_size_bytes], a limit derived from the message-size limit that the server reports at connection time. [`TopicWriter.set_flush_policy()`][mosaicolabs.handlers.TopicWriter.set_flush_policy] sets other limits, checked when the policy is set and at each push: a size in bytes (`max_bytes`), a number of records (`max_rows`) or an age in seconds (`max_age`). [`TopicWriter.flush()`][mosaicolabs.handlers.TopicWriter.flush] sends what the writer holds at once.

!!! warning "Oversized Records"
    If a single record alone is larger than [`MosaicoClient.max_batch_size_bytes`][mosaicolabs.comm.MosaicoClient.max_batch_size_bytes], it cannot be split any further: it is dropped, and counted by [`TopicWriter.dropped_record_count`][mosaicolabs.handlers.TopicWriter.dropped_record_count]. Given to [`push()`][mosaicolabs.handlers.TopicWriter.push], such a record also raises an [`InvalidArgumentError`][mosaicolabs.errors.InvalidArgumentError] (also a `ValueError`), handled like the other errors of the topic by its [`TopicLevelErrorPolicy`][mosaicolabs.enum.TopicLevelErrorPolicy]: under `Raise`, the default, it fails the upload unless your code catches it, `Ignore` keeps the writer accepting the next records, and `Finalize` closes the topic and drops the records that the writer still buffers. The error can be inspected through [`TopicWriter.status`][mosaicolabs.handlers.TopicWriter.status] and [`TopicWriter.last_error`][mosaicolabs.handlers.TopicWriter.last_error]. A row of [`push_batch()`][mosaicolabs.handlers.TopicWriter.push_batch] that is too large, or a record found too large later, while a batch is encoded in the background, is dropped without an error and reported to the server as a topic notification, so the count can grow after a call has returned. When the topic closes, a warning with the number of dropped records is logged.

!!! warning "Timestamp Ordering"
    The `timestamp_ns` of the records written to a topic must be non-decreasing, across both [`push()`][mosaicolabs.handlers.TopicWriter.push] and [`push_batch()`][mosaicolabs.handlers.TopicWriter.push_batch]: a record may share the timestamp of the previous one, but a lower timestamp raises an [`InvalidArgumentError`][mosaicolabs.errors.InvalidArgumentError] (also a `ValueError`), handled according to the topic's [`TopicLevelErrorPolicy`][mosaicolabs.enum.TopicLevelErrorPolicy]. Records with equal timestamps have no guaranteed relative order once stored.

```python
# Continues from the code above...

    # with client.sequence_create(...) as seq_writer:
        # Create individual Topic Writers
        imu_writer = seq_writer.topic_create(
            topic_name="sensors/imu", # The univocal topic name
            metadata={ # The topic/sensor custom metadata
                "vendor": "inertix-dynamics",
                "model": "ixd-f100",
                "firmware_version": "1.2.0",
                "serial_number": "IMUF-9A31D72X",
                "calibrated":"false",
            },
            on_error=TopicLevelErrorPolicy.Raise, # Raises an exception if an error occurs
            ontology_type=IMU, # The ontology type stored in this topic
        )

        # Another individual topic writer for the GPS device
        gps_writer = seq_writer.topic_create(
            topic_name="sensors/gps", # The univocal topic name
            metadata={ # The topic/sensor custom metadata
                "role": "primary_gps",
                "vendor": "satnavics",
                "model": "snx-g500",
                "firmware_version": "3.2.0",
                "serial_number": "GPS-7C1F4A9B",            
                "interface": { # (1)!
                    "type": "UART",
                    "baudrate": 115200,
                    "protocol": "NMEA",
                },
            }, # The topic/sensor custom metadata
            on_error=TopicLevelErrorPolicy.Ignore, # Ignore errors in this topic
            ontology_type=GPS, # The ontology type stored in this topic
        )

        # Suppose we have a stream of IMU data, e.g. from a file
        # Push data in a controlled context - The SDK handles batching and background I/O
        for imu_data in imu_data_stream:
            with imu_writer: # Protect the execution
                imu_data = process_imu(imu_data) # This code may raise an exception: will re-raise
                imu_writer.push(
                    message=Message(
                        timestamp_ns=imu_data.timestamp_ns, 
                        data=imu_data,
                    )
                )

        for gps_data in gps_data_stream:
            with gps_writer: # Protect the execution
                gps_data = process_gps(gps_data) # This code may raise an exception: will be ignored
                gps_writer.push(
                    message=Message(
                        timestamp_ns=gps_data.timestamp_ns, 
                        data=gps_data,
                    )
                )

# Exiting the block automatically flushes all topic buffers and finalizes the sequence on the server 
```

1. The metadata fields will be queryable via the [`Query` mechanism](../query.md). The mechanism allows creating query expressions like: `QueryTopic().with_user_metadata("interface.type", eq="UART")`.
    API Reference:
    * [`mosaicolabs.models.platform.Topic`][mosaicolabs.models.platform.Topic]
    * [`mosaicolabs.query.builders.QueryTopic`][mosaicolabs.query.builders.QueryTopic].

### Columnar Writing

Besides pushing one message at a time, a `TopicWriter` takes whole Arrow data, without building one Python object per record:

* [`push_batch(timestamp_ns, data)`][mosaicolabs.handlers.TopicWriter.push_batch] writes a `pyarrow.RecordBatch` with the fields of the ontology as columns, and the timestamps of its rows as a separate array. A batch larger than the server's message-size limit is split automatically.
* [`push_stream(stream)`][mosaicolabs.handlers.TopicWriter.push_stream] writes a whole Arrow stream, batch by batch, whose batches already have `timestamp_ns` as their first column: for example the [`TopicBatchStreamer`](reading.md#topicbatchstreamer-columnar-access) of a topic read, which copies a topic without decoding its messages.

```python
# Continues from the code above...

    # with client.sequence_create(...) as seq_writer:
        source = client.topic_handler("mission_log_041", "/sensors/imu", ontology_type=IMU)
        copy_writer = seq_writer.topic_create(
            topic_name="sensors/imu_copy",
            metadata={"copied_from": "mission_log_041"},
            ontology_type=IMU,
        )
        copy_writer.push_stream(source.get_batch_streamer())
```

A topic can also be closed before its session ends with [`TopicWriter.finalize()`][mosaicolabs.handlers.TopicWriter.finalize], which sends what the writer holds; afterwards [`TopicWriter.is_active`][mosaicolabs.handlers.TopicWriter.is_active] is `False`, and a push raises a [`StreamClosedError`][mosaicolabs.errors.StreamClosedError].


### Topic-Level Error Handling

By default, the `SequenceWriter` context manager cannot natively distinguish which specific topic failed during custom processing or data pushing. An unhandled exception in one stream will bubble up and trigger the global **Sequence-Level Error Policy**, potentially aborting the entire upload. To prevent this, the SDK introduces native **Topic-Level Error Policies**, which automate the "Defensive Ingestion" pattern directly within the `TopicWriter`. This pattern is highly recommended, in particular for complex ingestion pipelines (see for example the [interleaved ingestion how-to](https://docs.mosaico.dev/learn/writing_interleaved_topics)).

!!! note
    The error handling is only possible inside the `TopicWriter` context manager, i.e. by wrapping the processing and pushing code inside a `with topic_writer:` block.

When creating a topic via the `SequenceWriter.topic_create` function, users can specify a [`TopicLevelErrorPolicy`][mosaicolabs.enum.TopicLevelErrorPolicy] that isolates failures to that specific data "lane". This ensures that a single malformed message or transformation error does not compromise the high-level sequence. By defining these behaviors at the configuration level, the user can eliminate the need for boilerplate error-handling code around every topic writer context. The `TopicLevelErrorPolicy` can be set to:

* `TopicLevelErrorPolicy.Raise`: (Default) Raises an exception if an error occurs; this returns the error handling to the `SequenceWriter.on_error` policy.
* `TopicLevelErrorPolicy.Ignore`: Reports the error to the server and continues the ingestion process.
* `TopicLevelErrorPolicy.Finalize`: Sends the records that the writer still buffers, reports the error to the server and finalizes the topic, but does not interrupt the ingestion process.

## `SequenceUpdater`
??? question "API Reference"
    [`mosaicolabs.handlers.SequenceUpdater`][mosaicolabs.handlers.SequenceUpdater].

The `SequenceUpdater` is used to update an existing sequence on the server. Updating a sequence means adding new topics only, by opening a new writing Session. The `SequenceUpdater` cannot be used to update the metadata of a sequence or its existing topics.

Spawning a new sequence updater is done via the [`SequenceHandler.update()`][mosaicolabs.handlers.SequenceHandler.update] factory method.

**Key Roles:**

* **Lifecycle Management**: It handles the lifecycle of a new writing Session on an existing sequence and ensures that it is either successfully committed as immutable data or, in the event of a failure, cleaned up according to the configured [`SessionLevelErrorPolicy`][mosaicolabs.enum.SessionLevelErrorPolicy].
* **Context Safety**: The `SequenceUpdater` must be used within a Python `with` block. When the block ends, the updater sends the data that its topics still buffer and finalizes the topics and the writing Session. If the block raises, the Session is handled according to the configured `SessionLevelErrorPolicy`: `Report` sends the buffered data before it finalizes the Session, `Delete` deletes the Session with its topics. After a Ctrl+C, the data not sent yet is dropped. If the server cannot be reached when the block ends, for example because it is restarting, the updater keeps trying to close the Session for about 30 seconds, except after a Ctrl+C. If it still cannot, it raises a [`ConnectError`][mosaicolabs.errors.ConnectError], or only logs the failure if the block had already raised.

```python
from mosaicolabs import MosaicoClient, SessionLevelErrorPolicy

# Open the connection with the Mosaico Client
with MosaicoClient.connect("localhost", 6726) as client:
    # Get the handler for the sequence
    seq_handler = client.sequence_handler("mission_log_042")
    # Update the sequence
    with seq_handler.update(
        on_error = SessionLevelErrorPolicy.Delete # Relative to this session only
        ) as seq_updater:
            # Start creating topics and pushing data
            
```

!!! note "Session-level Error Handling"
    Configured when instantiating a new [`SequenceUpdater`][mosaicolabs.handlers.SequenceUpdater] via the `on_error` parameter, the `SessionLevelErrorPolicy` policy dictates how the server handles the new writing Session if an unhandled exception bubbles up to the `SequenceUpdater` context manager. The [very same semantics](#sequence-level-error-handling) as the `SequenceWriter` apply. These policies are relative to the **current writing Session only**: the data already stored in the sequence with previous sessions is not affected and are kept as immutable data.

!!! info "Error Handling and API-Key"
    When the client connects with an [API-Key](../client.md#2-authentication-api-key), the [`SessionLevelErrorPolicy.Delete`][mosaicolabs.enum.SessionLevelErrorPolicy.Delete] policy is successfully executed by the server only if the API-Key has the `delete` permission. If this is not the case, the server will raise an error and the current writing Session will remain in an unlocked state.

Once obtained, the `SequenceUpdater` can be used to create new topics and push data to them, in the very same way as explained in the [`TopicWriter` section](#topicwriter).

```python
# Continues from the code above...

    # seq_handler.update(...) as seq_updater:
        # Create individual Topic Writers
        imu_writer = seq_updater.topic_create(...)

        # Push data - The SDK handles batching and background I/O
        imu_writer.push(...)

# Exiting the block automatically flushes all topic buffers and finalizes the sequence on the server 
```
