---
title: The Reading Workflow
description: Handlers, Writers, and Streamers.
---

The **Reading Workflow** in Mosaico is architected to separate resource discovery from high-volume data transmission. This is achieved through two distinct layers: **Handlers**, which serve as metadata proxies, and **Streamers**, which act as the high-performance data engines.

!!! info "API-Keys"
    When the client connects with an [API-Key](../client.md#2-authentication-api-key), the reading workflow requires the `read` permission.

!!! example "Try-It Out"
   You can try out the Handlers module yourself via the **[Data Discovery and Inspection](https://docs.mosaico.dev/examples/data_inspection) Example**.

### Handlers: The Catalog Layer

Handlers are lightweight objects that represent a server-side resource. Their primary role is to provide immediate access to system information and user-defined metadata **without downloading the actual sensor data**. They act as the "Catalog" layer of the SDK, allowing you to inspect the contents of the platform before committing to a high-bandwidth data stream.

Mosaico provides two specialized handler types: `SequenceHandler` and `TopicHandler`.

#### `SequenceHandler`
??? question "API Reference"
    [`mosaicolabs.handlers.SequenceHandler`][mosaicolabs.handlers.SequenceHandler].

Represents a complete recording session. It provides a holistic view, allowing you to inspect all available topic names, global sequence metadata, and the overall temporal bounds (earliest and latest timestamps) of the session.

Spawning a new sequence handler is done via the [`MosaicoClient.sequence_handler()`][mosaicolabs.comm.MosaicoClient.sequence_handler] factory method, which raises a [`SequenceNotFoundError`][mosaicolabs.errors.SequenceNotFoundError] if the sequence does not exist.

The handler reads the metadata once, when it is created. To read it again, for example after new topics were added, call [`SequenceHandler.reload()`][mosaicolabs.handlers.SequenceHandler.reload]: it updates the handler in place and returns `None`. The user metadata is read separately: the handler asks the server for it when you first access [`user_metadata`][mosaicolabs.handlers.SequenceHandler.user_metadata], and then keeps it.

This example demonstrates how to use a Sequence handler to inspect metadata.

```python
import sys
from mosaicolabs import MosaicoClient

with MosaicoClient.connect("localhost", 6726) as client:
    # Use a Handler to inspect the catalog
    seq_handler = client.sequence_handler("mission_alpha")
    print(f"Sequence: {seq_handler.name}")
    print(f"\t| Topics: {seq_handler.topics}")
    print(f"\t| User metadata: {seq_handler.user_metadata}")
    print(f"\t| Timestamp span: {seq_handler.timestamp_ns_min} - {seq_handler.timestamp_ns_max}")
    print(f"\t| Created {seq_handler.created_timestamp}")
    print(f"\t| Size (MB) {seq_handler.total_size_bytes/(1024*1024)}")

    # Once done, close the reading channel (recommended)
    seq_handler.close()
```


#### `TopicHandler`
??? question "API Reference"
    [`mosaicolabs.handlers.TopicHandler`][mosaicolabs.handlers.TopicHandler].

Represents a specific data channel within a sequence (e.g., a single IMU or Camera). It provides granular system info, such as the specific ontology model used and the data volume of that individual stream.

Spawning a new topic handler is done via the [`MosaicoClient.topic_handler()`][mosaicolabs.comm.MosaicoClient.topic_handler] factory method, or via [`SequenceHandler.topic_handler()`][mosaicolabs.handlers.SequenceHandler.topic_handler] factory method. Both raise a [`TopicNotFoundError`][mosaicolabs.errors.TopicNotFoundError] if the topic does not exist. As for a sequence, the handler reads the [`user_metadata`][mosaicolabs.handlers.TopicHandler.user_metadata] when you first access it: one request for each topic.

Both factories also take an optional `ontology_type`, the ontology class the topic is expected to hold (e.g. `ontology_type=IMU`). The handler checks it against the topic and raises an [`OntologyMismatchError`][mosaicolabs.errors.OntologyMismatchError] if the topic holds another type; type checkers then know the class that the messages of the topic hold. Without it, the handler uses the class registered for the ontology tag of the topic, or an [`Unmodeled`][mosaicolabs.models.core.unmodeled.Unmodeled] class built from the topic schema when the tag has none; [`TopicHandler.ontology_type`][mosaicolabs.handlers.TopicHandler.ontology_type] tells which one.

This example demonstrates how to use a Topic handler to inspect metadata.

```python
import sys
from mosaicolabs import MosaicoClient

with MosaicoClient.connect("localhost", 6726) as client:
    # Use a Handler to inspect the catalog
    top_handler = client.topic_handler("mission_alpha", "/front/imu")
    # Note that the same handler can be retrieved via the SequenceHandler of the parent sequence:
    # seq_handler = client.sequence_handler("mission_alpha")
    # top_handler = seq_handler.topic_handler("/front/imu")
    print(f"Sequence:Topic: {top_handler.sequence_name}:{top_handler.name}")
    print(f"\t| User metadata: {top_handler.user_metadata}")
    print(f"\t| Timestamp span: {top_handler.timestamp_ns_min} - {top_handler.timestamp_ns_max}")
    print(f"\t| Created {top_handler.created_timestamp}")
    print(f"\t| Size (MB) {top_handler.total_size_bytes/(1024*1024)}")

    # Once done, close the reading channel (recommended)
    top_handler.close()
```

### Streamers: The Data Engines
Both handlers serve as **factories**; once you have identified the resource you need, the handler is used to spawn the appropriate Streamer to begin data consumption.
Streamers are the active components that manage the physical data exchange between the server and your application. They handle the complexities of network buffering, batch management, and the de-serialization of raw bytes into Mosaico `Message` objects, whose `data` is a read-only view of the stored row (see [Views and Objects](#views-and-objects)).

Streams are independent: several streamers can be open at the same time, even on the same topic. Closing a handler closes every stream opened from it, and the handler stays usable for new streams.

#### `SequenceDataStreamer` (Unified Replay)
??? question "API Reference"
    [`mosaicolabs.handlers.SequenceDataStreamer`][mosaicolabs.handlers.SequenceDataStreamer].

The **`SequenceDataStreamer`** is a unified engine designed specifically for sensor fusion and full-system replay. It allows you to consume multiple data streams as if they were a single, coherent timeline.

Spawning a new sequence data streamer is done via the [`SequenceHandler.get_data_streamer()`][mosaicolabs.handlers.SequenceHandler.get_data_streamer] factory method.

When streaming data, the streamer employs the following technical mechanisms:

* **K-Way Merge Sorting**: The streamer monitors the timestamps across all requested topics simultaneously. On every iteration, it "peeks" at the next available message from each topic and yields the one with the lowest timestamp.
* **Strict Chronological Order**: This sorting ensures that messages are delivered in exact acquisition order, effectively normalizing topics that may operate at vastly different frequencies (e.g., high-rate IMU vs. low-rate GPS). Messages with the same timestamp follow the order of the `topics` argument, or the order of [`SequenceHandler.topics`][mosaicolabs.handlers.SequenceHandler.topics] when `topics` is not given.
* **Temporal Slicing**: You can request a "windowed" extraction by specifying `start_timestamp_ns` (included) and `end_timestamp_ns` (excluded); either bound can be left out. This is highly efficient as it avoids downloading the entire sequence, focusing only on the specific event or time range of interest.
* **Smart Buffering**: To maintain memory efficiency, the streamer retrieves data in memory-limited batches. As you iterate, processed batches are discarded and replaced with new data from the server, allowing you to stream sequences that exceed your available RAM.

The streamer yields `(topic, msg)` pairs, where `topic` is the [`TopicHandler`][mosaicolabs.handlers.TopicHandler] of the topic the message belongs to: the same object for every message of that topic. A `TopicHandler` prints as the topic name, but it is not a string: compare `topic.name` with a topic name, not `topic`.

The `topics` argument takes topic names, `TopicHandler` objects, or both; a name that does not exist raises a [`TopicNotFoundError`][mosaicolabs.errors.TopicNotFoundError], and a topic given twice an [`InvalidArgumentError`][mosaicolabs.errors.InvalidArgumentError]. If none of the selected topics has data in the requested window, the stream is empty.

This example demonstrates how to initiate and use the Sequence data stream.

```python
import sys
from mosaicolabs import MosaicoClient 

with MosaicoClient.connect("localhost", 6726) as client:
    # Use a Handler to inspect the catalog
    seq_handler = client.sequence_handler("mission_alpha")
    # Start a Unified Stream (K-Way Merge) for multi-sensor replay
    # We only want GPS and IMU data for this synchronized analysis
    streamer = seq_handler.get_data_streamer(
        topics=["/gps", "/imu"], # Optionally filter topics
        # Optionally set the time window to extract
        start_timestamp_ns=1738508778000000000,
        end_timestamp_ns=1738509618000000000
    )

    # Check the start message timestamp
    print(f"Recording starts at: {streamer.next_timestamp()}")

    for topic, msg in streamer:
        # Processes GPS and IMU in perfect chronological order.
        # 'topic' is the TopicHandler of the message and prints as the topic name;
        # 'msg.data' is a read-only view, of type GPSView or IMUView
        print(f"[{topic}] at {msg.timestamp_ns}: {type(msg.data).__name__}")

    # Once done, close the reading channel (recommended)
    seq_handler.close()
```


#### `TopicDataStreamer` (Targeted Access)
??? question "API Reference"
    [`mosaicolabs.handlers.TopicDataStreamer`][mosaicolabs.handlers.TopicDataStreamer].

The **`TopicDataStreamer`** provides a dedicated, high-throughput channel for interacting with a single data resource. By bypassing the complex synchronization logic required for merging multiple topics, it offers the lowest possible overhead for tasks requiring isolated data streams, such as training models on specific camera frames or IMU logs.

Spawning a new topic data streamer is done via the [`TopicHandler.get_data_streamer()`][mosaicolabs.handlers.TopicHandler.get_data_streamer] factory method.

To ensure efficiency, the streamer supports the following features:

* **Temporal Slicing**: Much like the `SequenceDataStreamer`, you can extract data in a time-windowed fashion by specifying `start_timestamp_ns` and `end_timestamp_ns`. This ensures that only the relevant portion of the stream is retrieved rather than the entire dataset. A topic with no data in the requested window gives an empty stream.
* **Smart Buffering**: Data is not downloaded all at once; instead, the SDK retrieves information in memory-limited batches, substituting old data with new batches as you iterate to maintain a constant, minimal memory footprint.

This example demonstrates how to initiate and use the Topic data stream.

```python
import sys
from mosaicolabs import MosaicoClient, IMU

with MosaicoClient.connect("localhost", 6726) as client:
    # Retrieve the topic handler using (e.g.) MosaicoClient,
    # checking that the topic holds IMU data
    top_handler = client.topic_handler("mission_alpha", "/front/imu", ontology_type=IMU)
    # Start a Targeted Stream for single-sensor replay
    imu_stream = top_handler.get_data_streamer(
        # Optionally set the time window to extract
        start_timestamp_ns=1738508778000000000,
        end_timestamp_ns=1738509618000000000
    )

    # Peek at the start time
    print(f"Recording starts at: {imu_stream.next_timestamp()}")

    # Direct, low-overhead loop
    for imu_msg in imu_stream:
        process_sample(imu_msg.get_data()) # Some custom process function, taking an IMU object

    # Once done, close the reading channel (recommended)
    top_handler.close()
```

#### `TopicBatchStreamer` (Columnar Access)
??? question "API Reference"
    [`mosaicolabs.handlers.TopicBatchStreamer`][mosaicolabs.handlers.TopicBatchStreamer].

The **`TopicBatchStreamer`** yields the data of a topic as plain Arrow record batches (`pyarrow.RecordBatch`), with the `timestamp_ns` column and the fields of the ontology as columns, without building any per-message object. It is meant for columnar tools: the streamer is also an Arrow stream (it implements the Arrow PyCapsule interface, `__arrow_c_stream__`), so pyarrow, DuckDB, Polars and any other tool that reads Arrow streams can consume it directly, and its [`schema`][mosaicolabs.handlers.TopicBatchStreamer.schema] is known before the first batch arrives.

Spawning a new topic batch streamer is done via the [`TopicHandler.get_batch_streamer()`][mosaicolabs.handlers.TopicHandler.get_batch_streamer] factory method, which supports the same temporal slicing as `get_data_streamer()`.

```python
import pyarrow as pa
from mosaicolabs import MosaicoClient

with MosaicoClient.connect("localhost", 6726) as client:
    top_handler = client.topic_handler("mission_alpha", "/front/imu")

    # Iterate over plain Arrow record batches
    for batch in top_handler.get_batch_streamer():
        print(f"{batch.num_rows} rows, columns: {batch.schema.names}")

    # Or hand the stream to any tool that reads Arrow streams
    reader = pa.RecordBatchReader.from_stream(top_handler.get_batch_streamer())
    table = reader.read_all()
```

#### Whole Topics as Tables

For a topic, or a time window of it, that fits in memory, the `TopicHandler` reads everything in one call:

* [`to_arrow()`][mosaicolabs.handlers.TopicHandler.to_arrow] returns one `pyarrow.Table`, built from the received batches without copying them. Nested fields stay nested, as struct columns.
* [`to_pandas()`][mosaicolabs.handlers.TopicHandler.to_pandas] returns one `pandas.DataFrame`, with the nested fields flattened into dotted column names (e.g. `acceleration.x`). The columns use NumPy types by default; pass `dtype_backend="pyarrow"` to keep the Arrow types.

```python
from mosaicolabs import MosaicoClient

with MosaicoClient.connect("localhost", 6726) as client:
    top_handler = client.topic_handler("mission_alpha", "/front/imu")

    table = top_handler.to_arrow()  # pyarrow.Table, with struct columns
    df = top_handler.to_pandas(     # pandas.DataFrame, with columns such as "acceleration.x"
        start_timestamp_ns=1738508778000000000,
        end_timestamp_ns=1738509618000000000,
    )
```

The images of an `Image` topic read this way keep their stored encoding: the functions of the [`mosaicolabs.images`][mosaicolabs.images] module decode the PNG rows of whole batches in parallel.

### Views and Objects

A message read from a streamer holds in `msg.data` a read-only **view** of its row. The view has the fields of the ontology class, with the same names and nesting, and reads each field only when it is accessed, so iterating over a stream does not build a Python object for every message. [`msg.get_data()`][mosaicolabs.models.core.Message.get_data] builds the ontology object from the row (e.g. an `IMU` instance), as a new copy at every call.

```python
from mosaicolabs import MosaicoClient, IMU

with MosaicoClient.connect("localhost", 6726) as client:
    top_handler = client.topic_handler("mission_alpha", "/front/imu", ontology_type=IMU)
    for msg in top_handler.get_data_streamer():
        # Read single fields from the view, without building the object
        print(msg.data.acceleration.x)

        # Build the IMU object to use its methods, or to keep it
        imu = msg.get_data()
        print(imu.model_dump())
```

A view differs from the ontology object in a few ways:

* It has the fields of the ontology class, but not its methods: `model_dump()`, `to_pillow()` and the other conversions are available on the object returned by `get_data()`. The view of a `Time` field is the exception: it has `to_float()`, `to_nanoseconds()`, `to_milliseconds()` and `to_datetime()`.
* It is not an instance of the ontology class: `isinstance(msg.data, IMU)` is `False`. Use [`msg.ontology_type()`][mosaicolabs.models.core.Message.ontology_type], or `isinstance()` on the object returned by `get_data()`.
* Two views of the same type are equal when all their fields are equal, but a view is never equal to an ontology object: compare the object returned by `get_data()` instead. Views cannot be hashed.
* Nested structures are views too, and lists are tuples.
* A required field that is null in the stored data raises a [`SchemaError`][mosaicolabs.errors.SchemaError] when it is read, also by `==`.

The SDK provides dedicated views for the most common types: [`IMUView`][mosaicolabs.handlers.IMUView], [`ImageView`][mosaicolabs.handlers.ImageView] and [`CompressedImageView`][mosaicolabs.handlers.CompressedImageView], with their nested [`Vector3dView`][mosaicolabs.handlers.Vector3dView], [`QuaternionView`][mosaicolabs.handlers.QuaternionView], [`HeaderView`][mosaicolabs.handlers.HeaderView] and [`TimeView`][mosaicolabs.handlers.TimeView]. Every other ontology, including `Unmodeled` data and your own classes, gets a view class built at runtime from its schema, with the same kind of field access.

!!! warning "Deprecated: `get_data(target_type)`"
    Passing the expected class to `get_data()`, as in `msg.get_data(IMU)`, is deprecated: it emits a `FutureWarning` at every call. Use `get_data()`, with `isinstance()` when the type is not known in advance, and pass `ontology_type=IMU` when creating the topic handler to let type checkers know the class.

### Errors

Lookups and reads raise exceptions instead of returning `None`. All of them are subclasses of [`MosaicoError`][mosaicolabs.errors.MosaicoError]:

| Error | Raised when |
| :--- | :--- |
| [`SequenceNotFoundError`][mosaicolabs.errors.SequenceNotFoundError] | The sequence does not exist. |
| [`TopicNotFoundError`][mosaicolabs.errors.TopicNotFoundError] | The topic does not exist. It is also a `ValueError`. |
| [`OntologyMismatchError`][mosaicolabs.errors.OntologyMismatchError] | The topic holds a type other than the `ontology_type` given. |
| [`InvalidArgumentError`][mosaicolabs.errors.InvalidArgumentError] | An argument is invalid, e.g. a time window whose start is not before its end, or a topic given twice. Reading a single topic that is still being written raises it too, while a sequence read skips such a topic. It is also a `ValueError`. |
| [`SchemaError`][mosaicolabs.errors.SchemaError] | The stored data does not match the ontology class, e.g. a null required field. It is also a `ValueError`. |
| [`StreamClosedError`][mosaicolabs.errors.StreamClosedError] | A streamer is used after it was closed, after an error, or after its handler or client was closed. It is also a `ValueError`. |

`SequenceNotFoundError` and `TopicNotFoundError` share the base class [`NotFoundError`][mosaicolabs.errors.NotFoundError]: catch it to handle a missing sequence or topic at once.

