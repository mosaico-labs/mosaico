---
title: GetFlightInfo
sidebar_position: 1
description: "Reference for the TopicEndpointAppMetadata payload carried on a FlightEndpoint's app_metadata field in get_flight_info responses: the topic locator, the ontology tag and serialization format of its data, and the statistics of its data within the requested time window, with examples."
---

This page documents `TopicEndpointAppMetadata`, the payload mosaicod attaches to the `app_metadata` field of each
[`FlightEndpoint`](https://arrow.apache.org/docs/format/Flight.html) returned by `get_flight_info`, as described in [Retrieval](daemon/retrieval.md).
It is a protobuf message, defined in `proto/mosaico/v1/flight.proto`.

Every endpoint describes one topic:

- Calling `get_flight_info` on a **topic** locator returns a single endpoint.
- Calling `get_flight_info` on a **sequence** locator returns one endpoint per topic of the sequence.

`get_flight_info` is about reading data: its endpoints carry only what is needed to stream it and decode it.
To describe a topic (creation and completion time, session, statistics of all its data, ...) use the `topic_info` action;
for its user metadata use `topic_metadata`. See [Actions](daemon/actions.md).

## Field reference

### `TopicEndpointAppMetadata`

| Field | Type | Notes |
|---|---|---|
| `locator` | `string` | The topic's locator, e.g. `"my_sequence/my_topic"`. |
| `time_window` | [`TopicTimeWindow`](#topictimewindow) | Statistics of the data the endpoint's ticket streams. Always present. |
| `ontology_tag` | `string` | Tag of the ontology the topic data follows, e.g. `"imu"`. |
| `serialization_format` | `Format` | Format used to serialize the topic data. |

### `TopicTimeWindow`

| Field | Type | Notes |
|---|---|---|
| `interval` | `TimestampRange` (optional) | First and last timestamp of the data within the window. Absent when no data falls inside it. |
| `row_count` | `uint64` | Number of rows within the window. `0` when no data falls inside it. |

## The time window

The statistics follow the optional timestamp range passed to `get_flight_info`, the same range that scopes the ticket:

- **No timestamp range passed**: the window is the whole topic. `interval` spans all its data and `row_count` counts all its rows.
- **A timestamp range passed**: only the data inside the range is counted. A range that matches no data, or a topic with no data at all, gives `row_count` `0` and no `interval`.

A malformed range (`start >= end`) is rejected with a gRPC `InvalidArgument` status.

## Examples

A topic with 7 rows, from timestamp `10000` to `10030`. The examples show the message fields.

No timestamp range passed:

```
locator:              "test_sequence/my_topic"
ontology_tag:         "imu"
serialization_format: FORMAT_DEFAULT
time_window:          { interval: { start_ns: 10000, end_ns: 10030 }, row_count: 7 }
```

A range `[10014, 10018)` covering one row:

```
locator:              "test_sequence/my_topic"
ontology_tag:         "imu"
serialization_format: FORMAT_DEFAULT
time_window:          { interval: { start_ns: 10015, end_ns: 10015 }, row_count: 1 }
```

A range matching no rows, or a topic with no data:

```
locator:              "test_sequence/my_topic"
ontology_tag:         "imu"
serialization_format: FORMAT_DEFAULT
time_window:          { row_count: 0 }
```
