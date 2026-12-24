---
title: Actions
sidebar_position: 5
description: "Reference for mosaicod's administrative action protocol built on Arrow Flight DoAction RPC. Documents every action name, its request/response payload schema, and when to use it for sequence lifecycle, topic management, and catalog operations."
---

Mosaico implements its own administrative protocols directly on top of Apache Arrow Flight. Rather than relying on a separate control channel abstraction, Mosaico leverages the Flight `DoAction` RPC mechanism to handle discrete lifecycle events, administrative interfaces, and resource management.

Unlike streaming endpoints designed for continuous data throughput, these custom actions manage the platform's overarching state. While individual calls are synchronous, they often initiate or conclude multi-step processes, such as topic upload, that govern the long-term integrity of data within the platform.

All custom actions follow a standardized pattern: they expect a JSON-serialized payload defining the request parameters and return a JSON-serialized response containing the result.

## Sequence Management

Sequences are the fundamental containers for data recordings in Mosaico. These custom actions enforce a strict lifecycle state machine to guarantee data integrity.

| Action | Description | Permission |
| --- | ---- | --- |
| `sequence_create` | Initializes a new, empty sequence. | `write` |
| `sequence_delete` | Permanently removes a sequence and its notifications from the platform. The sequence must have no sessions: abort its open sessions and delete the topics of its finalized ones first. | `delete` |
| `sequence_info` | Returns the creation time and the sessions of one or more sequences. Each session comes with its locator, its creation and completion time, and its topics. It is a [batch action](#batch-actions). | `read` |
| `sequence_metadata` | Returns the user metadata of one or more sequences. It is a [batch action](#batch-actions). | `read` |

## Topic Management

Topics represent the individual sensor streams (e.g., `camera/front`, `gps`) contained within a sequence.

| Action | Description | Permission |
| --- | --- | --- |
| `topic_create` | Registers a new topic. | `write` |
| `topic_delete` | Removes a specific topic from a sequence. If it was the last topic of a finalized session, the session is removed too. | `delete` |
| `topic_info` | Returns the description of one or more topics: creation and completion time, session, ontology tag, serialization format, and data statistics (time range, number of rows, size and number of chunks). It is a [batch action](#batch-actions). | `read` |
| `topic_metadata` | Returns the user metadata of one or more topics. It is a [batch action](#batch-actions). | `read` |

## Batch actions

`sequence_info`, `sequence_metadata`, `topic_info` and `topic_metadata` take a list of locators of the same kind: sequence locators for the `sequence_*` actions, topic locators for the `topic_*` ones. The list must hold between 1 and 1,000 locators; duplicates are ignored.

The response holds one item per locator, in the order of the request. Each item carries either the requested data or an error for that locator alone, so a single missing resource doesn't fail the whole request:

| Item error | Meaning |
| --- | --- |
| `CODE_NOT_FOUND` | The resource does not exist. |
| `CODE_INVALID_ARGUMENT` | The locator is malformed, or it locates a resource of another kind. |
| `CODE_UNAUTHORIZED` | The caller is not authorized to access the resource. |

## Session Management

Uploading data to the platform is made through sessions. Within a session it is possible to load one or more topics. Once closed, it becomes immutable.

| Action             | Description                                                                                                                                                                | Permission |
|--------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------| ---------- |
| `session_create`   | Start a new upload session.                                                                                                                                                | `write`    |
| `session_finalize` | Moves the session status from *uploading* to *finalized*. This action locks the session, marking it as immutable. Once finalized, no further data can be added or modified. A session with no topics holds nothing to keep: it is deleted instead, and the response reports it as `discarded`. | `write`    |
| `session_abort`    | Aborts a session that has not been finalized, removing it and all its topics. The session is given either by the UUID returned by `session_create` or by its locator. A finalized session cannot be aborted: its data is removed by deleting its topics. | `delete`   |

## Notification System

The platform includes a tagging mechanism to attach alerts or informational messages to resources. For example, if an exception is raised during an upload, the notification system automatically registers the event, ensuring the failure is logged and visible for troubleshooting.

| Action                  | Description | Permission |
|-------------------------| --- | --- |
| `*_notification_create` | Attaches a notification to a Sequence or Topic, such as logging an error or status update. | `write` |
| `*_notification_list`   | Retrieves the history of active notifications for a resource, allowing clients to review alerts. | `read` |
| `*_notification_purge`  | Clears the notification history for a resource, useful for cleanup after resolution. | `delete` |

Here, `*` can be either `sequence` or `topic`.

## Metadata

| Action | Description | Permission |
| --- | --- | --- |
| `metadata_schema` | Lists the user metadata keys of sequences or topics, with the type of each key and how many of them have it, so you know what you can filter on with [`query`](#query). | `read` |

The request has a `scope`, either `SCOPE_SEQUENCE` or `SCOPE_TOPIC`, and an optional `filter` written as in [`query`](query.md#syntax). Unlike in `query`, a missing or empty filter matches everything. A missing scope, an invalid filter or a filter with ontology predicates is rejected with an *invalid argument* error.

| Scope | A sequence filter selects | A topic filter selects |
| --- | --- | --- |
| `SCOPE_SEQUENCE` | the sequences that match | the sequences with at least one topic that matches |
| `SCOPE_TOPIC` | the topics of the sequences that match | the topics that match |

Sequences without topics are included unless there is a topic condition. Topics that are still being uploaded are included.

### Response

The response holds a list of `fields` and an `incomplete` flag. Each field has a `path`, a `type` and a `count`. For example, take three sequences with this user metadata:

- `{"driver": "Alice", "vehicle": {"speed": 20.5}}`
- `{"driver": "Bob", "vehicle": {"speed": 31.2}}`
- `{"driver": "Carla", "city": "Rome"}`

A `SCOPE_SEQUENCE` request without a filter returns these fields:

| `path` | `type` | `count` |
| --- | --- | --- |
| `city` | `TYPE_STRING` | 1 |
| `driver` | `TYPE_STRING` | 3 |
| `vehicle` | `TYPE_OBJECT` | 2 |
| `vehicle.speed` | `TYPE_FLOAT` | 2 |

- **`path`** is written as in a `query` filter: a dot joins the keys of nested objects, and `[*]` stands for the elements of an array. A key that looks like an identifier is replaced by `*`, which matches any key: this applies to UUIDs with dashes, and to keys made only of 16 or more hexadecimal digits or 8 or more decimal digits. Paths longer than 256 bytes are not listed. Keys stored by versions before 0.6 may contain characters that `query` rejects.
- **`type`** is `TYPE_NULL`, `TYPE_BOOLEAN`, `TYPE_INTEGER`, `TYPE_FLOAT`, `TYPE_STRING`, `TYPE_OBJECT` or `TYPE_ARRAY`. A number written with a decimal point or an exponent is a float, unless its absolute value is 1e16 or more: then it is an integer. A path with two types has two fields.
- **`count`** is the number of sequences or topics that have the path with that type, not the number of values: a list of ten numbers counts once for `list[*]`.

Fields are ordered by path, then by type in the order listed above.

`incomplete` is true when some keys may be missing and some counts may be too low, because some metadata can't be read or a limit is exceeded. `mosaicod` reads at most 10,000 different sets of paths and types (sequences or topics with the same set count once towards this limit) and returns at most 10,000 fields. Both limits keep the most common ones.

## Query

| Action | Description | Permission |
| --- | --- | --- |
| `query` | This action serves as the gateway to the query system. It accepts a complex filter object and returns a list of resources that match the criteria. | `read` |
| `topic_filter_clusterize` | Filters a single topic by its ontology values and an optional time window, groups the matching timestamps into temporal clusters, and streams them back. See [Filtering](filtering.md#clustering). | `read` |
| `topic_filter_intersect` | Applies `topic_filter_clusterize` to several topics of the same sequence independently, then streams the time windows where all of them hold matching data simultaneously. See [Filtering](filtering.md#intersection). | `read` |

## Misc

| Action | Description | Permission |
| --- | --- | --- | 
| `version` | Retrieves the current daemon version. | `read` |
