"""
Integration tests for the write-side batch-size safety margin.

`_TopicWriteState` (mosaicolabs.handlers.internal.topic_write_state) decides when to
flush a buffered batch using a threshold (`max_batch_size_bytes`) derived from the
*real* server's reported message-size limit
(`ConnectionContext.default_max_batch_size_bytes`, see mosaicolabs.comm.connection).

These tests exercise that logic end-to-end against a live server, sizing payloads
relative to the server's actual reported limit instead of a hardcoded assumption,
so they stay meaningful regardless of how a given deployment is configured.
"""

import os

import pytest

from mosaicolabs.comm import MosaicoClient
from mosaicolabs.comm.notifications import NotificationType
from mosaicolabs.enum import TopicLevelErrorPolicy, TopicWriterStatus
from mosaicolabs.models.core import Message
from mosaicolabs.models.sensors import CompressedImage, ImageFormat


def test_topic_writer_splits_oversized_uploads_into_multiple_batches(
    mosaico_client: MosaicoClient,
):
    """
    Pushing enough data to exceed the server's message-size limit must not fail:
    `_TopicWriteState` must transparently split the upload across multiple Flight
    `do_put` batches, and every message must be retrievable afterwards, unchanged.
    """
    sequence_name = "test-batch-splitting-sequence"
    topic_name = "/oversized_topic"

    max_batch_size_bytes = mosaico_client._connection.default_max_batch_size_bytes()

    # Size records so that pushing a handful of them forces at least one flush
    # boundary crossing (~1.5x max_batch_size_bytes in total), without moving an
    # unnecessarily large volume of data.
    record_size_bytes = max(1024, max_batch_size_bytes // 4)
    num_records = 6
    payloads = [os.urandom(record_size_bytes) for _ in range(num_records)]

    with mosaico_client.sequence_create(sequence_name, {}) as swriter:
        twriter = swriter.topic_create(topic_name, {}, CompressedImage)
        assert twriter is not None
        for i, payload in enumerate(payloads):
            twriter.push(
                Message(
                    timestamp_ns=i,
                    data=CompressedImage(data=payload, format=ImageFormat.JPEG),
                )
            )

    # Round-trip: every message must have survived the split, byte-for-byte.
    seqhandler = mosaico_client.sequence_handler(sequence_name)
    assert seqhandler is not None
    thandler = seqhandler.get_topic_handler(topic_name)
    streamer = thandler.get_data_streamer()
    assert streamer.msg_count == num_records

    received = {msg.timestamp_ns: msg.data.data for msg in streamer}
    assert received == {i: payloads[i] for i in range(num_records)}

    mosaico_client.sequence_delete(sequence_name)


def _image_message(timestamp_ns: int, size_bytes: int) -> Message:
    return Message(
        timestamp_ns=timestamp_ns,
        data=CompressedImage(data=os.urandom(size_bytes), format=ImageFormat.JPEG),
    )


def test_topic_writer_raises_for_single_record_exceeding_server_limit(
    mosaico_client: MosaicoClient,
):
    """
    A single record whose serialized size alone exceeds the server's message-size
    limit cannot be split any further: with the default error policy,
    `TopicWriter.push()` raises and the upload fails.
    """
    sequence_name = "test-oversized-record-raise-sequence"
    oversized = mosaico_client._connection.default_max_batch_size_bytes() + 1024 * 1024

    with pytest.raises(ValueError, match="record was dropped"):
        with mosaico_client.sequence_create(sequence_name, {}) as swriter:
            twriter = swriter.topic_create("/oversized_record", {}, CompressedImage)
            assert twriter is not None

            with twriter:
                twriter.push(_image_message(0, oversized))

    mosaico_client.sequence_delete(sequence_name)


def test_topic_writer_ignore_policy_drops_oversized_record_and_carries_on(
    mosaico_client: MosaicoClient,
):
    """
    With `TopicLevelErrorPolicy.Ignore`, only the oversized record is lost: it is
    reported as a topic notification and counted in `dropped_record_count`.
    """
    sequence_name = "test-oversized-record-ignore-sequence"
    topic_name = "/oversized_record"
    oversized = mosaico_client._connection.default_max_batch_size_bytes() + 1024 * 1024

    with mosaico_client.sequence_create(sequence_name, {}) as swriter:
        twriter = swriter.topic_create(
            topic_name, {}, CompressedImage, on_error=TopicLevelErrorPolicy.Ignore
        )
        assert twriter is not None

        for timestamp_ns, size_bytes in enumerate([1024, oversized, 1024]):
            with twriter:
                twriter.push(_image_message(timestamp_ns, size_bytes))

    assert twriter.status == TopicWriterStatus.Finalized
    assert twriter.dropped_record_count == 1

    tnotifies = mosaico_client.list_topic_notifications(
        sequence_name=sequence_name, topic_name=topic_name
    )
    assert any(
        n.type == NotificationType.Error and "record was dropped" in n.message
        for n in tnotifies
    )

    seqhandler = mosaico_client.sequence_handler(sequence_name)
    assert seqhandler is not None
    streamer = seqhandler.get_topic_handler(topic_name).get_data_streamer()
    assert [msg.timestamp_ns for msg in streamer] == [0, 2]

    mosaico_client.sequence_delete(sequence_name)
