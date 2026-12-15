"""
`TopicWriter.written_record_count` counts the records put on the wire, whatever the outcome.
"""

from unittest.mock import MagicMock

import pyarrow as pa

from mosaicolabs.enum import TopicLevelErrorPolicy
from mosaicolabs.models.data import String
from testing.unit.writer_fakes import (
    OVERSIZED_TEXT,
    SMALL_TEXT,
    string_message,
    string_topic_writer,
)


def test_push_counts_records_once_flushed():
    writer = string_topic_writer(MagicMock(), TopicLevelErrorPolicy.Ignore)

    writer.push(string_message(0, SMALL_TEXT))
    writer.push(string_message(1, SMALL_TEXT))
    assert writer.written_record_count == 0  # still buffered

    writer._finalize()
    assert writer.written_record_count == 2  # kept after the finalize


def test_push_batch_counts_the_rows():
    writer = string_topic_writer(MagicMock(), TopicLevelErrorPolicy.Ignore)
    data = pa.RecordBatch.from_arrays(
        [pa.array([SMALL_TEXT] * 3)],
        schema=pa.schema(list(String.__msco_pyarrow_struct__)),
    )

    writer.push_batch(pa.array([0, 1, 2], type=pa.int64()), data)

    assert writer.written_record_count == 3
    writer._finalize()
    assert writer.written_record_count == 3


def test_rejected_records_are_not_counted():
    writer = string_topic_writer(MagicMock(), TopicLevelErrorPolicy.Ignore)

    with writer:
        writer.push(string_message(0, SMALL_TEXT))
    with writer:
        writer.push(string_message(1, OVERSIZED_TEXT))
    writer._finalize()

    assert writer.written_record_count == 1
    assert writer.dropped_record_count == 1


def test_finalize_on_error_discards_the_buffer():
    writer = string_topic_writer(MagicMock(), TopicLevelErrorPolicy.Finalize)

    for timestamp_ns, text in enumerate([SMALL_TEXT, OVERSIZED_TEXT]):
        with writer:
            writer.push(string_message(timestamp_ns, text))

    assert not writer.is_active
    assert writer.written_record_count == 0
