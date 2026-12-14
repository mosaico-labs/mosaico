"""
A record too large to be sent is an error, handled by the topic error policy.
"""

from unittest.mock import MagicMock

import pytest

from mosaicolabs.enum import TopicLevelErrorPolicy, TopicWriterStatus
from testing.unit.writer_fakes import (
    OVERSIZED_TEXT,
    SMALL_TEXT,
    sent_timestamps,
    string_message,
    string_topic_writer,
)


def test_deprecated_record_too_large_status_stays_available():
    assert TopicWriterStatus("record_too_large") is TopicWriterStatus.RecordTooLarge


def test_push_raises_for_oversized_record():
    writer = string_topic_writer(MagicMock(), TopicLevelErrorPolicy.Raise)

    with pytest.raises(ValueError, match="record was dropped"):
        writer.push(string_message(0, OVERSIZED_TEXT))

    assert writer.status == TopicWriterStatus.RaisedException
    assert writer.dropped_record_count == 1
    writer._finalize()


def test_ignore_policy_keeps_the_other_records():
    stream = MagicMock()
    writer = string_topic_writer(stream, TopicLevelErrorPolicy.Ignore)

    for timestamp_ns, text in enumerate([SMALL_TEXT, OVERSIZED_TEXT, SMALL_TEXT]):
        with writer:
            writer.push(string_message(timestamp_ns, text))
        assert writer.status != TopicWriterStatus.RecordTooLarge
    writer._finalize()

    assert sent_timestamps(stream) == [0, 2]
    assert writer.dropped_record_count == 1


def test_finalize_policy_closes_the_topic_and_discards_unsent_records():
    stream = MagicMock()
    writer = string_topic_writer(stream, TopicLevelErrorPolicy.Finalize)

    for timestamp_ns, text in enumerate([SMALL_TEXT, OVERSIZED_TEXT]):
        with writer:
            writer.push(string_message(timestamp_ns, text))

    assert writer.status == TopicWriterStatus.FinalizedWithError
    assert writer.dropped_record_count == 1
    assert sent_timestamps(stream) == []
