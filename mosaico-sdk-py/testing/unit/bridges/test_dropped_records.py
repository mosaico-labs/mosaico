"""
A bridge injection that tolerates records too large to be sent reports a partial outcome.
"""

from unittest.mock import MagicMock

import pytest

from mosaicolabs.bridges.base_injector import InjectionStatus, _status_of_upload
from mosaicolabs.bridges.mcap import MCAPInjectionConfig, MCAPInjector
from mosaicolabs.bridges.ros import RosbagInjector, ROSInjectionConfig
from mosaicolabs.enum import TopicLevelErrorPolicy
from testing.unit.writer_fakes import (
    OVERSIZED_TEXT,
    SMALL_TEXT,
    string_message,
    string_topic_writer,
)


@pytest.mark.parametrize(
    "policy, dropped",
    # `Finalize` closes the topic at the first oversized record
    [(TopicLevelErrorPolicy.Ignore, 2), (TopicLevelErrorPolicy.Finalize, 1)],
)
@pytest.mark.parametrize(
    "injector_cls, config_cls, topic_attribute",
    [
        (RosbagInjector, ROSInjectionConfig, "topic"),
        (MCAPInjector, MCAPInjectionConfig, "channel_name"),
    ],
)
def test_injector_counts_dropped_records(
    tmp_path, injector_cls, config_cls, topic_attribute, policy, dropped
):
    injector = injector_cls(
        config_cls(file_path=tmp_path / "input.mcap", sequence_name="sequence")
    )
    adapter = MagicMock()
    adapter.translate.side_effect = [
        string_message(0, SMALL_TEXT),
        string_message(1, OVERSIZED_TEXT),
        string_message(2, OVERSIZED_TEXT),
    ]
    injector._loader = MagicMock()
    injector._loader.resolve_adapter.return_value = adapter
    writer = string_topic_writer(MagicMock(), policy)
    session_writer = MagicMock()
    session_writer.get_topic_writer.return_value = writer
    source_message = MagicMock(**{topic_attribute: "/topic"})

    for _ in range(3):
        injector._process_message(source_message, None, session_writer, MagicMock())

    assert injector._dropped_record_counts == {"/topic": dropped}
    if writer.is_active:
        writer._finalize()


@pytest.mark.parametrize(
    "counts, expected",
    [({}, InjectionStatus.COMPLETED), ({"/topic": 1}, InjectionStatus.PARTIAL)],
)
def test_status_of_upload(counts, expected):
    assert _status_of_upload(counts, lambda _: TopicLevelErrorPolicy.Ignore) is expected


@pytest.mark.parametrize(
    "policy, closed",
    [(TopicLevelErrorPolicy.Ignore, False), (TopicLevelErrorPolicy.Finalize, True)],
)
def test_status_of_upload_says_when_the_topic_was_closed(caplog, policy, closed):
    with caplog.at_level("ERROR", logger="mosaicolabs"):
        _status_of_upload({"/topic": 1}, lambda _: policy)

    assert ("later records are missing" in caplog.text) is closed
