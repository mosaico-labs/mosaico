"""
A bridge injection that tolerates records too large to be sent reports a partial outcome.
"""

from collections.abc import Iterator
from unittest.mock import MagicMock

import pytest

import mosaicolabs as m
from mosaicolabs.bridges.base_injector import InjectionStatus, _status_of_upload
from mosaicolabs.bridges.mcap import MCAPInjectionConfig, MCAPInjector
from mosaicolabs.bridges.ros import RosbagInjector, ROSInjectionConfig
from mosaicolabs.enum import TopicLevelErrorPolicy
from testing.unit.sdk.fake_flight import FakeServer, image_message, writing_server


@pytest.fixture
def server() -> Iterator[FakeServer]:
    fake = writing_server(max_message_size=1 << 20)
    yield fake
    fake.shutdown()


@pytest.mark.parametrize(
    "policy, dropped",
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
    tmp_path, server, injector_cls, config_cls, topic_attribute, policy, dropped
):
    injector = injector_cls(
        config_cls(file_path=tmp_path / "input.mcap", sequence_name="sequence")
    )
    adapter = MagicMock()
    adapter.translate.side_effect = [
        image_message(0, 10),
        image_message(1, 2 << 20),
        image_message(2, 2 << 20),
    ]
    injector._loader = MagicMock()
    injector._loader.resolve_adapter.return_value = adapter
    source_message = MagicMock(**{topic_attribute: "/topic"})

    with m.MosaicoClient.connect("127.0.0.1", server.port, timeout=3) as client:
        with client.sequence_create("sequence", {}) as seq:
            session_writer = MagicMock()
            session_writer.topic_writer_exists.return_value = True
            session_writer.topic_writer.return_value = seq.topic_create(
                "/topic", {}, m.CompressedImage, on_error=policy
            )
            for _ in range(3):
                injector._process_message(
                    source_message, None, session_writer, MagicMock()
                )

    assert injector._dropped_record_counts == {"/topic": dropped}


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
