"""
A bridge injection that tolerates errors (`Ignore`, `Finalize`) reports the records it did
not write: `PARTIAL`, never `COMPLETED`.
"""

import sys
from collections.abc import Iterator
from contextlib import contextmanager
from unittest.mock import MagicMock

import pytest

import mosaicolabs as m
from mosaicolabs.bridges.base_injector import (
    InjectionStatus,
    _status_of_upload,
    _UploadTally,
)
from mosaicolabs.bridges.lerobot import LeRobotInjectionConfig, LeRobotInjector
from mosaicolabs.bridges.mcap import (
    MCAPInjectionConfig,
    MCAPInjector,
    injector as mcap_module,
)
from mosaicolabs.bridges.ros import (
    RosbagInjector,
    ROSInjectionConfig,
    injector as ros_module,
)
from mosaicolabs.bridges.ulog import (
    ULogInjectionConfig,
    ULogInjector,
    injector as ulog_module,
)
from mosaicolabs.enum import TopicLevelErrorPolicy
from testing.unit.sdk.fake_flight import FakeServer, image_message, writing_server

from .ulog.conftest import make_ulog

POLICIES = [TopicLevelErrorPolicy.Ignore, TopicLevelErrorPolicy.Finalize]
STREAM_BRIDGES = [
    (RosbagInjector, ROSInjectionConfig, "topic"),
    (MCAPInjector, MCAPInjectionConfig, "channel_name"),
]
SMALL = 10
OVERSIZED = 2 << 20


@pytest.fixture
def server() -> Iterator[FakeServer]:
    fake = writing_server(max_message_size=1 << 20)
    yield fake
    fake.shutdown()


def _reject(*args, **kwargs):
    raise ValueError("batch rejected")


class _RejectingSequence:
    """A sequence writer whose topic writers reject every batch of `push_batch()`."""

    def __init__(self, sequence):
        self._sequence = sequence

    def __getattr__(self, name):
        return getattr(self._sequence, name)

    def __enter__(self):
        self._sequence.__enter__()
        return self

    def __exit__(self, *exc):
        return self._sequence.__exit__(*exc)

    def topic_create(self, *args, **kwargs):
        writer = self._sequence.topic_create(*args, **kwargs)
        writer.push_batch = _reject
        return writer


def _patch_connect(monkeypatch, server, rejects=lambda sequence_name: True):
    """
    Patches `MosaicoClient.connect` with a client that writes to `server` and answers the
    other calls of an injection. The topic writers of the sequences that
    `rejects(sequence_name)` selects reject every batch. Returns the real client, to close.
    """
    real = m.MosaicoClient.connect("127.0.0.1", server.port, timeout=3)

    def sequence_create(**kwargs):
        sequence = real.sequence_create(**kwargs)
        if rejects(kwargs["sequence_name"]):
            return _RejectingSequence(sequence)
        return sequence

    client = MagicMock(max_batch_size_bytes=real.max_batch_size_bytes)
    client.sequence_exists.return_value = False
    client.sequence_create.side_effect = sequence_create
    client.sequence_handler.return_value.total_size_bytes = 1

    @contextmanager
    def connect(**kwargs):
        yield client

    monkeypatch.setattr(m.MosaicoClient, "connect", connect)
    return real


@pytest.fixture
def rejecting_client(monkeypatch, server):
    """Every batch of every sequence is rejected."""
    real = _patch_connect(monkeypatch, server)
    yield
    real.close()


@pytest.mark.parametrize("policy", POLICIES)
def test_ulog_every_batch_rejected(rejecting_client, server, tmp_path, policy):
    injector = ULogInjector(
        ULogInjectionConfig(
            file_path=make_ulog(tmp_path / "log.ulg"),
            sequence_name="sequence",
            topics_on_error=policy,
        )
    )

    status = injector.run()

    assert server.uploaded_timestamps() == []
    assert status is InjectionStatus.PARTIAL


@pytest.mark.parametrize("policy", POLICIES)
def test_lerobot_every_batch_rejected(
    rejecting_client, server, lerobot_dataset, policy
):
    injector = LeRobotInjector(
        LeRobotInjectionConfig(
            file_path=lerobot_dataset,
            sequence_name="sequence",
            topics_on_error=policy,
        )
    )

    status = injector.run()

    assert server.uploaded_timestamps() == []
    assert status is InjectionStatus.PARTIAL
    assert injector.failed_episodes == []
    assert injector.incomplete_episodes == [0, 1, 2]


def test_lerobot_lossy_episode(monkeypatch, server, lerobot_dataset):
    real = _patch_connect(
        monkeypatch, server, rejects=lambda name: name.endswith("_000001")
    )
    injector = LeRobotInjector(
        LeRobotInjectionConfig(
            file_path=lerobot_dataset,
            sequence_name="sequence",
            topics_on_error=TopicLevelErrorPolicy.Ignore,
        )
    )

    try:
        status = injector.run()
    finally:
        real.close()

    assert status is InjectionStatus.PARTIAL
    assert injector.incomplete_episodes == [1]
    assert injector.failed_episodes == []


def _stream_injector(injector_cls, config_cls, tmp_path, messages, policy):
    """An injector whose adapter translates each source message to the next of `messages`."""
    injector = injector_cls(
        config_cls(
            file_path=tmp_path / "input.mcap",
            sequence_name="sequence",
            topics_on_error=policy,
        )
    )
    adapter = MagicMock()
    adapter.translate.side_effect = messages
    adapter.ontology_data_type.return_value = m.CompressedImage
    injector._loader = MagicMock()
    injector._loader.resolve_adapter.return_value = adapter
    return injector


def _lost(
    server, injector_cls, config_cls, topic_attribute, tmp_path, messages, policy
):
    """
    Feeds `messages` to `_process_message` of a new injector, in a sequence of `server`.
    Returns the records lost once the sequence is closed, and the writer of the topic.
    """
    injector = _stream_injector(injector_cls, config_cls, tmp_path, messages, policy)
    source_message = MagicMock(**{topic_attribute: "/topic"})
    with m.MosaicoClient.connect("127.0.0.1", server.port, timeout=3) as client:
        with client.sequence_create("sequence", {}) as seq:
            writer = seq.topic_create("/topic", {}, m.CompressedImage, on_error=policy)
            session_writer = MagicMock()
            session_writer.topic_writer_exists.return_value = True
            session_writer.topic_writer.return_value = writer
            for _ in messages:
                injector._process_message(
                    source_message, None, session_writer, MagicMock()
                )
    return injector._tally.lost(), writer


@pytest.mark.parametrize("policy", POLICIES)
@pytest.mark.parametrize("injector_cls, config_cls, topic_attribute", STREAM_BRIDGES)
def test_every_record_rejected(
    tmp_path, server, injector_cls, config_cls, topic_attribute, policy
):
    messages = [image_message(i, OVERSIZED) for i in range(3)]

    lost, _ = _lost(
        server, injector_cls, config_cls, topic_attribute, tmp_path, messages, policy
    )

    assert lost == {"/topic": 3}
    assert (
        _status_of_upload(lost, "sequence", lambda _: policy) is InjectionStatus.PARTIAL
    )


@pytest.mark.parametrize(
    "policy, expected",
    # `Ignore` drops the 2 oversized records. `Finalize` closes the topic at the first one:
    # the small record, still buffered, is discarded, and the last record is skipped
    [(TopicLevelErrorPolicy.Ignore, 2), (TopicLevelErrorPolicy.Finalize, 3)],
)
@pytest.mark.parametrize("injector_cls, config_cls, topic_attribute", STREAM_BRIDGES)
def test_lost_records_counted(
    tmp_path, server, injector_cls, config_cls, topic_attribute, policy, expected
):
    messages = [
        image_message(0, SMALL),
        image_message(1, OVERSIZED),
        image_message(2, OVERSIZED),
    ]

    lost, _ = _lost(
        server, injector_cls, config_cls, topic_attribute, tmp_path, messages, policy
    )

    assert lost == {"/topic": expected}


@pytest.mark.parametrize("injector_cls, config_cls, topic_attribute", STREAM_BRIDGES)
def test_finalize_discards_buffered(
    tmp_path, server, injector_cls, config_cls, topic_attribute
):
    messages = [
        image_message(0, SMALL),
        image_message(1, SMALL),
        image_message(2, OVERSIZED),
    ]

    lost, writer = _lost(
        server,
        injector_cls,
        config_cls,
        topic_attribute,
        tmp_path,
        messages,
        TopicLevelErrorPolicy.Finalize,
    )

    assert writer.status is m.TopicWriterStatus.FinalizedWithError
    assert lost == {"/topic": 3}


@pytest.mark.parametrize("injector_cls, config_cls, topic_attribute", STREAM_BRIDGES)
def test_translate_error_counted(
    tmp_path, server, injector_cls, config_cls, topic_attribute
):
    messages = [
        image_message(0, SMALL),
        RuntimeError("cannot translate"),
        image_message(2, SMALL),
    ]

    lost, writer = _lost(
        server,
        injector_cls,
        config_cls,
        topic_attribute,
        tmp_path,
        messages,
        TopicLevelErrorPolicy.Ignore,
    )

    assert writer.written_record_count == 2
    assert lost == {"/topic": 1}


def test_tally_lost():
    tally = _UploadTally()
    tally.offer("/ok", 1)
    tally.track("/ok", MagicMock(written_record_count=1))
    tally.offer("/no_writer", 4)
    tally.track("/no_writer", None)

    assert tally.lost() == {"/no_writer": 4}


@pytest.mark.parametrize(
    "lost, expected",
    [({}, InjectionStatus.COMPLETED), ({"/topic": 1}, InjectionStatus.PARTIAL)],
)
def test_status_of_upload(lost, expected):
    assert (
        _status_of_upload(lost, "sequence", lambda _: TopicLevelErrorPolicy.Ignore)
        is expected
    )


@pytest.mark.parametrize(
    "policy, closed",
    [(TopicLevelErrorPolicy.Ignore, False), (TopicLevelErrorPolicy.Finalize, True)],
)
def test_status_of_upload_says_when_the_topic_was_closed(caplog, policy, closed):
    with caplog.at_level("ERROR", logger="mosaicolabs"):
        _status_of_upload({"/topic": 3}, "my_sequence", lambda _: policy)

    assert (
        "Topic '/topic' of sequence 'my_sequence' is incomplete: 3 record(s) were not written"
        in caplog.text
    )
    assert ("closed at its first error" in caplog.text) is closed


@pytest.mark.parametrize(
    "module, injector_cls, entry_point, argv",
    [
        (ros_module, "RosbagInjector", "ros_injector", ["bag.mcap"]),
        (mcap_module, "MCAPInjector", "mcap_injector", ["file.mcap"]),
        (ulog_module, "ULogInjector", "ulog_injector", ["file.ulg"]),
    ],
)
@pytest.mark.parametrize(
    "status, exit_code",
    [
        (InjectionStatus.COMPLETED, None),
        (InjectionStatus.PARTIAL, 1),
        (InjectionStatus.CANCELLED, 130),
    ],
)
def test_entry_point_exit_code(
    monkeypatch, module, injector_cls, entry_point, argv, status, exit_code
):
    monkeypatch.setattr(sys, "argv", ["prog", *argv, "--name", "sequence"])
    monkeypatch.setattr(getattr(module, injector_cls), "run", lambda self: status)
    monkeypatch.setattr(getattr(module, injector_cls), "__init__", lambda s, c: None)

    if exit_code is None:
        getattr(module, entry_point)()
    else:
        with pytest.raises(SystemExit) as raised:
            getattr(module, entry_point)()
        assert raised.value.code == exit_code


@pytest.mark.parametrize(
    "sizes, policy, expected",
    [
        ([SMALL, SMALL], TopicLevelErrorPolicy.Ignore, InjectionStatus.COMPLETED),
        ([SMALL, SMALL], TopicLevelErrorPolicy.Finalize, InjectionStatus.COMPLETED),
        ([SMALL, OVERSIZED], TopicLevelErrorPolicy.Finalize, InjectionStatus.PARTIAL),
    ],
)
@pytest.mark.parametrize(
    "module, injector_cls, config_cls, topic_attribute, metadata_cls",
    [
        (ros_module, RosbagInjector, ROSInjectionConfig, "topic", "RosSchemaMetadata"),
        (
            mcap_module,
            MCAPInjector,
            MCAPInjectionConfig,
            "channel_name",
            "MCAPSchemaMetadata",
        ),
    ],
)
def test_tally_read_after_close(
    monkeypatch,
    tmp_path,
    server,
    module,
    injector_cls,
    config_cls,
    topic_attribute,
    metadata_cls,
    sizes,
    policy,
    expected,
):
    (tmp_path / "input.mcap").write_bytes(b"data")
    messages = [image_message(i, size) for i, size in enumerate(sizes)]
    injector = _stream_injector(injector_cls, config_cls, tmp_path, messages, policy)
    source_message = MagicMock(**{topic_attribute: "/topic"})
    loader = injector._loader
    loader.__enter__.return_value = loader
    loader.__iter__.side_effect = lambda: iter([(source_message, None)] * len(sizes))
    real = _patch_connect(monkeypatch, server, rejects=lambda _: False)
    monkeypatch.setattr(module, metadata_cls, MagicMock())
    monkeypatch.setattr(module, "ProgressManager", MagicMock())
    monkeypatch.setattr(module, "Live", MagicMock())

    try:
        assert injector.run() is expected
    finally:
        real.close()
