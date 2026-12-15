"""
A bridge injection that tolerates errors (`Ignore`, `Finalize`) reports the records it did
not write: `PARTIAL`, never `COMPLETED`.
"""

import sys
from contextlib import contextmanager
from unittest.mock import MagicMock

import pytest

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
from mosaicolabs.comm import MosaicoClient
from mosaicolabs.enum import TopicLevelErrorPolicy
from mosaicolabs.handlers.config import TopicWriterConfig
from mosaicolabs.handlers.internal.topic_write_state import _TopicWriteState
from mosaicolabs.handlers.topic_writer import TopicWriter
from testing.unit.writer_fakes import (
    OVERSIZED_TEXT,
    SMALL_TEXT,
    string_message,
    string_topic_writer,
)

from .ulog.conftest import make_ulog

POLICIES = [TopicLevelErrorPolicy.Ignore, TopicLevelErrorPolicy.Finalize]
STREAM_BRIDGES = [
    (RosbagInjector, ROSInjectionConfig, "topic"),
    (MCAPInjector, MCAPInjectionConfig, "channel_name"),
]


# --- ULog and LeRobot: the whole `run()`, every batch rejected ---


def _connect_to_client(monkeypatch, rejects=lambda sequence_name: True):
    """
    Patches `MosaicoClient.connect` with a client whose topic writers reject every batch of
    `push_batch()` (their size limit is 1 byte) in the sequences `rejects(sequence_name)`
    selects. Returns the streams opened so far.
    """
    writers, streams = {}, []
    limits = {}

    def topic_create(topic_name, metadata, ontology_type, on_error):
        stream = MagicMock()
        streams.append(stream)
        writers[topic_name] = TopicWriter(
            topic_name=topic_name,
            sequence_name="sequence",
            connection=MagicMock(),
            state=_TopicWriteState(
                topic_name=topic_name,
                data_schema=ontology_type.__msco_pyarrow_struct__,
                writer=stream,
                max_batch_size_bytes=limits["bytes"],
            ),
            config=TopicWriterConfig(on_error=on_error),
        )
        return writers[topic_name]

    def sequence_create(**kwargs):
        writers.clear()
        limits["bytes"] = 1 if rejects(kwargs["sequence_name"]) else 4 * 1024 * 1024
        sequence = MagicMock()
        sequence.__enter__.return_value = sequence
        sequence.__exit__.return_value = False
        sequence.topic_create.side_effect = topic_create
        sequence.get_topic_writer.side_effect = writers.get
        return sequence

    client = MagicMock(max_batch_size_bytes=4 * 1024 * 1024)
    client.sequence_create.side_effect = sequence_create
    client.sequence_handler.return_value.total_size_bytes = 0

    @contextmanager
    def connect(**kwargs):
        yield client

    monkeypatch.setattr(MosaicoClient, "connect", connect)
    return streams


@pytest.fixture
def rejecting_client(monkeypatch):
    """Every batch of every sequence is rejected. Returns the streams opened so far."""
    return _connect_to_client(monkeypatch)


@pytest.mark.parametrize("policy", POLICIES)
def test_ulog_reports_every_rejected_batch(rejecting_client, tmp_path, policy):
    injector = ULogInjector(
        ULogInjectionConfig(
            file_path=make_ulog(tmp_path / "log.ulg"),
            sequence_name="sequence",
            topics_on_error=policy,
        )
    )

    status = injector.run()

    assert sum(stream.write.call_count for stream in rejecting_client) == 0
    assert status is InjectionStatus.PARTIAL


@pytest.mark.parametrize("policy", POLICIES)
def test_lerobot_reports_every_rejected_batch(
    rejecting_client, lerobot_dataset, policy
):
    injector = LeRobotInjector(
        LeRobotInjectionConfig(
            file_path=lerobot_dataset,
            sequence_name="sequence",
            topics_on_error=policy,
        )
    )

    status = injector.run()

    assert sum(stream.write.call_count for stream in rejecting_client) == 0
    assert status is InjectionStatus.PARTIAL
    # The episodes are ingested (their sequences are kept), not failed
    assert injector.failed_episodes == []
    assert injector.incomplete_episodes == [0, 1, 2]


# --- ROS and MCAP: `_process_message` ---


def _stream_injector(injector_cls, config_cls, tmp_path, texts, policy):
    """An injector fed with one message per text, and the writer of its only topic."""
    injector = injector_cls(
        config_cls(file_path=tmp_path / "input.mcap", sequence_name="sequence")
    )
    adapter = MagicMock()
    adapter.translate.side_effect = [
        string_message(i, text) if isinstance(text, str) else text
        for i, text in enumerate(texts)
    ]
    injector._loader = MagicMock()
    injector._loader.resolve_adapter.return_value = adapter
    writer = string_topic_writer(MagicMock(), policy)
    session_writer = MagicMock()
    session_writer.get_topic_writer.return_value = writer
    return injector, writer, session_writer


def _feed(injector, session_writer, topic_attribute, count):
    source_message = MagicMock(**{topic_attribute: "/topic"})
    for _ in range(count):
        injector._process_message(source_message, None, session_writer, MagicMock())


def _close(writer):
    if writer.is_active:
        writer._finalize()


@pytest.mark.parametrize("policy", POLICIES)
@pytest.mark.parametrize("injector_cls, config_cls, topic_attribute", STREAM_BRIDGES)
def test_every_record_rejected(
    tmp_path, injector_cls, config_cls, topic_attribute, policy
):
    injector, writer, session_writer = _stream_injector(
        injector_cls, config_cls, tmp_path, [OVERSIZED_TEXT] * 3, policy
    )

    _feed(injector, session_writer, topic_attribute, 3)
    _close(writer)

    assert injector._tally.lost() == {"/topic": 3}
    assert (
        _status_of_upload(injector._tally.lost(), "sequence", lambda _: policy)
        is InjectionStatus.PARTIAL
    )


@pytest.mark.parametrize(
    "policy, lost",
    # `Ignore` drops the 2 oversized records. `Finalize` closes the topic at the first one:
    # the small record, still buffered, is discarded, and the last record is skipped
    [(TopicLevelErrorPolicy.Ignore, 2), (TopicLevelErrorPolicy.Finalize, 3)],
)
@pytest.mark.parametrize("injector_cls, config_cls, topic_attribute", STREAM_BRIDGES)
def test_injector_counts_lost_records(
    tmp_path, injector_cls, config_cls, topic_attribute, policy, lost
):
    injector, writer, session_writer = _stream_injector(
        injector_cls,
        config_cls,
        tmp_path,
        [SMALL_TEXT, OVERSIZED_TEXT, OVERSIZED_TEXT],
        policy,
    )

    _feed(injector, session_writer, topic_attribute, 3)
    _close(writer)

    assert injector._tally.lost() == {"/topic": lost}


@pytest.mark.parametrize("injector_cls, config_cls, topic_attribute", STREAM_BRIDGES)
def test_finalize_counts_the_buffered_record_it_discards(
    tmp_path, injector_cls, config_cls, topic_attribute
):
    injector, writer, session_writer = _stream_injector(
        injector_cls,
        config_cls,
        tmp_path,
        [SMALL_TEXT, SMALL_TEXT, OVERSIZED_TEXT],
        TopicLevelErrorPolicy.Finalize,
    )

    _feed(injector, session_writer, topic_attribute, 3)

    assert not writer.is_active
    assert injector._tally.lost() == {"/topic": 3}


@pytest.mark.parametrize("injector_cls, config_cls, topic_attribute", STREAM_BRIDGES)
def test_a_translate_error_is_counted(
    tmp_path, injector_cls, config_cls, topic_attribute
):
    """Not only the size errors: any suppressed error loses the record."""
    injector, writer, session_writer = _stream_injector(
        injector_cls,
        config_cls,
        tmp_path,
        [SMALL_TEXT, RuntimeError("cannot translate"), SMALL_TEXT],
        TopicLevelErrorPolicy.Ignore,
    )

    _feed(injector, session_writer, topic_attribute, 3)
    _close(writer)

    assert writer.written_record_count == 2
    assert injector._tally.lost() == {"/topic": 1}


@pytest.mark.parametrize("injector_cls, config_cls, topic_attribute", STREAM_BRIDGES)
def test_a_topic_that_cannot_be_created_loses_its_records(
    monkeypatch, tmp_path, injector_cls, config_cls, topic_attribute
):
    monkeypatch.setattr(mcap_module, "MCAPSchemaMetadata", MagicMock())
    monkeypatch.setattr(ros_module, "RosSchemaMetadata", MagicMock())
    injector, _, session_writer = _stream_injector(
        injector_cls,
        config_cls,
        tmp_path,
        [SMALL_TEXT] * 2,
        TopicLevelErrorPolicy.Ignore,
    )
    session_writer.get_topic_writer.return_value = None
    session_writer.topic_create.return_value = None

    _feed(injector, session_writer, topic_attribute, 2)

    assert injector._tally.lost() == {"/topic": 2}


# --- the tally and the status ---


def test_tally_lost_is_offered_minus_written():
    writer = string_topic_writer(MagicMock(), TopicLevelErrorPolicy.Ignore)
    writer.push(string_message(0, SMALL_TEXT))
    writer._finalize()
    tally = _UploadTally()
    tally.offer("/ok", 1)
    tally.track("/ok", writer)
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


# --- standalone entry points ---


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
    monkeypatch.setattr(
        getattr(module, injector_cls), "run", lambda self: status, raising=True
    )
    monkeypatch.setattr(getattr(module, injector_cls), "__init__", lambda s, c: None)

    if exit_code is None:
        getattr(module, entry_point)()
    else:
        with pytest.raises(SystemExit) as raised:
            getattr(module, entry_point)()
        assert raised.value.code == exit_code


def test_lerobot_reports_only_the_lossy_episode(monkeypatch, lerobot_dataset):
    _connect_to_client(monkeypatch, rejects=lambda name: name.endswith("_000001"))
    injector = LeRobotInjector(
        LeRobotInjectionConfig(
            file_path=lerobot_dataset,
            sequence_name="sequence",
            topics_on_error=TopicLevelErrorPolicy.Ignore,
        )
    )

    status = injector.run()

    assert status is InjectionStatus.PARTIAL
    assert injector.incomplete_episodes == [1]
    assert injector.failed_episodes == []


# --- ROS and MCAP: the whole `run()`, records buffered until the topic is closed ---


class _FakeSequence:
    """A sequence writer that, like the real one, finalizes its writers when it closes."""

    def __init__(self, writer):
        self.writer = writer
        self.session_status = MagicMock()

    def get_topic_writer(self, topic):
        return self.writer

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        if self.writer.is_active:
            self.writer._finalize()
        return False


@pytest.mark.parametrize(
    "texts, policy, expected",
    [
        # buffered by `push()`, written only when the sequence closes the topic
        (
            [SMALL_TEXT, SMALL_TEXT],
            TopicLevelErrorPolicy.Ignore,
            InjectionStatus.COMPLETED,
        ),
        (
            [SMALL_TEXT, SMALL_TEXT],
            TopicLevelErrorPolicy.Finalize,
            InjectionStatus.COMPLETED,
        ),
        # `Finalize` discards the buffered record
        (
            [SMALL_TEXT, OVERSIZED_TEXT],
            TopicLevelErrorPolicy.Finalize,
            InjectionStatus.PARTIAL,
        ),
    ],
)
@pytest.mark.parametrize(
    "module, injector_cls, config_cls, topic_attribute",
    [
        (ros_module, RosbagInjector, ROSInjectionConfig, "topic"),
        (mcap_module, MCAPInjector, MCAPInjectionConfig, "channel_name"),
    ],
)
def test_run_reads_the_tally_after_the_sequence_closed(
    monkeypatch,
    tmp_path,
    module,
    injector_cls,
    config_cls,
    topic_attribute,
    texts,
    policy,
    expected,
):
    (tmp_path / "input.mcap").write_bytes(b"data")
    injector, writer, _ = _stream_injector(
        injector_cls, config_cls, tmp_path, texts, policy
    )
    source_message = MagicMock(**{topic_attribute: "/topic"})
    loader = injector._loader
    loader.__enter__.return_value = loader
    loader.__iter__.side_effect = lambda: iter([(source_message, None)] * len(texts))
    client = MagicMock()
    client.sequence_exists.return_value = False
    client.sequence_create.return_value = _FakeSequence(writer)
    client.sequence_handler.return_value.total_size_bytes = 1

    @contextmanager
    def connect(**kwargs):
        yield client

    monkeypatch.setattr(MosaicoClient, "connect", connect)
    monkeypatch.setattr(module, "ProgressManager", MagicMock())
    monkeypatch.setattr(module, "Live", MagicMock())

    assert injector.run() is expected
