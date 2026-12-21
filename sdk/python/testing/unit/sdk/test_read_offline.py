import logging
import signal
import threading
import time
import warnings
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any, List

import pyarrow as pa
import pytest

import mosaicolabs as m
from mosaicolabs import IMU, Vector3d

from .fake_flight import FakeServer


@pytest.fixture
def server() -> Iterator[FakeServer]:
    fake = FakeServer()
    yield fake
    fake.shutdown()


@pytest.fixture
def client(server: FakeServer) -> Iterator[m.MosaicoClient]:
    with m.MosaicoClient.connect("127.0.0.1", server.port, timeout=3) as c:
        yield c


def test_unreadable_topic_skipped(
    client: m.MosaicoClient, server: FakeServer, caplog: pytest.LogCaptureFixture
) -> None:
    server.sequences["seq"] = {"/b": b"", "/gone": b"", "/a": b""}
    server.missing.add("seq/gone")
    error = "topic 'seq/gone' not found"
    skipped = [f"Skipping a topic whose metadata cannot be read: '{error}'"]
    log = "mosaicolabs.handlers.sequence_handler"
    with caplog.at_level(logging.ERROR, logger=log):
        handler = client.sequence_handler("seq")
    assert handler.topics == ["/a", "/b"]
    assert [r.getMessage() for r in caplog.records if r.name == log] == skipped
    with pytest.raises(m.TopicNotFoundError, match=error):
        handler.topic_handler("/gone", ontology_type=IMU)
    assert handler.topic_handler("/a", ontology_type=IMU).name == "/a"
    caplog.clear()
    with caplog.at_level(logging.ERROR, logger=log):
        handler.reload()
    assert [r.getMessage() for r in caplog.records if r.name == log] == skipped


def test_lazy_metadata(client: m.MosaicoClient, server: FakeServer) -> None:
    def sent() -> List[int]:
        actions = ("sequence_metadata", "topic_metadata")
        return [len(server.bodies(action)) for action in actions]

    server.sequences["seq"] = {"/a": b'{"rate": 100}', "/b": b""}
    sequence = client.sequence_handler("seq")
    listed = [sequence.topic_handler("/a") for _ in range(2)]
    direct = client.topic_handler("seq", "/a")
    assert sent() == [0, 0]
    for _ in range(2):
        assert sequence.user_metadata == {}
        for topic in (*listed, direct):
            assert topic.user_metadata == {"rate": 100}
            assert topic.user_metadata is topic.user_metadata
    assert sent() == [1, 2]
    sequence.reload()
    assert sent() == [1, 2]
    assert sequence.user_metadata == {}
    assert sequence.topic_handler("/a").user_metadata == {"rate": 100}
    assert sent() == [2, 3]


def test_unreadable_metadata(client: m.MosaicoClient, server: FakeServer) -> None:
    server.sequences["seq"] = {"/bin": b"\xff", "/list": b"[1]"}
    sequence = client.sequence_handler("seq")
    assert sequence.topics == ["/bin", "/list"]
    for name, problem in (
        ("/bin", "is not UTF-8: invalid utf-8 sequence of 1 bytes from index 0"),
        ("/list", "is an array, not a JSON object"),
    ):
        topic = sequence.topic_handler(name)
        with pytest.raises(m.ServerError) as e:
            topic.user_metadata
        assert str(e.value) == f"topic 'seq{name}': user metadata {problem}"
    gone = sequence.topic_handler("/bin")
    server.missing.add("seq/bin")
    with pytest.raises(m.TopicNotFoundError, match="topic 'seq/bin' not found"):
        gone.user_metadata
    server.sequences.clear()
    with pytest.raises(m.SequenceNotFoundError, match="sequence 'seq' not found"):
        sequence.user_metadata


def test_metadata_after_close(client: m.MosaicoClient, server: FakeServer) -> None:
    server.sequences["seq"] = {"/a": b'{"rate": 100}'}
    read, unread = client.sequence_handler("seq"), client.sequence_handler("seq")
    read_topic, unread_topic = read.topic_handler("/a"), unread.topic_handler("/a")
    assert read.user_metadata == {}
    assert read_topic.user_metadata == {"rate": 100}
    client.close()
    assert read.user_metadata == {}
    assert read_topic.user_metadata == {"rate": 100}
    for handler in (unread, unread_topic):
        with pytest.raises(m.StreamClosedError, match="client closed"):
            handler.user_metadata


def test_merge_newer_topic(client: m.MosaicoClient, server: FakeServer) -> None:
    server.sequences["seq"] = {"/a": b""}
    sequence = client.sequence_handler("seq")
    server.sequences["seq"] = {"/a": b"", "/new": b""}
    for topic in ("/new", client.topic_handler("seq", "/new")):
        with pytest.raises(m.TopicNotFoundError, match="'seq/new' not found.*reload"):
            sequence.get_data_streamer([topic])
    sequence.reload()
    for topic in ("/new", client.topic_handler("seq", "/new")):
        with sequence.get_data_streamer([topic]) as stream:
            assert [t.name for t in stream.topics] == ["/new"]


def test_default_ontology_type(client: m.MosaicoClient, server: FakeServer) -> None:
    server.sequences["seq"] = {"/imu": b""}
    for handler in (
        client.topic_handler("seq", "/imu"),
        client.sequence_handler("seq").topic_handler("/imu"),
    ):
        assert repr(handler) == "TopicHandler('seq', '/imu', IMU)"


def test_get_data_type_deprecated() -> None:
    imu = IMU(
        acceleration=Vector3d(x=1, y=2, z=3), angular_velocity=Vector3d(x=0, y=0, z=0)
    )
    msg = m.Message(timestamp_ns=1, data=imu)
    with pytest.warns(
        FutureWarning, match=r"get_data\(target_type\) is deprecated"
    ) as record:
        assert msg.get_data(IMU) is imu
    assert [w.filename for w in record] == [__file__]
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        assert msg.get_data() is imu


def test_message_timestamp() -> None:
    imu = IMU(
        acceleration=Vector3d(x=1, y=2, z=3), angular_velocity=Vector3d(x=0, y=0, z=0)
    )
    assert m.Message(timestamp_ns=True, data=imu).timestamp_ns == 1
    for bad in (1.5, "1", 2**63, None):
        with pytest.raises(
            m.InvalidArgumentError, match="'timestamp_ns' must be an int64"
        ):
            m.Message(timestamp_ns=bad, data=imu)  # pyright: ignore[reportArgumentType]


@pytest.fixture
def topic(client: m.MosaicoClient, server: FakeServer) -> m.TopicHandler:
    server.sequences["seq"] = {"/imu": b""}
    return client.topic_handler("seq", "/imu")


@pytest.fixture
def reader(topic: m.TopicHandler) -> pa.RecordBatchReader:
    return pa.RecordBatchReader.from_stream(topic.get_batch_streamer())


@contextmanager
def alarm(handler: Callable[[], object]) -> Iterator[None]:
    old = signal.signal(signal.SIGALRM, lambda signum, frame: handler())
    signal.setitimer(signal.ITIMER_REAL, 0.2)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, old)


def test_metadata_in_handler(client: m.MosaicoClient, server: FakeServer) -> None:
    def slow(body: bytes) -> List[bytes]:
        time.sleep(0.5)
        return [server.lookup("topic_metadata", body)]

    server.sequences["seq"] = {"/a": b'{"rate": 100}'}
    server.reply("topic_metadata", slow)
    topic = client.topic_handler("seq", "/a")
    seen: List[Any] = []
    with alarm(lambda: seen.append(topic.user_metadata)):
        assert topic.user_metadata == {"rate": 100}
    assert seen == [{"rate": 100}]


def test_iterate_after_export(topic: m.TopicHandler) -> None:
    streamer = topic.get_batch_streamer()
    pa.RecordBatchReader.from_stream(streamer).close()
    with pytest.raises(m.StreamClosedError, match="exported"):
        next(streamer)


def test_close_in_handler(reader: pa.RecordBatchReader) -> None:
    with alarm(reader.close), pytest.raises(pa.ArrowInvalid, match="closed"):
        reader.read_next_batch()


def test_close_in_thread(reader: pa.RecordBatchReader) -> None:
    closer = threading.Timer(0.2, reader.close)
    closer.start()
    with pytest.raises(pa.ArrowInvalid, match="closed"):
        reader.read_next_batch()
    closer.join()


def test_reader_in_use(reader: pa.RecordBatchReader) -> None:
    def read_then_close() -> None:
        with alarm(reader.close), pytest.raises(OSError, match="in use"):
            reader.read_next_batch()
        reader.close()

    with alarm(read_then_close), pytest.raises(pa.ArrowInvalid, match="closed"):
        reader.read_next_batch()


def test_read_in_handler(topic: m.TopicHandler, reader: pa.RecordBatchReader) -> None:
    streamer = topic.get_batch_streamer()

    def read_then_close() -> None:
        with alarm(reader.close), pytest.raises(pa.ArrowInvalid, match="closed"):
            reader.read_next_batch()
        streamer.close()

    with alarm(read_then_close), pytest.raises(m.StreamClosedError):
        next(streamer)
