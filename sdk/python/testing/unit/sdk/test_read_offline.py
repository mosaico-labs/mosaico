import logging
import warnings
from collections.abc import Iterator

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
    server.sequences["seq"] = {"/b": b"", "/gone": b"", "/bin": b"\xff", "/a": b""}
    server.missing.add("seq/gone")
    with caplog.at_level(logging.ERROR, logger="mosaicolabs.handlers.sequence_handler"):
        handler = client.sequence_handler("seq")
    assert handler.topics == ["/a", "/b"]
    skipped = [
        r.getMessage()
        for r in caplog.records
        if r.name == "mosaicolabs.handlers.sequence_handler"
    ]
    assert len(skipped) == 2 and all(
        r.startswith("Skipping a topic whose metadata cannot be read: ")
        for r in skipped
    )
    assert "topic 'seq/gone' not found" in skipped[0]
    assert "topic 'seq/bin': user metadata is not UTF-8" in skipped[1]
    with pytest.raises(m.ServerError, match="user metadata is not UTF-8"):
        handler.topic_handler("/bin", ontology_type=IMU)
    assert handler.topic_handler("/a", ontology_type=IMU).name == "/a"
    caplog.clear()
    with caplog.at_level(logging.ERROR, logger="mosaicolabs.handlers.sequence_handler"):
        handler.reload()
    assert (
        len(
            [
                r
                for r in caplog.records
                if r.name == "mosaicolabs.handlers.sequence_handler"
            ]
        )
        == 2
    )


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
