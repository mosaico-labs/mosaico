"""
Tests of the loaders that read from Mosaico, when the user metadata they need cannot be read.
"""

import threading
from typing import Iterator

import pyarrow as pa
import pyarrow.flight as fl
import pytest
from rosbags.typesys import Stores

import mosaicolabs as m
from mosaicolabs.bridges.lerobot.mosaico_loader import MosaicoToLeRobotLoader
from mosaicolabs.bridges.mcap import MosaicoToMCAPLoader
from mosaicolabs.bridges.ros import MosaicoToROSLoader
from mosaicolabs.bridges.topic_status import TopicStatus
from mosaicolabs.bridges.ulog import MosaicoToULogLoader
from testing.unit.sdk.fake_flight import FakeServer
from testing.unit.sdk.proto import requests_pb2

LOADERS = {
    "ros": lambda client: MosaicoToROSLoader(client, Stores.LATEST, "seq"),
    "mcap": lambda client: MosaicoToMCAPLoader(client, "seq"),
    "ulog": lambda client: MosaicoToULogLoader(client, "seq"),
    "lerobot": lambda client: MosaicoToLeRobotLoader(client, ["seq"]),
}


@pytest.fixture
def server() -> Iterator[FakeServer]:
    fake = FakeServer()
    yield fake
    fake.shutdown()


@pytest.fixture
def client(server) -> Iterator[m.MosaicoClient]:
    with m.MosaicoClient.connect("127.0.0.1", server.port, timeout=3) as c:
        yield c


def _before_metadata(server, action):
    """Calls `action` with the locator of each request for user metadata, before the server
    answers it."""
    for lookup in ("sequence_metadata", "topic_metadata"):

        def reply(body, lookup=lookup):
            action(*requests_pb2.ResourceLocators.FromString(body).locators)
            return [server.lookup(lookup, body)]

        server.reply(lookup, reply)


def test_unreadable_topic_rejected(client, server, caplog):
    """A topic is rejected with a warning that says why its user metadata cannot be read, here
    because it is not text, the server refuses the request or the topic was just deleted. The
    other topics are loaded."""
    server.sequences["seq"] = {
        "/bin": b"\xff",
        "/denied": b"",
        "/gone": b"",
        "/invalid": b"",
        "/ok": b'{"_ros_": {"msgtype": "sensor_msgs/msg/Imu"}}',
    }
    refusals = {
        "seq/denied": fl.FlightUnauthorizedError("no permission"),
        "seq/invalid": pa.ArrowInvalid("not a topic"),
    }

    def refuse_or_delete(locator):
        if locator in refusals:
            raise refusals[locator]
        server.missing.add("seq/gone")

    _before_metadata(server, refuse_or_delete)
    loader = LOADERS["ros"](client)

    with caplog.at_level("WARNING", logger="mosaicolabs"):
        assert loader.topics == ["/ok"]

    assert loader.rejected_topics == [
        ("/bin", TopicStatus.UNREADABLE_METADATA),
        ("/denied", TopicStatus.UNREADABLE_METADATA),
        ("/gone", TopicStatus.UNREADABLE_METADATA),
        ("/invalid", TopicStatus.UNREADABLE_METADATA),
    ]
    assert "topic 'seq/bin': user metadata is not UTF-8" in caplog.text
    assert "Skipping topic '/denied': Unreadable metadata. no permission" in caplog.text
    assert "topic 'seq/gone' not found" in caplog.text
    assert "Skipping topic '/invalid': Unreadable metadata. not a topic" in caplog.text


def test_unreadable_sequence_dropped(client, server, caplog):
    """The LeRobot export drops a sequence deleted before its user metadata is read."""
    server.sequences["seq"] = {"/timeseries": b""}
    _before_metadata(server, lambda locator: server.sequences.clear())
    loader = LOADERS["lerobot"](client)

    with caplog.at_level("WARNING", logger="mosaicolabs"):
        assert loader.dropped_sequences == ["seq"]

    assert "Episode of sequence 'seq' dropped: sequence 'seq' not found" in caplog.text


@pytest.mark.parametrize("name", LOADERS)
def test_closed_client_stops(client, server, name):
    """A client closed while the user metadata is read stops the loader: no topic or sequence
    is rejected for it."""
    server.sequences["seq"] = {"/timeseries": b""}
    stopped = threading.Event()

    def close_client(locator):
        client.close()
        # An answer that arrives together with the close would be returned
        stopped.wait(10)

    _before_metadata(server, close_client)

    with pytest.raises(m.StreamClosedError):
        LOADERS[name](client).topics
    stopped.set()
