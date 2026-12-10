import os
import signal
from collections.abc import Iterable, Iterator

import pytest

import mosaicolabs as m
from mosaicolabs import SessionLevelErrorPolicy, SessionStatus, Unmodeled

from .fake_flight import FakeServer, fixed
from .proto import responses_pb2


@pytest.fixture
def server() -> Iterator[FakeServer]:
    fake = FakeServer()
    yield fake
    fake.shutdown()


@pytest.fixture
def client(server: FakeServer) -> Iterator[m.MosaicoClient]:
    with m.MosaicoClient.connect("127.0.0.1", server.port, timeout=3) as c:
        yield c


def interrupt_then(*chunks: bytes):
    def reply(body: bytes) -> Iterable[bytes]:
        os.kill(os.getpid(), signal.SIGINT)
        return list(chunks)

    return reply


def session_body() -> bytes:
    return responses_pb2.SessionCreate(locator="seq:1", uuid="u").SerializeToString()


def test_ctrl_c_at_create_reply(
    client: m.MosaicoClient, server: FakeServer, caplog: pytest.LogCaptureFixture
) -> None:
    server.reply("sequence_create", fixed())
    server.reply("session_create", interrupt_then(session_body()))
    server.reply("session_delete", fixed())
    server.reply("sequence_delete", fixed())
    seq = client.sequence_create("seq", {}, on_error=SessionLevelErrorPolicy.Delete)
    ran = False
    with pytest.raises(KeyboardInterrupt):
        with seq:
            ran = True
    assert not ran
    assert seq.status is SessionStatus.Error
    assert len(server.bodies("session_delete")) == 1
    assert len(server.bodies("sequence_delete")) == 1
    assert "left open" not in caplog.text


def test_ctrl_c_at_update_reply(
    client: m.MosaicoClient, server: FakeServer, caplog: pytest.LogCaptureFixture
) -> None:
    server.reply("session_create", interrupt_then(session_body()))
    server.reply("session_delete", fixed())
    updater = client.sequence_update("seq", on_error=SessionLevelErrorPolicy.Delete)
    with pytest.raises(KeyboardInterrupt):
        with updater:
            pass
    assert updater.status is SessionStatus.Error
    assert len(server.bodies("session_delete")) == 1
    assert server.bodies("sequence_delete") == []
    assert "left open" not in caplog.text


def test_unmodeled_topic_refused(client: m.MosaicoClient, server: FakeServer) -> None:
    server.reply("sequence_create", fixed())
    server.reply("session_create", fixed(session_body()))
    server.reply("session_finalize", fixed())
    with client.sequence_create("seq", {}) as seq:
        with pytest.raises(m.InvalidArgumentError, match="msg.ontology_type"):
            seq.topic_create("/t", None, Unmodeled)
    assert server.bodies("topic_create") == []
    assert seq.status is SessionStatus.Finalized
