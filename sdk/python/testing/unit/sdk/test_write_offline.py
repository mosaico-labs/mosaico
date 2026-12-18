import os
import signal
from collections.abc import Iterable, Iterator
from typing import Any, List

import pyarrow as pa
import pytest

import mosaicolabs as m
from mosaicolabs import SessionLevelErrorPolicy, SessionStatus, Unmodeled
from mosaicolabs.models.core.helpers import resolve_ontology_class

from .fake_flight import FakeServer, fixed, image_message, writing_server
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


def discarded_body() -> bytes:
    return responses_pb2.SessionFinalize(discarded=True).SerializeToString()


def test_ctrl_c_at_create_reply(
    client: m.MosaicoClient, server: FakeServer, caplog: pytest.LogCaptureFixture
) -> None:
    server.reply("sequence_create", fixed())
    server.reply("session_create", interrupt_then(session_body()))
    server.reply("session_abort", fixed())
    server.reply("sequence_delete", fixed())
    seq = client.sequence_create("seq", {}, on_error=SessionLevelErrorPolicy.Delete)
    ran = False
    with pytest.raises(KeyboardInterrupt):
        with seq:
            ran = True
    assert not ran
    assert seq.status is SessionStatus.Error
    assert len(server.bodies("session_abort")) == 1
    assert len(server.bodies("sequence_delete")) == 1
    assert "left open" not in caplog.text


def test_ctrl_c_at_update_reply(
    client: m.MosaicoClient, server: FakeServer, caplog: pytest.LogCaptureFixture
) -> None:
    server.reply("session_create", interrupt_then(session_body()))
    server.reply("session_abort", fixed())
    updater = client.sequence_update("seq", on_error=SessionLevelErrorPolicy.Delete)
    with pytest.raises(KeyboardInterrupt):
        with updater:
            pass
    assert updater.status is SessionStatus.Error
    assert len(server.bodies("session_abort")) == 1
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


def test_empty_session_discarded(
    client: m.MosaicoClient, server: FakeServer, caplog: pytest.LogCaptureFixture
) -> None:
    server.reply("sequence_create", fixed())
    server.reply("session_create", fixed(session_body()))
    server.reply("session_finalize", fixed(discarded_body()))
    with client.sequence_create("seq", {}) as seq:
        pass
    assert seq.status is SessionStatus.Discarded
    assert "the sequence 'seq' is left empty" in caplog.text
    with client.sequence_update("seq") as updater:
        pass
    assert updater.status is SessionStatus.Discarded
    assert caplog.text.count("discarded instead of being finalized") == 2
    assert caplog.text.count("left empty") == 1


def test_empty_reply_finalized(client: m.MosaicoClient, server: FakeServer) -> None:
    server.reply("session_create", fixed(session_body()))
    server.reply("session_finalize", fixed(b""))
    with client.sequence_update("seq") as updater:
        pass
    assert updater.status is SessionStatus.Finalized


@pytest.fixture
def small_server() -> Iterator[FakeServer]:
    fake = writing_server(max_message_size=1 << 20)
    yield fake
    fake.shutdown()


def test_deprecated_record_too_large_status_stays_available() -> None:
    assert m.TopicWriterStatus("record_too_large") is m.TopicWriterStatus.RecordTooLarge


def test_oversized_push_raises(small_server: FakeServer) -> None:
    with m.MosaicoClient.connect("127.0.0.1", small_server.port, timeout=3) as client:
        with client.sequence_create("seq", {}) as seq:
            topic = seq.topic_create("/images", {}, m.CompressedImage)
            topic.push(image_message(0, 10))
            with pytest.raises(ValueError, match="dropped for topic '/images'"):
                topic.push(image_message(5, 2 << 20))
            assert topic.status is m.TopicWriterStatus.RaisedException
            assert topic.dropped_record_count == 1
            topic.push(image_message(1, 10))
            assert topic.status is m.TopicWriterStatus.Active
        assert topic.dropped_record_count == 1
    assert topic.written_record_count == 2
    assert small_server.uploaded_timestamps() == [0, 1]
    assert small_server.bodies("topic_notification_create") == []


def test_ignore_policy_keeps_the_other_records(small_server: FakeServer) -> None:
    with m.MosaicoClient.connect("127.0.0.1", small_server.port, timeout=3) as client:
        with client.sequence_create("seq", {}) as seq:
            topic = seq.topic_create(
                "/images",
                {},
                m.CompressedImage,
                on_error=m.TopicLevelErrorPolicy.Ignore,
            )
            for timestamp_ns, size in enumerate([10, 2 << 20, 10]):
                with topic:
                    topic.push(image_message(timestamp_ns, size))
    assert topic.status is m.TopicWriterStatus.Finalized
    assert topic.dropped_record_count == 1
    assert topic.written_record_count == 2
    assert small_server.uploaded_timestamps() == [0, 2]
    notes = small_server.bodies("topic_notification_create")
    assert len(notes) == 1
    assert b"dropped for topic '/images'" in notes[0]


def test_finalize_policy_sends_buffered(small_server: FakeServer) -> None:
    with m.MosaicoClient.connect("127.0.0.1", small_server.port, timeout=3) as client:
        with client.sequence_create("seq", {}) as seq:
            topic = seq.topic_create(
                "/images",
                {},
                m.CompressedImage,
                on_error=m.TopicLevelErrorPolicy.Finalize,
            )
            for timestamp_ns, size in enumerate([10, 2 << 20]):
                with topic:
                    topic.push(image_message(timestamp_ns, size))
            assert topic.status is m.TopicWriterStatus.FinalizedWithError
    assert topic.dropped_record_count == 1
    assert topic.written_record_count == 1
    assert small_server.uploaded_timestamps() == [0]


@pytest.mark.parametrize(
    "error, sent",
    [(RuntimeError("boom"), [0, 1]), (KeyboardInterrupt(), [])],
    ids=["error", "ctrl_c"],
)
def test_report_policy_sends_buffered(
    small_server: FakeServer, error: BaseException, sent: List[int]
) -> None:
    small_server.reply("sequence_notification_create", fixed())
    topics: List[m.TopicWriter] = []
    with m.MosaicoClient.connect("127.0.0.1", small_server.port, timeout=3) as client:
        with pytest.raises(type(error)):
            with client.sequence_create("seq", {}) as seq:
                topics.append(seq.topic_create("/images", {}, m.CompressedImage))
                for timestamp_ns in range(2):
                    topics[0].push(image_message(timestamp_ns, 10))
                raise error
    assert topics[0].status is m.TopicWriterStatus.FinalizedWithError
    assert topics[0].written_record_count == len(sent)
    assert small_server.uploaded_timestamps() == sent
    assert len(small_server.bodies("session_finalize")) == 1


def test_written_count_final(small_server: FakeServer) -> None:
    schema = pa.schema(list(m.CompressedImage.__msco_pyarrow_struct__))
    rows = [{"data": b"\0" * 10, "format": "jpeg"}] * 3
    with m.MosaicoClient.connect("127.0.0.1", small_server.port, timeout=3) as client:
        with client.sequence_create("seq", {}) as seq:
            topic = seq.topic_create("/images", {}, m.CompressedImage)
            topic.push(image_message(0, 10))
            topic.push_batch(
                pa.array([1, 2, 3], pa.int64()),
                pa.RecordBatch.from_pylist(rows, schema=schema),
            )
    assert topic.written_record_count == 4
    assert small_server.uploaded_timestamps() == [0, 1, 2, 3]


UNION = pa.UnionArray.from_sparse(
    pa.array([0, 1, 0, 1, 0, 1], pa.int8()),
    [pa.array([None, 1, 2, 3, 4, 5], pa.int64()), pa.array(list("abcdef"))],
)
VIEWS = pa.array([None, [1], [2, 3]], pa.list_view(pa.int64()))


@pytest.mark.parametrize(
    "column",
    [
        pa.ListArray.from_arrays([0, 2, 4, 6], UNION),
        UNION,
        pa.ListArray.from_arrays([0, 1, 2, 3], VIEWS),
        pa.StructArray.from_arrays([VIEWS], ["views"]),
    ],
    ids=["union_list", "union", "view_list", "view_struct"],
)
def test_push_sliced_batch(small_server: FakeServer, column: pa.Array) -> None:
    batch = pa.record_batch({"value": column}).slice(1)
    ontology = resolve_ontology_class(
        ontology_tag="TestSlicedBatch", schema=pa.struct(list(batch.schema))
    )
    with m.MosaicoClient.connect("127.0.0.1", small_server.port, timeout=3) as client:
        with client.sequence_create("seq", {}) as seq:
            topic = seq.topic_create("/sliced", {}, ontology)
            topic.push_batch(pa.array(range(len(batch)), pa.int64()), batch)
    uploaded = pa.Table.from_batches(small_server.uploads)
    assert uploaded.column("value").to_pylist() == batch.column("value").to_pylist()


class _Doubled:
    def __init__(self) -> None:
        self.x, self.y, self.z = 1.0, 2.0, 3.0
        self.covariance = self.covariance_type = self.header = None

    def __getattribute__(self, name: str) -> Any:
        value = object.__getattribute__(self, name)
        return value * 2 if name in ("x", "y", "z") else value


def test_plain_objects_read_by_getattr(small_server: FakeServer) -> None:
    zero = m.Vector3d(x=0.0, y=0.0, z=0.0)
    imu = m.IMU.model_construct(acceleration=_Doubled(), angular_velocity=zero)
    with m.MosaicoClient.connect("127.0.0.1", small_server.port, timeout=3) as client:
        with client.sequence_create("seq", {}) as seq:
            topic = seq.topic_create("/imu", {}, m.IMU)
            topic.push(m.Message(timestamp_ns=0, data=imu))
    uploaded = pa.Table.from_batches(small_server.uploads)
    (row,) = uploaded.column("acceleration").to_pylist()
    assert (row["x"], row["y"], row["z"]) == (2.0, 4.0, 6.0)
