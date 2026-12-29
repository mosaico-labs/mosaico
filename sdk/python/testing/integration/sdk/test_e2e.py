import gc
import logging
import os
import random
import signal
import sys
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any, Callable, Dict, List, Optional, Tuple, Type, cast

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pytest

import mosaicolabs as m
from mosaicolabs import (
    GPS,
    IMU,
    CompressedImage,
    Floating64,
    Header,
    Image,
    ImageFormat,
    Message,
    Point3d,
    Quaternion,
    SequenceOrder,
    SequencePage,
    Serializable,
    SessionLevelErrorPolicy,
    SessionStatus,
    Time,
    TopicLevelErrorPolicy,
    TopicWriterStatus,
    Unmodeled,
    Vector3d,
    _core,
)
from mosaicolabs.handlers.internal import arrow
from mosaicolabs.handlers.internal.schema import wire_schema
from mosaicolabs.models.core.helpers import resolve_ontology_class
from mosaicolabs.models.core.internal.helpers import _fix_empty_dicts
from testing.sdk_data import (
    PAYLOAD,
    STEP_NS,
    T0,
    imu_batch,
    imu_rows,
    random_objects,
    timestamps,
    write_imu,
)

from .conftest import Connect, Proxy

N = 2500


@pytest.mark.connection
def test_roundtrip(client: m.MosaicoClient, name: str) -> None:
    with client.sequence_create(name, {"driver": "a", "n": 1}) as seq:
        topic = seq.topic_create("imu", {"rate": 1000}, IMU)
        write_imu(topic, N, batch=700)
    assert seq.status is SessionStatus.Finalized
    assert topic.status is TopicWriterStatus.Finalized

    handler = client.sequence_handler(name)
    assert handler.topics == ["/imu"]
    assert handler.user_metadata == {"driver": "a", "n": 1}
    assert handler.timestamp_ns_min == T0
    assert handler.timestamp_ns_max == T0 + (N - 1) * STEP_NS

    imu = handler.topic_handler("/imu", ontology_type=IMU)
    assert imu.ontology_tag == "IMU"
    assert imu.user_metadata == {"rate": 1000}
    count = 0
    for i, msg in enumerate(imu.get_data_streamer()):
        assert msg.timestamp_ns == T0 + i * STEP_NS
        assert msg.data.acceleration.x == float(i)
        assert msg.data.angular_velocity.z == float(-i)
        assert msg.data.header.frame_id == "imu"
        assert msg.data.header.timestamp.seconds == i
        assert (msg.data.orientation is None) == bool(i % 2)
        count += 1
    assert count == N

    first = next(iter(imu.get_data_streamer()))
    model = first.get_data()
    assert isinstance(model, IMU)
    assert model.acceleration.z == 9.81
    with pytest.warns(FutureWarning):
        assert first.get_data(Image) is None

    window = imu.get_data_streamer(T0 + 100 * STEP_NS, T0 + 200 * STEP_NS)
    assert [msg.data.acceleration.x for msg in window] == [
        float(i) for i in range(100, 200)
    ]

    assert sum(b.num_rows for b in imu.get_batch_streamer()) == N
    assert (
        pa.RecordBatchReader.from_stream(imu.get_batch_streamer()).read_all().num_rows
        == N
    )
    table = imu.to_arrow()
    assert table.num_rows == N
    assert pc.struct_field(table.column("acceleration"), "x").to_pylist() == [
        float(i) for i in range(N)
    ]
    df = imu.to_pandas(T0, T0 + 10 * STEP_NS)
    assert len(df) == 10
    assert "acceleration.x" in df.columns
    assert df["timestamp_ns"].dtype == "int64"


def test_errors(client: m.MosaicoClient, name: str) -> None:
    with pytest.raises(m.SequenceNotFoundError):
        client.sequence_handler(name)
    with client.sequence_create(name, {}) as seq:
        write_imu(seq.topic_create("/imu", {}, IMU), 10)
    with pytest.raises(m.TopicNotFoundError):
        client.topic_handler(name, "/nope", ontology_type=IMU)
    with pytest.raises(m.TopicNotFoundError):
        client.sequence_handler(name).topic_handler("/nope", ontology_type=IMU)
    with pytest.raises(m.OntologyMismatchError):
        client.topic_handler(name, "/imu", ontology_type=Image)
    with pytest.raises(m.InvalidArgumentError):
        client.topic_handler(name, "/imu", ontology_type=dict)  # pyright: ignore[reportArgumentType]
    with pytest.raises(m.InvalidArgumentError):
        client.topic_handler(name, "/nope", ontology_type=dict)  # pyright: ignore[reportArgumentType]
    with pytest.raises(m.InvalidArgumentError):
        client.sequence_handler(name).topic_handler("/nope", ontology_type=dict)  # pyright: ignore[reportArgumentType]
    with pytest.raises(m.InvalidArgumentError):
        client.sequence_handler("a/b")
    for bad in ("a/b", "", "bad name!"):
        with pytest.raises(m.InvalidArgumentError):
            client.sequence_create(bad, {})


def test_close(client: m.MosaicoClient, name: str) -> None:
    with client.sequence_create(name, {}) as seq:
        write_imu(seq.topic_create("/imu", {}, IMU), N, batch=100)
    imu = client.topic_handler(name, "/imu", ontology_type=IMU)

    stream = imu.get_data_streamer()
    next(stream)
    stream.close()
    with pytest.raises(m.StreamClosedError):
        next(stream)

    batches = imu.get_batch_streamer()
    other = imu.get_data_streamer()
    next(batches)
    next(other)
    imu.close()
    with pytest.raises(m.StreamClosedError):
        next(batches)
    with pytest.raises(m.StreamClosedError):
        next(other)
    assert sum(b.num_rows for b in imu.get_batch_streamer()) == N

    with imu.get_batch_streamer() as scoped:
        next(scoped)
    with pytest.raises(m.StreamClosedError):
        next(scoped)

    a = imu.get_data_streamer()
    b = imu.get_data_streamer()
    assert next(a).timestamp_ns == next(b).timestamp_ns == T0


def test_client_close(name: str, connect: Connect) -> None:
    c = connect()
    with c:
        c.list_sequences()
    with pytest.raises(m.MosaicoError):
        c.list_sequences()
    with pytest.raises(m.MosaicoError):
        c.sequence_handler(name)


def test_policy_delete(client: m.MosaicoClient, name: str) -> None:
    seq = client.sequence_create(name, {}, on_error=SessionLevelErrorPolicy.Delete)
    with pytest.raises(RuntimeError, match="boom"):
        with seq:
            write_imu(seq.topic_create("/imu", {}, IMU), 100)
            raise RuntimeError("boom")
    assert seq.status is SessionStatus.Error
    with pytest.raises(m.SequenceNotFoundError):
        client.sequence_handler(name)


def test_policy_report(client: m.MosaicoClient, name: str) -> None:
    seq = client.sequence_create(name, {}, on_error=SessionLevelErrorPolicy.Report)
    topics: List[m.TopicWriter] = []
    with pytest.raises(RuntimeError, match="boom"):
        with seq:
            topics.append(seq.topic_create("/imu", {}, IMU))
            write_imu(topics[0], 300)
            raise RuntimeError("boom")
    topic = topics[0]
    assert seq.status is SessionStatus.Error
    assert topic.status is TopicWriterStatus.FinalizedWithError
    assert topic.last_error == "boom"
    imu = client.topic_handler(name, "/imu", ontology_type=IMU)
    assert imu.to_arrow().num_rows == 300


def test_topic_status(client: m.MosaicoClient, name: str) -> None:
    seq = client.sequence_create(name, {})
    with pytest.raises(RuntimeError):
        seq.topic_create("/imu", {}, IMU)
    with seq:
        topic = seq.topic_create("/imu", {}, IMU, on_error=TopicLevelErrorPolicy.Raise)
        assert topic.status is TopicWriterStatus.Active
        assert seq.topic_writer("imu") is topic
        assert seq.topic_writer_exists("imu")
        assert seq.list_topic_writers() == ["/imu"]
        with pytest.raises(m.TopicNotFoundError):
            seq.topic_writer("/other")
        with pytest.raises(m.AlreadyExistsError):
            seq.topic_create("/imu", {}, IMU)

        backwards = pa.array([T0 + 2, T0 + 1], pa.int64())
        with pytest.raises(m.InvalidArgumentError):
            topic.push_batch(backwards, imu_batch(0, 2))
        assert topic.status is TopicWriterStatus.RaisedException
        assert topic.last_error is not None
        assert topic.is_active

        with pytest.raises(m.SchemaError):
            topic.push_batch(
                timestamps(0, 2), pa.RecordBatch.from_pydict({"x": [1.0, 2.0]})
            )
        assert topic.status is TopicWriterStatus.RaisedException
        assert topic.last_error is not None and "columns" in topic.last_error
        with pytest.raises(m.InvalidArgumentError):
            topic.push_batch(timestamps(0, 3), imu_batch(0, 2))
        assert topic.last_error is not None and "rows" in topic.last_error
        with pytest.raises(m.InvalidArgumentError):
            topic.push(None)  # pyright: ignore[reportArgumentType]

        write_imu(topic, 50)
        assert topic.status is TopicWriterStatus.Active
        assert topic.last_error is None
        assert topic.dropped_record_count == 0
    assert topic.status is TopicWriterStatus.Finalized
    assert not topic.is_active
    with pytest.raises(m.StreamClosedError):
        write_imu(topic, 1)
    assert (
        client.topic_handler(name, "/imu", ontology_type=IMU).to_arrow().num_rows == 50
    )


def test_topic_policy(client: m.MosaicoClient, name: str) -> None:
    with client.sequence_create(name, {}) as seq:
        finalize = seq.topic_create(
            "/finalize", {}, IMU, on_error=TopicLevelErrorPolicy.Finalize
        )
        with finalize:
            write_imu(finalize, 20)
            with pytest.raises(m.InvalidArgumentError):
                finalize.push_batch(pa.array([T0 + 1, T0], pa.int64()), imu_batch(0, 2))
            assert finalize.status is TopicWriterStatus.RaisedException
            assert finalize.is_active
            raise RuntimeError("sensor lost")
        assert finalize.status is TopicWriterStatus.FinalizedWithError
        assert finalize.last_error == "sensor lost"
        with pytest.raises(m.StreamClosedError):
            write_imu(finalize, 1)

        ignore = seq.topic_create(
            "/ignore", {}, IMU, on_error=TopicLevelErrorPolicy.Ignore
        )
        with ignore:
            write_imu(ignore, 5)
            raise RuntimeError("glitch")
        assert ignore.status is TopicWriterStatus.IgnoredLastError
        ignore.push_batch(timestamps(5, 5), imu_batch(5, 5))
        assert ignore.status is TopicWriterStatus.Active

        raise_policy = seq.topic_create("/raise", {}, IMU)
        with pytest.raises(RuntimeError, match="boom"):
            with raise_policy:
                raise RuntimeError("boom")
        assert raise_policy.status is TopicWriterStatus.RaisedException
    assert (
        client.topic_handler(name, "/finalize", ontology_type=IMU).to_arrow().num_rows
        == 20
    )
    assert (
        client.topic_handler(name, "/ignore", ontology_type=IMU).to_arrow().num_rows
        == 10
    )
    assert any(
        "sensor lost" in n.message
        for n in client.list_topic_notifications(name, "/finalize")
    )
    assert any(
        "glitch" in n.message for n in client.list_topic_notifications(name, "/ignore")
    )
    assert client.list_topic_notifications(name, "/raise") == []


def test_finalize_early(client: m.MosaicoClient, name: str) -> None:
    with client.sequence_create(name, {}) as seq:
        done = seq.topic_create("/done", {}, IMU)
        broken = seq.topic_create("/broken", {}, IMU)
        other = seq.topic_create("/other", {}, IMU)
        write_imu(done, 30)
        write_imu(broken, 10)
        done.finalize()
        assert done.status is TopicWriterStatus.Finalized
        assert not done.is_active
        done.finalize()
        assert done.status is TopicWriterStatus.Finalized
        with pytest.raises(m.StreamClosedError):
            write_imu(done, 1)
        broken._finalize(error=RuntimeError("camera unplugged"))
        assert broken.status is TopicWriterStatus.FinalizedWithError
        assert broken.last_error == "camera unplugged"
        assert not broken.is_active
        write_imu(other, 40)
    assert seq.status is SessionStatus.Finalized
    assert (
        client.topic_handler(name, "/done", ontology_type=IMU).to_arrow().num_rows == 30
    )
    assert (
        client.topic_handler(name, "/broken", ontology_type=IMU).to_arrow().num_rows
        == 10
    )
    assert (
        client.topic_handler(name, "/other", ontology_type=IMU).to_arrow().num_rows
        == 40
    )
    assert any(
        "camera unplugged" in n.message
        for n in client.list_topic_notifications(name, "/broken")
    )


def test_timestamp_order(client: m.MosaicoClient, name: str) -> None:
    with client.sequence_create(name, {}) as seq:
        topic = seq.topic_create("/imu", {}, IMU)
        topic.push_batch([T0, T0, T0 + 1], imu_batch(0, 3))
        topic.push_batch([T0 + 1, T0 + 2], imu_batch(3, 2))
        with pytest.raises(m.InvalidArgumentError, match="across pushes"):
            topic.push_batch([T0 + 1, T0 + 5], imu_batch(5, 2))
        with pytest.raises(m.InvalidArgumentError, match="non-decreasing"):
            topic.push_batch([T0 + 4, T0 + 3], imu_batch(5, 2))
        with pytest.raises(m.SchemaError):
            topic.push_batch([T0], pa.RecordBatch.from_pydict({"x": [1.0]}))
        topic.push_batch([T0 + 2], imu_batch(5, 1))
        assert topic.status is TopicWriterStatus.Active
    table = client.topic_handler(name, "/imu", ontology_type=IMU).to_arrow()
    assert table.column("timestamp_ns").to_pylist() == [
        T0,
        T0,
        T0 + 1,
        T0 + 1,
        T0 + 2,
        T0 + 2,
    ]


def test_push_stream_and_flush_policy(client: m.MosaicoClient, name: str) -> None:
    wire = pa.schema([pa.field("timestamp_ns", pa.int64(), nullable=False), *PAYLOAD])
    batches = [
        pa.RecordBatch.from_arrays(
            [timestamps(s, 100), *imu_batch(s, 100).columns], schema=wire
        )
        for s in range(0, 1000, 100)
    ]
    with client.sequence_create(name, {}) as seq:
        topic = seq.topic_create("/imu", {}, IMU)
        topic.set_flush_policy(max_rows=250, max_age=1.0)
        topic.push_stream(pa.Table.from_batches(batches))
        topic.flush()
        with pytest.raises(m.InvalidArgumentError):
            topic.set_flush_policy(max_age=0)
        with pytest.raises(m.InvalidArgumentError):
            topic.set_flush_policy(max_bytes=-1)
    imu = client.topic_handler(name, "/imu", ontology_type=IMU)
    assert imu.to_arrow().num_rows == 1000


def test_copy_topic(client: m.MosaicoClient, name: str) -> None:
    with client.sequence_create(name, {}) as seq:
        write_imu(seq.topic_create("/imu", {}, IMU), N, batch=700)
    source = client.topic_handler(name, "/imu", ontology_type=IMU)
    copy = f"{name}_copy"
    try:
        with client.sequence_create(copy, {}) as seq:
            seq.topic_create("/imu", {}, IMU).push_stream(source.get_batch_streamer())
        assert (
            client.topic_handler(copy, "/imu", ontology_type=IMU)
            .to_arrow()
            .equals(source.to_arrow())
        )
    finally:
        client.sequence_delete(copy)


def test_push_read_messages(client: m.MosaicoClient, name: str) -> None:
    with client.sequence_create(name, {}) as seq:
        write_imu(seq.topic_create("/imu", {}, IMU), 300, batch=70)
    source = client.topic_handler(name, "/imu", ontology_type=IMU)
    gps = sample_messages(20)["gps"]
    copy = f"{name}_copy"
    try:
        with client.sequence_create(copy, {}) as seq:
            imu = seq.topic_create("/imu", {}, IMU)
            for msg in source.get_data_streamer():
                imu.push(msg)
            built = seq.topic_create("/built", {}, IMU)
            for msg in source.get_data_streamer():
                built.push(
                    m.Message(timestamp_ns=msg.timestamp_ns, data=msg.get_data())
                )
            other = seq.topic_create("/gps", {}, GPS)
            for msg in gps:
                other.push(m.Message(msg.timestamp_ns, msg.data))
        stored = source.to_arrow()
        assert (
            client.topic_handler(copy, "/imu", ontology_type=IMU)
            .to_arrow()
            .equals(stored)
        )
        assert (
            client.topic_handler(copy, "/built", ontology_type=IMU)
            .to_arrow()
            .equals(stored)
        )
        table = client.topic_handler(copy, "/gps", ontology_type=GPS).to_arrow()
        expected = pa.RecordBatch.from_pylist(
            [msg._encode() for msg in gps], schema=Message._get_schema(GPS)
        )
        assert table.to_pylist() == expected.to_pylist()
    finally:
        client.sequence_delete(copy)


def test_push_stream_not_a_stream(client: m.MosaicoClient, name: str) -> None:
    with client.sequence_create(name, {}) as seq:
        topic = seq.topic_create("/imu", {}, IMU)
        with pytest.raises(m.InvalidArgumentError, match="list"):
            topic.push_stream([imu_batch(0, 2)])
        assert topic.status is TopicWriterStatus.RaisedException
        assert topic.last_error is not None and "list" in topic.last_error


def test_push_stream_read_error(client: m.MosaicoClient, name: str) -> None:
    wire = pa.schema([pa.field("timestamp_ns", pa.int64(), nullable=False), *PAYLOAD])

    def batches() -> Iterator[pa.RecordBatch]:
        yield pa.RecordBatch.from_arrays(
            [timestamps(0, 10), *imu_batch(0, 10).columns], schema=wire
        )
        raise RuntimeError("camera unplugged")

    with client.sequence_create(name, {}) as seq:
        topic = seq.topic_create("/imu", {}, IMU)
        with pytest.raises(pa.ArrowInvalid, match="camera unplugged"):
            topic.push_stream(pa.RecordBatchReader.from_batches(wire, batches()))
        assert topic.status is TopicWriterStatus.RaisedException
        assert topic.last_error is not None and "camera unplugged" in topic.last_error


def test_empty_topic(client: m.MosaicoClient, name: str) -> None:
    with client.sequence_create(name, {}) as seq:
        seq.topic_create("/imu", {}, IMU)
    imu = client.topic_handler(name, "/imu", ontology_type=IMU)
    assert imu.timestamp_ns_min is None
    assert list(imu.get_data_streamer()) == []
    table = imu.to_arrow()
    assert table.num_rows == 0
    assert table.schema.names == ["timestamp_ns", *PAYLOAD.names]
    assert (
        pa.RecordBatchReader.from_stream(imu.get_batch_streamer()).read_all().num_rows
        == 0
    )


def test_empty_session_discarded(
    client: m.MosaicoClient, name: str, caplog: pytest.LogCaptureFixture
) -> None:
    with client.sequence_create(name, {}) as seq:
        pass
    assert seq.status is SessionStatus.Discarded
    assert f"the sequence '{name}' is left empty" in caplog.text
    assert "left open" not in caplog.text
    assert client.sequence_handler(name).sessions == []
    assert client.list_sequence_notifications(name) == []
    client.sequence_delete(name, only_if_empty=True)


def test_empty_update_discarded(
    client: m.MosaicoClient, name: str, caplog: pytest.LogCaptureFixture
) -> None:
    with client.sequence_create(name, {}) as seq:
        write_imu(seq.topic_create("/a", {}, IMU), 10)
    with client.sequence_update(name) as upd:
        pass
    assert upd.status is SessionStatus.Discarded
    assert "discarded instead of being finalized" in caplog.text
    assert "left empty" not in caplog.text
    handler = client.sequence_handler(name)
    assert handler.topics == ["/a"]
    assert len(handler.sessions) == 1


def test_dead_upload(
    client: m.MosaicoClient,
    name: str,
    proxy: Proxy,
    caplog: pytest.LogCaptureFixture,
    connect: Connect,
) -> None:
    proxied = connect(host="127.0.0.1", port=proxy.port)
    topics: List[m.TopicWriter] = []
    with pytest.raises(
        m.MosaicoError, match="the upload of topic '/imu' failed"
    ) as raised:
        with proxied.sequence_create(name, {}) as seq:
            topic = seq.topic_create(
                "/imu", {}, IMU, on_error=TopicLevelErrorPolicy.Ignore
            )
            topics.append(topic)
            cut_upload(proxy, topic)
            deadline = time.monotonic() + 5
            pushes = 0
            while topic.is_active and time.monotonic() < deadline:
                with topic:
                    topic.push_batch(timestamps(100 + pushes, 1), imu_batch(0, 1))
                pushes += 1
                time.sleep(0.01)
            for _ in range(20):
                with topic:
                    topic.push_batch(timestamps(1000, 1), imu_batch(0, 1))
            notes = client.list_topic_notifications(name, "/imu")
            assert len(notes) == 1
            assert notes[0].message.startswith(f"topic '{name}/imu' failed: ")
            write_imu(seq.topic_create("/ok", {}, IMU), 10)
    proxied.close()
    assert "stays open" not in str(raised.value)
    assert "left open" not in caplog.text
    assert topics[0].status is TopicWriterStatus.FinalizedWithError
    assert (topics[0].last_error or "").startswith("the upload of topic '/imu' failed")
    handler = client.sequence_handler(name)
    assert handler.topics == ["/ok"]
    assert all(session.locked for session in handler.sessions)
    assert handler.topic_handler("/ok", ontology_type=IMU).to_arrow().num_rows == 10
    messages = [n.message for n in client.list_sequence_notifications(name)]
    assert any(
        f"topic '{name}/imu' was deleted: the upload of topic '/imu' failed" in m
        for m in messages
    )


def cut_upload(proxy: Proxy, topic: m.TopicWriter) -> None:
    write_imu(topic, 10)
    topic.flush()
    deadline = time.monotonic() + 5
    while proxy.connections < 1 and time.monotonic() < deadline:
        time.sleep(0.01)
    assert proxy.connections == 1
    proxy.cut_last()


@pytest.mark.parametrize("exit", ["finish", "raise"])
def test_dead_upload_only_topic(
    client: m.MosaicoClient,
    name: str,
    proxy: Proxy,
    caplog: pytest.LogCaptureFixture,
    exit: str,
    connect: Connect,
) -> None:
    proxied = connect(host="127.0.0.1", port=proxy.port)
    topics: List[m.TopicWriter] = []
    with pytest.raises(
        m.MosaicoError, match="the upload of topic '/imu' failed"
    ) as raised:
        with proxied.sequence_create(name, {}) as seq:
            topic = seq.topic_create("/imu", {}, IMU)
            topics.append(topic)
            cut_upload(proxy, topic)
            time.sleep(0.5)
            if exit == "raise":
                deadline = time.monotonic() + 5
                pushes = 0
                while time.monotonic() < deadline:
                    with topic:
                        topic.push_batch(timestamps(100 + pushes, 1), imu_batch(0, 1))
                    pushes += 1
                    time.sleep(0.01)
    proxied.close()
    assert "stays open" not in str(raised.value)
    assert "left open" not in caplog.text
    assert topics[0].status is TopicWriterStatus.FinalizedWithError
    assert (topics[0].last_error or "").startswith("the upload of topic '/imu' failed")
    assert client.sequence_handler(name).sessions == []
    messages = [n.message for n in client.list_sequence_notifications(name)]
    assert any(
        f"topic '{name}/imu' was deleted: the upload of topic '/imu' failed" in m
        for m in messages
    )


class Velocita(Serializable):
    velocità: float


class Stamped(Serializable):
    timestamp_ns: int
    value: float


def test_invalid_schema(client: m.MosaicoClient, name: str) -> None:
    with client.sequence_create(name, {}) as seq:
        with pytest.raises(m.SchemaError, match="invalid field name 'velocità'"):
            seq.topic_create("/velocita", {}, Velocita)
        with pytest.raises(m.SchemaError, match="duplicate field 'timestamp_ns'"):
            seq.topic_create("/stamped", {}, Stamped)
        assert seq.list_topic_writers() == []
        write_imu(seq.topic_create("/imu", {}, IMU), 10)
    assert seq.status is SessionStatus.Finalized
    assert client.sequence_handler(name).topics == ["/imu"]


def test_builtin_ontologies(client: m.MosaicoClient, name: str) -> None:
    from mosaicolabs.models.core.serializable import _SCHEMA_REGISTRY

    built_in = [
        cls
        for cls in _SCHEMA_REGISTRY.values()
        if cls.__module__.startswith("mosaicolabs.") and cls is not Unmodeled
    ]
    assert len(built_in) >= 59
    with client.sequence_create(name, {}) as seq:
        for i, ontology in enumerate(built_in):
            seq.topic_create(f"/t{i}", {}, ontology)
    assert seq.status is SessionStatus.Finalized


def test_update(client: m.MosaicoClient, name: str) -> None:
    with client.sequence_create(name, {}) as seq:
        write_imu(seq.topic_create("/a", {}, IMU), 10)
    with client.sequence_handler(name).update() as upd:
        write_imu(upd.topic_create("/b", {}, IMU), 20)
    assert upd.status is SessionStatus.Finalized
    handler = client.sequence_handler(name)
    assert handler.topics == ["/a", "/b"]
    assert len(handler.sessions) == 2
    with pytest.raises(m.SequenceNotFoundError):
        with client.sequence_update(name + "_missing"):
            pass


def test_reload(client: m.MosaicoClient, name: str) -> None:
    with client.sequence_create(name, {}) as seq:
        write_imu(seq.topic_create("/a", {}, IMU), 10)
    handler = client.sequence_handler(name)
    held = handler.topic_handler("/a", ontology_type=IMU)
    early = handler.get_data_streamer(["/a"])
    with handler.update() as upd:
        write_imu(upd.topic_create("/b", {}, IMU), 20)
    assert handler.topics == ["/a"]
    metadata = handler.user_metadata
    assert handler.user_metadata is metadata
    with pytest.raises(m.TopicNotFoundError):
        handler.topic_handler("/b", ontology_type=IMU)
    newer = client.topic_handler(name, "/b", ontology_type=IMU)
    with pytest.raises(m.TopicNotFoundError, match="reload"):
        handler.get_data_streamer([newer])
    assert handler.reload() is None
    assert len(list(handler.get_data_streamer([newer]))) == 20
    assert handler.user_metadata == metadata and handler.user_metadata is not metadata
    assert handler.topics == ["/a", "/b"]
    assert len(handler.sessions) == 2
    assert len(list(handler.get_data_streamer(["/b"]))) == 20
    assert len(list(handler.get_data_streamer())) == 30
    assert len(list(held.get_data_streamer())) == 10
    handler.close()
    with pytest.raises(m.StreamClosedError):
        next(early)
    client.sequence_delete(name)
    with pytest.raises(m.SequenceNotFoundError):
        handler.reload()
    assert handler.topics == ["/a", "/b"]


def test_unfinalized_count(client: m.MosaicoClient, name: str) -> None:
    def rows_now() -> int:
        return client.topic_handler(name, "/imu", ontology_type=IMU).msg_count

    def settle(expected: int) -> None:
        deadline = time.monotonic() + 10
        while rows_now() != expected and time.monotonic() < deadline:
            time.sleep(0.1)
        assert rows_now() == expected

    with client.sequence_create(name, {}) as seq:
        topic = seq.topic_create("/imu", {}, IMU)
        write_imu(topic, 10)
        topic.flush()
        settle(10)
        handler = client.sequence_handler(name)
        imu = handler.topic_handler("/imu", ontology_type=IMU)
        assert imu.msg_count == 10
        for read in (
            imu.get_batch_streamer,
            imu.get_data_streamer,
            imu.to_arrow,
            imu.to_pandas,
        ):
            with pytest.raises(m.InvalidArgumentError, match="still being written"):
                read()
        stream = handler.get_data_streamer()
        assert stream.msg_count == 0
        assert list(stream) == []
        topic.push_batch(timestamps(10, 10), imu_batch(10, 10))
        topic.flush()
        settle(20)
        assert imu.msg_count == 10
    done = client.sequence_handler(name)
    assert done.get_data_streamer().msg_count == 20
    assert len(list(done.get_data_streamer())) == 20
    assert sum(b.num_rows for b in imu.get_batch_streamer()) == 20
    assert done.topic_handler("/imu", ontology_type=IMU).to_arrow().num_rows == 20


@pytest.mark.parametrize("probe", ["none", "topic", "sequence", "query", "clusterize"])
def test_ranged_unfinalized(
    client: m.MosaicoClient, name: str, probe: str, connect: Connect
) -> None:
    def settle(expected: int) -> None:
        deadline = time.monotonic() + 10
        while (
            client.topic_handler(name, "/imu", ontology_type=IMU).msg_count != expected
        ):
            assert time.monotonic() < deadline
            time.sleep(0.1)

    start, end = T0, T0 + 100 * STEP_NS
    with client.sequence_create(name, {}) as seq:
        topic = seq.topic_create("/imu", {}, IMU)
        write_imu(topic, 10)
        topic.flush()
        settle(10)
        if probe == "topic":
            imu = client.topic_handler(name, "/imu", ontology_type=IMU)
            with pytest.raises(m.InvalidArgumentError, match="still being written"):
                imu.get_batch_streamer(start_timestamp_ns=start, end_timestamp_ns=end)
        elif probe == "sequence":
            handler = client.sequence_handler(name)
            assert (
                list(
                    handler.get_data_streamer(
                        start_timestamp_ns=start, end_timestamp_ns=end
                    )
                )
                == []
            )
        elif probe in ("query", "clusterize"):
            response = client.query(
                m.QuerySequence().with_name(name),
                m.QueryOntologyCatalog(IMU.Q.acceleration.x.geq(0.0)),
            )
            found = [t for item in response for t in item.topics]
            assert len(found) == 1
            if probe == "clusterize":
                with pytest.raises(m.InvalidArgumentError, match="still being written"):
                    found[0].clusterize(0)
        topic.push_batch(timestamps(10, 10), imu_batch(10, 10))
        topic.flush()
        settle(20)
    with connect() as fresh:
        done = fresh.topic_handler(name, "/imu", ontology_type=IMU)
        assert done.msg_count == 20
        assert done.to_arrow().num_rows == 20


def test_threads(client: m.MosaicoClient, name: str) -> None:
    with client.sequence_create(name, {}) as seq:
        topics = [seq.topic_create(f"/imu{i}", {}, IMU) for i in range(4)]
        threads = [
            threading.Thread(target=write_imu, args=(t, 20_000, 500)) for t in topics
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
    handler = client.sequence_handler(name)
    for i in range(4):
        assert (
            handler.topic_handler(f"/imu{i}", ontology_type=IMU).to_arrow().num_rows
            == 20_000
        )


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs fork")
def test_fork(client: m.MosaicoClient) -> None:
    client.list_sequences()
    pid = os.fork()
    if pid == 0:
        try:
            client.list_sequences()
        except m.MosaicoError as e:
            os._exit(0 if "fork" in str(e) else 2)
        except BaseException:
            os._exit(3)
        os._exit(1)
    _, status = os.waitpid(pid, 0)
    assert os.waitstatus_to_exitcode(status) == 0
    client.list_sequences()


def test_close_after_fork(name: str, connect: Connect) -> None:
    with connect() as client:
        with client.sequence_create(name, {}) as seq:
            write_imu(seq.topic_create("/imu", {}, IMU), 10)
        handler = client.sequence_handler(name)
        imu = handler.topic_handler("/imu", ontology_type=IMU)
        batches = imu.get_batch_streamer()
        rows = imu.get_data_streamer()
        merged = handler.get_data_streamer()
        pid = os.fork()
        if pid == 0:
            try:
                for stream in (batches, rows, merged):
                    stream.close()
                imu.close()
                handler.close()
                client.close()
            except BaseException:
                os._exit(1)
            os._exit(0)
        _, status = os.waitpid(pid, 0)
        assert os.waitstatus_to_exitcode(status) == 0
        assert sum(b.num_rows for b in batches) == 10
        assert len(list(rows)) == 10
        assert len(list(merged)) == 10


def test_fork_child_silent(name: str, connect: Connect) -> None:
    client = connect()
    seq = client.sequence_create(name, {})
    seq.__enter__()
    topic = seq.topic_create("/imu", {}, IMU)
    read_fd, write_fd = os.pipe()
    pid = os.fork()
    if pid == 0:
        os.close(read_fd)
        handler = logging.StreamHandler(os.fdopen(write_fd, "w"))
        logging.getLogger().addHandler(handler)
        del topic, seq, client
        gc.collect()
        handler.flush()
        os._exit(0)
    os.close(write_fd)
    with os.fdopen(read_fd) as child_log:
        text = child_log.read()
    os.waitpid(pid, 0)
    assert text == ""
    seq.__exit__(None, None, None)
    assert topic.status is TopicWriterStatus.Finalized
    client.close()


def test_sliced_nested_batches(client: m.MosaicoClient, name: str) -> None:
    n = 3000
    rows = imu_batch(0, n).to_pylist()
    for i, row in enumerate(rows):
        if i % 7 == 0:
            row["header"] = None
        if i % 5 == 0:
            row["acceleration"]["covariance"] = [float(i)] * 9
            row["acceleration"]["header"] = {
                "timestamp": {"seconds": i, "nanoseconds": 1},
                "frame_id": None,
            }
    payload = pa.RecordBatch.from_pylist(rows, schema=PAYLOAD)
    ts = timestamps(0, n)
    with client.sequence_create(name, {}) as seq:
        topic = seq.topic_create("/imu", {}, IMU)
        for start in range(0, n, 333):
            k = min(333, n - start)
            topic.push_batch(ts.slice(start, k), payload.slice(start, k))
    table = client.topic_handler(name, "/imu", ontology_type=IMU).to_arrow()
    assert table.column("timestamp_ns").to_pylist() == ts.to_pylist()
    assert table.select(PAYLOAD.names).to_pylist() == payload.to_pylist()


def test_push_errors(client: m.MosaicoClient, name: str) -> None:
    rows = imu_batch(0, 2).to_pylist()
    rows[1]["acceleration"] = None
    failures = [
        (m.InvalidArgumentError, timestamps(0, 3), imu_batch(0, 2)),
        (
            m.InvalidArgumentError,
            np.array([T0, T0 + 1], "datetime64[ns]"),
            imu_batch(0, 2),
        ),
        (m.InvalidArgumentError, [1.5, 2.5], imu_batch(0, 2)),
        (m.SchemaError, pa.array([T0, None], pa.int64()), imu_batch(0, 2)),
        (m.InvalidArgumentError, timestamps(0, 2), "not a batch"),
        (
            m.SchemaError,
            timestamps(0, 2),
            pa.RecordBatch.from_pydict({"x": [1.0, 2.0]}),
        ),
        (
            m.SchemaError,
            timestamps(0, 2),
            pa.RecordBatch.from_pylist(rows, schema=PAYLOAD),
        ),
    ]
    with client.sequence_create(name, {}) as seq:
        topic = seq.topic_create(
            "/ignore", {}, IMU, on_error=TopicLevelErrorPolicy.Finalize
        )
        for i, (error, ts, data) in enumerate(failures):
            with pytest.raises(error):
                topic.push_batch(ts, data)
            assert topic.status is TopicWriterStatus.RaisedException
            assert topic.last_error
            topic.push_batch([T0 + 2 * i, T0 + 2 * i + 1], imu_batch(0, 2))
            assert topic.status is TopicWriterStatus.Active
    table = client.topic_handler(name, "/ignore", ontology_type=IMU).to_arrow()
    assert table.column("timestamp_ns").to_pylist() == [
        T0 + i for i in range(2 * len(failures))
    ]


def test_schema_before_stream(client: m.MosaicoClient, name: str) -> None:
    with client.sequence_create(name, {}) as seq:
        write_imu(seq.topic_create("/imu", {}, IMU), N, batch=100)
        seq.topic_create("/empty", {}, IMU)
    for topic, rows in (("/imu", N), ("/empty", 0)):
        streamer = client.topic_handler(
            name, topic, ontology_type=IMU
        ).get_batch_streamer()
        schema = pa.schema(streamer)  # pyright: ignore[reportArgumentType]
        table = pa.RecordBatchReader.from_stream(streamer).read_all()
        assert table.num_rows == rows
        assert table.schema == schema


def test_exported_stream(client: m.MosaicoClient, name: str) -> None:
    with client.sequence_create(name, {}) as seq:
        write_imu(seq.topic_create("/imu", {}, IMU), N, batch=100)
    streamer = client.topic_handler(
        name, "/imu", ontology_type=IMU
    ).get_batch_streamer()
    reader = pa.RecordBatchReader.from_stream(streamer)
    with pytest.raises(m.StreamClosedError):
        next(streamer)
    with pytest.raises(m.StreamClosedError):
        pa.RecordBatchReader.from_stream(streamer)
    assert reader.read_all().num_rows == N


def test_export_keeps_replay(client: m.MosaicoClient, name: str) -> None:
    with client.sequence_create(name, {}) as seq:
        write_imu(seq.topic_create("/imu", {}, IMU), N, batch=100)
    stream = client._core.topic_handler(name, "/imu").get_batch_streamer()
    assert stream.next_batch(1) is not None
    reader = pa.RecordBatchReader._import_from_c_capsule(stream.export(0))  # pyright: ignore
    assert reader.read_all().num_rows == N


def test_closed_stream_export(client: m.MosaicoClient, name: str) -> None:
    with client.sequence_create(name, {}) as seq:
        write_imu(seq.topic_create("/imu", {}, IMU), N, batch=100)
    imu = client.topic_handler(name, "/imu", ontology_type=IMU)
    streamer = imu.get_batch_streamer()
    next(streamer)
    streamer.close()
    with pytest.raises(m.StreamClosedError):
        pa.RecordBatchReader.from_stream(streamer)
    other = imu.get_batch_streamer()
    next(other)
    imu.close()
    with pytest.raises(m.StreamClosedError):
        next(other)
    with pytest.raises(m.StreamClosedError):
        pa.RecordBatchReader.from_stream(other)


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs fork")
def test_exported_stream_after_fork(client: m.MosaicoClient, name: str) -> None:
    with client.sequence_create(name, {}) as seq:
        write_imu(seq.topic_create("/imu", {}, IMU), N, batch=100)
    imu = client.topic_handler(name, "/imu", ontology_type=IMU)
    reader = pa.RecordBatchReader.from_stream(imu.get_batch_streamer())
    first = reader.read_next_batch().num_rows
    pid = os.fork()
    if pid == 0:
        signal.alarm(10)
        try:
            reader.read_next_batch()
        except pa.ArrowInvalid as e:
            os._exit(0 if "fork" in str(e) else 2)
        except BaseException:
            os._exit(3)
        os._exit(1)
    _, status = os.waitpid(pid, 0)
    assert os.waitstatus_to_exitcode(status) == 0
    assert first + reader.read_all().num_rows == N


class _Exported:
    def __init__(self, batch: pa.RecordBatch) -> None:
        self.pair = batch.__arrow_c_array__()

    def __arrow_c_array__(self, requested_schema: Optional[object] = None) -> object:
        return self.pair


class _CoreStream:
    def __init__(self, stream: _core.BatchStream) -> None:
        self.stream = stream

    def __arrow_c_stream__(self, requested_schema: Optional[object] = None) -> object:
        return self.stream.export(0)


def test_import_of_unusual_batches(client: m.MosaicoClient, name: str) -> None:
    inner = pa.struct(
        [
            pa.field("a", pa.int32()),
            pa.field("b", pa.struct([pa.field("c", pa.int32())])),
        ]
    )
    schema = pa.schema(
        [
            pa.field("timestamp_ns", pa.int64(), nullable=False),
            pa.field("v", pa.list_(inner, 2)),
        ]
    )
    values = pa.StructArray.from_arrays(
        [
            pa.array(range(20), pa.int32()),
            pa.StructArray.from_arrays(
                [pa.array(range(100, 120), pa.int32())], names=["c"]
            ),
        ],
        names=["a", "b"],
    )
    batch = pa.RecordBatch.from_arrays(
        [timestamps(0, 10), pa.FixedSizeListArray.from_arrays(values, 2)], schema=schema
    )
    exported = _Exported(batch.slice(7, 3))
    with client.sequence_create(name, {}) as seq:
        assert seq._core is not None
        topic = seq._core.topic_create("/v", "Custom", "default", schema, None, "raise")
        topic.push_batch(batch.slice(3, 4))
        topic.push_batch(exported)
        with pytest.raises(m.InvalidArgumentError, match="consumed"):
            topic.push_batch(exported)
        with pytest.raises(m.InvalidArgumentError):
            topic.push_batch([1, 2])
    stored = pa.RecordBatchReader.from_stream(
        _CoreStream(client._core.topic_handler(name, "/v").get_batch_streamer())
    ).read_all()
    assert stored.column("v").to_pylist() == batch.slice(3, 7).column("v").to_pylist()


def test_session_api(client: m.MosaicoClient, name: str) -> None:
    seq = client.sequence_create(name, {})
    assert seq.status is SessionStatus.Null
    for call in (
        lambda: seq.session_locator,
        lambda: seq.topic_writer_exists("/imu"),
        seq.list_topic_writers,
        lambda: seq.topic_writer("/imu"),
    ):
        with pytest.raises(RuntimeError):
            call()
    with seq:
        assert seq.status is SessionStatus.Pending
        assert seq.session_locator.startswith(f"{name}:")
        topic = seq.topic_create("/imu", {}, IMU)
    assert seq.status is SessionStatus.Finalized
    assert seq.topic_writer("imu") is topic
    assert seq.topic_writer_exists("/imu")
    assert client.sequence_handler(name).sessions[0].locator == seq.session_locator


def test_unclosed_session_warns(
    client: m.MosaicoClient, name: str, caplog: pytest.LogCaptureFixture
) -> None:
    seq = client.sequence_create(name, {})
    seq.__enter__()
    locator = seq.session_locator
    del seq
    gc.collect()
    assert (
        f"the write session '{locator}' was never closed and stays open on the server"
        in caplog.text
    )


def test_unclosed_topic_warns(
    client: m.MosaicoClient, name: str, caplog: pytest.LogCaptureFixture
) -> None:
    seq = client.sequence_create(name, {})
    seq.__enter__()
    seq.topic_create("/imu", {}, IMU)
    seq.topic_create("/done", {}, IMU).finalize()
    del seq
    gc.collect()
    assert "TopicWriter '/imu' destroyed without calling finalize()" in caplog.text
    assert "'/done'" not in caplog.text


def test_unclosed_client_warns(
    client: m.MosaicoClient, caplog: pytest.LogCaptureFixture, connect: Connect
) -> None:
    client = connect()
    del client
    gc.collect()
    assert "MosaicoClient destroyed without calling close()" in caplog.text
    caplog.clear()
    with connect() as closed:
        closed.list_sequences()
    del closed
    gc.collect()
    assert "MosaicoClient destroyed" not in caplog.text


def test_topic_writers_from_threads(client: m.MosaicoClient, name: str) -> None:
    errors: List[BaseException] = []
    done = threading.Event()
    with client.sequence_create(name, {}) as seq:

        def lookup() -> None:
            i = 0
            while not done.is_set():
                try:
                    seq.topic_writer(f"/t{i}")
                    i += 1
                except m.TopicNotFoundError:
                    pass
                except BaseException as e:
                    errors.append(e)
                    i += 1

        thread = threading.Thread(target=lookup)
        thread.start()
        try:
            for i in range(50):
                seq.topic_create(f"/t{i}", {}, IMU)
        finally:
            done.set()
            thread.join()
    assert errors == []


def test_push_copies_buffers(client: m.MosaicoClient, name: str) -> None:
    n = 50
    ts = T0 + np.arange(n, dtype=np.int64)
    values = np.arange(n, dtype=np.float64)
    frames = np.arange(n * 8, dtype=np.uint8)
    offsets = np.arange(0, n * 8 + 1, 8, dtype=np.int32)
    data = pa.Array.from_buffers(
        pa.binary(), n, [None, pa.py_buffer(offsets.data), pa.py_buffer(frames.data)]
    )
    floats = pa.schema(list(Floating64.__msco_pyarrow_struct__))
    images = pa.schema(list(CompressedImage.__msco_pyarrow_struct__))
    expected = [frames[8 * i : 8 * i + 8].tobytes() for i in range(n)]
    with client.sequence_create(name, {}) as seq:
        seq.topic_create("/floats", {}, Floating64).push_batch(
            pa.array(ts), pa.RecordBatch.from_arrays([pa.array(values)], schema=floats)
        )
        seq.topic_create("/images", {}, CompressedImage).push_batch(
            pa.array(ts),
            pa.RecordBatch.from_arrays(
                [pa.nulls(n, images.field("header").type), data, pa.array(["raw"] * n)],
                schema=images,
            ),
        )
        ts[:] = 0
        values[:] = -1
        frames[:] = 0
    stored = client.topic_handler(name, "/floats", ontology_type=Floating64).to_arrow()
    assert stored.column("timestamp_ns").to_pylist() == [T0 + i for i in range(n)]
    assert stored.column("data").to_pylist() == [float(i) for i in range(n)]
    stored = client.topic_handler(
        name, "/images", ontology_type=CompressedImage
    ).to_arrow()
    assert stored.column("data").to_pylist() == expected


BACKLOG = 2000


def push_backlog(
    seq: m.SequenceWriter, on_error: TopicLevelErrorPolicy = TopicLevelErrorPolicy.Raise
) -> m.TopicWriter:
    topic = seq.topic_create("/imu", {}, IMU, on_error=on_error)
    topic.set_flush_policy(max_bytes=0)
    payload = imu_batch(0, 10)
    for i in range(BACKLOG):
        topic.push_batch(timestamps(10 * i, 10), payload)
    return topic


def test_ctrl_c_in_body(client: m.MosaicoClient, name: str) -> None:
    seq = client.sequence_create(name, {})
    topics: List[m.TopicWriter] = []
    with pytest.raises(KeyboardInterrupt):
        with seq:
            topics.append(push_backlog(seq))
            raise KeyboardInterrupt
    assert seq.status is SessionStatus.Error
    assert topics[0].status is TopicWriterStatus.FinalizedWithError
    handler = client.sequence_handler(name)
    assert all(session.locked for session in handler.sessions)
    assert (
        handler.topic_handler("/imu", ontology_type=IMU).to_arrow().num_rows
        < BACKLOG * 10
    )
    messages = [n.message for n in client.list_sequence_notifications(name)]
    assert any("KeyboardInterrupt" in message for message in messages)


@pytest.mark.parametrize(
    "policy", [SessionLevelErrorPolicy.Report, SessionLevelErrorPolicy.Delete]
)
def test_ctrl_c_in_finish(
    client: m.MosaicoClient,
    name: str,
    policy: SessionLevelErrorPolicy,
) -> None:
    seq = client.sequence_create(name, {}, on_error=policy)
    topics: Dict[str, m.TopicWriter] = {}
    timer = threading.Timer(0.5, os.kill, (os.getpid(), signal.SIGINT))
    try:
        with pytest.raises(KeyboardInterrupt):
            with seq:
                topics["done"] = seq.topic_create("/done", {}, IMU)
                topics["broken"] = seq.topic_create("/broken", {}, IMU)
                write_imu(topics["done"], 10)
                write_imu(topics["broken"], 10)
                topics["done"].finalize()
                topics["broken"].finalize(error=RuntimeError("camera unplugged"))
                topics["imu"] = push_backlog(seq)
                timer.start()
    finally:
        timer.cancel()
    assert seq.status is SessionStatus.Error
    assert topics["imu"].status is TopicWriterStatus.FinalizedWithError
    assert "interrupted" in (topics["imu"].last_error or "")
    assert topics["done"].status is TopicWriterStatus.Finalized
    assert topics["done"].last_error is None
    assert topics["broken"].status is TopicWriterStatus.FinalizedWithError
    assert topics["broken"].last_error == "camera unplugged"
    if policy is SessionLevelErrorPolicy.Delete:
        with pytest.raises(m.SequenceNotFoundError):
            client.sequence_handler(name)
        return
    handler = client.sequence_handler(name)
    assert all(session.locked for session in handler.sessions)
    assert (
        handler.topic_handler("/imu", ontology_type=IMU).to_arrow().num_rows
        < BACKLOG * 10
    )
    notes = [n.message for n in client.list_topic_notifications(name, "/imu")]
    assert notes == [f"topic '{name}/imu' failed: interrupted"]
    assert client.list_topic_notifications(name, "/done") == []


def test_ctrl_c_in_topic_finalize(client: m.MosaicoClient, name: str) -> None:
    seq = client.sequence_create(name, {})
    topics: List[m.TopicWriter] = []
    timer = threading.Timer(0.5, os.kill, (os.getpid(), signal.SIGINT))
    try:
        with pytest.raises(KeyboardInterrupt):
            with seq:
                topics.append(push_backlog(seq))
                timer.start()
                topics[0].finalize()
    finally:
        timer.cancel()
    assert seq.status is SessionStatus.Error
    assert topics[0].status is TopicWriterStatus.FinalizedWithError
    assert "interrupted" in (topics[0].last_error or "")
    handler = client.sequence_handler(name)
    assert all(session.locked for session in handler.sessions)
    assert (
        handler.topic_handler("/imu", ontology_type=IMU).to_arrow().num_rows
        < BACKLOG * 10
    )


@contextmanager
def interrupt_when_stalled(
    proxy: Proxy, progress: Callable[[], int], minimum: int = 0
) -> Iterator[None]:
    """
    Hold the replies of the server and send Ctrl+C once `progress` has reached `minimum`
    and stopped growing. The replies restart shortly after, as an interrupted upload waits
    for the server to answer.
    """
    done = threading.Event()

    def watch() -> None:
        deadline = time.monotonic() + 30
        last = -1
        while time.monotonic() < deadline:
            current = progress()
            if current >= minimum and current == last:
                break
            last = current
            if done.wait(0.5):
                return
        os.kill(os.getpid(), signal.SIGINT)
        done.wait(0.5)
        proxy.release_replies()

    proxy.hold_replies()
    watcher = threading.Thread(target=watch, daemon=True)
    watcher.start()
    try:
        yield
    finally:
        done.set()
        watcher.join()
        proxy.release_replies()


@pytest.mark.connection
@pytest.mark.parametrize("codec", ["lz4", "zstd", "gzip"])
def test_ctrl_c_in_compressed_upload(
    client: m.MosaicoClient,
    name: str,
    proxy: Proxy,
    connect: Connect,
    codec: str,
    with_gzip: bool,
) -> None:
    if codec == "gzip" and not with_gzip:
        pytest.skip("needs --gzip and a daemon with gzip enabled")
    rows = 40
    # Random bytes do not shrink when compressed. Without the replies of the server, the
    # upload stops when the HTTP/2 window is full, so the interrupt always finds it open.
    images = [
        CompressedImage(data=os.urandom(256 << 10), format=ImageFormat.JPEG)
        for _ in range(rows)
    ]
    with connect(host="127.0.0.1", port=proxy.port, compression=codec) as proxied:
        seq = proxied.sequence_create(name, {})
        with pytest.raises(KeyboardInterrupt):
            with seq:
                topic = seq.topic_create("/cam", {}, CompressedImage)
                topic.set_flush_policy(max_bytes=0)
                upload_started = sum(proxy.upstream) + (32 << 10)
                with interrupt_when_stalled(
                    proxy, lambda: sum(proxy.upstream), upload_started
                ):
                    for i, image in enumerate(images):
                        topic.push(Message(timestamp_ns=T0 + i, data=image))
                    topic.finalize()
    assert seq.status is SessionStatus.Error
    assert topic.status is TopicWriterStatus.FinalizedWithError
    assert "interrupted" in (topic.last_error or "")
    handler = client.sequence_handler(name)
    assert all(session.locked for session in handler.sessions)
    stored = handler.topic_handler("/cam", ontology_type=CompressedImage).to_arrow()
    assert stored.num_rows < rows


def test_ctrl_c_in_topic_error(client: m.MosaicoClient, name: str) -> None:
    seq = client.sequence_create(name, {})
    topics: List[m.TopicWriter] = []
    timer = threading.Timer(0.5, os.kill, (os.getpid(), signal.SIGINT))
    try:
        with pytest.raises(KeyboardInterrupt):
            with seq:
                topics.append(push_backlog(seq, TopicLevelErrorPolicy.Finalize))
                timer.start()
                with topics[0]:
                    raise RuntimeError("camera unplugged")
    finally:
        timer.cancel()
    assert seq.status is SessionStatus.Error
    assert topics[0].status is TopicWriterStatus.FinalizedWithError
    assert "interrupted" in (topics[0].last_error or "")
    handler = client.sequence_handler(name)
    assert all(session.locked for session in handler.sessions)
    assert (
        handler.topic_handler("/imu", ontology_type=IMU).to_arrow().num_rows
        < BACKLOG * 10
    )


def test_ctrl_c_in_topic_ignore(
    client: m.MosaicoClient, name: str, proxy: Proxy, connect: Connect
) -> None:
    interrupt = threading.Timer(0.3, os.kill, (os.getpid(), signal.SIGINT))
    with connect(host="127.0.0.1", port=proxy.port) as proxied:
        with proxied.sequence_create(name, {}) as seq:
            topic = seq.topic_create(
                "/imu", {}, IMU, on_error=TopicLevelErrorPolicy.Ignore
            )
            topic.push_batch(timestamps(0, 10), imu_batch(0, 10))
            proxy.hold_replies()
            interrupt.start()
            try:
                with pytest.raises(KeyboardInterrupt):
                    with topic:
                        raise RuntimeError("sensor lost")
            finally:
                interrupt.cancel()
                proxy.release_replies()
            topic.push_batch(timestamps(10, 10), imu_batch(10, 10))
            assert seq.topic_writer_exists("/imu")
        assert seq.status is SessionStatus.Finalized
    assert (
        client.topic_handler(name, "/imu", ontology_type=IMU).to_arrow().num_rows == 20
    )


def test_ctrl_c_in_topic_create(
    client: m.MosaicoClient, name: str, proxy: Proxy, connect: Connect
) -> None:
    interrupt = threading.Timer(0.3, os.kill, (os.getpid(), signal.SIGINT))
    release = threading.Timer(0.8, proxy.release_replies)
    with connect(host="127.0.0.1", port=proxy.port) as proxied:
        seq = proxied.sequence_create(name, {}, on_error=SessionLevelErrorPolicy.Report)
        try:
            with pytest.raises(KeyboardInterrupt):
                with seq:
                    proxy.hold_replies()
                    interrupt.start()
                    release.start()
                    seq.topic_create("/late", {}, IMU)
        finally:
            interrupt.cancel()
            release.cancel()
            proxy.release_replies()
        assert seq.status is SessionStatus.Error
        assert seq.list_topic_writers() == []
    handler = client.sequence_handler(name)
    assert handler.topics == ["/late"]
    assert all(session.locked for session in handler.sessions)


@pytest.mark.parametrize(
    "policy", [SessionLevelErrorPolicy.Report, SessionLevelErrorPolicy.Delete]
)
def test_ctrl_c_in_create(
    client: m.MosaicoClient,
    name: str,
    proxy: Proxy,
    caplog: pytest.LogCaptureFixture,
    policy: SessionLevelErrorPolicy,
    connect: Connect,
) -> None:
    interrupt = threading.Timer(0.3, os.kill, (os.getpid(), signal.SIGINT))
    release = threading.Timer(0.8, proxy.release_replies)
    ran = False
    with connect(host="127.0.0.1", port=proxy.port) as proxied:
        seq = proxied.sequence_create(name, {}, on_error=policy)
        try:
            with pytest.raises(KeyboardInterrupt):
                proxy.hold_replies()
                interrupt.start()
                release.start()
                with seq:
                    ran = True
        finally:
            interrupt.cancel()
            release.cancel()
            proxy.release_replies()
    assert not ran
    assert "left open" not in caplog.text
    if policy is SessionLevelErrorPolicy.Delete:
        assert not client.sequence_exists(name)
    else:
        assert client.sequence_handler(name).sessions == []
        messages = [n.message for n in client.list_sequence_notifications(name)]
        assert any("KeyboardInterrupt" in message for message in messages), messages
    assert seq.status is SessionStatus.Error


def test_ctrl_c_in_update(
    client: m.MosaicoClient,
    name: str,
    proxy: Proxy,
    caplog: pytest.LogCaptureFixture,
    connect: Connect,
) -> None:
    with client.sequence_create(name, {}) as seq:
        write_imu(seq.topic_create("/imu", {}, IMU), 10)
    interrupt = threading.Timer(0.3, os.kill, (os.getpid(), signal.SIGINT))
    release = threading.Timer(0.8, proxy.release_replies)
    with connect(host="127.0.0.1", port=proxy.port) as proxied:
        updater = proxied.sequence_handler(name).update(
            on_error=SessionLevelErrorPolicy.Delete
        )
        try:
            with pytest.raises(KeyboardInterrupt):
                proxy.hold_replies()
                interrupt.start()
                release.start()
                with updater:
                    pass
        finally:
            interrupt.cancel()
            release.cancel()
            proxy.release_replies()
    assert "left open" not in caplog.text
    sessions = client.sequence_handler(name).sessions
    assert len(sessions) == 1 and sessions[0].locked
    assert updater.status is SessionStatus.Error


def test_ctrl_c_twice_in_create(
    client: m.MosaicoClient,
    name: str,
    proxy: Proxy,
    caplog: pytest.LogCaptureFixture,
    connect: Connect,
) -> None:
    first = threading.Timer(0.3, os.kill, (os.getpid(), signal.SIGINT))
    second = threading.Timer(0.8, os.kill, (os.getpid(), signal.SIGINT))
    with connect(host="127.0.0.1", port=proxy.port) as proxied:
        seq = proxied.sequence_create(name, {})
        started = time.monotonic()
        try:
            with pytest.raises(KeyboardInterrupt):
                proxy.hold_replies()
                first.start()
                second.start()
                with seq:
                    pass
            elapsed = time.monotonic() - started
        finally:
            first.cancel()
            second.cancel()
            proxy.release_replies()
    assert elapsed < 2
    assert (
        f"the write session of '{name}' may have been left open on the server"
        in caplog.text
    )
    assert seq.status is SessionStatus.Error


def test_handler_reentry(
    client: m.MosaicoClient, name: str, proxy: Proxy, connect: Connect
) -> None:
    seen: List[object] = []

    def handler(signum: int, frame: object) -> None:
        try:
            seq.topic_create("/other", {}, IMU)
        except m.MosaicoError as error:
            seen.append(str(error))
        seen.append(client.sequence_exists(name))

    release = threading.Timer(0.8, proxy.release_replies)
    old = signal.signal(signal.SIGALRM, handler)
    with connect(host="127.0.0.1", port=proxy.port) as proxied:
        with proxied.sequence_create(name, {}) as seq:
            try:
                proxy.hold_replies()
                signal.setitimer(signal.ITIMER_REAL, 0.3)
                release.start()
                seq.topic_create("/late", {}, IMU)
            finally:
                signal.setitimer(signal.ITIMER_REAL, 0)
                signal.signal(signal.SIGALRM, old)
                release.cancel()
                proxy.release_replies()
    assert len(seen) == 2
    assert "waiting in another call" in str(seen[0])
    assert seen[1] is True
    assert client.sequence_handler(name).topics == ["/late"]


def slow_imu_topic(client: m.MosaicoClient, name: str, proxy: Proxy) -> None:
    with client.sequence_create(name, {}) as seq:
        write_imu(seq.topic_create("/imu", {}, IMU), 100_000)
    proxy.reply_delay = 0.02


def settle() -> None:
    pass


def read_table(stream: m.TopicBatchStreamer) -> None:
    try:
        pa.table(stream)
    finally:
        settle()


def test_ctrl_c_in_arrow_stream(
    client: m.MosaicoClient, name: str, proxy: Proxy, connect: Connect
) -> None:
    slow_imu_topic(client, name, proxy)
    interrupt = threading.Timer(0.3, os.kill, (os.getpid(), signal.SIGINT))
    with connect(host="127.0.0.1", port=proxy.port) as proxied:
        topic = proxied.topic_handler(name, "/imu", ontology_type=IMU)
        started = time.monotonic()
        interrupt.start()
        try:
            with pytest.raises(KeyboardInterrupt):
                read_table(topic.get_batch_streamer())
        finally:
            interrupt.cancel()
        elapsed = time.monotonic() - started
    assert elapsed < 0.8


def test_sigint_handler_once(
    client: m.MosaicoClient, name: str, proxy: Proxy, connect: Connect
) -> None:
    slow_imu_topic(client, name, proxy)
    calls: List[int] = []

    def handler(signum: int, frame: object) -> None:
        calls.append(signum)
        raise KeyboardInterrupt

    old = signal.signal(signal.SIGINT, handler)
    interrupt = threading.Timer(0.3, os.kill, (os.getpid(), signal.SIGINT))
    try:
        with connect(host="127.0.0.1", port=proxy.port) as proxied:
            topic = proxied.topic_handler(name, "/imu", ontology_type=IMU)
            interrupt.start()
            with pytest.raises(KeyboardInterrupt):
                read_table(topic.get_batch_streamer())
            settle()
    finally:
        interrupt.cancel()
        signal.signal(signal.SIGINT, old)
    assert calls == [signal.SIGINT]


def test_ctrl_c_in_abort(
    client: m.MosaicoClient,
    name: str,
    proxy: Proxy,
    caplog: pytest.LogCaptureFixture,
    connect: Connect,
) -> None:
    second = threading.Timer(0.5, os.kill, (os.getpid(), signal.SIGINT))
    fallback = threading.Timer(4, os.kill, (os.getpid(), signal.SIGINT))
    with connect(host="127.0.0.1", port=proxy.port) as proxied:
        seq = proxied.sequence_create(name, {}, on_error=SessionLevelErrorPolicy.Report)
        started = time.monotonic()
        try:
            with pytest.raises(KeyboardInterrupt):
                with seq:
                    write_imu(seq.topic_create("/imu", {}, IMU), 10)
                    proxy.hold_replies()
                    started = time.monotonic()
                    second.start()
                    fallback.start()
                    raise KeyboardInterrupt
            elapsed = time.monotonic() - started
        finally:
            second.cancel()
            fallback.cancel()
            proxy.release_replies()
        assert elapsed < 3
        assert seq.status is SessionStatus.Error
    assert f"the write session '{name}:" in caplog.text
    assert "may have been left open on the server" in caplog.text
    assert (
        f"if its sessions are not locked (sequence_handler('{name}').sessions)"
        in caplog.text
    )


@pytest.mark.parametrize(
    "policy", [SessionLevelErrorPolicy.Report, SessionLevelErrorPolicy.Delete]
)
def test_ctrl_c_twice_in_finish(
    client: m.MosaicoClient,
    name: str,
    proxy: Proxy,
    caplog: pytest.LogCaptureFixture,
    policy: SessionLevelErrorPolicy,
    connect: Connect,
) -> None:
    first = threading.Timer(0.3, os.kill, (os.getpid(), signal.SIGINT))
    second = threading.Timer(0.8, os.kill, (os.getpid(), signal.SIGINT))
    with connect(host="127.0.0.1", port=proxy.port) as proxied:
        seq = proxied.sequence_create(name, {}, on_error=policy)
        started = time.monotonic()
        try:
            with pytest.raises(KeyboardInterrupt):
                with seq:
                    topic = seq.topic_create("/imu", {}, IMU)
                    write_imu(topic, 10)
                    topic.finalize()
                    proxy.hold_replies()
                    started = time.monotonic()
                    first.start()
                    second.start()
            elapsed = time.monotonic() - started
        finally:
            first.cancel()
            second.cancel()
            proxy.release_replies()
    assert elapsed < 2
    assert seq.status is SessionStatus.Error
    assert (
        f"the write session '{seq.session_locator}' may have been left open on the server"
        in caplog.text
    )
    assert "was left open" not in caplog.text
    handler = client.sequence_handler(name)
    assert all(session.locked for session in handler.sessions)
    assert handler.topic_handler("/imu", ontology_type=IMU).to_arrow().num_rows == 10


def test_close_during_finish(
    client: m.MosaicoClient,
    name: str,
    proxy: Proxy,
    caplog: pytest.LogCaptureFixture,
    connect: Connect,
) -> None:
    with connect(host="127.0.0.1", port=proxy.port) as proxied:
        seq = proxied.sequence_create(name, {})
        closer = threading.Timer(0.3, proxied.close)
        try:
            with pytest.raises(m.MosaicoError, match="may stay open"):
                with seq:
                    topic = seq.topic_create("/imu", {}, IMU)
                    write_imu(topic, 10)
                    topic.finalize()
                    proxy.hold_replies()
                    closer.start()
        finally:
            closer.cancel()
            proxy.release_replies()
    assert (
        f"the write session '{seq.session_locator}' may have been left open on the server"
        in caplog.text
    )
    assert (
        f"if its sessions are not locked (sequence_handler('{name}').sessions)"
        in caplog.text
    )
    assert "was left open" not in caplog.text
    handler = client.sequence_handler(name)
    assert all(session.locked for session in handler.sessions)
    assert handler.topic_handler("/imu", ontology_type=IMU).to_arrow().num_rows == 10


@pytest.mark.connection
def test_cut_during_finish(
    client: m.MosaicoClient, name: str, proxy: Proxy, connect: Connect
) -> None:
    def cut() -> None:
        proxy.cut_last()
        proxy.release_replies()

    cutter = threading.Timer(0.3, cut)
    with connect(host="127.0.0.1", port=proxy.port) as proxied:
        try:
            with proxied.sequence_create(name, {}) as seq:
                topic = seq.topic_create("/imu", {}, IMU)
                write_imu(topic, 10)
                topic.finalize()
                proxy.hold_replies()
                cutter.start()
        finally:
            cutter.cancel()
            proxy.release_replies()
    assert proxy.connections == 2
    assert seq.status is SessionStatus.Finalized
    handler = client.sequence_handler(name)
    assert all(session.locked for session in handler.sessions)
    assert handler.topic_handler("/imu", ontology_type=IMU).to_arrow().num_rows == 10


def test_ctrl_c_left_open_cause(
    client: m.MosaicoClient, name: str, proxy: Proxy, connect: Connect
) -> None:
    first = threading.Timer(0.5, os.kill, (os.getpid(), signal.SIGINT))
    cut = threading.Timer(1, proxy.close)
    fallback = threading.Timer(5, os.kill, (os.getpid(), signal.SIGINT))
    with connect(host="127.0.0.1", port=proxy.port) as proxied:
        seq = proxied.sequence_create(name, {})
        try:
            with pytest.raises(KeyboardInterrupt) as raised:
                with seq:
                    write_imu(seq.topic_create("/imu", {}, IMU), 10)
                    proxy.hold_replies()
                    first.start()
                    cut.start()
                    fallback.start()
        finally:
            first.cancel()
            cut.cancel()
            fallback.cancel()
            proxy.release_replies()
    cause = raised.value.__cause__
    assert cause is not None
    assert "the session may stay open on the server" in str(cause)


def test_deleted_sequence(client: m.MosaicoClient, name: str) -> None:
    with pytest.raises(m.SequenceNotFoundError, match="not found"):
        with client.sequence_create(name, {}) as seq:
            client.sequence_delete(name)
            seq.topic_create("/imu", {}, IMU)
    with pytest.raises(m.SequenceNotFoundError, match="session with UUID"):
        with client.sequence_create(name, {}):
            client.sequence_delete(name)


def test_empty_read_schema(client: m.MosaicoClient, name: str) -> None:
    images = pa.schema(list(CompressedImage.__msco_pyarrow_struct__))
    n = 3
    with client.sequence_create(name, {}) as seq:
        seq.topic_create("/empty", {}, CompressedImage)
        seq.topic_create("/full", {}, CompressedImage).push_batch(
            timestamps(0, n),
            pa.RecordBatch.from_arrays(
                [
                    pa.nulls(n, images.field("header").type),
                    pa.array([b"a", b"b", b"c"]),
                    pa.array(["raw"] * n),
                ],
                schema=images,
            ),
        )
    handler = client.sequence_handler(name)
    full = handler.topic_handler("/full", ontology_type=CompressedImage)
    with_data = full.to_arrow()
    assert with_data.num_rows == n
    never_written = handler.topic_handler(
        "/empty", ontology_type=CompressedImage
    ).to_arrow()
    empty_window = full.to_arrow(T0 + 10 * STEP_NS, T0 + 20 * STEP_NS)
    for empty in (never_written, empty_window):
        assert empty.num_rows == 0
        assert empty.schema == with_data.schema
        assert pa.concat_tables([empty, with_data]).num_rows == n


def test_range_bounds(client: m.MosaicoClient, name: str) -> None:
    with client.sequence_create(name, {}) as seq:
        write_imu(seq.topic_create("/imu", {}, IMU), 100)
    imu = client.topic_handler(name, "/imu", ontology_type=IMU)
    ts = [T0 + i * STEP_NS for i in range(100)]
    assert [msg.timestamp_ns for msg in imu.get_data_streamer(ts[10])] == ts[10:]
    assert [
        msg.timestamp_ns for msg in imu.get_data_streamer(end_timestamp_ns=ts[10])
    ] == ts[:10]
    assert imu.to_arrow(np.int64(ts[10]), ts[20]).num_rows == 10  # pyright: ignore[reportArgumentType]
    with pytest.raises(m.InvalidArgumentError):
        imu.to_arrow(ts[20], ts[20])
    for bad in (1.5, 2**63, "1"):
        with pytest.raises(m.InvalidArgumentError):
            imu.get_batch_streamer(bad)  # pyright: ignore[reportArgumentType]


def test_next_timestamp(client: m.MosaicoClient, name: str) -> None:
    with client.sequence_create(name, {}) as seq:
        write_imu(seq.topic_create("/imu", {}, IMU), 10)
    stream = client.topic_handler(name, "/imu", ontology_type=IMU).get_data_streamer()
    assert stream.next_timestamp() == T0
    assert stream.next_timestamp() == T0
    assert next(stream).timestamp_ns == T0
    assert stream.next_timestamp() == T0 + STEP_NS
    assert len(list(stream)) == 9
    assert stream.next_timestamp() is None


def test_schema_mismatch(client: m.MosaicoClient, name: str) -> None:
    schema = pa.schema(
        [
            pa.field("timestamp_ns", pa.int64(), nullable=False),
            pa.field("acceleration", pa.float64()),
        ]
    )
    with client.sequence_create(name, {}) as seq:
        assert seq._core is not None
        topic = seq._core.topic_create("/imu", "IMU", "default", schema, None, "raise")
        topic.push_batch(
            pa.RecordBatch.from_arrays(
                [timestamps(0, 3), pa.array([1.0, 2.0, 3.0])], schema=schema
            )
        )
    imu = client.topic_handler(name, "/imu", ontology_type=IMU)
    with pytest.raises(m.SchemaError, match="acceleration"):
        imu.get_data_streamer()
    seq_reader = client.sequence_handler(name)
    with pytest.raises(m.SchemaError, match="acceleration"):
        seq_reader.get_data_streamer(topics=[imu])
    handler, msg = next(seq_reader.get_data_streamer())
    variant = msg.ontology_type()
    assert issubclass(variant, Unmodeled) and variant.__ontology_tag__ == "IMU"
    assert handler.ontology_type is variant
    assert imu.to_arrow().column_names == ["timestamp_ns", "acceleration"]
    assert imu.to_pandas()["acceleration"].tolist() == [1.0, 2.0, 3.0]
    assert sum(b.num_rows for b in imu.get_batch_streamer()) == 3


BLOB_ROWS = 96

# Without compression and with a small read window, the server holds back most of
# the stream until the client reads it, so the stream is still open when a test
# cuts the connection or holds the replies.
BLOB_READ = {"compression": None, "read_window_size": 64 << 10}


def write_blobs(
    client: m.MosaicoClient, name: str, topics: Tuple[str, ...] = ("/cam",)
) -> None:
    images = pa.schema(list(CompressedImage.__msco_pyarrow_struct__))
    data = pa.array([bytes(1 << 20)] * 4)
    with client.sequence_create(name, {}) as seq:
        for topic_name in topics:
            topic = seq.topic_create(topic_name, {}, CompressedImage)
            for start in range(0, BLOB_ROWS, 4):
                topic.push_batch(
                    timestamps(start, 4),
                    pa.RecordBatch.from_arrays(
                        [
                            pa.nulls(4, images.field("header").type),
                            data,
                            pa.array(["raw"] * 4),
                        ],
                        schema=images,
                    ),
                )


@pytest.mark.connection
def test_read_connection_lost(
    client: m.MosaicoClient, name: str, proxy: Proxy, connect: Connect
) -> None:
    write_blobs(client, name)
    with connect(host="127.0.0.1", port=proxy.port, **BLOB_READ) as proxied:
        stream = proxied.topic_handler(
            name, "/cam", ontology_type=CompressedImage
        ).get_batch_streamer()
        rows = next(stream).num_rows
        proxy.close()
        with pytest.raises(m.ConnectError):
            for batch in stream:
                rows += batch.num_rows
        assert rows < BLOB_ROWS
        with pytest.raises(m.StreamClosedError):
            next(stream)


def test_copy_connection_lost(
    client: m.MosaicoClient, name: str, proxy: Proxy, connect: Connect
) -> None:
    write_blobs(client, name)
    copy = f"{name}_copy"
    try:
        with connect(host="127.0.0.1", port=proxy.port, **BLOB_READ) as proxied:
            stream = proxied.topic_handler(
                name, "/cam", ontology_type=CompressedImage
            ).get_batch_streamer()
            with pytest.raises(m.ConnectError):
                with client.sequence_create(copy, {}) as seq:
                    topic = seq.topic_create("/cam", {}, CompressedImage)
                    assert next(stream).num_rows > 0
                    proxy.close()
                    topic.push_stream(stream)
    finally:
        try:
            client.sequence_delete(copy)
        except m.MosaicoError:
            pass


@pytest.mark.connection
def test_ctrl_c_in_read(
    client: m.MosaicoClient, name: str, proxy: Proxy, connect: Connect
) -> None:
    write_blobs(client, name)
    interrupt = threading.Timer(1, os.kill, (os.getpid(), signal.SIGINT))
    with connect(host="127.0.0.1", port=proxy.port, **BLOB_READ) as proxied:
        stream = proxied.topic_handler(
            name, "/cam", ontology_type=CompressedImage
        ).get_batch_streamer()
        proxy.hold_replies()
        rows = 0
        interrupt.start()
        try:
            with pytest.raises(KeyboardInterrupt):
                for batch in stream:
                    rows += batch.num_rows
        finally:
            interrupt.cancel()
            proxy.release_replies()
        assert rows < BLOB_ROWS
        rows += sum(batch.num_rows for batch in stream)
    assert rows == BLOB_ROWS


@pytest.mark.connection
def test_gzip_read_interrupted(
    client: m.MosaicoClient,
    name: str,
    proxy: Proxy,
    connect: Connect,
    with_gzip: bool,
) -> None:
    if not with_gzip:
        pytest.skip("needs --gzip and a daemon with gzip enabled")
    # Random bytes do not shrink when compressed.
    images = [os.urandom(256 << 10) for _ in range(40)]
    with client.sequence_create(name, {}) as seq:
        topic = seq.topic_create("/cam", {}, CompressedImage)
        topic.set_flush_policy(max_bytes=0)
        for i, data in enumerate(images):
            image = CompressedImage(data=data, format=ImageFormat.JPEG)
            topic.push(Message(timestamp_ns=T0 + i, data=image))
    with connect(host="127.0.0.1", port=proxy.port, read_window_size=64 << 10) as gz:
        stream = gz.topic_handler(
            name, "/cam", ontology_type=CompressedImage
        ).get_batch_streamer()
        read: List[bytes] = []
        with pytest.raises(KeyboardInterrupt):
            with interrupt_when_stalled(proxy, lambda: len(read)):
                for batch in stream:
                    read += batch.column("data").to_pylist()
        read += next(stream).column("data").to_pylist()
        proxy.close()
        with pytest.raises(m.ConnectError):
            for batch in stream:
                read += batch.column("data").to_pylist()
    assert len(read) < len(images)
    assert read == images[: len(read)]


def test_signal_error_c_stream(
    client: m.MosaicoClient, name: str, proxy: Proxy, connect: Connect
) -> None:
    write_blobs(client, name)

    def handler(signum: int, frame: object) -> None:
        raise TimeoutError("alarm")

    old = signal.signal(signal.SIGALRM, handler)
    with connect(host="127.0.0.1", port=proxy.port, **BLOB_READ) as proxied:
        stream = proxied.topic_handler(
            name, "/cam", ontology_type=CompressedImage
        ).get_batch_streamer()
        reader = pa.RecordBatchReader.from_stream(stream)
        proxy.hold_replies()
        try:
            signal.setitimer(signal.ITIMER_REAL, 0.3)
            with pytest.raises(TimeoutError) as raised:
                try:
                    reader.read_all()
                except pa.ArrowInvalid:
                    len([])
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0)
            signal.signal(signal.SIGALRM, old)
            proxy.release_replies()
    assert isinstance(raised.value.__context__, pa.ArrowInvalid)
    assert "interrupted by TimeoutError" in str(raised.value.__context__)


def test_close_from_thread(
    client: m.MosaicoClient, name: str, proxy: Proxy, connect: Connect
) -> None:
    write_blobs(client, name)
    with connect(host="127.0.0.1", port=proxy.port, **BLOB_READ) as proxied:
        stream = proxied.topic_handler(
            name, "/cam", ontology_type=CompressedImage
        ).get_batch_streamer()
        proxy.hold_replies()
        closer = threading.Timer(0.5, stream.close)
        closer.start()
        started = time.monotonic()
        try:
            with pytest.raises(m.StreamClosedError):
                for _ in stream:
                    pass
        finally:
            closer.cancel()
            proxy.release_replies()
        assert time.monotonic() - started < 5


def sample_messages(n: int) -> Dict[str, List[Message]]:
    def header(i: int) -> Optional[Header]:
        if i % 3 == 0:
            return None
        return Header(
            timestamp=Time(seconds=i, nanoseconds=7),
            frame_id=None if i % 2 else "f",
            sample_counter=i,
        )

    def vector(i: int) -> Vector3d:
        covariance = [float(i)] * 9 if i % 4 == 0 else None
        return Vector3d(
            x=float(i),
            y=0.5,
            z=-1.0,
            covariance=covariance,
            covariance_type=1 if covariance else None,
        )

    def imu(i: int) -> IMU:
        orientation = (
            None if i % 2 else Quaternion(x=0, y=0, z=0, w=1, header=header(i + 1))
        )
        return IMU(
            header=header(i),
            acceleration=vector(i),
            angular_velocity=vector(i + 1),
            orientation=orientation,
        )

    def image(i: int) -> Image:
        data = bytes([i % 256]) * (16 + i)
        bigendian = None if i % 2 else True
        return Image(
            header=header(i),
            data=data,
            format=ImageFormat.RAW,
            width=4,
            height=4,
            stride=4,
            encoding="mono8",
            is_bigendian=bigendian,
        )

    def compressed(i: int) -> CompressedImage:
        return CompressedImage(
            header=header(i), data=bytes([i % 256]) * (8 + i), format=ImageFormat.JPEG
        )

    def gps(i: int) -> GPS:
        return GPS(header=header(i), position=Point3d(x=float(i), y=1.0, z=2.0))

    makers = {"imu": imu, "image": image, "compressed": compressed, "gps": gps}
    return {
        key: [Message(timestamp_ns=T0 + i // 2, data=make(i)) for i in range(n)]
        for key, make in makers.items()
    }


def test_push_matches_encode(client: m.MosaicoClient, name: str) -> None:
    messages = sample_messages(700)
    types = {"imu": IMU, "image": Image, "compressed": CompressedImage, "gps": GPS}
    with client.sequence_create(name, {}) as seq:
        writers = {key: seq.topic_create(key, {}, types[key]) for key in messages}
        for i in range(700):
            for key, writer in writers.items():
                writer.push(messages[key][i])
                if i == 350:
                    writer.flush()
    for key, ontology in types.items():
        table = client.topic_handler(name, key, ontology_type=ontology).to_arrow()
        expected = pa.RecordBatch.from_pylist(
            [msg._encode() for msg in messages[key]],
            schema=Message._get_schema(ontology),
        )
        assert sorted(map(repr, table.to_pylist())) == sorted(
            map(repr, expected.to_pylist())
        ), key
        assert (
            table.column("timestamp_ns").to_pylist()
            == expected.column("timestamp_ns").to_pylist()
        ), key


def test_image_data_buffers(client: m.MosaicoClient, name: str) -> None:
    payload = bytes(range(256)) * 64
    kinds = [payload, bytearray(payload), memoryview(payload)]
    with client.sequence_create(name, {}) as seq:
        topic = seq.topic_create("/frames", {}, CompressedImage)
        for i, data in enumerate(kinds):
            image = CompressedImage.model_construct(
                header=None, data=data, format=ImageFormat.JPEG
            )
            message = Message(timestamp_ns=T0 + i, data=image)
            refs = sys.getrefcount(data)
            topic.push(message)
            assert sys.getrefcount(data) == refs
    table = client.topic_handler(
        name, "/frames", ontology_type=CompressedImage
    ).to_arrow()
    assert table.column("data").to_pylist() == [payload] * len(kinds)


def test_push_order_and_errors(
    client: m.MosaicoClient, name: str, caplog: pytest.LogCaptureFixture
) -> None:
    def imu(i: int) -> IMU:
        return IMU(
            acceleration=Vector3d(x=i, y=0, z=0),
            angular_velocity=Vector3d(x=0, y=0, z=i),
        )

    with client.sequence_create(name, {}) as seq:
        topic = seq.topic_create("/imu", {}, IMU, on_error=TopicLevelErrorPolicy.Ignore)
        topic.push(Message(timestamp_ns=T0 + 10, data=imu(0)))
        with pytest.raises(m.InvalidArgumentError, match="non-decreasing"):
            topic.push(Message(timestamp_ns=T0 + 9, data=imu(1)))
        assert topic.status is TopicWriterStatus.RaisedException
        with pytest.raises(m.InvalidArgumentError, match="stores IMU"):
            topic.push(
                Message(timestamp_ns=T0 + 11, data=GPS(position=Point3d(x=0, y=0, z=0)))
            )
        topic.push(Message(timestamp_ns=T0 + 10, data=imu(2)))
        assert topic.status is TopicWriterStatus.Active
        with pytest.raises(m.InvalidArgumentError, match="non-decreasing"):
            topic.push_batch([T0 + 5], imu_batch(0, 1))
        topic.push_batch([T0 + 12], imu_batch(3, 1))
        with pytest.raises(m.InvalidArgumentError, match="non-decreasing"):
            topic.push(Message(timestamp_ns=T0 + 11, data=imu(4)))
        topic.push(Message(timestamp_ns=T0 + 12, data=imu(5)))

        too_large = Image(
            data=b"\0" * (client.max_batch_size_bytes + 1),
            format=ImageFormat.RAW,
            width=1,
            height=1,
            stride=1,
            encoding="mono8",
        )
        images = seq.topic_create("/images", {}, Image)
        with pytest.raises(ValueError, match="dropped for topic '/images'"):
            images.push(Message(timestamp_ns=T0 + 1, data=too_large))
        assert images.status is TopicWriterStatus.RaisedException
        assert images.dropped_record_count == 1
        assert images.last_error is not None
        assert images.last_error.startswith("record of ")
        small = Image(
            data=b"\1",
            format=ImageFormat.RAW,
            width=1,
            height=1,
            stride=1,
            encoding="mono8",
        )
        images.push(Message(timestamp_ns=T0, data=small))
        assert images.status is TopicWriterStatus.Active
        assert "dropped" not in caplog.text
        images.finalize()
        assert "record(s) dropped" in caplog.text
    dropped = [
        r.getMessage() for r in caplog.records if "record(s) dropped" in r.getMessage()
    ]
    assert dropped == [
        "1 record(s) dropped for topic '/images': each is larger alone than the server's message size limit"
    ]
    table = client.topic_handler(name, "/imu", ontology_type=IMU).to_arrow()
    assert table.column("timestamp_ns").to_pylist() == [
        T0 + 10,
        T0 + 10,
        T0 + 12,
        T0 + 12,
    ]
    assert pc.struct_field(table.column("acceleration"), "x").to_pylist() == [
        0.0,
        2.0,
        3.0,
        5.0,
    ]
    assert (
        client.topic_handler(name, "/images", ontology_type=Image).to_arrow().num_rows
        == 1
    )
    assert client.list_topic_notifications(name, "/images") == []


def test_push_error_names_field(client: m.MosaicoClient, name: str) -> None:
    zero = Vector3d(x=0, y=0, z=0)
    bad_x = IMU.model_construct(
        acceleration=Vector3d.model_construct(x="a", y=0.0, z=0.0),
        angular_velocity=zero,
    )
    bad_header = IMU(
        acceleration=zero,
        angular_velocity=zero,
        header=Header.model_construct(frame_id=1, sample_counter=None),
    )
    with client.sequence_create(name, {}) as seq:
        topic = seq.topic_create("/imu", {}, IMU, on_error=TopicLevelErrorPolicy.Ignore)
        with pytest.raises(m.InvalidArgumentError, match=r"field 'acceleration\.x'"):
            topic.push(Message(timestamp_ns=T0, data=bad_x))
        with pytest.raises(m.InvalidArgumentError, match=r"field 'header\.frame_id'"):
            topic.push(Message(timestamp_ns=T0, data=bad_header))
        topic.push(
            Message(timestamp_ns=T0, data=IMU(acceleration=zero, angular_velocity=zero))
        )


def test_drop_at_encoding(client: m.MosaicoClient, name: str) -> None:
    images = pa.schema(list(CompressedImage.__msco_pyarrow_struct__))
    sizes = [10, client.max_batch_size_bytes + 1, 20]
    batch = pa.RecordBatch.from_arrays(
        [
            pa.nulls(len(sizes), images.field("header").type),
            pa.array([b"\0" * size for size in sizes]),
            pa.array(["raw"] * len(sizes)),
        ],
        schema=images,
    )
    with client.sequence_create(name, {}) as seq:
        frames = seq.topic_create("/frames", {}, CompressedImage)
        frames.push_batch(timestamps(0, len(sizes)), batch)
        frames.finalize()
        assert frames.dropped_record_count == 1
        assert frames.status is TopicWriterStatus.Finalized
    assert (
        client.topic_handler(name, "/frames", ontology_type=CompressedImage)
        .to_arrow()
        .num_rows
        == 2
    )
    notes = [note.message for note in client.list_topic_notifications(name, "/frames")]
    assert len(notes) == 1
    assert notes[0].startswith(
        "1 record(s) dropped for topic '/frames': each is larger alone"
    )


def test_generic_push_order_and_errors(client: m.MosaicoClient, name: str) -> None:
    def gps(i: int) -> GPS:
        return GPS(position=Point3d(x=float(i), y=0, z=0))

    with client.sequence_create(name, {}) as seq:
        topic = seq.topic_create("/gps", {}, GPS)
        topic.push(Message(timestamp_ns=T0 + 10, data=gps(0)))
        with pytest.raises(m.InvalidArgumentError, match="non-decreasing"):
            topic.push(Message(timestamp_ns=T0 + 9, data=gps(1)))
        assert topic.status is TopicWriterStatus.RaisedException
        with pytest.raises(m.InvalidArgumentError, match="stores GPS"):
            topic.push(
                Message(
                    timestamp_ns=T0 + 11,
                    data=IMU(
                        acceleration=Vector3d(x=0, y=0, z=0),
                        angular_velocity=Vector3d(x=0, y=0, z=0),
                    ),
                )
            )
        topic.push(Message(timestamp_ns=T0 + 10, data=gps(2)))
        assert topic.status is TopicWriterStatus.Active
        topic.flush()
        with pytest.raises(m.InvalidArgumentError, match="non-decreasing"):
            topic.push(Message(timestamp_ns=T0 + 9, data=gps(3)))
        topic.push(Message(timestamp_ns=T0 + 12, data=gps(4)))
    table = client.topic_handler(name, "/gps", ontology_type=GPS).to_arrow()
    assert table.column("timestamp_ns").to_pylist() == [T0 + 10, T0 + 10, T0 + 12]
    assert sorted(pc.struct_field(table.column("position"), "x").to_pylist()) == [
        0.0,
        2.0,
        4.0,
    ]


GENERIC = [
    "GPS",
    "CameraInfo",
    "FrameTransform",
    "PointCloud2",
    "Floating16",
    "RobotJoint",
    "LaserScan",
    "String",
]


def test_generic_roundtrip(client: m.MosaicoClient, name: str) -> None:
    rng = random.Random(7)
    sources: Dict[str, List[Serializable]] = {}
    with client.sequence_create(name, {}) as seq:
        for tag in GENERIC:
            cls = Serializable._get_class_type(tag)
            assert cls is not None
            sources[tag] = random_objects(cls, 50, rng)
            topic = seq.topic_create(f"/{tag}", {}, cls)
            for i, data in enumerate(sources[tag]):
                topic.push(Message(timestamp_ns=T0 + i, data=data))
    for tag, objects in sources.items():
        cls = Serializable._get_class_type(tag)
        assert cls is not None
        rows = [{**o._encode(), "timestamp_ns": T0 + i} for i, o in enumerate(objects)]
        expected = pa.RecordBatch.from_pylist(rows, schema=wire_schema(cls)).to_pylist()
        assert (
            client.topic_handler(name, f"/{tag}", ontology_type=cls)
            .to_arrow()
            .to_pylist()
            == expected
        ), tag


FUTURES = [
    "GridCells",
    "LaserScan",
    "Lidar",
    "MapMetadata",
    "MultiEchoLaserScan",
    "OccupancyGrid",
    "RGBDCamera",
    "Radar",
    "StereoCamera",
    "ToFCamera",
]


def test_futures_roundtrip(client: m.MosaicoClient, name: str) -> None:
    rng = random.Random(11)
    sources: Dict[str, List[Serializable]] = {}
    for tag in FUTURES:
        cls = Serializable._get_class_type(tag)
        assert cls is not None
        sources[tag] = random_objects(cls, 30, rng)
        assert len(sources[tag]) >= 10, tag
    with client.sequence_create(name, {}) as seq:
        for tag, objects in sources.items():
            topic = seq.topic_create(f"/{tag}", {}, type(objects[0]))
            for i, data in enumerate(objects):
                topic.push(Message(timestamp_ns=T0 + i, data=data))
    for tag, objects in sources.items():
        cls = type(objects[0])
        rows = [{**o._encode(), "timestamp_ns": T0 + i} for i, o in enumerate(objects)]
        expected = pa.RecordBatch.from_pylist(rows, schema=wire_schema(cls)).to_pylist()
        handler = client.topic_handler(name, f"/{tag}", ontology_type=cls)
        assert handler.to_arrow().to_pylist() == expected, tag
        decoded = [
            {**msg.get_data()._encode(), "timestamp_ns": msg.timestamp_ns}
            for msg in handler.get_data_streamer()
        ]
        assert pa.RecordBatch.from_pylist(
            decoded, schema=wire_schema(cls)
        ).to_pylist() == [
            {key: _fix_empty_dicts(value) for key, value in row.items()}
            for row in expected
        ], tag


@pytest.mark.parametrize("codec", ["lz4", "zstd"])
def test_ipc_compression(
    client: m.MosaicoClient, name: str, proxy: Proxy, codec: str, connect: Connect
) -> None:
    images = [
        CompressedImage(data=bytes([i]) * 100_000, format=ImageFormat.JPEG)
        for i in range(20)
    ]
    sent: Dict[Tuple[str, str], int] = {}
    created: List[str] = []
    try:
        for kind in ("imu", "frames"):
            for label, option in (("plain", None), ("packed", codec)):
                sequence = f"{name}_{kind}_{label}"
                before = sum(proxy.upstream)
                with connect(
                    host="127.0.0.1", port=proxy.port, compression=option
                ) as writer:
                    with writer.sequence_create(sequence, {}) as seq:
                        created.append(sequence)
                        if kind == "imu":
                            write_imu(seq.topic_create("/imu", {}, IMU), 2_000)
                        else:
                            topic = seq.topic_create("/frames", {}, CompressedImage)
                            for i, image in enumerate(images):
                                topic.push(Message(timestamp_ns=T0 + i, data=image))
                sent[kind, label] = sum(proxy.upstream) - before
                if kind == "imu":
                    imu = client.topic_handler(
                        sequence, "/imu", ontology_type=IMU
                    ).to_arrow()
                    assert (
                        imu.select(PAYLOAD.names).to_pylist()
                        == imu_batch(0, 2_000).to_pylist()
                    )
                else:
                    frames = client.topic_handler(
                        sequence, "/frames", ontology_type=CompressedImage
                    ).to_arrow()
                    assert frames.column("data").to_pylist() == [
                        image.data for image in images
                    ]
        for kind in ("imu", "frames"):
            assert sent[kind, "packed"] < sent[kind, "plain"] / 2, sent
    finally:
        for sequence in created:
            try:
                client.sequence_delete(sequence)
            except m.MosaicoError:
                pass


def test_generic_edge_rows(client: m.MosaicoClient, name: str) -> None:
    class Stop:
        def __len__(self) -> int:
            return 2

        def __getitem__(self, i: int) -> float:
            raise KeyboardInterrupt

    edge = cast(
        Type[Unmodeled],
        resolve_ontology_class(
            ontology_tag="PytestEdge",
            schema=pa.struct(
                [
                    pa.field("n", pa.int32()),
                    pa.field("e", pa.list_(pa.int64(), 0)),
                    pa.field("xs", pa.list_(pa.float64())),
                ]
            ),
        ),
    )
    with client.sequence_create(name, {}) as seq:
        topic = seq.topic_create("/edge", {}, edge)
        assert topic._core.generic
        for i in range(3):
            xs = np.arange(40, dtype=">f8") + i
            topic.push(
                Message(
                    timestamp_ns=T0 + i, data=edge(raw_data={"n": i, "e": [], "xs": xs})
                )
            )
        with pytest.raises(KeyboardInterrupt):
            topic.push(
                Message(
                    timestamp_ns=T0 + 3,
                    data=edge(raw_data={"n": 3, "e": [], "xs": Stop()}),
                )
            )
        assert topic.status is TopicWriterStatus.Active
    table = client.topic_handler(name, "/edge", ontology_type=edge).to_arrow()
    assert table.column("n").to_pylist() == [0, 1, 2]
    assert table.column("e").to_pylist() == [[], [], []]
    assert table.column("xs").to_pylist() == [
        [float(k + i) for k in range(40)] for i in range(3)
    ]


def test_generic_map_rows(client: m.MosaicoClient, name: str) -> None:
    tagged = cast(
        Type[Unmodeled],
        resolve_ontology_class(
            ontology_tag="PytestTags",
            schema=pa.struct(
                [
                    pa.field("tags", pa.map_(pa.string(), pa.int64())),
                    pa.field("n", pa.int32()),
                ]
            ),
        ),
    )
    sources = [tagged(raw_data={"tags": [("a", i)], "n": i}) for i in range(5)]
    with client.sequence_create(name, {}) as seq:
        topic = seq.topic_create("/tags", {}, tagged)
        assert not topic._core.generic
        for i, data in enumerate(sources):
            topic.push(Message(timestamp_ns=T0 + i, data=data))
    table = client.topic_handler(name, "/tags", ontology_type=tagged).to_arrow()
    assert table.column("n").to_pylist() == list(range(5))
    assert table.column("tags").to_pylist() == [[("a", i)] for i in range(5)]


def test_push_timestamp_out_of_range(client: m.MosaicoClient, name: str) -> None:
    imu = IMU(
        acceleration=Vector3d(x=0, y=0, z=0), angular_velocity=Vector3d(x=0, y=0, z=0)
    )
    gps = GPS(position=Point3d(x=0, y=0, z=0))
    invalid: List[Any] = [2**63, -(2**63) - 1, 1.5]
    with client.sequence_create(name, {}) as seq:
        for data in (imu, gps):
            topic = seq.topic_create(type(data).__name__, {}, type(data))
            for timestamp in invalid:
                with pytest.raises(m.InvalidArgumentError, match="timestamp_ns"):
                    Message(timestamp_ns=timestamp, data=data)
                message = Message(timestamp_ns=T0, data=data)
                message.timestamp_ns = timestamp
                with pytest.raises(m.InvalidArgumentError, match="timestamp_ns"):
                    topic.push(message)
                assert topic.status is TopicWriterStatus.RaisedException, topic.name
                assert (
                    topic.last_error is not None and "timestamp_ns" in topic.last_error
                )
                topic.push(Message(timestamp_ns=T0, data=data))
                assert topic.status is TopicWriterStatus.Active


@pytest.mark.connection
def test_gzip_roundtrip(connect: Connect, name: str, with_gzip: bool) -> None:
    if not with_gzip:
        pytest.skip("needs --gzip and a daemon with gzip enabled")
    with connect(compression="gzip") as gz:
        with gz.sequence_create(name, {}) as seq:
            write_imu(seq.topic_create("/imu", {}, IMU), N, batch=700)
        table = gz.topic_handler(name, "/imu", ontology_type=IMU).to_arrow()
    assert table.column("timestamp_ns").to_pylist() == timestamps(0, N).to_pylist()
    assert table.select(PAYLOAD.names).to_pylist() == imu_batch(0, N).to_pylist()


def test_png_roundtrip(client: m.MosaicoClient, name: str) -> None:
    rng = np.random.default_rng(5)
    frames = [rng.integers(0, 8, (48, 64 * 3), dtype=np.uint8) for _ in range(6)]
    payload = pa.schema(list(Image.__msco_pyarrow_struct__))
    raw = [
        Image.from_linear_pixels(
            f, 64 * 3, 48, 64, "rgb8", format=ImageFormat.RAW
        ).model_dump()
        for f in frames
    ]
    with client.sequence_create(name, {}) as seq:
        single = seq.topic_create("/single", {}, Image)
        for i, frame in enumerate(frames):
            single.push(
                Message(
                    timestamp_ns=T0 + i,
                    data=Image.from_linear_pixels(frame, 64 * 3, 48, 64, "rgb8"),
                )
            )
        batched = seq.topic_create("/batched", {}, Image)
        batched.push_batch(
            timestamps(0, 6),
            m.encode_png_batch(pa.RecordBatch.from_pylist(raw, schema=payload)),
        )
    for topic in ("/single", "/batched"):
        rows = (
            client.topic_handler(name, topic, ontology_type=Image)
            .to_arrow()
            .select(payload.names)
            .to_pylist()
        )
        assert len(rows) == len(frames)
        for row, frame in zip(rows, frames):
            image = Image(**row)
            assert image.format is ImageFormat.PNG
            assert bytes(image.to_linear_pixels()) == frame.tobytes()


@pytest.mark.connection
def test_notifications(client: m.MosaicoClient, name: str) -> None:
    assert not client.sequence_exists(name)
    with pytest.raises(m.SequenceNotFoundError):
        client.list_sequence_notifications(name)
    with pytest.raises(m.SequenceNotFoundError):
        client.clear_sequence_notifications(name)
    with pytest.raises(m.TopicNotFoundError):
        client.list_topic_notifications(name, "/imu")
    with pytest.raises(m.TopicNotFoundError):
        client.clear_topic_notifications(name, "/imu")
    with client.sequence_create(name, {}) as seq:
        write_imu(seq.topic_create("/imu", {}, IMU), 10)
    assert client.sequence_exists(name)
    assert client.topic_exists(name, "imu")
    assert not client.topic_exists(name, "/missing")
    assert client.list_sequence_notifications(name) == []
    with pytest.raises(m.TopicNotFoundError):
        client.list_topic_notifications(name, "/missing")

    with pytest.raises(RuntimeError, match="boom"):
        with client.sequence_update(name) as update:
            write_imu(update.topic_create("/extra", {}, IMU), 10)
            raise RuntimeError("boom")
    notes = client.list_sequence_notifications(name) + client.list_topic_notifications(
        name, "/extra"
    )
    assert notes and all(note.sequence_name == name for note in notes)
    assert any("boom" in note.message for note in notes)
    topic_notes = client.list_topic_notifications(name, "/extra")
    assert all(note.topic_name == "/extra" for note in topic_notes)
    with pytest.raises(m.TopicNotFoundError):
        client.clear_topic_notifications(name, "/missing")
    kept = client.list_sequence_notifications(name) + client.list_topic_notifications(
        name, "/extra"
    )
    assert len(kept) == len(notes)
    client.clear_sequence_notifications(name)
    client.clear_topic_notifications(name, "/extra")
    assert client.list_sequence_notifications(name) == []
    assert client.list_topic_notifications(name, "/extra") == []

    with client.sequence_update(name) as update:
        write_imu(update.topic_create("/later", {}, IMU), 5)
    assert client.topic_exists(name, "/later")
    client.topic_delete(name, "/later")
    assert not client.topic_exists(name, "/later")
    sessions = client.sequence_handler(name).sessions
    assert update.session_locator not in [session.locator for session in sessions]
    assert client.topic_exists(name, "/imu")
    with pytest.raises(m.TopicNotFoundError):
        client.topic_delete(name, "/later")


MERGE_TYPES: Dict[str, Type[Serializable]] = {
    "imu": IMU,
    "image": Image,
    "compressed": CompressedImage,
    "gps": GPS,
}


def write_samples(
    client: m.MosaicoClient, name: str, n: int
) -> Dict[str, List[Message]]:
    messages = sample_messages(n)
    with client.sequence_create(name, {}) as seq:
        for key, ontology in MERGE_TYPES.items():
            writer = seq.topic_create(key, {}, ontology)
            for msg in messages[key]:
                writer.push(msg)
    return messages


def merged(
    messages: Dict[str, List[Message]],
    order: List[str],
    start: int = 0,
    end: int = 2**62,
) -> List[Tuple[str, int, Serializable]]:
    rows = [
        (msg.timestamp_ns, rank, i, f"/{key}", msg.data)
        for rank, key in enumerate(order)
        for i, msg in enumerate(messages[key])
        if start <= msg.timestamp_ns < end
    ]
    rows.sort(key=lambda r: r[:3])
    return [(topic, ts, data) for ts, _, _, topic, data in rows]


def test_merge_topics(client: m.MosaicoClient, name: str) -> None:
    messages = write_samples(client, name, 300)
    seq = client.sequence_handler(name)
    with seq.get_data_streamer() as stream:
        assert [t.name for t in stream.topics] == [
            "/compressed",
            "/gps",
            "/image",
            "/imu",
        ]
        everything = [(t.name, msg.timestamp_ns, msg.get_data()) for t, msg in stream]
    assert everything == merged(messages, ["compressed", "gps", "image", "imu"])
    with seq.get_data_streamer(topics=["image", "/imu", "compressed"]) as stream:
        assert [t.name for t in stream.topics] == ["/image", "/imu", "/compressed"]
        assert stream.msg_count == 900
        assert stream.timestamp_ns_min == T0
        assert stream.timestamp_ns_max == T0 + 149
        assert stream.next_timestamp() == T0
        rows = []
        for topic, msg in stream:
            assert (
                topic
                is stream.topics[["/image", "/imu", "/compressed"].index(topic.name)]
            )
            rows.append((topic.name, msg.timestamp_ns, msg.get_data()))
    assert rows == merged(messages, ["image", "imu", "compressed"])


def test_merge_views(client: m.MosaicoClient, name: str) -> None:
    messages = write_samples(client, name, 40)
    seq = client.sequence_handler(name)
    counts = {"/imu": 0, "/image": 0, "/compressed": 0}
    for topic, msg in seq.get_data_streamer(topics=["imu", "image", "compressed"]):
        source = messages[topic.name[1:]][counts[topic.name]].data
        counts[topic.name] += 1
        if isinstance(msg.data, m.IMUView):
            assert isinstance(source, IMU)
            assert msg.data.acceleration.x == source.acceleration.x
        elif isinstance(msg.data, m.ImageView):
            assert isinstance(source, Image)
            assert (msg.data.data, msg.data.width, msg.data.encoding) == (
                source.data,
                source.width,
                source.encoding,
            )
            assert msg.data.is_bigendian == source.is_bigendian
        else:
            assert isinstance(msg.data, m.CompressedImageView) and isinstance(
                source, CompressedImage
            )
            assert (msg.data.data, msg.data.format) == (source.data, source.format)
        assert msg.get_data() == source
    assert counts == {"/imu": 40, "/image": 40, "/compressed": 40}


def test_merge_handlers(client: m.MosaicoClient, name: str) -> None:
    messages = write_samples(client, name, 50)
    seq = client.sequence_handler(name)
    cam = seq.topic_handler("/compressed", ontology_type=CompressedImage)
    stream = seq.get_data_streamer(topics=[cam, "imu"])
    first, _ = next(stream)
    assert first is cam
    rows = [(first.name, T0, messages["compressed"][0].data)]
    rows += [(t.name, msg.timestamp_ns, msg.get_data()) for t, msg in stream]
    assert rows == merged(messages, ["compressed", "imu"])
    gps = seq.topic_handler("/gps", ontology_type=GPS)
    assert [msg.get_data() for _, msg in seq.get_data_streamer(topics=[gps])] == [
        msg.data for msg in messages["gps"]
    ]
    assert str(cam) == "/compressed"
    assert repr(cam) == f"TopicHandler({name!r}, '/compressed', CompressedImage)"


def test_generic_read(client: m.MosaicoClient, name: str) -> None:
    messages = write_samples(client, name, 30)
    gps = client.topic_handler(name, "/gps", ontology_type=GPS)
    assert gps.ontology_type is GPS
    with gps.get_data_streamer() as stream:
        for source, msg in zip(messages["gps"], stream, strict=True):
            assert msg.ontology_type() is GPS and msg.ontology_tag() == "GPS"
            assert isinstance(source.data, GPS)
            assert msg.data.position.x == source.data.position.x
            if source.data.header is None:
                assert msg.data.header is None
            else:
                assert isinstance(msg.data.header, m.HeaderView)
                assert (
                    msg.data.header.sample_counter == source.data.header.sample_counter
                )
            assert msg.get_data() == source.data


TICKS = pa.struct(
    [
        pa.field("ticks", pa.list_(pa.int64())),
        pa.field("label", pa.string()),
        pa.field(
            "pose",
            pa.struct([pa.field("x", pa.float64()), pa.field("y", pa.float64())]),
        ),
    ]
)


def test_unmodeled_read(client: m.MosaicoClient, name: str) -> None:
    ticks = cast(
        Type[Unmodeled],
        resolve_ontology_class(ontology_tag="PytestTicks", schema=TICKS),
    )
    sources = [
        Message(
            timestamp_ns=T0 + i,
            data=ticks(
                raw_data={
                    "ticks": [i, i + 1],
                    "label": None if i % 2 else "l",
                    "pose": None if i % 3 == 0 else {"x": float(i), "y": None},
                }
            ),
        )
        for i in range(20)
    ]
    with client.sequence_create(name, {}) as seq:
        writer = seq.topic_create("/ticks", {}, ticks)
        for msg in sources:
            writer.push(msg)
        write_imu(seq.topic_create("/imu", {}, IMU), 20)
    assert all(
        isinstance(msg.data, Unmodeled) and "timestamp_ns" not in msg.data.raw_data
        for msg in sources
    )
    handler = client.topic_handler(name, "/ticks", ontology_type=Unmodeled)
    assert handler.ontology_type is ticks
    with handler.get_data_streamer() as stream:
        for source, msg in zip(sources, stream, strict=True):
            assert msg.ontology_type() is ticks and msg.ontology_tag() == "PytestTicks"
            assert isinstance(source.data, Unmodeled)
            assert msg.data.ticks == tuple(source.data.raw_data["ticks"])
            assert msg.data.raw_data == source.data.raw_data
            assert msg.get_data() == source.data
    rows = [
        (t.name, msg.get_data())
        for t, msg in client.sequence_handler(name).get_data_streamer()
    ]
    assert [data for topic, data in rows if topic == "/ticks"] == [
        msg.data for msg in sources
    ]
    assert sum(topic == "/imu" for topic, _ in rows) == 20
    with pytest.raises(m.OntologyMismatchError, match="pass ontology_type=IMU"):
        client.topic_handler(name, "/imu", ontology_type=Unmodeled)
    assert handler.to_arrow().num_rows == 20


def test_drift_read(client: m.MosaicoClient, name: str) -> None:
    drift = cast(
        Type[Unmodeled],
        resolve_ontology_class(
            ontology_tag="GPS",
            schema=pa.struct(
                [pa.field("lat", pa.float64()), pa.field("lon", pa.float64())]
            ),
        ),
    )
    assert drift is not GPS and drift.__ontology_tag__ == "GPS"
    sources = [
        Message(timestamp_ns=T0 + i, data=drift(raw_data={"lat": 45.0 + i, "lon": 9.0}))
        for i in range(5)
    ]
    with client.sequence_create(name, {}) as seq:
        writer = seq.topic_create("/gps", {}, drift)
        for msg in sources:
            writer.push(msg)
    handler = client.topic_handler(name, "/gps", ontology_type=GPS)
    received = list(handler.get_data_streamer())
    assert [msg.ontology_type() for msg in received] == [drift] * 5
    assert [msg.data.lat for msg in received] == [45.0 + i for i in range(5)]
    assert [msg.get_data() for msg in received] == [msg.data for msg in sources]
    with pytest.warns(FutureWarning):
        assert received[0].get_data(GPS) is None
    assert handler.to_arrow().column_names == ["timestamp_ns", "lat", "lon"]


def test_merge_ranged(client: m.MosaicoClient, name: str) -> None:
    messages = write_samples(client, name, 100)
    seq = client.sequence_handler(name)
    stream = seq.get_data_streamer(["imu", "image"], T0 + 10, T0 + 20)
    assert stream.msg_count == 40
    assert (stream.timestamp_ns_min, stream.timestamp_ns_max) == (T0 + 10, T0 + 19)
    assert stream.next_timestamp() == T0 + 10
    rows = [(t.name, msg.timestamp_ns, msg.get_data()) for t, msg in stream]
    assert rows == merged(messages, ["imu", "image"], T0 + 10, T0 + 20)
    assert stream.next_timestamp() is None
    empty = seq.get_data_streamer(["imu"], T0 + 10_000)
    assert empty.msg_count == 0
    assert list(empty) == []


def test_merge_fixed_window(
    client: m.MosaicoClient, name: str, connect: Connect
) -> None:
    messages = write_samples(client, name, 100)
    with connect(read_window_size=64 << 10) as small:
        seq = small.sequence_handler(name)
        rows = [
            (t.name, msg.timestamp_ns, msg.get_data())
            for t, msg in seq.get_data_streamer(["imu", "image"])
        ]
        single = [
            msg.get_data()
            for msg in small.topic_handler(
                name, "/imu", ontology_type=IMU
            ).get_data_streamer()
        ]
    assert rows == merged(messages, ["imu", "image"])
    assert single == [msg.data for msg in messages["imu"]]


@pytest.mark.connection
def test_merge_many_lanes(client: m.MosaicoClient, name: str, connect: Connect) -> None:
    keys = [f"imu{i}" for i in range(10)]
    with connect(max_streams_per_connection=3) as small:
        with small.sequence_create(name, {}) as seq:
            writers = [seq.topic_create(key, {}, IMU) for key in keys]
            for start in range(0, 40, 10):
                for writer in writers:
                    writer.push_batch(timestamps(start, 10), imu_batch(start, 10))
        streamer = small.sequence_handler(name).get_data_streamer(keys)
        rows = [(t.name, msg.timestamp_ns) for t, msg in streamer]
    assert rows == [(f"/{key}", T0 + i * STEP_NS) for i in range(40) for key in keys]


def test_merge_errors(client: m.MosaicoClient, name: str) -> None:
    write_samples(client, name, 10)
    seq = client.sequence_handler(name)
    with pytest.raises(m.TopicNotFoundError, match="/imu"):
        seq.get_data_streamer(["/nope"])
    with pytest.raises(ValueError):
        seq.get_data_streamer(["/nope"])
    with pytest.raises(m.InvalidArgumentError):
        seq.get_data_streamer(["imu", "/imu"])
    with pytest.raises(m.InvalidArgumentError):
        seq.get_data_streamer("imu")
    with pytest.raises(m.InvalidArgumentError):
        seq.get_data_streamer([1])  # pyright: ignore[reportArgumentType]
    with pytest.raises(m.InvalidArgumentError):
        seq.get_data_streamer(["imu"], T0 + 5, T0 + 5)


def test_merge_close(client: m.MosaicoClient, name: str) -> None:
    write_samples(client, name, 50)
    seq = client.sequence_handler(name)
    stream = seq.get_data_streamer(["imu", "image"])
    next(stream)
    stream.close()
    with pytest.raises(m.StreamClosedError):
        next(stream)
    again = seq.get_data_streamer(["imu", "image"])
    next(again)
    seq.close()
    with pytest.raises(m.StreamClosedError):
        next(again)
    with pytest.raises(m.StreamClosedError):
        again.next_timestamp()


def test_merge_topic_close(client: m.MosaicoClient, name: str) -> None:
    write_samples(client, name, 50)
    seq = client.sequence_handler(name)
    stream = seq.get_data_streamer(["imu", "image"])
    topic, _ = next(stream)
    seq.topic_handler("/imu", ontology_type=IMU).close()
    next(stream)
    topic.close()
    with pytest.raises(m.StreamClosedError):
        next(stream)
    outside = client.topic_handler(name, "/imu", ontology_type=IMU)
    stream = seq.get_data_streamer([outside, "image"])
    assert next(stream)[0] is outside
    outside.close()
    with pytest.raises(m.StreamClosedError):
        next(stream)


def test_merge_other_sequence(client: m.MosaicoClient, name: str) -> None:
    write_samples(client, name, 10)
    other = f"{name}_other"
    write_samples(client, other, 10)
    try:
        foreign = client.topic_handler(other, "/imu", ontology_type=IMU)
        with pytest.raises(m.InvalidArgumentError, match="not in sequence"):
            client.sequence_handler(name).get_data_streamer([foreign])
    finally:
        client.sequence_delete(other)


def test_merge_other_client(
    client: m.MosaicoClient, name: str, connect: Connect
) -> None:
    write_samples(client, name, 10)
    with connect() as other:
        foreign = other.topic_handler(name, "/imu", ontology_type=IMU)
        with pytest.raises(m.InvalidArgumentError, match="another client"):
            client.sequence_handler(name).get_data_streamer([foreign])


def test_merge_window_replay(client: m.MosaicoClient, name: str) -> None:
    messages = write_samples(client, name, 300)
    stream = client.sequence_handler(name).get_data_streamer(["imu", "image"])
    assert stream._stream.next_window(1) is not None  # pyright: ignore[reportPrivateUsage]
    rows = [(t.name, msg.timestamp_ns, msg.get_data()) for t, msg in stream]
    assert rows == merged(messages, ["imu", "image"])
    with pytest.raises(m.InvalidArgumentError):
        stream._stream.next_window(7)  # pyright: ignore[reportPrivateUsage]


def test_batch_replay(client: m.MosaicoClient, name: str) -> None:
    with client.sequence_create(name, {}) as seq:
        write_imu(seq.topic_create("/imu", {}, IMU), 10)
    imu = client.topic_handler(name, "/imu", ontology_type=IMU)
    stream = imu.get_batch_streamer()
    assert stream._stream.next_batch(1) is not None  # pyright: ignore[reportPrivateUsage]
    assert sum(b.num_rows for b in stream) == 10
    data = imu.get_data_streamer()
    assert data._stream.next_batch(1) is not None  # pyright: ignore[reportPrivateUsage]
    assert len(list(data)) == 10


@pytest.fixture(params=[False, True], ids=["direct", "joined"])
def joined(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> bool:
    if request.param:
        monkeypatch.setattr(arrow, "_CONTENDED_NS", 0)
    return request.param


def blob_order() -> List[Tuple[str, int]]:
    return [
        (topic, T0 + i * STEP_NS)
        for i in range(BLOB_ROWS)
        for topic in ("/cam", "/cam2")
    ]


def test_merge_connection_lost(
    client: m.MosaicoClient, name: str, proxy: Proxy, joined: bool, connect: Connect
) -> None:
    write_blobs(client, name, ("/cam", "/cam2"))
    with connect(host="127.0.0.1", port=proxy.port, **BLOB_READ) as proxied:
        stream = proxied.sequence_handler(name).get_data_streamer(["cam", "cam2"])
        next(stream)
        rows = 1
        proxy.close()
        with pytest.raises(m.ConnectError, match="topic '"):
            for _ in stream:
                rows += 1
        assert rows < 2 * BLOB_ROWS
        with pytest.raises(m.StreamClosedError):
            next(stream)


def test_ctrl_c_in_merge(
    client: m.MosaicoClient, name: str, proxy: Proxy, joined: bool, connect: Connect
) -> None:
    write_blobs(client, name, ("/cam", "/cam2"))
    interrupt = threading.Timer(1, os.kill, (os.getpid(), signal.SIGINT))
    with connect(host="127.0.0.1", port=proxy.port, **BLOB_READ) as proxied:
        stream = proxied.sequence_handler(name).get_data_streamer(["cam", "cam2"])
        proxy.hold_replies()
        rows: List[Tuple[str, int]] = []
        interrupt.start()
        try:
            with pytest.raises(KeyboardInterrupt):
                for topic, msg in stream:
                    rows.append((topic.name, msg.timestamp_ns))
        finally:
            interrupt.cancel()
            proxy.release_replies()
        assert len(rows) < 2 * BLOB_ROWS
        rows += [(topic.name, msg.timestamp_ns) for topic, msg in stream]
    assert rows == blob_order()


def test_merge_close_from_thread(
    client: m.MosaicoClient, name: str, proxy: Proxy, joined: bool, connect: Connect
) -> None:
    write_blobs(client, name, ("/cam", "/cam2"))
    with connect(host="127.0.0.1", port=proxy.port, **BLOB_READ) as proxied:
        stream = proxied.sequence_handler(name).get_data_streamer(["cam", "cam2"])
        proxy.hold_replies()
        closer = threading.Timer(0.5, stream.close)
        closer.start()
        started = time.monotonic()
        try:
            with pytest.raises(m.StreamClosedError):
                for _ in stream:
                    pass
        finally:
            closer.cancel()
            proxy.release_replies()
        assert time.monotonic() - started < 5


def test_joined_reads(
    client: m.MosaicoClient, name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    with client.sequence_create(name, {}) as seq:
        write_imu(seq.topic_create("/a", {}, IMU), 20000)
        b = seq.topic_create("/b", {}, IMU)
        for start in range(0, 7000, 1000):
            b.push_batch(
                pc.add(timestamps(start, 1000), STEP_NS // 2), imu_batch(start, 1000)
            )
    seq_h = client.sequence_handler(name)

    def read() -> Tuple[
        List[Tuple[str, int, Serializable]], int, List[Tuple[int, IMU]], int
    ]:
        with seq_h.get_data_streamer(["a", "b"]) as stream:
            rows = [(t.name, msg.timestamp_ns, msg.get_data()) for t, msg in stream]
            windows = stream._seen
        with seq_h.topic_handler("/a", ontology_type=IMU).get_data_streamer() as single:
            data = [(msg.timestamp_ns, msg.get_data()) for msg in single]
            batches = single._seen
        return rows, windows, data, batches

    rows, windows, data, batches = read()
    monkeypatch.setattr(arrow, "_CONTENDED_NS", 0)
    joined_rows, joined_windows, joined_data, joined_batches = read()
    assert len(rows) == 27000 and len(data) == 20000
    assert joined_rows == rows
    assert joined_data == data
    assert joined_windows < windows
    assert joined_batches < batches


def test_sparse_get_data(client: m.MosaicoClient, name: str) -> None:
    with client.sequence_create(name, {}) as seq:
        write_imu(seq.topic_create("/imu", {}, IMU), 20000)
    topic = client.topic_handler(name, "/imu", ontology_type=IMU)
    dense = [msg.get_data() for msg in topic.get_data_streamer()]
    sparse = {}
    for i, msg in enumerate(topic.get_data_streamer()):
        if i % 10 == 0 or i >= 12000:
            sparse[i] = msg.get_data()
    assert sparse == {i: dense[i] for i in sparse}
    assert len(sparse) == 1200 + 8000


def test_joined_close(
    client: m.MosaicoClient, name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(arrow, "_CONTENDED_NS", 0)
    write_blobs(client, name, ("/cam", "/cam2"))
    seq = client.sequence_handler(name)
    stream = seq.get_data_streamer(["cam", "cam2"])
    single = seq.topic_handler(
        "/cam", ontology_type=CompressedImage
    ).get_data_streamer()
    for _ in range(20):
        next(stream)
        next(single)
    seq.close()
    with pytest.raises(m.StreamClosedError):
        next(stream)
    with pytest.raises(m.StreamClosedError):
        next(single)


def test_merge_no_topics(client: m.MosaicoClient, name: str) -> None:
    with client.sequence_create(name, {}) as created:
        pass
    assert created.status is SessionStatus.Discarded
    seq = client.sequence_handler(name)
    assert seq.topics == []
    stream = seq.get_data_streamer()
    assert stream.msg_count == 0
    assert stream.next_timestamp() is None
    stream.close()
    with pytest.raises(m.StreamClosedError):
        next(stream)
    again = seq.get_data_streamer()
    seq.close()
    with pytest.raises(m.StreamClosedError):
        next(again)


def test_merge_bad_format(client: m.MosaicoClient, name: str) -> None:
    images = pa.schema(list(CompressedImage.__msco_pyarrow_struct__))
    batch = pa.RecordBatch.from_arrays(
        [
            pa.nulls(2, images.field("header").type),
            pa.array([b"a", b"b"]),
            pa.array(["jpeg", "weird"]),
        ],
        schema=images,
    )
    with client.sequence_create(name, {}) as seq:
        seq.topic_create("/cam", {}, CompressedImage).push_batch(
            pa.array([T0, T0 + 1]), batch
        )
    stream = client.sequence_handler(name).get_data_streamer(["cam"])
    assert next(stream)[1].data.format is ImageFormat.JPEG
    with pytest.raises(m.SchemaError, match="weird"):
        next(stream)[1].data.format


TOPIC_METADATA = {
    "rate": 1000,
    "calibration": {
        "k": [1.5, -2.0, 0.1],
        "frames": [{"id": "a", "ok": True}, {"id": "b", "skew": None}],
    },
    "valid-key 123": "x",
}


def test_topic_metadata(client: m.MosaicoClient, name: str) -> None:
    with client.sequence_create(name, {"driver": "a"}) as seq:
        write_imu(seq.topic_create("/imu", TOPIC_METADATA, IMU), 10)
        write_imu(seq.topic_create("/bare", {}, IMU), 10)
    assert (
        client.topic_handler(name, "/imu", ontology_type=IMU).user_metadata
        == TOPIC_METADATA
    )
    handler = client.sequence_handler(name)
    assert (
        handler.topic_handler("/imu", ontology_type=IMU).user_metadata == TOPIC_METADATA
    )
    assert handler.topic_handler("/bare", ontology_type=IMU).user_metadata == {}


def test_metadata_lists(client: m.MosaicoClient, name: str) -> None:
    imu = IMU(
        acceleration=Vector3d(x=1, y=0, z=0), angular_velocity=Vector3d(x=0, y=0, z=1)
    )
    with client.sequence_create(name, {"driver": "b", "k": [0.1, 2.5]}) as seq:
        topic = seq.topic_create("/imu", TOPIC_METADATA, IMU)
        topic.push(Message(timestamp_ns=T0, data=imu))
    handler = client.sequence_handler(name)
    assert handler.user_metadata == {"driver": "b", "k": [0.1, 2.5]}
    assert (
        handler.topic_handler("/imu", ontology_type=IMU).user_metadata == TOPIC_METADATA
    )
    assert (
        client.topic_handler(name, "/imu", ontology_type=IMU).user_metadata
        == TOPIC_METADATA
    )


def test_big_int_metadata(client: m.MosaicoClient, name: str) -> None:
    big = {"big": 2**70}
    with client.sequence_create(name, big) as seq:
        write_imu(seq.topic_create("/imu", big, IMU), 10)
    handler = client.sequence_handler(name)
    assert handler.user_metadata["big"] == 2**70
    assert (
        handler.topic_handler("/imu", ontology_type=IMU).user_metadata["big"] == 2**70
    )


def test_empty_metadata(client: m.MosaicoClient, name: str) -> None:
    with client.sequence_create(name, None) as seq:
        write_imu(seq.topic_create("/none", None, IMU), 10)
        write_imu(seq.topic_create("/empty", {}, IMU), 10)
    handler = client.sequence_handler(name)
    assert handler.user_metadata == {}
    assert handler.topic_handler("/none", ontology_type=IMU).user_metadata == {}
    assert handler.topic_handler("/empty", ontology_type=IMU).user_metadata == {}


def test_metadata_keys(client: m.MosaicoClient, name: str) -> None:
    with pytest.raises(m.InvalidArgumentError, match="'a.b'"):
        client.sequence_create(name, {"a.b": 1})
    with pytest.raises(m.InvalidArgumentError, match=r"'x\[1\]\.a--b'"):
        client.sequence_create(name, {"x": [{}, {"a--b": 1}]})
    with pytest.raises(m.InvalidArgumentError):
        client.sequence_create(name, {"x": float("nan")})
    assert not client.sequence_exists(name)
    with client.sequence_create(name, {}) as seq:
        with pytest.raises(m.InvalidArgumentError, match="'é'"):
            seq.topic_create("/bad", {"é": 1}, IMU)
        write_imu(seq.topic_create("/imu", {}, IMU), 10)
    assert client.sequence_handler(name).topics == ["/imu"]
    assert not client.topic_exists(name, "/bad")


def _walk(
    client: m.MosaicoClient, limit: int, order_by: Optional[SequenceOrder] = None
) -> List[str]:
    page = client.list_sequences_page(limit=limit, order_by=order_by)
    names: List[str] = []
    while True:
        assert isinstance(page, SequencePage)
        assert limit == 0 or len(page.names) <= limit
        names += page.names
        if page.next_cursor is None:
            return names
        assert isinstance(page.next_cursor, bytes)
        assert len(page.names) == limit
        page = client.list_sequences_page(limit=limit, cursor=page.next_cursor)


def _create_sequences(client: m.MosaicoClient, names: List[str]) -> None:
    for each in names:
        with client.sequence_create(each, {}) as seq:
            write_imu(seq.topic_create("/imu", {}, IMU), 1)


def test_sequence_pages(client: m.MosaicoClient, name: str) -> None:
    names = [f"{name}_{i}" for i in (2, 0, 1)]
    try:
        _create_sequences(client, names)
        everything = client.list_sequences()
        walked = _walk(client, 2)
        assert walked == everything
        assert [n for n in walked if n.startswith(name)] == names
        by_name = _walk(client, 2, SequenceOrder.Name)
        assert by_name == sorted(everything)
        assert [n for n in by_name if n.startswith(name)] == sorted(names)
        assert _walk(client, 0) == everything
        assert client.list_sequences_page(limit=0).next_cursor is None
        assert (
            client.list_sequences_page(limit=0, order_by=SequenceOrder.CreatedAt).names
            == everything
        )
        first = client.list_sequences_page()
        assert first.names == everything[:50]
    finally:
        for each in names:
            client.sequence_delete(each)


def _delete_sequences(client: m.MosaicoClient, names: List[str]) -> None:
    for each in names:
        try:
            client.sequence_delete(each)
        except m.MosaicoError:
            pass


def test_page_errors(client: m.MosaicoClient, name: str) -> None:
    names = [f"{name}_{i}" for i in range(2)]
    try:
        _create_sequences(client, names)
        cursor = client.list_sequences_page(limit=1).next_cursor
        assert cursor is not None
        with pytest.raises(m.InvalidArgumentError, match="carries its order"):
            client.list_sequences_page(cursor=cursor, order_by=SequenceOrder.Name)
        for bad in (b"\xff", b""):
            with pytest.raises(m.InvalidArgumentError, match="cursor"):
                client.list_sequences_page(cursor=bad)
        with pytest.raises(TypeError):
            client.list_sequences_page(cursor="abc")  # pyright: ignore[reportArgumentType]
        with pytest.raises(m.InvalidArgumentError, match="SequenceOrder"):
            client.list_sequences_page(order_by="name")  # pyright: ignore[reportArgumentType]
        for limit in (-1, 2**32, "1"):
            with pytest.raises(m.InvalidArgumentError):
                client.list_sequences_page(limit=limit)  # pyright: ignore[reportArgumentType]
        lazy = client.iter_sequences(page_size=-1)
        with pytest.raises(m.InvalidArgumentError, match=">= 0"):
            next(lazy)
    finally:
        _delete_sequences(client, names)


def test_cursor_buffers(client: m.MosaicoClient, name: str) -> None:
    names = [f"{name}_{i}" for i in range(3)]
    try:
        _create_sequences(client, names)
        cursor = client.list_sequences_page(limit=1).next_cursor
        assert cursor is not None
        expected = client.list_sequences_page(limit=2, cursor=cursor)
        assert client.list_sequences_page(limit=2, cursor=bytearray(cursor)) == expected
        assert (
            client.list_sequences_page(limit=2, cursor=memoryview(cursor)) == expected
        )
    finally:
        _delete_sequences(client, names)


def test_iter_sequences(client: m.MosaicoClient, name: str) -> None:
    names = [f"{name}_{i}" for i in (1, 0)]
    try:
        _create_sequences(client, names)
        everything = client.list_sequences()
        assert list(client.iter_sequences(page_size=0)) == everything
        assert list(client.iter_sequences(page_size=1)) == everything
        assert list(client.iter_sequences(order_by=SequenceOrder.Name)) == sorted(
            everything
        )
        mine = [
            n
            for n in client.iter_sequences(page_size=3, order_by=SequenceOrder.Name)
            if n.startswith(name)
        ]
        assert mine == sorted(names)
    finally:
        for each in names:
            client.sequence_delete(each)


def test_cursor_other_client(
    client: m.MosaicoClient, name: str, connect: Connect
) -> None:
    names = [f"{name}_{i}" for i in range(4)]
    try:
        _create_sequences(client, names)
        with connect() as other:
            for order in SequenceOrder:
                theirs = other.list_sequences_page(limit=3, order_by=order)
                ours = client.list_sequences_page(limit=3, order_by=order)
                assert ours == theirs
                assert theirs.next_cursor is not None
                assert client.list_sequences_page(
                    limit=3, cursor=theirs.next_cursor
                ) == other.list_sequences_page(limit=3, cursor=theirs.next_cursor)
                assert ours.next_cursor is not None
                assert other.list_sequences_page(
                    limit=3, cursor=ours.next_cursor
                ).names == (
                    client.list_sequences_page(limit=3, cursor=ours.next_cursor).names
                )
    finally:
        _delete_sequences(client, names)


def test_range_sentinels(client: m.MosaicoClient, name: str) -> None:
    with client.sequence_create(name, {}) as seq:
        write_imu(seq.topic_create("/imu", {}, IMU), 10)
    imu = client.topic_handler(name, "/imu", ontology_type=IMU)
    with pytest.raises(m.InvalidArgumentError, match="range"):
        imu.to_arrow(2**63 - 1)
    with pytest.raises(m.InvalidArgumentError, match="range"):
        imu.to_arrow(end_timestamp_ns=-(2**63))
    with pytest.raises(m.InvalidArgumentError, match="range"):
        client.sequence_handler(name).get_data_streamer(["/imu"], T0 + 5, T0 + 5)
    assert imu.to_arrow(-(2**63)).num_rows == 10
    assert imu.to_arrow(end_timestamp_ns=2**63 - 1).num_rows == 10


def test_ranged_read_no_chunks(client: m.MosaicoClient, name: str) -> None:
    with client.sequence_create(name, {}) as seq:
        topic = seq.topic_create("imu", {}, IMU)
        time.sleep(0.5)
        handler = client.sequence_handler(name)
        imu = handler.topic_handler("/imu", ontology_type=IMU)
        start, end = T0, T0 + 1_000_000
        for read in (imu.get_batch_streamer, imu.get_data_streamer):
            with pytest.raises(m.InvalidArgumentError, match="still being written"):
                read(start_timestamp_ns=start, end_timestamp_ns=end)
        assert (
            list(
                handler.get_data_streamer(
                    start_timestamp_ns=start, end_timestamp_ns=end
                )
            )
            == []
        )
        write_imu(topic, 10)
    after = client.topic_handler(name, "/imu", ontology_type=IMU)
    ranged = sum(
        b.num_rows
        for b in after.get_batch_streamer(
            start_timestamp_ns=start, end_timestamp_ns=end
        )
    )
    assert ranged > 0
    assert sum(b.num_rows for b in imu.get_batch_streamer()) == 10
    assert (
        sum(
            b.num_rows
            for b in imu.get_batch_streamer(
                start_timestamp_ns=start, end_timestamp_ns=end
            )
        )
        == ranged
    )
    assert len(list(imu.get_data_streamer())) == 10
    assert len(list(handler.get_data_streamer())) == 10


def test_imu_extra_field(client: m.MosaicoClient, name: str) -> None:
    from mosaicolabs import SerializationFormat

    payload = pa.struct(
        [*IMU.__msco_pyarrow_struct__, pa.field("temperature", pa.float64())]
    )
    variant = resolve_ontology_class(
        ontology_tag="IMU",
        schema=payload,
        serialization_format=SerializationFormat.Default,
    )
    rows = imu_rows(0, 3)
    for i, row in enumerate(rows):
        row["temperature"] = 20.0 + i
    with client.sequence_create(name, {}) as seq:
        seq.topic_create("/imu", {}, variant).push_batch(
            timestamps(0, 3),
            pa.RecordBatch.from_pylist(rows, schema=pa.schema(list(payload))),
        )
    imu = client.topic_handler(name, "/imu", ontology_type=IMU)
    ours = [msg.get_data() for msg in imu.get_data_streamer()]
    merged = [
        msg.get_data() for _, msg in client.sequence_handler(name).get_data_streamer()
    ]
    assert ours == merged
    assert [type(d) for d in ours] == [variant] * 3
    assert [cast(Unmodeled, d).raw_data["temperature"] for d in ours] == [
        20.0,
        21.0,
        22.0,
    ]


def test_topic_info(client: m.MosaicoClient, name: str, connect: Connect) -> None:
    images = pa.schema(list(CompressedImage.__msco_pyarrow_struct__))
    with client.sequence_create(name, {}) as seq:
        topic = seq.topic_create("/imu", {}, IMU)
        seq.topic_create("/cam", {}, CompressedImage).push_batch(
            timestamps(0, 2),
            pa.RecordBatch.from_arrays(
                [
                    pa.nulls(2, images.field("header").type),
                    pa.array([b"a", b"b"]),
                    pa.array(["raw"] * 2),
                ],
                schema=images,
            ),
        )
        write_imu(topic, 10)
        topic.finalize()
        time.sleep(0.2)
        open_handler = client.sequence_handler(name).topic_handler(
            "/cam", ontology_type=CompressedImage
        )
        assert open_handler.locked is False
        assert open_handler.completed_timestamp is None
        assert open_handler.msg_count == 0
        assert open_handler.ontology_schema == pa.struct([])
    imu = client.topic_handler(name, "/imu", ontology_type=IMU)
    cam = client.sequence_handler(name).topic_handler(
        "/cam", ontology_type=CompressedImage
    )
    assert imu.msg_count == 10
    assert cam.msg_count == 2
    assert imu.serialization_format is m.SerializationFormat.Default
    assert cam.serialization_format is m.SerializationFormat.Image
    assert open_handler.locked is False
    assert open_handler.msg_count == 0
    assert open_handler.ontology_schema == cam.ontology_schema != pa.struct([])
    with connect() as other:
        for ours in (imu, cam):
            theirs = other.topic_handler(name, ours.name)
            assert theirs is not None
            assert ours.locked is True
            assert ours.completed_timestamp is not None
            assert ours.completed_timestamp >= ours.created_timestamp
            assert ours.chunks_number >= 1
            assert ours.total_size_bytes > 0
            for field in (
                "created_timestamp",
                "locked",
                "chunks_number",
                "total_size_bytes",
                "serialization_format",
            ):
                assert getattr(ours, field) == getattr(theirs, field), field
            assert ours.ontology_schema == theirs.ontology_schema
        ours_seq = client.sequence_handler(name)
        theirs_seq = other.sequence_handler(name)
        assert theirs_seq is not None
        assert (
            ours_seq.total_size_bytes
            == theirs_seq.total_size_bytes
            == imu.total_size_bytes + cam.total_size_bytes
        )
        assert ours_seq.updated_timestamps == theirs_seq.updated_timestamps
        assert ours_seq.updated_timestamps == [
            session.created_timestamp for session in ours_seq.sessions
        ]
    assert "timestamp_ns" not in [f.name for f in imu.ontology_schema]


def test_server_info(client: m.MosaicoClient, connect: Connect) -> None:
    info = client.info()
    assert isinstance(info, m.ServerInfo)
    assert info.version.startswith(
        f"{info.semver.major}.{info.semver.minor}.{info.semver.patch}"
    )
    assert client.max_batch_size_bytes < info.config.grpc_max_decode_message_size
    with connect() as other:
        assert info == other.info()


def test_from_env(
    client: m.MosaicoClient,
    monkeypatch: pytest.MonkeyPatch,
    host: str,
    port: int,
    with_tls: bool,
    with_auth: bool,
) -> None:
    if with_tls or with_auth:
        pytest.skip("from_env is tested with a plain connection")
    monkeypatch.delenv("MOSAICO_TLS_CERT_FILE", raising=False)
    monkeypatch.setenv("MOSAICO_API_KEY", "")
    with m.MosaicoClient.from_env(host, port, timeout=2) as env:
        assert env.info() == client.info()
        assert isinstance(env.list_sequences(), list)


def test_merge_all_topics(client: m.MosaicoClient, name: str) -> None:
    samples = sample_messages(80)
    types: Dict[str, Type[Serializable]] = {
        "imu": IMU,
        "image": Image,
        "compressed": CompressedImage,
    }
    messages: Dict[str, List[Message]] = {}
    with client.sequence_create(name, {}) as seq:
        for copy in range(2):
            for key, ontology in types.items():
                writer = seq.topic_create(f"{key}{copy}", {}, ontology)
                messages[f"{key}{copy}"] = samples[key][copy::2]
                for msg in messages[f"{key}{copy}"]:
                    writer.push(msg)
    handler = client.sequence_handler(name)
    assert handler.topics == sorted(f"/{key}" for key in messages)
    for topics in (None, []):
        with handler.get_data_streamer(topics) as stream:
            order = [t.name[1:] for t in stream.topics]
            assert order == sorted(messages)
            assert stream.msg_count == 240
            rows = [(t.name, msg.timestamp_ns, msg.get_data()) for t, msg in stream]
        assert rows == merged(messages, order)


def test_merge_many_topics(client: m.MosaicoClient, name: str) -> None:
    k, n = 8, 20_000
    with client.sequence_create(name, {}) as seq:
        for topic in range(k):
            stamps = pa.array(T0 + np.arange(n, dtype=np.int64) * 4 + topic % 4)
            seq.topic_create(f"/imu{topic}", {}, IMU).push_batch(
                stamps, imu_batch(0, n)
            )
    handler = client.sequence_handler(name)
    names = [f"/imu{topic}" for topic in reversed(range(k))]
    stream = handler.get_data_streamer(names)
    assert stream.msg_count == k * n
    expected = sorted(
        (T0 + i * 4 + topic % 4, names.index(f"/imu{topic}"), i)
        for topic in range(k)
        for i in range(n)
    )
    got = [
        (msg.timestamp_ns, names.index(t.name), msg.data.acceleration.x)
        for t, msg in stream
    ]
    assert got == [(ts, rank, float(i)) for ts, rank, i in expected]


def test_open_any_class(client: m.MosaicoClient, name: str) -> None:
    tags = cast(
        Type[Unmodeled],
        resolve_ontology_class(
            ontology_tag="TestAnyTag", schema=pa.struct([pa.field("n", pa.int64())])
        ),
    )
    with client.sequence_create(name, {}) as seq:
        imu = seq.topic_create("/imu", {}, IMU)
        assert imu.ontology_tag == "IMU" and imu.ontology_type is IMU
        write_imu(imu, 10)
        other = seq.topic_create("/other", {}, tags)
        assert other.ontology_tag == "TestAnyTag"
        other.push(Message(timestamp_ns=T0, data=tags(raw_data={"n": 7})))
    handler = client.topic_handler(name, "/imu", ontology_type=Serializable)
    assert handler.ontology_type is IMU
    assert [msg.get_data() for msg in handler.get_data_streamer()] == [
        msg.get_data()
        for msg in client.topic_handler(
            name, "/imu", ontology_type=IMU
        ).get_data_streamer()
    ]
    unknown = client.sequence_handler(name).topic_handler(
        "/other", ontology_type=Serializable
    )
    assert issubclass(unknown.ontology_type, Unmodeled)
    assert [
        cast(Unmodeled, msg.get_data()).raw_data["n"]
        for msg in unknown.get_data_streamer()
    ] == [7]


def test_server_errors_named(client: m.MosaicoClient, name: str) -> None:
    with client.sequence_create(name, {}) as seq:
        write_imu(seq.topic_create("/imu", {}, IMU), 10)
    dup = f"{name}_dup"
    try:
        with client.sequence_create(dup, {}) as seq:
            write_imu(seq.topic_create("/imu", {}, IMU), 1)
            with pytest.raises(
                m.AlreadyExistsError,
                match=f"topic '{dup}/imu' already created in this session",
            ):
                seq.topic_create("imu", {}, IMU)
    finally:
        if client.sequence_exists(dup):
            client.sequence_delete(dup)
    with pytest.raises(m.AlreadyExistsError, match=f"sequence '{name}' already exists"):
        with client.sequence_create(name, {}):
            pass
    with pytest.raises(
        m.AlreadyExistsError, match=f"topic '{name}/imu' already exists"
    ):
        with client.sequence_update(name) as update:
            update.topic_create("/imu", {}, IMU)
    missing = f"{name}_missing"
    with pytest.raises(
        m.SequenceNotFoundError, match=f"sequence '{missing}' not found"
    ):
        client.sequence_delete(missing)
    with pytest.raises(m.InvalidArgumentError, match="'/' is not allowed"):
        client.sequence_create(f"/{name}/", {})
