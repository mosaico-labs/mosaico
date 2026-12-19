import logging
import math
import uuid
from collections.abc import Callable, Iterator
from typing import Any, Dict, List, Tuple, Type

import pandas as pd
import pytest

import mosaicolabs as m
from mosaicolabs import (
    IMU,
    CompressedImage,
    ImageFormat,
    Message,
    Quaternion,
    RobotJoint,
    Serializable,
    String,
    Vector3d,
)
from mosaicolabs.ml import DataFrameExtractor

T0 = 1_700_000_000_000_000_000
MS = 1_000_000
LOGGER = "mosaicolabs.ml.data_frame_extractor"


def vector(x: float) -> Vector3d:
    return Vector3d(x=x, y=1.0, z=2.0)


def imu(k: int) -> IMU:
    orientation = None if k % 7 == 0 else Quaternion(x=0.0, y=0.0, z=0.0, w=1.0)
    return IMU(
        acceleration=vector(k), angular_velocity=vector(-k), orientation=orientation
    )


def joint(k: int) -> RobotJoint:
    return RobotJoint(
        names=[f"j{i}" for i in range(k % 3)],
        positions=[float(k)] * (k % 3),
        velocities=[],
        efforts=[],
    )


TOPICS: Dict[
    str, Tuple[Type[Serializable], int, int, Callable[[int], Serializable]]
] = {
    "/zeta": (IMU, 600, 20, imu),
    "/alpha": (String, 120, 100, lambda k: String(data=f"s{k}")),
    "/mid": (RobotJoint, 240, 50, joint),
    "/beta": (
        CompressedImage,
        24,
        500,
        lambda k: CompressedImage(data=bytes([k]) * 16, format=ImageFormat.JPEG),
    ),
}
LAST = T0 + 11_980 * MS + 1
ORDER = ["/alpha", "/beta", "/mid", "/zeta"]
MARKERS = [
    "/alpha.String.data",
    "/beta.CompressedImage.data",
    "/mid.RobotJoint.names",
    "/zeta.IMU.acceleration.x",
]


def write(client: m.MosaicoClient, name: str, ties: bool) -> None:
    with client.sequence_create(name, {}) as seq:
        for offset, (topic, (ontology, rows, step, make)) in enumerate(
            TOPICS.items(), start=1
        ):
            writer = seq.topic_create(topic, {}, ontology)
            for k in range(rows):
                writer.push(
                    Message(
                        timestamp_ns=T0 + k * step * MS + (0 if ties else offset),
                        data=make(k),
                    )
                )
                if k % 7 == 6:
                    writer.flush()
        seq.topic_create("/empty", {}, IMU)


def sequence(client: m.MosaicoClient, ties: bool) -> Iterator[str]:
    name = f"pytest_ml_{uuid.uuid4().hex[:12]}"
    write(client, name, ties)
    yield name
    client.sequence_delete(name)


@pytest.fixture(scope="module")
def spread(client: m.MosaicoClient) -> Iterator[str]:
    yield from sequence(client, ties=False)


@pytest.fixture(scope="module")
def ties(client: m.MosaicoClient) -> Iterator[str]:
    yield from sequence(client, ties=True)


def test_extractor_ties(client: m.MosaicoClient, ties: str) -> None:
    for window in (0.5, 0.1, 100.0):
        frames = list(
            DataFrameExtractor(client.sequence_handler(ties)).to_pandas_chunks(
                window_sec=window
            )
        )
        assert frames, window
        for a in frames:
            assert a.columns.is_unique
            assert a["timestamp_ns"].is_monotonic_increasing
            topic = a.reindex(columns=MARKERS).notna().to_numpy().argmax(axis=1)
            for _, group in pd.Series(topic, index=a.index).groupby(
                a["timestamp_ns"].to_numpy()
            ):
                assert group.is_monotonic_increasing, (window, group.tolist())


def test_extractor_column_order(client: m.MosaicoClient, spread: str) -> None:
    for topics, expected in (
        (None, ORDER),
        (["/zeta", "/mid", "/alpha"], ["/alpha", "/mid", "/zeta"]),
    ):
        chunks = DataFrameExtractor(client.sequence_handler(spread)).to_pandas_chunks(
            topics, window_sec=100.0
        )
        frame = next(chunks)
        chunks.close()
        assert next(chunks, None) is None
        prefixes = [c.split(".")[0] for c in frame.columns if c != "timestamp_ns"]
        assert list(dict.fromkeys(prefixes)) == expected


def test_extractor_errors(client: m.MosaicoClient, spread: str, name: str) -> None:
    seq = client.sequence_handler(spread)
    with pytest.raises(m.TopicNotFoundError):
        next(DataFrameExtractor(seq).to_pandas_chunks(topics=["/nope"]))
    for window in (0.0, -1.0, math.nan, math.inf, 1e-10, 5e-10):
        with pytest.raises(m.InvalidArgumentError, match="window_sec"):
            next(DataFrameExtractor(seq).to_pandas_chunks(window_sec=window))
    assert len(list(DataFrameExtractor(seq).to_pandas_chunks(window_sec=1e300))) == 1
    bad: List[Dict[str, Any]] = [
        {"timestamp_ns_start": T0 + 5, "timestamp_ns_end": T0 + 5},
        {"timestamp_ns_start": 1.5},
    ]
    for bounds in bad:
        with pytest.raises(m.InvalidArgumentError, match="timestamp_ns_"):
            next(DataFrameExtractor(seq).to_pandas_chunks(**bounds))
    with client.sequence_create(name, {}) as writer:
        writer.topic_create("/imu", {}, IMU)
    with pytest.raises(m.InvalidArgumentError, match="no data"):
        next(DataFrameExtractor(client.sequence_handler(name)).to_pandas_chunks())


@pytest.mark.parametrize(
    "kwargs",
    [
        {"topics": ["/empty"]},
        {"timestamp_ns_start": LAST + 10**9},
        {"timestamp_ns_end": T0},
        {"timestamp_ns_start": T0 - 10 * 10**9, "timestamp_ns_end": T0 - 5 * 10**9},
    ],
    ids=["empty_topic", "after_last", "before_first", "range_before"],
)
def test_extractor_nothing_selected(
    client: m.MosaicoClient,
    spread: str,
    caplog: pytest.LogCaptureFixture,
    kwargs: Dict[str, Any],
) -> None:
    logger = logging.getLogger(LOGGER)
    logger.addHandler(caplog.handler)
    try:
        with caplog.at_level(logging.WARNING, logger=LOGGER):
            frames = list(
                DataFrameExtractor(client.sequence_handler(spread)).to_pandas_chunks(
                    **kwargs
                )
            )
    finally:
        logger.removeHandler(caplog.handler)
    assert frames == []
    assert caplog.text == ""


def test_extractor_late_topic(client: m.MosaicoClient) -> None:
    name = f"pytest_ml_{uuid.uuid4().hex[:12]}"
    with client.sequence_create(name, {}) as seq:
        writer = seq.topic_create("/imu", {}, IMU)
        for k in range(10):
            writer.push(Message(timestamp_ns=T0 + k * MS, data=imu(k)))
    try:
        with client.sequence_update(name) as updater:
            late = updater.topic_create("/late", {}, IMU)
            for k in range(10):
                late.push(Message(timestamp_ns=T0 + k * MS + 1, data=imu(k)))
            handler = client.sequence_handler(name)
            assert (
                handler.topic_handler("/late", ontology_type=IMU).timestamp_ns_min
                is None
            )
        frame = pd.concat(
            DataFrameExtractor(handler).to_pandas_chunks(topics=["/imu", "/late"])
        )
        assert len(frame["/imu.IMU.acceleration.x"].dropna()) == 10
        assert len(frame["/late.IMU.acceleration.x"].dropna()) == 10
    finally:
        client.sequence_delete(name)


def test_extractor_full_load(
    client: m.MosaicoClient, spread: str, caplog: pytest.LogCaptureFixture
) -> None:
    logger = logging.getLogger(LOGGER)
    logger.addHandler(caplog.handler)
    try:
        with caplog.at_level(logging.WARNING, logger=LOGGER):
            frames = list(
                DataFrameExtractor(client.sequence_handler(spread)).to_pandas_chunks(
                    window_sec=100.0
                )
            )
    finally:
        logger.removeHandler(caplog.handler)
    assert len(frames) == 1
    assert "larger than sequence duration" in caplog.text
