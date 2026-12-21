import io
import warnings
from dataclasses import dataclass
from functools import lru_cache
from itertools import islice
from typing import Any, Callable, Dict, Iterable, Iterator, List, Sequence, Tuple, Type

import numpy as np
import pyarrow as pa
import pytest
from PIL import Image as PILImage

from mosaicolabs import (
    IMU,
    CompressedImage,
    Header,
    Image,
    ImageFormat,
    Message,
    MosaicoClient,
    MosaicoField,
    MosaicoType,
    Quaternion,
    Serializable,
    SessionLevelErrorPolicy,
    Time,
    Vector3d,
)
from mosaicolabs.handlers import SequenceHandler, SequenceWriter, TopicWriter

SEED = 42

DATA_VERSION = 1
"""Version of the generated data, stored in the metadata of every sequence. Bump it
when the data changes: `ensure_sequence()` then writes the read sequences again."""

START_NS = 1_700_000_000_000_000_000

STEP_NS = 1_000_000

SIZES = {"10k": 10_000, "100k": 100_000, "1M": 1_000_000}

IMAGE_FRAMES = 1_000

IMAGE_WIDTH = 640

IMAGE_HEIGHT = 480

IMAGE_POOL = 32

MULTI_TOPICS = 8

ROW_KINDS = ("imu", "ticks")

IMAGE_KINDS = ("png", "jpeg")

IMU_FRAME_ID = "imu_link"

IMU_COVARIANCE_TYPE = 2

IMU_COVARIANCES = {
    "acceleration": [0.04, 0.0, 0.0, 0.0, 0.04, 0.0, 0.0, 0.0, 0.04],
    "angular_velocity": [0.0025, 0.0, 0.0, 0.0, 0.0025, 0.0, 0.0, 0.0, 0.0025],
    "orientation": [0.01, 0.0, 0.0, 0.0, 0.01, 0.0, 0.0, 0.0, 0.01],
}

_BLOCK_ROWS = 65_536


class BenchEncoderTicks(Serializable):
    left_ticks: MosaicoType.uint32 = MosaicoField(
        description="Cumulative counts of the left wheel encoder."
    )
    right_ticks: MosaicoType.uint32 = MosaicoField(
        description="Cumulative counts of the right wheel encoder."
    )
    encoder_timestamp: MosaicoType.uint64 = MosaicoField(
        description="Timestamp of the encoder reading, in nanoseconds."
    )


ONTOLOGIES: Dict[str, Type[Serializable]] = {
    "imu": IMU,
    "ticks": BenchEncoderTicks,
    "png": Image,
    "jpeg": CompressedImage,
}


@dataclass(frozen=True)
class Case:
    kind: str
    rows: int
    topics: int = 1

    @property
    def sequence_name(self) -> str:
        return f"benchmark_{self.kind}_{self.topics}t_{self.rows}"

    @property
    def topic_names(self) -> List[str]:
        return [f"/data_{index:02d}" for index in range(self.topics)]


def cases(
    kinds: Sequence[str] = ROW_KINDS + IMAGE_KINDS,
    sizes: Sequence[str] = ("10k", "100k"),
    topics: Sequence[int] = (1,),
) -> List[Any]:
    params = []
    for kind in kinds:
        for count in topics:
            prefix = kind if count == 1 else f"{kind}-{count}topics"
            if kind in IMAGE_KINDS:
                params.append(pytest.param(Case(kind, IMAGE_FRAMES, count), id=prefix))
                continue
            for label in sizes:
                case = Case(kind, SIZES[label], count)
                params.append(pytest.param(case, id=f"{prefix}-{label}"))
    return params


def _messages(kind: str, rows: int) -> Iterator[Message]:
    for index, data in enumerate(_PAYLOADS[kind](rows)):
        yield Message(timestamp_ns=START_NS + index * STEP_NS, data=data)


def build_messages(case: Case) -> List[Message]:
    return list(_messages(case.kind, case.rows))


def write_sequence(
    client: MosaicoClient,
    sequence_name: str,
    case: Case,
    messages: Iterable[Message],
) -> None:
    with client.sequence_create(
        sequence_name,
        metadata=_metadata(case),
        on_error=SessionLevelErrorPolicy.Delete,
    ) as sequence_writer:
        topic_writers = [
            _topic_writer(sequence_writer, topic_name, case.kind)
            for topic_name in case.topic_names
        ]
        for index, message in enumerate(messages):
            topic_writers[index % case.topics].push(message=message)


def arrow_batches(
    case: Case, max_batch_size_bytes: int
) -> List[Tuple[pa.Array, pa.RecordBatch]]:
    schema = pa.schema(list(ONTOLOGIES[case.kind].__msco_pyarrow_struct__))
    rows = _messages(case.kind, case.rows)
    blocks = [
        pa.RecordBatch.from_pylist(
            [message.data.model_dump() for message in islice(rows, _BLOCK_ROWS)],
            schema=schema,
        )
        for _ in range(0, case.rows, _BLOCK_ROWS)
    ]
    table = pa.Table.from_batches(blocks, schema=schema).combine_chunks()
    batch_rows = max(1, case.rows * max_batch_size_bytes // (2 * table.nbytes))
    timestamps = pa.array(
        START_NS + np.arange(case.rows, dtype=np.int64) * STEP_NS, type=pa.int64()
    )
    batches = table.to_batches(max_chunksize=batch_rows)
    starts = range(0, case.rows, batch_rows)
    return [
        (timestamps.slice(start, batch.num_rows), batch)
        for start, batch in zip(starts, batches)
    ]


def write_batches(
    client: MosaicoClient,
    sequence_name: str,
    case: Case,
    batches: List[Tuple[pa.Array, pa.RecordBatch]],
) -> None:
    with client.sequence_create(
        sequence_name,
        metadata=_metadata(case),
        on_error=SessionLevelErrorPolicy.Delete,
    ) as sequence_writer:
        topic_writer = _topic_writer(sequence_writer, case.topic_names[0], case.kind)
        for timestamps, batch in batches:
            topic_writer.push_batch(timestamp_ns=timestamps, data=batch)


def ensure_sequence(client: MosaicoClient, case: Case) -> None:
    if client.sequence_exists(case.sequence_name):
        sequence_handler = client.sequence_handler(case.sequence_name)
        if sequence_handler is not None and _is_complete(sequence_handler, case):
            return
        warnings.warn(
            f"Sequence '{case.sequence_name}' is incomplete or outdated: "
            "writing it again.",
            stacklevel=2,
        )
        client.sequence_delete(case.sequence_name)
    write_sequence(client, case.sequence_name, case, _messages(case.kind, case.rows))


@lru_cache(maxsize=None)
def _raw_frames() -> Tuple[bytes, ...]:
    rng = np.random.default_rng(SEED)
    rows, cols = np.mgrid[0:IMAGE_HEIGHT, 0:IMAGE_WIDTH]
    frames = []
    for index in range(IMAGE_POOL):
        pixels = np.stack(
            [cols + 4 * index, rows + 2 * index, cols + rows + index], axis=-1
        )
        pixels = pixels + rng.integers(0, 4, size=pixels.shape)
        frames.append((pixels % 256).astype(np.uint8).tobytes())
    return tuple(frames)


@lru_cache(maxsize=None)
def _jpeg_frames() -> Tuple[bytes, ...]:
    frames = []
    for raw in _raw_frames():
        buffer = io.BytesIO()
        PILImage.frombytes("RGB", (IMAGE_WIDTH, IMAGE_HEIGHT), raw).save(
            buffer, format="JPEG", quality=90
        )
        frames.append(buffer.getvalue())
    return tuple(frames)


def _imu_payloads(rows: int) -> Iterator[IMU]:
    rng = np.random.default_rng(SEED)
    for start in range(0, rows, _BLOCK_ROWS):
        block = _imu_block(rng, min(_BLOCK_ROWS, rows - start))
        for offset, values in enumerate(block.tolist()):
            index = start + offset
            timestamp_ns = START_NS + index * STEP_NS
            ax, ay, az, gx, gy, gz, qx, qy, qz, qw = values
            yield IMU(
                header=Header(
                    timestamp=Time(
                        seconds=timestamp_ns // 1_000_000_000,
                        nanoseconds=timestamp_ns % 1_000_000_000,
                    ),
                    frame_id=IMU_FRAME_ID,
                    sample_counter=index,
                ),
                acceleration=Vector3d(
                    x=ax,
                    y=ay,
                    z=az,
                    covariance=IMU_COVARIANCES["acceleration"],
                    covariance_type=IMU_COVARIANCE_TYPE,
                ),
                angular_velocity=Vector3d(
                    x=gx,
                    y=gy,
                    z=gz,
                    covariance=IMU_COVARIANCES["angular_velocity"],
                    covariance_type=IMU_COVARIANCE_TYPE,
                ),
                orientation=Quaternion(
                    x=qx,
                    y=qy,
                    z=qz,
                    w=qw,
                    covariance=IMU_COVARIANCES["orientation"],
                    covariance_type=IMU_COVARIANCE_TYPE,
                ),
            )


def _imu_block(rng: np.random.Generator, rows: int) -> np.ndarray:
    block = rng.standard_normal((rows, 10))
    block[:, 6:] /= np.linalg.norm(block[:, 6:], axis=1, keepdims=True)
    return block


def _ticks_payloads(rows: int) -> Iterator[BenchEncoderTicks]:
    for index in range(rows):
        yield BenchEncoderTicks(
            left_ticks=index,
            right_ticks=2 * index,
            encoder_timestamp=START_NS + index * STEP_NS,
        )


def encode_png(count: int) -> List[Image]:
    frames = _raw_frames()
    return [
        Image.from_linear_pixels(
            data=frames[index % IMAGE_POOL],
            stride=3 * IMAGE_WIDTH,
            height=IMAGE_HEIGHT,
            width=IMAGE_WIDTH,
            encoding="rgb8",
        )
        for index in range(count)
    ]


@lru_cache(maxsize=None)
def _png_images() -> Tuple[Image, ...]:
    return tuple(encode_png(IMAGE_POOL))


def _png_payloads(rows: int) -> Iterator[Image]:
    images = _png_images()
    for index in range(rows):
        yield images[index % IMAGE_POOL]


def _jpeg_payloads(rows: int) -> Iterator[CompressedImage]:
    frames = _jpeg_frames()
    for index in range(rows):
        yield CompressedImage(data=frames[index % IMAGE_POOL], format=ImageFormat.JPEG)


_PAYLOADS: Dict[str, Callable[[int], Iterator[Serializable]]] = {
    "imu": _imu_payloads,
    "ticks": _ticks_payloads,
    "png": _png_payloads,
    "jpeg": _jpeg_payloads,
}


def _topic_writer(
    sequence_writer: SequenceWriter, topic_name: str, kind: str
) -> TopicWriter:
    topic_writer = sequence_writer.topic_create(
        topic_name, metadata={}, ontology_type=ONTOLOGIES[kind]
    )
    if topic_writer is None:
        raise RuntimeError(f"Cannot create the topic '{topic_name}'")
    return topic_writer


def _metadata(case: Case) -> Dict[str, Any]:
    return {
        "benchmark_kind": case.kind,
        "benchmark_rows": case.rows,
        "benchmark_topics": case.topics,
        "benchmark_data_version": DATA_VERSION,
    }


def _is_complete(sequence_handler: SequenceHandler, case: Case) -> bool:
    last_timestamp_ns = START_NS + (case.rows - 1) * STEP_NS
    return (
        sequence_handler.user_metadata == _metadata(case)
        and len(sequence_handler.topics) == case.topics
        and sequence_handler.timestamp_ns_max == last_timestamp_ns
    )
