from operator import attrgetter
from typing import Any, Callable, Dict, List, Tuple

import numpy as np
import pytest

from mosaicolabs import Image, MosaicoClient

from ._data import (
    IMAGE_FRAMES,
    IMAGE_HEIGHT,
    IMAGE_WIDTH,
    SEED,
    START_NS,
    STEP_NS,
    Case,
    cases,
    ensure_sequence,
)
from ._measure import Measure

pytestmark = pytest.mark.benchmark(group="read")

FIELDS: Dict[str, Callable[[Any], Any]] = {
    "imu": attrgetter("acceleration.x"),
    "ticks": attrgetter("left_ticks"),
    "png": attrgetter("data"),
    "jpeg": attrgetter("data"),
}

WINDOWS = 50

WINDOW_MAX_ROWS = 10_000

DECODE_FRAMES = 100


@pytest.mark.parametrize("case", cases())
def test_read_topic(measure: Measure, client: MosaicoClient, case: Case):
    ensure_sequence(client, case)
    count = measure(lambda: _read_topic(client, case), rows=case.rows)
    assert count == case.rows


@pytest.mark.parametrize("case", cases(kinds=("imu",), sizes=("100k",)))
def test_read_windows(measure: Measure, client: MosaicoClient, case: Case):
    ensure_sequence(client, case)
    windows = _windows(case.rows)
    rows = sum(stop - start for start, stop in windows)
    count = measure(lambda: _read_windows(client, case, windows), rows=rows)
    assert count == rows


@pytest.mark.parametrize("case", cases(kinds=("imu",), sizes=("100k",), topics=(4, 16)))
def test_read_sequence(measure: Measure, client: MosaicoClient, case: Case):
    ensure_sequence(client, case)
    count = measure(lambda: _read_sequence(client, case), rows=case.rows)
    assert count == case.rows


def test_decode_png(measure: Measure, client: MosaicoClient):
    case = Case("png", IMAGE_FRAMES)
    ensure_sequence(client, case)
    topic_handler = client.topic_handler(
        case.sequence_name, case.topic_names[0], ontology_type=Image
    )
    assert topic_handler is not None
    streamer = topic_handler.get_data_streamer(
        end_timestamp_ns=START_NS + DECODE_FRAMES * STEP_NS
    )
    images = [message.get_data() for message in streamer]
    topic_handler.close()
    assert len(images) == DECODE_FRAMES

    def decode_all():
        decoded = None
        for image in images:
            decoded = image.to_pillow()
        return decoded

    decoded = measure(decode_all, rows=len(images))
    assert decoded is not None and decoded.size == (IMAGE_WIDTH, IMAGE_HEIGHT)


def _read_topic(client: MosaicoClient, case: Case) -> int:
    topic_handler = client.topic_handler(case.sequence_name, case.topic_names[0])
    assert topic_handler is not None
    field = FIELDS[case.kind]
    count = 0
    for message in topic_handler.get_data_streamer():
        field(message.data)
        count += 1
    topic_handler.close()
    return count


def _read_windows(
    client: MosaicoClient, case: Case, windows: List[Tuple[int, int]]
) -> int:
    topic_handler = client.topic_handler(case.sequence_name, case.topic_names[0])
    assert topic_handler is not None
    field = FIELDS[case.kind]
    count = 0
    for start, stop in windows:
        for message in topic_handler.get_data_streamer(
            start_timestamp_ns=START_NS + start * STEP_NS,
            end_timestamp_ns=START_NS + stop * STEP_NS,
        ):
            field(message.data)
            count += 1
    topic_handler.close()
    return count


def _read_sequence(client: MosaicoClient, case: Case) -> int:
    sequence_handler = client.sequence_handler(case.sequence_name)
    assert sequence_handler is not None
    field = FIELDS[case.kind]
    count = 0
    for _topic_name, message in sequence_handler.get_data_streamer():
        field(message.data)
        count += 1
    sequence_handler.close()
    return count


def _windows(rows: int) -> List[Tuple[int, int]]:
    rng = np.random.default_rng(SEED)
    windows = []
    for _ in range(WINDOWS):
        length = int(np.exp(rng.uniform(0.0, np.log(WINDOW_MAX_ROWS))))
        start = int(rng.integers(0, rows - length + 1))
        windows.append((start, start + length))
    return windows
