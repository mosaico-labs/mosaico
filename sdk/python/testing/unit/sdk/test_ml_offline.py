import gc
from typing import Any, List, cast

import pyarrow as pa

from mosaicolabs.ml import DataFrameExtractor


def test_frames_detached() -> None:
    n = 10_000
    gc.collect()
    base = pa.total_allocated_bytes()
    source = pa.RecordBatch.from_arrays(
        [
            pa.array(range(n), pa.int64()),
            pa.array([b"x" * 2048] * n, pa.binary()),
            pa.array([[float(i), 1.0] for i in range(n)], pa.list_(pa.float64())),
            pa.array(
                [[float(i), 1.0, 2.0] for i in range(n)], pa.list_(pa.float64(), 3)
            ),
            pa.array([f"n{i}" for i in range(n)]),
            pa.array([{"inner": [float(i)]} for i in range(n)]),
        ],
        names=["timestamp_ns", "blob", "values", "fixed", "name", "nested"],
    )
    imported = pa.RecordBatch._import_from_c_capsule(*source.__arrow_c_array__())  # pyright: ignore
    del source
    frame = DataFrameExtractor(cast(Any, None))._frame(
        [imported], imported.schema, "/t", "Tag"
    )
    kept = [
        frame[f"/t.Tag.{name}"].iloc[3]
        for name in ("values", "fixed", "name", "nested.inner")
    ]
    del frame, imported
    gc.collect()
    assert pa.total_allocated_bytes() - base < 2_000_000
    assert len(kept) == 4


class _Streamer:
    def __init__(self, batches: List[pa.RecordBatch]) -> None:
        self.schema = batches[0].schema
        self._batches = iter(batches)

    def __iter__(self) -> "_Streamer":
        return self

    def __next__(self) -> pa.RecordBatch:
        return next(self._batches)


def _batch(stamps: List[int]) -> pa.RecordBatch:
    return pa.RecordBatch.from_arrays(
        [pa.array(stamps, pa.int64()), pa.array([float(s) for s in stamps])],
        names=["timestamp_ns", "value"],
    )


def test_windows_split() -> None:
    streamers = {
        "/a": _Streamer([_batch([0, 4, 8, 12]), _batch([13, 30])]),
        "/b": _Streamer([_batch([9, 2, 5]), _batch([31])]),
    }
    frames = list(
        DataFrameExtractor(cast(Any, None))._windows(
            cast(Any, streamers), {"/a": "A", "/b": "B"}, 1e-8, 10, 0, 31
        )
    )
    assert [list(f["timestamp_ns"]) for f in frames] == [
        [0, 2, 4, 5, 8, 9],
        [12, 13],
        [],
        [30, 31],
    ]
    assert list(frames[0].columns) == ["timestamp_ns", "/a.A.value", "/b.B.value"]
    assert list(frames[0]["/b.B.value"].dropna()) == [2.0, 5.0, 9.0]
