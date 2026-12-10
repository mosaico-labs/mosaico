import gc
from typing import Any, cast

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
    frame = DataFrameExtractor(cast(Any, None))._flatten_and_filter(
        imported, "/t", "Tag"
    )  # pyright: ignore
    kept = [
        frame[f"/t.Tag.{name}"].iloc[3]
        for name in ("values", "fixed", "name", "nested.inner")
    ]
    del frame, imported
    gc.collect()
    assert pa.total_allocated_bytes() - base < 2_000_000
    assert len(kept) == 4
