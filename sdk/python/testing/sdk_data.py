import random
from typing import Any, Dict, List, Type

import numpy as np
import pyarrow as pa

from mosaicolabs import IMU, Serializable, TopicWriter

T0 = 1_700_000_000_000_000_000
STEP_NS = 1_000_000
PAYLOAD = pa.schema(list(IMU.__msco_pyarrow_struct__))


def imu_rows(start: int, n: int) -> List[Dict[str, object]]:
    rows: List[Dict[str, object]] = []
    for i in range(start, start + n):
        rows.append(
            {
                "header": {
                    "timestamp": {"seconds": i, "nanoseconds": 7},
                    "frame_id": "imu",
                    "sample_counter": i,
                },
                "acceleration": {"x": float(i), "y": 0.5, "z": 9.81},
                "angular_velocity": {"x": 0.1, "y": 0.2, "z": float(-i)},
                "orientation": None
                if i % 2
                else {"x": 0.0, "y": 0.0, "z": 0.0, "w": 1.0},
            }
        )
    return rows


def imu_batch(start: int, n: int) -> pa.RecordBatch:
    return pa.RecordBatch.from_pylist(imu_rows(start, n), schema=PAYLOAD)


def timestamps(start: int, n: int) -> pa.Array:
    return pa.array(T0 + np.arange(start, start + n, dtype=np.int64) * STEP_NS)


def random_value(rng: random.Random, field: pa.Field, null_p: float) -> Any:
    t = field.type
    if field.nullable and rng.random() < null_p:
        return None
    if isinstance(t, pa.StructType):
        return {f.name: random_value(rng, f, null_p) for f in t}
    if isinstance(t, pa.FixedSizeListType):
        return [random_value(rng, t.value_field, null_p) for _ in range(t.list_size)]
    if isinstance(t, pa.ListType):
        size = rng.randint(0, 4) if rng.random() < 0.7 else rng.randint(32, 40)
        return [random_value(rng, t.value_field, null_p / 8) for _ in range(size)]
    if pa.types.is_boolean(t):
        return rng.random() < 0.5
    if pa.types.is_integer(t):
        return rng.randint(0, 100)
    if pa.types.is_floating(t):
        return rng.choice([rng.uniform(-1e6, 1e6), -0.0, float("inf"), 1e-40])
    if pa.types.is_string(t):
        return "png" if field.name == "format" else rng.choice(["", "a", "żółw"])
    if pa.types.is_binary(t):
        return rng.randbytes(rng.randint(0, 16))
    raise TypeError(t)


def random_objects(
    cls: Type[Serializable], n: int, rng: random.Random
) -> List[Serializable]:
    fields = list(cls.__msco_pyarrow_struct__)
    objects: List[Serializable] = []
    for attempt in range(10 * n):
        if len(objects) == n:
            break
        try:
            objects.append(
                cls(
                    **{
                        f.name: random_value(rng, f, 0.3 if attempt < 5 * n else 0.0)
                        for f in fields
                    }
                )
            )
        except Exception:
            pass
    return objects


def write_imu(writer: TopicWriter, n: int, batch: int = 1000) -> None:
    for start in range(0, n, batch):
        k = min(batch, n - start)
        writer.push_batch(timestamps(start, k), imu_batch(start, k))
