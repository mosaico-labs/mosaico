import math
from typing import Any, List

import numpy as np
import pyarrow as pa
import pytest

from mosaicolabs import _core
from mosaicolabs.handlers.internal import columns
from mosaicolabs.handlers.internal.columns import has_map, pylist
from mosaicolabs.handlers.internal.rows import fixer

STAMP = pa.struct([("sec", pa.int32()), ("nanosec", pa.uint32())])
LEAVES = [
    pa.null(),
    pa.bool_(),
    pa.int8(),
    pa.int16(),
    pa.int32(),
    pa.int64(),
    pa.uint8(),
    pa.uint16(),
    pa.uint32(),
    pa.uint64(),
    pa.float16(),
    pa.float32(),
    pa.float64(),
    pa.string(),
    pa.large_string(),
    pa.string_view(),
    pa.binary(),
    pa.large_binary(),
    pa.binary_view(),
    pa.binary(3),
]
POINT = pa.struct([("x", pa.uint16()), ("ts", STAMP), ("p", pa.bool_())])
NESTED = [
    STAMP,
    pa.list_(pa.float64()),
    pa.large_list(pa.string()),
    pa.list_(pa.float32(), 9),
    pa.list_(POINT),
    pa.struct(
        [
            ("h", pa.struct([("seq", pa.uint32()), ("stamp", STAMP)])),
            ("v", pa.list_(pa.list_(pa.int8()))),
        ]
    ),
    pa.map_(pa.string(), pa.float64()),
    pa.map_(pa.string(), STAMP),
    pa.list_(pa.map_(pa.string(), pa.list_(pa.int32()))),
    pa.struct([]),
]
ROW = pa.struct(
    [
        ("header", pa.struct([("seq", pa.uint32()), ("stamp", STAMP)])),
        ("height", pa.uint32()),
        ("empty", pa.struct([])),
        ("events", pa.list_(POINT)),
        ("tags", pa.map_(pa.string(), STAMP)),
    ]
)


def same(a: Any, b: Any) -> bool:
    if type(a) is not type(b):
        return False
    if isinstance(a, float):
        return a == b or (math.isnan(a) and math.isnan(b))
    if isinstance(a, dict):
        return list(a) == list(b) and all(same(a[k], b[k]) for k in a)
    if isinstance(a, list):
        return len(a) == len(b) and all(same(x, y) for x, y in zip(a, b))
    return a == b


def strict(values: Any) -> List[Any]:
    return values.to_pylist(maps_as_pydicts="strict")


class Data:
    def __init__(self, seed: int) -> None:
        self.rng = np.random.default_rng(seed)

    def mask(self, n: int, p: float = 0.2) -> np.ndarray:
        return self.rng.random(n) < p

    def leaf(self, t: pa.DataType, n: int) -> pa.Array:
        if pa.types.is_null(t):
            return pa.nulls(n)
        if pa.types.is_boolean(t):
            values = self.rng.integers(0, 2, n).astype(bool)
            return pa.array(values, mask=self.mask(n))
        if pa.types.is_integer(t):
            dtype = t.to_pandas_dtype()
            info = np.iinfo(dtype)
            values = self.rng.integers(
                info.min, info.max, n, dtype=dtype, endpoint=True
            )
            return pa.array(values, type=t, mask=self.mask(n))
        if pa.types.is_floating(t):
            values = self.rng.normal(size=n).astype(t.to_pandas_dtype())
            values[: n // 10] = np.nan
            return pa.array(values, type=t, mask=self.mask(n))
        if pa.types.is_fixed_size_binary(t):
            items = [bytes([i % 256]) * t.byte_width for i in range(n)]
            return pa.array(items, type=t, mask=self.mask(n))
        if t in (pa.binary(), pa.large_binary(), pa.binary_view()):
            items = [bytes([i % 256]) * (i % 5) for i in range(n)]
            return pa.array(items, type=t, mask=self.mask(n))
        words = ["", "a", "éè", "日本", "x" * 40, "\x00z"]
        items = [words[i % len(words)] for i in range(n)]
        return pa.array(items, type=t, mask=self.mask(n))

    def array(self, t: pa.DataType, n: int) -> pa.Array:
        if isinstance(t, pa.StructType):
            children = [self.array(f.type, n) for f in t]
            nulls = self.mask(n, 0.1)
            if not children:
                valid = pa.array(~nulls).buffers()[1]
                return pa.StructArray.from_buffers(t, n, [valid])
            return pa.StructArray.from_arrays(
                children, fields=list(t), mask=pa.array(nulls)
            )
        if isinstance(t, pa.FixedSizeListType):
            values = self.array(t.value_type, n * t.list_size)
            return pa.FixedSizeListArray.from_arrays(
                values, t.list_size, mask=pa.array(self.mask(n, 0.1))
            )
        offsets = np.concatenate([[0], np.cumsum(self.rng.integers(0, 4, n))])
        total = int(offsets[-1])
        mask = pa.array(self.mask(n, 0.1))
        if isinstance(t, pa.MapType):
            counts = np.diff(offsets)
            keys = [f"k{i % 3}{j}" for i in range(n) for j in range(counts[i])]
            return pa.MapArray.from_arrays(
                pa.array(offsets, pa.int32()),
                pa.array(keys, t.key_type),
                self.array(t.item_type, total),
                type=t,
                mask=mask,
            )
        if isinstance(t, pa.LargeListType):
            return pa.LargeListArray.from_arrays(
                pa.array(offsets, pa.int64()),
                self.array(t.value_type, total),
                type=t,
                mask=mask,
            )
        if isinstance(t, pa.ListType):
            return pa.ListArray.from_arrays(
                pa.array(offsets, pa.int32()),
                self.array(t.value_type, total),
                type=t,
                mask=mask,
            )
        return self.leaf(t, n)


def test_arrays_match() -> None:
    data = Data(7)
    for t in LEAVES + NESTED:
        for n in (0, 1, 37):
            array = data.array(t, n)
            views = [array]
            if n > 4:
                views += [array.slice(3, n - 7), array.slice(n - 1, 1)]
            for values in views:
                assert same(_core.to_pylist(values), strict(values)), t


def test_batches_match() -> None:
    data = Data(8)
    types = LEAVES + NESTED
    batch = pa.RecordBatch.from_arrays(
        [data.array(t, 50) for t in types], names=[f"c{i}" for i in range(len(types))]
    )
    for values in (batch, batch.slice(5, 30), batch.slice(50, 0)):
        assert same(_core.to_pylist(values), strict(values))


def test_duplicate_map_key() -> None:
    dup = pa.array([[("a", 1), ("a", 2)]], pa.map_(pa.string(), pa.int64()))
    with pytest.raises(KeyError) as theirs:
        strict(dup)
    with pytest.raises(KeyError) as ours:
        _core.to_pylist(dup)
    assert ours.value.args == theirs.value.args
    parent = pa.StructArray.from_arrays([dup], names=["m"], mask=pa.array([True]))
    assert _core.to_pylist(parent) == strict(parent) == [None]


def test_unsupported_types() -> None:
    arrays = [
        pa.array([1, 2], pa.timestamp("ns")),
        pa.array(["a", "b"]).dictionary_encode(),
        pa.array([1], pa.decimal128(5, 2)),
        pa.StructArray.from_arrays([pa.array([1]), pa.array([2])], names=["a", "a"]),
        pa.array([1], pa.date32()),
        pa.array([[1]], pa.list_view(pa.int64())),
        pa.array([None], pa.uuid()),
    ]
    for array in arrays:
        assert _core.to_pylist(array) is None, array.type
        assert _core.rows(pa.StructArray.from_arrays([array], names=["c"])) is None


def test_rows_match_fixer() -> None:
    fix = fixer(ROW)
    for seed in range(20):
        data = Data(seed)
        array = data.array(ROW, 40)
        rows = pa.RecordBatch.from_struct_array(array.filter(array.is_valid()))
        native = _core.rows(rows)
        assert native is not None
        want = [fix(r) for r in strict(rows)]
        assert same([native.row(i) for i in range(rows.num_rows)], want), seed


def test_rows_fresh_objects() -> None:
    rows = pa.RecordBatch.from_pylist(
        [{"v": [1.0, 2.0], "m": [("a", [1])]}],
        schema=pa.schema(
            [
                ("v", pa.list_(pa.float64())),
                ("m", pa.map_(pa.string(), pa.list_(pa.int64()))),
            ]
        ),
    )
    native = _core.rows(rows)
    assert native is not None
    first, second = native.row(0), native.row(0)
    assert first == second == {"v": [1.0, 2.0], "m": {"a": [1]}}
    assert first["v"] is not second["v"] and first["m"]["a"] is not second["m"]["a"]
    with pytest.raises(IndexError):
        native.row(1)


def test_null_required_child() -> None:
    t = pa.struct([pa.field("sec", pa.int32(), nullable=False)])
    array = pa.StructArray.from_arrays(
        [pa.array([None, 1], pa.int32())], fields=list(t)
    )
    assert _core.to_pylist(array) == strict(array) == [{"sec": None}, {"sec": 1}]
    native = _core.rows(pa.RecordBatch.from_struct_array(array))
    assert native is not None and native.row(0) == {"sec": None}


def test_malformed_offsets() -> None:
    offsets = pa.py_buffer(np.array([0, 9, 2], dtype=np.int32).tobytes())
    array = pa.Array.from_buffers(pa.binary(), 2, [None, offsets, pa.py_buffer(b"ab")])
    with pytest.raises(ValueError):
        _core.to_pylist(array)
    with pytest.raises(ValueError):
        _core.rows(pa.StructArray.from_arrays([array], names=["b"]))


@pytest.mark.parametrize("fast", [True, False])
def test_column_paths(monkeypatch: pytest.MonkeyPatch, fast: bool) -> None:
    monkeypatch.setattr(columns, "_FAST_PYLIST", fast)
    data = Data(3)
    for t in LEAVES + NESTED:
        for n in (1, 7, 8, 40):
            array = data.array(t, n)
            assert same(pylist(array, has_map(t)), strict(array)), (t, n)


def test_long_list_in_one_row(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(columns, "_FAST_PYLIST", False)
    converted: List[int] = []
    to_pylist = _core.to_pylist

    def spy(values: Any) -> Any:
        converted.append(len(values))
        return to_pylist(values)

    monkeypatch.setattr(_core, "to_pylist", spy)
    rows = pa.array([[0.5] * 64, [1.0] * 3], pa.list_(pa.float32()))
    for row in (rows.slice(0, 1), rows.slice(1, 1)):
        assert pylist(row, False) == row.to_pylist()
    assert converted == [1]


def test_cast_string_views() -> None:
    array = pa.array(["a", None] * 8, pa.string()).cast(pa.string_view())
    assert pylist(array, False) == array.to_pylist()
    batch = pa.RecordBatch.from_arrays([array], names=["s"])
    cols = columns.columns(batch, list(range(16)))
    fresh = cols._fresh(1, pa.struct([("s", pa.string())]))
    assert fresh == {"s": None} or (fresh is None and not columns._SAFE_EXPORT)
