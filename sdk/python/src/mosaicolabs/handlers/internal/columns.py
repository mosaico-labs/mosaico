"""
Column Access for Views.

Internal helpers of the read-only views: `Columns` gives a view the columns of
its batch, converted lazily once per batch, and the rows that `get_data()` asks
for, converted one at a time by the Rust core; `Usage` tracks how many rows of a
batch ask for `get_data()`, to pick between converting the whole batch and
converting single rows when the Rust core cannot convert the schema and pyarrow
converts it instead; `_View` is the base class of every view. The helpers also
raise the `SchemaError` of a null required field or an unknown enum value.
"""

from __future__ import annotations

import enum
import re
from collections.abc import Callable, Iterable
from types import MappingProxyType
from typing import (
    Any,
    ClassVar,
    Dict,
    FrozenSet,
    List,
    Optional,
    SupportsIndex,
    Tuple,
    Type,
    Union,
)

import pyarrow as pa

from mosaicolabs import _core
from mosaicolabs.errors import SchemaError
from mosaicolabs.models.sensors import ImageFormat

_SPARSE = 4
_PYARROW = tuple(int(part) for part in re.findall(r"\d+", pa.__version__)[:3])

_FAST_PYLIST = _PYARROW >= (25, 0, 1)
"""From pyarrow 25.0.1, pyarrow's own conversion to Python is fast, and faster
than the Rust core for short columns and strings, so `pylist` converts only map
columns with the Rust core."""

_NATIVE_FROM = 8
"""Fewest values that `pylist` converts with the Rust core on pyarrow older than
25.0.1. The count includes the items of lists and the fields of structs, so a
single row that holds a long list goes to the Rust core too. Below it pyarrow is
as fast, and handing the column over is not worth it."""

_SAFE_EXPORT = _PYARROW >= (25, 0, 0)
"""pyarrow 24 and older can crash exporting a string or binary view array
without a data buffer, which some casts produce. The views check columns first
with `_exportable` and convert such columns with pyarrow; the topic writer gives
such columns an empty data buffer before the Rust core takes them."""


LISTS = (
    pa.ListType,
    pa.LargeListType,
    pa.FixedSizeListType,
    pa.ListViewType,
    pa.LargeListViewType,
)


class Usage:
    __slots__ = ("calls", "rows", "sparse")

    def __init__(self) -> None:
        self.calls = 0
        self.rows = 0
        self.sparse = False

    def start(self, rows: int) -> None:
        self.sparse = self.rows > 0 and self.calls * _SPARSE < self.rows
        self.calls = 0
        self.rows = rows


class Columns:
    def __init__(
        self,
        array: pa.StructArray,
        path: str,
        timestamps: List[int],
        usage: Optional[Usage] = None,
    ) -> None:
        self._array = array
        self._path = path
        self._timestamps = timestamps
        self._usage = usage
        self._valid: Optional[List[Optional[bool]]] = (
            None if array.null_count == 0 else pylist(array.is_valid(), False)
        )
        self._raw: Dict[str, pa.Array] = {}
        self._dicts: Optional[List[Dict[str, Any]]] = None
        self._native: Optional[_core.Rows] = None
        self._native_ready = False
        self._binary: List[str] = []
        self._last: Optional[Tuple[str, int, Any]] = None
        self._fix: Any = None
        self._memo: Dict[Tuple[str, str], Any] = {}

    def _field(self, name: str) -> pa.Array:
        array = self._raw.get(name)
        if array is None:
            array = self._raw[name] = self._array.field(name)
        return array

    def _scalar(self, name: str, row: int) -> Any:
        last = self._last
        if last is not None and last[0] == name and last[1] == row:
            return last[2]
        value = self._field(name)[row].as_py(maps_as_pydicts="strict")
        self._last = (name, row, value)
        return value

    def _size(self, name: str, row: int) -> Optional[int]:
        scalar = self._field(name)[row]
        return scalar.as_buffer().size if scalar.is_valid else None

    def _whole(self) -> bool:
        usage = self._usage
        if usage is None:
            return True
        usage.calls += 1
        return (
            self._dicts is not None
            or not usage.sparse
            or usage.calls * _SPARSE >= usage.rows
        )

    def _row(self, row: int, model: pa.StructType) -> Dict[str, Any]:
        rows = self._dicts
        if rows is None:
            rows = self._dicts = self._rows(model)
        values = rows[row]
        if self._binary:
            values = {
                **values,
                **{name: self._scalar(name, row) for name in self._binary},
            }
        return values

    def _fresh(self, row: int, model: pa.StructType) -> Optional[Dict[str, Any]]:
        if not self._native_ready:
            self._native = self._native_rows(model)
            self._native_ready = True
        native = self._native
        if native is None:
            return None
        values: Dict[str, Any] = native.row(row)
        for name in self._binary:
            values[name] = self._scalar(name, row)
        return values

    def _native_rows(self, model: pa.StructType) -> Optional[_core.Rows]:
        batch: Union[pa.RecordBatch, pa.StructArray, None] = self._batch(model)
        if batch is None:
            batch = pa.StructArray.from_buffers(pa.struct([]), len(self._array), [None])
        return _core.rows(batch) if _exportable(batch) else None

    def _rows(self, model: pa.StructType) -> List[Dict[str, Any]]:
        batch = self._batch(model)
        if batch is None:
            return [{} for _ in range(len(self._array))]
        return _arrow_list(batch, any(has_map(child.type) for child in batch.columns))

    def _batch(self, model: pa.StructType) -> Optional[pa.RecordBatch]:
        present = self._array.type
        rows = len(self._array)
        fields = [f for f in model if present.get_field_index(f.name) >= 0]
        if not fields:
            return None
        self._binary = [
            f.name for f in fields if _is_binary(present.field(f.name).type)
        ]
        binary = set(self._binary)
        children = [
            pa.nulls(rows)
            if f.name in binary
            else _project(self._array.field(f.name), f.type)
            for f in fields
        ]
        return pa.RecordBatch.from_arrays(children, names=[f.name for f in fields])

    def __getattr__(self, name: str) -> Any:
        if name.startswith("_"):
            raise AttributeError(name)
        child = self._array.field(name)
        if isinstance(child, pa.StructArray):
            path = f"{self._path}.{name}" if self._path else name
            value: Any = Columns(child, path, self._timestamps)
        else:
            freeze = freezer(child.type)
            value = pylist(child, has_map(child.type))
            if freeze is None:
                pass
            elif isinstance(value, _Partial):
                value = _Partial(
                    v if v is None or isinstance(v, _Failed) else freeze(v)
                    for v in value
                )
            else:
                value = [None if v is None else freeze(v) for v in value]
        setattr(self, name, value)
        return value


def has_map(t: pa.DataType) -> bool:
    if isinstance(t, pa.MapType):
        return True
    if isinstance(t, pa.StructType):
        return any(has_map(f.type) for f in t)
    if isinstance(t, LISTS):
        return has_map(t.value_type)
    return False


class _Failed:
    __slots__ = ("error",)

    def __init__(self, error: KeyError) -> None:
        self.error = error


class _Partial(list):
    __slots__ = ()

    def __init__(self, values: Iterable[Any]) -> None:
        super().__init__(values)

    def __getitem__(self, index: SupportsIndex) -> Any:  # pyright: ignore[reportIncompatibleMethodOverride]
        value = super().__getitem__(index)
        if isinstance(value, _Failed):
            raise KeyError(*value.error.args)
        return value


def pylist(values: Union[pa.Array, pa.RecordBatch], maps: bool) -> List[Any]:
    native = maps or (
        not _FAST_PYLIST
        and (len(values) >= _NATIVE_FROM or _values(values) >= _NATIVE_FROM)
    )
    if native and _exportable(values):
        try:
            converted = _core.to_pylist(values)
        except KeyError:
            return _Partial(_one(values, i) for i in range(len(values)))
        if converted is not None:
            return converted
    return _arrow_list(values, maps)


def _values(values: Union[pa.Array, pa.RecordBatch]) -> int:
    if isinstance(values, pa.RecordBatch):
        return sum(_values(column) for column in values.columns)
    t = values.type
    if isinstance(t, pa.StructType):
        return len(values) + sum(_values(values.field(i)) for i in range(t.num_fields))
    if isinstance(t, LISTS):
        return len(values) + _values(values.flatten())
    return len(values)


def _exportable(values: Union[pa.Array, pa.RecordBatch]) -> bool:
    if _SAFE_EXPORT:
        return True
    if isinstance(values, pa.RecordBatch):
        return all(_no_null_variadic(column) for column in values.columns)
    return _no_null_variadic(values)


def _no_null_variadic(array: pa.Array) -> bool:
    t = array.type
    if pa.types.is_string_view(t) or pa.types.is_binary_view(t):
        return all(b is not None for b in array.buffers()[2:])
    if isinstance(t, pa.StructType):
        return all(_no_null_variadic(array.field(i)) for i in range(t.num_fields))
    if isinstance(t, pa.MapType):
        return _no_null_variadic(array.keys) and _no_null_variadic(array.items)
    if isinstance(t, LISTS):
        return _no_null_variadic(array.values)
    return not (
        isinstance(t, (pa.DictionaryType, pa.BaseExtensionType)) or t.num_fields
    )


def _arrow_list(values: Union[pa.Array, pa.RecordBatch], maps: bool) -> List[Any]:
    if not maps:
        return values.to_pylist()
    try:
        return values.to_pylist(maps_as_pydicts="strict")
    except KeyError:
        return _Partial(_one(values, i) for i in range(len(values)))


def _one(values: Union[pa.Array, pa.RecordBatch], row: int) -> Any:
    try:
        return values.slice(row, 1).to_pylist(maps_as_pydicts="strict")[0]
    except KeyError as e:
        return _Failed(e)


def freezer(t: pa.DataType) -> Optional[Callable[[Any], Any]]:
    if isinstance(t, pa.MapType):
        item = freezer(t.item_type)
        if item is None:
            return MappingProxyType

        def frozen_map(v: Dict[Any, Any]) -> MappingProxyType[Any, Any]:
            return MappingProxyType(
                {k: None if x is None else item(x) for k, x in v.items()}
            )

        return frozen_map
    if isinstance(t, pa.StructType):
        steps = {f.name: step for f in t if (step := freezer(f.type)) is not None}
        if not steps:
            return MappingProxyType

        def frozen_struct(v: Dict[str, Any]) -> MappingProxyType[str, Any]:
            return MappingProxyType(
                {
                    k: x if x is None or (step := steps.get(k)) is None else step(x)
                    for k, x in v.items()
                }
            )

        return frozen_struct
    if not isinstance(t, LISTS):
        return None
    inner = freezer(t.value_type)
    if inner is None:
        return tuple
    return lambda v: tuple(None if x is None else inner(x) for x in v)


def _project(array: pa.Array, model: pa.DataType) -> pa.Array:
    if not (isinstance(model, pa.StructType) and isinstance(array, pa.StructArray)):
        return array
    present = array.type
    if present.num_fields == model.num_fields and present.equals(model):
        return array
    fields = [f for f in model if present.get_field_index(f.name) >= 0]
    originals = [array.field(f.name) for f in fields]
    children = [_project(child, f.type) for child, f in zip(originals, fields)]
    if len(fields) == present.num_fields and all(
        a is b for a, b in zip(children, originals)
    ):
        return array
    if not fields:
        return pa.StructArray.from_buffers(
            pa.struct([]), len(array), [array.buffers()[0]], offset=array.offset
        )
    mask = array.is_null() if array.null_count else None
    return pa.StructArray.from_arrays(
        children, names=[f.name for f in fields], mask=mask
    )


def _is_binary(t: pa.DataType) -> bool:
    return (
        pa.types.is_binary(t)
        or pa.types.is_large_binary(t)
        or pa.types.is_binary_view(t)
    )


def columns(
    batch: pa.RecordBatch, timestamps: List[int], usage: Optional[Usage] = None
) -> Columns:
    if usage is not None:
        usage.start(batch.num_rows)
    return Columns(batch.to_struct_array(), "", timestamps, usage)


def _null(columns: Columns, name: str, row: int) -> SchemaError:
    path = f"{columns._path}.{name}" if columns._path else name
    return SchemaError(
        f"null in required field {path} at timestamp_ns={columns._timestamps[row]}"
    )


def _required(columns: Columns, name: str, row: int) -> Any:
    value = getattr(columns, name)[row]
    if value is None:
        raise _null(columns, name, row)
    return value


def _bytes(columns: Columns, name: str, row: int) -> bytes:
    value = columns._scalar(name, row)
    if value is None:
        raise _null(columns, name, row)
    return value


def words(name: str) -> str:
    return re.sub(r"(?<=[a-z0-9])(?=[A-Z])", " ", name).lower()


def unknown(
    kind: Type[enum.Enum], value: Any, columns: Columns, name: str, row: int
) -> SchemaError:
    path = f"{columns._path}.{name}" if columns._path else name
    return SchemaError(
        f"unknown {words(kind.__name__)} {value!r} in {path} at timestamp_ns={columns._timestamps[row]}"
    )


def _read_format(columns: Columns, row: int) -> ImageFormat:
    value = _required(columns, "format", row)
    try:
        return ImageFormat(value)
    except ValueError as e:
        raise unknown(ImageFormat, value, columns, "format", row) from e


def _child(parent: Columns, name: str, row: int) -> Optional[Columns]:
    child: Columns = getattr(parent, name)
    valid = child._valid
    return child if valid is None or valid[row] else None


class _View:
    __slots__ = ()
    _c: Columns
    _i: int
    _MODEL: ClassVar[Optional[type]] = None
    _FIELDS: ClassVar[Tuple[str, ...]] = ()
    _HIDDEN: ClassVar[Tuple[str, ...]] = ()
    _BINARY: ClassVar[FrozenSet[str]] = frozenset()

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, _View):
            return NotImplemented
        if self._c is other._c and self._i == other._i:
            return True
        return (
            self._MODEL is other._MODEL
            and set(self._FIELDS) == set(other._FIELDS)
            and set(self._HIDDEN) == set(other._HIDDEN)
            and all(getattr(self, f) == getattr(other, f) for f in self._FIELDS)
            and all(
                self._c._scalar(f, self._i) == other._c._scalar(f, other._i)
                for f in self._HIDDEN
            )
        )

    def __repr__(self) -> str:
        parts: List[str] = []
        for name in self._FIELDS:
            if name in self._BINARY:
                size = self._binary_size(name)
                if size is not None:
                    parts.append(f"{name}=<{size} bytes>")
                    continue
            try:
                value = getattr(self, name)
            except Exception as e:
                parts.append(f"{name}=<{type(e).__name__}>")
                continue
            parts.append(
                f"{name}=<{len(value)} bytes>"
                if isinstance(value, bytes)
                else f"{name}={value!r}"
            )
        return f"{type(self).__name__}({', '.join(parts)})"

    def _binary_size(self, name: str) -> Optional[int]:
        return None
