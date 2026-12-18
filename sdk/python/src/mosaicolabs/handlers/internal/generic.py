"""
Generic Views and Read Specs.

Internal helpers that read the ontologies without a hand-written view: they
build a view class at runtime, once per class, from the Arrow schema and the
pydantic fields of the class, and the read spec that turns its rows into
objects. They also pick the class of a topic from its tag and schema, falling
back to an `Unmodeled` variant when the schema does not match the class.
"""

from __future__ import annotations

import enum
import types
import typing
from collections.abc import Callable, Iterator
from typing import Any, Dict, FrozenSet, List, Optional, Tuple, Type

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
from pydantic import BaseModel

from mosaicolabs.enum import SerializationFormat
from mosaicolabs.handlers.internal.columns import (
    LISTS,
    Columns,
    _is_binary,
    _null,
    _View,
    pylist,
    unknown,
)
from mosaicolabs.handlers.internal.rows import (
    checked,
    enum_of,
    fix_rows,
    fixer,
    single_row,
    submodel,
)
from mosaicolabs.handlers.internal.schema import (
    SPECS,
    OntologySpec,
    _optional,
    wire_schema,
)
from mosaicolabs.handlers.views import (
    HeaderView,
    QuaternionView,
    TimeView,
    Vector3dView,
)
from mosaicolabs.models.core.helpers import resolve_ontology_class
from mosaicolabs.models.core.serializable import Serializable
from mosaicolabs.models.core.unmodeled import _STORED, Unmodeled
from mosaicolabs.models.data import Header, Quaternion, Time, Vector3d

Getter = Callable[[Any], Any]

_HAND: Dict[Type[BaseModel], Type[_View]] = {
    Header: HeaderView,
    Time: TimeView,
    Vector3d: Vector3dView,
    Quaternion: QuaternionView,
}
_GENERIC: Dict[Type[Serializable], OntologySpec] = {}


class GenericView(_View):
    __slots__ = ("_c", "_i")

    def __init__(self, columns: Columns, row: int) -> None:
        self._c = columns
        self._i = row

    def _binary_size(self, name: str) -> Optional[int]:
        return self._c._size(name, self._i)


def spec_for(ontology: Type[Serializable]) -> OntologySpec:
    spec = SPECS.get(ontology) or _GENERIC.get(ontology)
    if spec is None:
        spec = _GENERIC.setdefault(ontology, _generic_spec(ontology))
    return spec


def class_for(
    tag: str,
    payload: pa.StructType,
    serialization_format: Optional[SerializationFormat],
) -> Type[Serializable]:
    return resolve_ontology_class(
        ontology_tag=tag, schema=payload, serialization_format=serialization_format
    )


def _generic_spec(ontology: Type[Serializable]) -> OntologySpec:
    tag = ontology.__ontology_tag__
    assert tag is not None, ontology
    struct: pa.StructType = ontology.__msco_pyarrow_struct__
    name = ontology.__name__
    if issubclass(ontology, Unmodeled):
        optional = frozenset(_nullable(struct, ""))
        view = _view_class(
            f"{name}View", struct, ontology, optional, "", name, raw=True
        )
        build = _unmodeled(ontology, struct)
    else:
        optional = frozenset(_optional(ontology, ""))
        view = _HAND.get(ontology) or _view_class(
            f"{name}View", struct, ontology, optional, "", name, raw=False
        )
        build = _modeled(ontology, struct)
    return OntologySpec(ontology, tag, wire_schema(ontology), optional, view, build)


def _nullable(struct: pa.StructType, path: str) -> Iterator[str]:
    for f in struct:
        p = f"{path}.{f.name}" if path else f.name
        if f.nullable:
            yield p
        t = f.type
        while isinstance(t, LISTS):
            t = t.value_type
        if isinstance(t, pa.StructType):
            yield from _nullable(t, p)


def _view_class(
    name: str,
    struct: pa.StructType,
    model: Optional[Type[BaseModel]],
    optional: FrozenSet[str],
    path: str,
    root: str,
    raw: bool,
) -> Type[GenericView]:
    ns: Dict[str, Any] = {"__slots__": ()}
    fields: List[str] = []
    hidden: List[str] = []
    binary: List[str] = []
    known = {} if model is None else model.model_fields
    for f in struct:
        if f.name.startswith("_") or (raw and f.name == "raw_data"):
            hidden.append(f.name)
            continue
        p = f"{path}.{f.name}" if path else f.name
        info = known.get(f.name)
        annotation = None if info is None else info.annotation
        ns[f.name] = property(_getter(f, p, annotation, info is None, optional, root))
        fields.append(f.name)
        if _is_binary(f.type):
            binary.append(f.name)
    if raw:
        ns["raw_data"] = property(_raw_data(struct))
    ns["_MODEL"] = model
    ns["_FIELDS"] = tuple(fields)
    ns["_HIDDEN"] = tuple(hidden)
    ns["_BINARY"] = frozenset(binary)
    return type(name, (GenericView,), ns)


def _getter(
    f: pa.Field,
    path: str,
    annotation: Any,
    arrow: bool,
    optional: FrozenSet[str],
    root: str,
) -> Getter:
    name, t = f.name, f.type
    required = not f.nullable if arrow else path not in optional
    if isinstance(t, pa.StructType):
        return _struct(
            name, required, _sub_view(t, annotation, arrow, optional, path, root)
        )
    if isinstance(t, LISTS):
        levels = _levels(t, annotation, arrow)
        leaf = t
        while isinstance(leaf, LISTS):
            leaf = leaf.value_type
        if isinstance(leaf, pa.StructType):
            cls = _sub_view(leaf, annotation, arrow, optional, path, root)
            return _struct_list(name, required, levels, cls)
        return _list(
            name,
            required,
            levels,
            None if arrow else enum_of(_leaf_of(annotation, len(levels))),
        )
    if _is_binary(t):
        return _binary(name, required)
    kind = None if arrow else enum_of(annotation)
    if kind is not None:
        return _enum(name, required, kind)
    return _scalar(name, required)


def _sub_view(
    t: pa.StructType,
    annotation: Any,
    arrow: bool,
    optional: FrozenSet[str],
    path: str,
    root: str,
) -> Type[_View]:
    sub = None if arrow else submodel(annotation)
    if sub is None:
        return _view_class(
            f"{root}View.{path}", t, None, optional, path, root, raw=False
        )
    hand = _HAND.get(sub)
    if hand is not None and t.equals(sub.__msco_pyarrow_struct__):  # pyright: ignore[reportAttributeAccessIssue]
        return hand
    return _view_class(f"{sub.__name__}View", t, sub, optional, path, root, raw=False)


def _levels(t: pa.DataType, annotation: Any, arrow: bool) -> Tuple[bool, ...]:
    out: List[bool] = []
    while isinstance(t, LISTS):
        if arrow:
            out.append(not t.value_field.nullable)
        else:
            annotation = _item_of(annotation)
            out.append(not _allows_none(annotation))
        t = t.value_type
    return tuple(out)


def _leaf_of(annotation: Any, depth: int) -> Any:
    for _ in range(depth):
        annotation = _item_of(annotation)
    return annotation


def _item_of(annotation: Any) -> Any:
    queue = [annotation]
    while queue:
        a = queue.pop(0)
        if typing.get_origin(a) in (list, tuple):
            args = typing.get_args(a)
            return args[0] if args else Any
        queue.extend(typing.get_args(a))
    return Any


def _allows_none(annotation: Any) -> bool:
    if annotation is Any or annotation is None or annotation is type(None):
        return True
    origin = typing.get_origin(annotation)
    if origin is typing.Annotated:
        return _allows_none(typing.get_args(annotation)[0])
    if origin is typing.Union or origin is types.UnionType:
        return any(_allows_none(a) for a in typing.get_args(annotation))
    return False


def _path(c: Columns, name: str) -> str:
    return f"{c._path}.{name}" if c._path else name


def _scalar(name: str, required: bool) -> Getter:
    if not required:

        def get(self: GenericView) -> Any:
            return getattr(self._c, name)[self._i]

        return get

    def get_required(self: GenericView) -> Any:
        c, i = self._c, self._i
        value = getattr(c, name)[i]
        if value is None:
            raise _null(c, name, i)
        return value

    return get_required


def _enum(name: str, required: bool, kind: Type[enum.Enum]) -> Getter:
    def get(self: GenericView) -> Any:
        c, i = self._c, self._i
        value = getattr(c, name)[i]
        if value is None:
            if required:
                raise _null(c, name, i)
            return None
        try:
            return kind(value)
        except ValueError as e:
            raise unknown(kind, value, c, name, i) from e

    return get


def _binary(name: str, required: bool) -> Getter:
    def get(self: GenericView) -> Any:
        c, i = self._c, self._i
        value = c._scalar(name, i)
        if value is None and required:
            raise _null(c, name, i)
        return value

    return get


def _list(
    name: str, required: bool, levels: Tuple[bool, ...], kind: Optional[Type[enum.Enum]]
) -> Getter:
    key = ("items", name)
    checks = tuple(depth for depth, needed in enumerate(levels) if needed)

    def get(self: GenericView) -> Any:
        c, i = self._c, self._i
        value = getattr(c, name)[i]
        if value is None:
            if required:
                raise _null(c, name, i)
            return None
        if checks:
            depths = c._memo.get(key)
            if depths is None:
                depths = c._memo[key] = _null_depths(c._field(name), checks)
            if depths and any(_none_at(value, depth) for depth in depths):
                raise _null(c, name, i)
        if kind is not None:
            return _members(value, kind, len(levels) - 1, c, name, i)
        return value

    return get


def _members(
    value: Any, kind: Type[enum.Enum], depth: int, c: Columns, name: str, i: int
) -> Any:
    if value is None:
        return None
    if depth:
        return tuple(_members(item, kind, depth - 1, c, name, i) for item in value)
    out = []
    for item in value:
        try:
            out.append(None if item is None else kind(item))
        except ValueError as e:
            raise unknown(kind, item, c, name, i) from e
    return tuple(out)


def _null_depths(array: Any, checks: Tuple[int, ...]) -> Tuple[int, ...]:
    out: List[int] = []
    values = array
    for depth in range(checks[-1] + 1):
        values = values.values
        if depth in checks and values.null_count > 0:
            out.append(depth)
    return tuple(out)


def _none_at(value: Any, depth: int) -> bool:
    if depth == 0:
        return None in value
    return any(x is not None and _none_at(x, depth - 1) for x in value)


def _struct(name: str, required: bool, cls: Type[_View]) -> Getter:
    def get(self: GenericView) -> Any:
        c, i = self._c, self._i
        child = getattr(c, name)
        valid = child._valid
        if valid is not None and not valid[i]:
            if required:
                raise _null(c, name, i)
            return None
        return cls(child, i)  # pyright: ignore[reportCallIssue]

    return get


class _Items:
    __slots__ = ("_valid", "offsets", "values")

    def __init__(self, array: Any, path: str, timestamps: List[int]) -> None:
        if isinstance(array, (pa.ListViewArray, pa.LargeListViewArray)):
            array = _plain_list(array)
        if isinstance(array, pa.FixedSizeListArray):
            size = array.type.list_size
            offsets = (np.arange(len(array) + 1, dtype=np.int64) + array.offset) * size
        else:
            offsets = array.offsets.to_numpy().astype(np.int64)
        values: Any = array.values
        stamps = np.zeros(len(values), dtype=np.int64)
        stamps[offsets[0] : offsets[-1]] = np.repeat(
            np.asarray(timestamps, dtype=np.int64), np.diff(offsets)
        )
        self.offsets: List[int] = offsets.tolist()
        self._valid: Optional[List[Optional[bool]]] = (
            None if array.null_count == 0 else pylist(array.is_valid(), False)
        )
        nested = not isinstance(values, pa.StructArray)
        self.values: Any = (
            _Items(values, path, stamps.tolist())
            if nested
            else Columns(values, path, stamps.tolist())
        )


def _plain_list(array: Any) -> Any:
    values = pc.list_flatten(array)
    lengths = pc.list_value_length(array)
    counts = pc.fill_null(lengths, pa.scalar(0, lengths.type)).to_numpy()
    offsets = np.concatenate([[0], np.cumsum(counts)])
    mask = array.is_null()
    if isinstance(array, pa.LargeListViewArray):
        return pa.LargeListArray.from_arrays(
            pa.array(offsets, pa.int64()), values, mask=mask
        )
    return pa.ListArray.from_arrays(pa.array(offsets, pa.int32()), values, mask=mask)


def _struct_list(
    name: str, required: bool, levels: Tuple[bool, ...], cls: Type[_View]
) -> Getter:
    key = ("list", name)

    def get(self: GenericView) -> Any:
        c, i = self._c, self._i
        lists = c._memo.get(key)
        if lists is None:
            lists = c._memo[key] = _Items(c._field(name), _path(c, name), c._timestamps)
        if lists._valid is not None and not lists._valid[i]:
            if required:
                raise _null(c, name, i)
            return None
        return _expand(lists, i, levels, cls, c, name, i)

    return get


def _expand(
    lists: _Items,
    j: int,
    levels: Tuple[bool, ...],
    cls: Type[_View],
    c: Columns,
    name: str,
    row: int,
) -> Any:
    values = lists.values
    valid = values._valid
    required = levels[0]
    nested = isinstance(values, _Items)
    out: List[Any] = []
    for k in range(lists.offsets[j], lists.offsets[j + 1]):
        if valid is not None and not valid[k]:
            if required:
                raise _null(c, name, row)
            out.append(None)
        elif nested:
            out.append(_expand(values, k, levels[1:], cls, c, name, row))
        else:
            out.append(cls(values, k))  # pyright: ignore[reportCallIssue]
    return tuple(out)


def _raw_data(struct: pa.StructType) -> Getter:
    fix = fixer(struct)

    def get(self: GenericView) -> Dict[str, Any]:
        c, i = self._c, self._i
        fresh = c._fresh(i, struct)
        if fresh is not None:
            return fresh
        return fix(c._row(i, struct) if c._whole() else single_row(c, i, struct))

    return get


def _modeled(
    ontology: Type[Serializable], struct: pa.StructType
) -> Callable[[Any], Serializable]:
    validate = ontology.__pydantic_validator__.validate_python
    fix = fixer(struct)

    def build(view: Any) -> Serializable:
        c, i = view._c, view._i
        row = c._fresh(i, struct)
        if row is None:
            row = _fixed(c, i, struct, fix)
        return checked(validate, row, c, i, ontology)

    return build


def _fixed(
    c: Columns, i: int, struct: pa.StructType, fix: Callable[[Any], Any]
) -> Dict[str, Any]:
    if not c._whole():
        return fix(single_row(c, i, struct))
    row = c._row(i, struct)
    return fix(row) if i in fix_rows(c, struct) else row


def _unmodeled(
    ontology: Type[Serializable], struct: pa.StructType
) -> Callable[[Any], Serializable]:
    validate = ontology.__pydantic_validator__.validate_python
    fix = fixer(struct)

    def build(view: Any) -> Serializable:
        c, i = view._c, view._i
        row = c._fresh(i, struct)
        if row is None:
            row = fix(c._row(i, struct) if c._whole() else single_row(c, i, struct))
        return validate({"raw_data": row}, context=_STORED)

    return build
