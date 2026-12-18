"""
Row Conversion to Ontology Objects.

Internal helpers of `Message.get_data()`: they convert the rows of a batch to
Python values, turn into `None` the nested structs that are stored as present
but with all their fields null (except inside lists), validate each row with the
pydantic model of its class, turn validation errors of null required fields and
unknown enum values into `SchemaError`, and build `IMU`, `Image` and
`CompressedImage` objects from their hand-written views.
"""

from __future__ import annotations

import enum
import typing
from collections.abc import Callable, Container
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Tuple, Type, TypeVar

import numpy as np
import pyarrow as pa
from pydantic import BaseModel, ValidationError

from mosaicolabs.errors import SchemaError
from mosaicolabs.handlers.internal.columns import (
    LISTS,
    _arrow_list,
    _project,
    has_map,
    words,
)
from mosaicolabs.models.core.serializable import Serializable
from mosaicolabs.models.data import Header, Quaternion, Time, Vector3d
from mosaicolabs.models.sensors import IMU, CompressedImage, Image

if TYPE_CHECKING:
    from mosaicolabs.handlers.internal.columns import Columns
    from mosaicolabs.handlers.views import (
        CompressedImageView,
        HeaderView,
        ImageView,
        IMUView,
        QuaternionView,
        TimeView,
        Vector3dView,
        _VectorView,
    )


S = TypeVar("S", bound=Serializable)
R = TypeVar("R")
Fix = Callable[[Any], Any]


def submodel(annotation: Any) -> Optional[Type[BaseModel]]:
    if isinstance(annotation, type) and issubclass(annotation, BaseModel):
        return annotation
    for arg in typing.get_args(annotation):
        model = submodel(arg)
        if model is not None:
            return model
    return None


def enum_of(annotation: Any) -> Optional[Type[enum.Enum]]:
    if isinstance(annotation, type) and issubclass(annotation, enum.Enum):
        return annotation
    for arg in typing.get_args(annotation):
        kind = enum_of(arg)
        if kind is not None:
            return kind
    return None


def single_row(c: Columns, row: int, fields: pa.StructType) -> Dict[str, Any]:
    value = _arrow_list(_project(c._array.slice(row, 1), fields), has_map(fields))[0]
    assert isinstance(value, dict)
    return value


def fix_rows(c: Columns, fields: pa.StructType) -> Container[int]:
    rows = c._fix
    if rows is None:
        projected = _project(c._array, fields)
        assert isinstance(projected, pa.StructArray)
        rows = c._fix = _collapsing(projected, fields)
    return rows


def _collapsing(array: pa.StructArray, fields: pa.StructType) -> Container[int]:
    if has_map(fields):
        return range(len(array))
    found: Optional[np.ndarray] = None
    rows = np.ones(len(array), dtype=bool)
    for k in range(array.type.num_fields):
        child = array.field(k)
        if isinstance(child, pa.StructArray):
            _, fix = _empty(child, rows & _valid(child))
            if fix is not None:
                found = fix if found is None else found | fix
    return frozenset() if found is None else frozenset(np.flatnonzero(found).tolist())


def _empty(
    array: pa.StructArray, valid: np.ndarray
) -> Tuple[Optional[np.ndarray], Optional[np.ndarray]]:
    empty: Optional[np.ndarray] = valid if valid.any() else None
    found: Optional[np.ndarray] = None
    for k in range(array.type.num_fields):
        child = array.field(k)
        if isinstance(child, pa.StructArray):
            child_valid = valid & _valid(child)
            collapsed, fix = _empty(child, child_valid)
            if fix is not None:
                found = fix if found is None else found | fix
            if empty is not None:
                empty = empty & (
                    ~child_valid if collapsed is None else ~child_valid | collapsed
                )
        elif empty is not None:
            empty = (
                None
                if child.null_count == 0
                else empty & child.is_null().to_numpy(zero_copy_only=False)
            )
        if empty is not None and not empty.any():
            empty = None
    if empty is not None:
        found = empty if found is None else found | empty
    return empty, found


def _valid(array: pa.Array) -> np.ndarray:
    if array.null_count == 0:
        return np.ones(len(array), dtype=bool)
    return array.is_valid().to_numpy(zero_copy_only=False)


def fixer(fields: pa.StructType) -> Callable[[Dict[str, Any]], Dict[str, Any]]:
    steps = {f.name: step for f in fields if (step := _fix_of(f.type)) is not None}

    def fix(row: Dict[str, Any]) -> Dict[str, Any]:
        return {
            k: v if v is None or (step := steps.get(k)) is None else step(v)
            for k, v in row.items()
        }

    return fix


def _fix_of(t: pa.DataType) -> Optional[Fix]:
    if isinstance(t, pa.StructType):
        inner = {f.name: step for f in t if (step := _fix_of(f.type)) is not None}

        def struct(d: Dict[str, Any]) -> Optional[Dict[str, Any]]:
            out = {
                k: v if v is None or (step := inner.get(k)) is None else step(v)
                for k, v in d.items()
            }
            return None if all(v is None for v in out.values()) else out

        return struct
    if isinstance(t, pa.MapType):
        return _map_copy(_fix_of(t.item_type))
    if isinstance(t, LISTS):
        return _list_copy(_copy_of(t.value_type))
    return None


def _copy_of(t: pa.DataType) -> Optional[Fix]:
    if isinstance(t, pa.StructType):
        inner = {f.name: step for f in t if (step := _copy_of(f.type)) is not None}
        if not inner:
            return dict

        def struct(d: Dict[str, Any]) -> Dict[str, Any]:
            return {
                k: v if v is None or (step := inner.get(k)) is None else step(v)
                for k, v in d.items()
            }

        return struct
    if isinstance(t, pa.MapType):
        return _copy_any
    if isinstance(t, LISTS):
        return _list_copy(_copy_of(t.value_type))
    return None


def _list_copy(item: Optional[Fix]) -> Fix:
    if item is None:
        return list
    return lambda v: [None if x is None else item(x) for x in v]


def _map_copy(item: Optional[Fix]) -> Fix:
    if item is None:
        return dict
    return lambda d: {k: None if x is None else item(x) for k, x in d.items()}


def _copy_any(v: Any) -> Any:
    if isinstance(v, dict):
        return {k: _copy_any(x) for k, x in v.items()}
    if isinstance(v, list):
        return [_copy_any(x) for x in v]
    return v


def checked(
    validate: Callable[[Any], R],
    row: Dict[str, Any],
    c: Columns,
    i: int,
    model: Type[BaseModel],
) -> R:
    try:
        return validate(row)
    except ValidationError as e:
        error = schema_error(e, c, i, model)
        if error is None:
            raise
        raise error from e


def schema_error(
    e: ValidationError, c: Columns, row: int, model: Type[BaseModel]
) -> Optional[SchemaError]:
    for item in e.errors(include_url=False):
        names = [p for p in item["loc"] if isinstance(p, str)]
        path = ".".join([c._path, *names] if c._path else names)
        at = f"at timestamp_ns={c._timestamps[row]}"
        if item["input"] is None:
            return SchemaError(f"null in required field {path} {at}")
        if item["type"] == "enum":
            kind = enum_of(_annotation(model, names))
            label = "value" if kind is None else words(kind.__name__)
            return SchemaError(f"unknown {label} {item['input']!r} in {path} {at}")
    return None


def _annotation(model: Optional[Type[BaseModel]], names: List[str]) -> Any:
    annotation = None
    for name in names:
        if model is None:
            return None
        info = model.model_fields.get(name)
        if info is None:
            return None
        annotation = info.annotation
        model = submodel(annotation)
    return annotation


def validated(model: Type[S], build: Callable[[Any], S]) -> Callable[[Any], S]:
    validate = model.__pydantic_validator__.validate_python
    fields = pa.struct(list(model.__msco_pyarrow_struct__))
    fix = fixer(fields)

    def fast(view: Any) -> S:
        c, i = view._c, view._i
        fresh = c._fresh(i, fields)
        if fresh is not None:
            try:
                return validate(fresh)
            except ValidationError:
                if i not in fix_rows(c, fields):
                    return build(view)
                return checked(validate, fresh, c, i, model)
        if not c._whole():
            if i in fix_rows(c, fields):
                return checked(validate, fix(single_row(c, i, fields)), c, i, model)
            return build(view)
        row = c._row(i, fields)
        if i in fix_rows(c, fields):
            return checked(validate, fix(row), c, i, model)
        try:
            return validate(row)
        except ValidationError:
            return build(view)

    return fast


def _time(v: Optional[TimeView]) -> Optional[Time]:
    if v is None:
        return None
    return Time(seconds=v.seconds, nanoseconds=v.nanoseconds)


def _header(v: Optional[HeaderView]) -> Optional[Header]:
    if v is None:
        return None
    return Header(
        timestamp=_time(v.timestamp),
        frame_id=v.frame_id,
        sample_counter=v.sample_counter,
    )


def _covariance(v: _VectorView) -> Optional[List[float]]:
    cov = v.covariance
    return None if cov is None else list(cov)


def _vector3d(v: Vector3dView) -> Vector3d:
    return Vector3d(
        x=v.x,
        y=v.y,
        z=v.z,
        header=_header(v.header),
        covariance=_covariance(v),
        covariance_type=v.covariance_type,
    )


def _quaternion(v: Optional[QuaternionView]) -> Optional[Quaternion]:
    if v is None:
        return None
    return Quaternion(
        x=v.x,
        y=v.y,
        z=v.z,
        w=v.w,
        header=_header(v.header),
        covariance=_covariance(v),
        covariance_type=v.covariance_type,
    )


def imu_model(v: IMUView) -> IMU:
    return IMU(
        header=_header(v.header),
        acceleration=_vector3d(v.acceleration),
        angular_velocity=_vector3d(v.angular_velocity),
        orientation=_quaternion(v.orientation),
    )


def image_model(v: ImageView) -> Image:
    return Image(
        header=_header(v.header),
        data=v.data,
        format=v.format,
        width=v.width,
        height=v.height,
        stride=v.stride,
        encoding=v.encoding,
        is_bigendian=v.is_bigendian,
    )


def compressed_image_model(v: CompressedImageView) -> CompressedImage:
    return CompressedImage(header=_header(v.header), data=v.data, format=v.format)
