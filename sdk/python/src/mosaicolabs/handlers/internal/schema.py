"""
Ontology Schemas of Reads and Writes.

Internal helpers that check ontology classes, build the Arrow schema of a topic
as written and as served by the server, compare the schema of a topic with the
one of its class, tell whether a writer can read the fields of an instance
instead of its `_encode()` output, and fill in the optional fields a batch
lacks. `SPECS` holds the read specs of the ontologies with hand-written views
(`IMU`, `Image`, `CompressedImage`).
"""

from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Dict, FrozenSet, List, Optional, Type, Union

import pyarrow as pa
from pydantic import BaseModel

from mosaicolabs.errors import InvalidArgumentError
from mosaicolabs.handlers.internal.rows import (
    compressed_image_model,
    image_model,
    imu_model,
    submodel,
    validated,
)
from mosaicolabs.handlers.views import CompressedImageView, ImageView, IMUView
from mosaicolabs.models.core.message import Message
from mosaicolabs.models.core.serializable import Serializable
from mosaicolabs.models.sensors import IMU, CompressedImage, Image

if TYPE_CHECKING:
    from mosaicolabs.handlers.internal.columns import Columns


def check_ontology(ontology: object) -> Type[Serializable]:
    if not (isinstance(ontology, type) and issubclass(ontology, Serializable)):
        raise InvalidArgumentError(
            f"ontology must be an ontology class such as IMU, not {ontology!r}"
        )
    if ontology.__ontology_tag__ is None:
        raise InvalidArgumentError(f"{ontology.__name__} has no ontology tag")
    return ontology


def wire_schema(ontology: Type[Serializable]) -> pa.Schema:
    return pa.schema(
        [*Message.__msco_pyarrow_struct__, *ontology.__msco_pyarrow_struct__]
    )


_LEAVES = frozenset({"int", "float", "str", "bool", "bytes", "enum", "literal"})
_WRAPPERS = frozenset(
    {
        "default",
        "nullable",
        "model-field",
        "function-after",
        "function-before",
        "function-wrap",
    }
)
_CONFIG = frozenset(
    {
        "title",
        "strict",
        "extra_fields_behavior",
        "typed_dict_total",
        "from_attributes",
        "loc_by_alias",
        "revalidate_instances",
        "validate_default",
        "str_max_length",
        "str_min_length",
        "str_strip_whitespace",
        "str_to_lower",
        "str_to_upper",
        "allow_inf_nan",
        "ser_json_timedelta",
        "ser_json_temporal",
        "ser_json_bytes",
        "ser_json_inf_nan",
        "val_json_bytes",
        "hide_input_in_errors",
        "validation_error_cause",
        "coerce_numbers_to_str",
        "regex_engine",
        "cache_strings",
        "validate_by_alias",
        "validate_by_name",
        "serialize_by_alias",
        "url_preserve_empty_path",
    }
)


def encodes_by_fields(ontology: Type[Serializable], schema: pa.Schema) -> bool:
    if (
        ontology._encode is not Serializable._encode
        or ontology.model_dump is not BaseModel.model_dump
    ):
        return False
    payload = pa.struct([f for f in schema if f.name != "timestamp_ns"])
    node = ontology.__dict__.get("__pydantic_core_schema__")
    try:
        return _plain(node, payload, {}, frozenset())
    except RecursionError:
        return False


def _plain(
    node: Any, t: pa.DataType, defs: Dict[str, Any], seen: FrozenSet[str]
) -> bool:
    if not isinstance(node, dict) or any(
        str(key).startswith("serialization") for key in node
    ):
        return False
    ref = node.get("ref")
    if isinstance(ref, str):
        if ref in seen:
            return False
        seen = seen | {ref}
    kind = node.get("type")
    if kind == "definitions":
        for definition in node.get("definitions") or ():
            if isinstance(definition, dict) and isinstance(definition.get("ref"), str):
                defs[definition["ref"]] = definition
        return _plain(node.get("schema"), t, defs, seen)
    if kind == "definition-ref":
        return _plain(defs.get(node.get("schema_ref", "")), t, defs, seen)
    if kind in _WRAPPERS:
        return _plain(node.get("schema"), t, defs, seen)
    if kind == "model":
        config = node.get("config") or {}
        return (
            not node.get("root_model")
            and isinstance(config, dict)
            and config.keys() <= _CONFIG
            and config.get("extra_fields_behavior") != "allow"
            and _plain(node.get("schema"), t, defs, seen)
        )
    if kind == "model-fields":
        fields = node.get("fields")
        return (
            isinstance(t, pa.StructType)
            and isinstance(fields, dict)
            and not node.get("computed_fields")
            and node.get("extra_behavior") != "allow"
            and set(fields) == {f.name for f in t}
            and all(_plain(fields[f.name], f.type, defs, seen) for f in t)
        )
    if kind == "list":
        return (pa.types.is_list(t) or pa.types.is_fixed_size_list(t)) and _plain(
            node.get("items_schema"), t.value_type, defs, seen
        )
    return kind in _LEAVES


@dataclass(frozen=True)
class OntologySpec:
    ontology: Type[Serializable]
    tag: str
    schema: pa.Schema
    optional: FrozenSet[str]
    view: Callable[[Columns, int], Any]
    build: Callable[[Any], Serializable]


def _spec(
    ontology: Type[Serializable],
    view: Callable[[Columns, int], Any],
    build: Callable[[Any], Serializable],
) -> OntologySpec:
    tag = ontology.__ontology_tag__
    assert tag is not None, ontology
    return OntologySpec(
        ontology,
        tag,
        wire_schema(ontology),
        frozenset(_optional(ontology, "")),
        view,
        build,
    )


def _optional(model: Type[BaseModel], path: str) -> Iterable[str]:
    for name, info in model.model_fields.items():
        name = f"{path}.{name}" if path else name
        if not info.is_required():
            yield name
        nested = submodel(info.annotation)
        if nested is not None:
            yield from _optional(nested, name)


SPECS: Dict[Type[Serializable], OntologySpec] = {
    IMU: _spec(IMU, IMUView, validated(IMU, imu_model)),
    Image: _spec(Image, ImageView, validated(Image, image_model)),
    CompressedImage: _spec(
        CompressedImage,
        CompressedImageView,
        validated(CompressedImage, compressed_image_model),
    ),
}


_VIEWS = {pa.string_view(): pa.string(), pa.binary_view(): pa.binary()}


_SERVED = {
    pa.string(): pa.string_view(),
    pa.large_string(): pa.string_view(),
    pa.binary(): pa.binary_view(),
    pa.large_binary(): pa.binary_view(),
}


def served_schema(ontology: Type[Serializable]) -> pa.Schema:
    return pa.schema([_served(field) for field in wire_schema(ontology)])


def _served(field: pa.Field) -> pa.Field:
    return field.with_type(_SERVED.get(field.type, field.type))


def schema_problem(spec: OntologySpec, actual: pa.Schema) -> Optional[str]:
    return _fields_problem(spec.schema, actual, "", spec.optional)


def _fields_problem(
    expected: Iterable[pa.Field],
    actual: Union[pa.Schema, pa.StructType],
    path: str,
    optional: FrozenSet[str],
) -> Optional[str]:
    for field in expected:
        name = f"{path}.{field.name}" if path else field.name
        i = actual.get_field_index(field.name)
        if i < 0:
            if name in optional:
                continue
            return f"missing field '{name}'"
        problem = _type_problem(field.type, actual.field(i).type, name, optional)
        if problem is not None:
            return problem
    return None


def _type_problem(
    expected: pa.DataType, found: pa.DataType, name: str, optional: FrozenSet[str]
) -> Optional[str]:
    if isinstance(expected, pa.StructType) and isinstance(found, pa.StructType):
        return _fields_problem(expected.fields, found, name, optional)
    if isinstance(expected, pa.ListType) and isinstance(found, pa.ListType):
        compatible = (
            _type_problem(expected.value_type, found.value_type, name, optional) is None
        )
    else:
        compatible = found == expected or _VIEWS.get(found) == expected
    if compatible:
        return None
    return f"field '{name}' is {_type_name(found)}, expected {_type_name(expected)}"


def extra_field(spec: OntologySpec, actual: pa.Schema) -> Optional[str]:
    return _extra_in(spec.schema, actual, "")


def _extra_in(
    expected: Union[pa.Schema, pa.StructType],
    actual: Union[pa.Schema, pa.StructType],
    path: str,
) -> Optional[str]:
    for field in actual:
        name = f"{path}.{field.name}" if path else field.name
        i = expected.get_field_index(field.name)
        if i < 0:
            return name
        extra = _extra_type(expected.field(i).type, field.type, name)
        if extra is not None:
            return extra
    return None


def _extra_type(expected: pa.DataType, found: pa.DataType, name: str) -> Optional[str]:
    if isinstance(expected, pa.StructType) and isinstance(found, pa.StructType):
        return _extra_in(expected, found, name)
    if isinstance(expected, pa.ListType) and isinstance(found, pa.ListType):
        return _extra_type(expected.value_type, found.value_type, name)
    return None


def _type_name(t: pa.DataType) -> str:
    return "struct" if isinstance(t, pa.StructType) else str(t)


def conform(expected: pa.Schema, actual: pa.Schema) -> pa.Schema:
    fields = _conform_fields(expected, actual)
    schema = pa.schema(
        [f if actual.get_field_index(f.name) >= 0 else _served(f) for f in fields]
    )
    return schema.with_metadata(actual.metadata) if actual.metadata else schema


def _conform_fields(
    expected: Iterable[pa.Field], actual: Union[pa.Schema, pa.StructType]
) -> List[pa.Field]:
    fields = list(actual)
    at = 0
    for field in expected:
        i = actual.get_field_index(field.name)
        if i < 0:
            fields.insert(at, field)
            at += 1
            continue
        found = actual.field(i)
        at = fields.index(found) + 1
        if isinstance(field.type, pa.StructType) and isinstance(
            found.type, pa.StructType
        ):
            fields[at - 1] = found.with_type(
                pa.struct(_conform_fields(field.type, found.type))
            )
    return fields


def fill(batch: pa.RecordBatch, schema: pa.Schema) -> pa.RecordBatch:
    if batch.schema.equals(schema):
        return batch
    array = _fill(batch.to_struct_array(), pa.struct(list(schema)))
    assert isinstance(array, pa.StructArray)
    return pa.RecordBatch.from_struct_array(array).replace_schema_metadata(
        schema.metadata
    )


def _fill(array: pa.Array, target: pa.DataType) -> pa.Array:
    if array.type.equals(target) or not isinstance(target, pa.StructType):
        return array
    assert isinstance(array, pa.StructArray)
    n = len(array)
    children = [
        _fill(array.field(f.name), f.type)
        if array.type.get_field_index(f.name) >= 0
        else pa.nulls(n, f.type)
        for f in target
    ]
    mask = array.is_null() if array.null_count else None
    return pa.StructArray.from_arrays(children, fields=list(target), mask=mask)
