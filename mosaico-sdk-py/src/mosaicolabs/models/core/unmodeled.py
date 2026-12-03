"""
Unmodeled Ontology Module.

This module lets the SDK ingest and query data schemas (ontologies) that have no
corresponding hand-authored Python class. The mosaico backend only requires data
to be representable as an Arrow schema - it has no notion of Python classes - so
`Unmodeled` bridges that gap by wrapping an arbitrary pyarrow schema into a
dynamically-generated [`Serializable`][mosaicolabs.models.core.Serializable]
subclass at runtime.

This is what makes it possible, for example, to ingest ROS bags via the
`bridges.ros` even when a given ROS message type has not been explicitly adapted
into an SDK class (see [`sensor_msgs.py`][mosaicolabs.bridges.ros.adapters]
for an example of an *adapted* type): the message's ROS schema is translated
into a pyarrow schema, which is then handed to
[`make_unmodeled_ontology_class`][mosaicolabs.models.core.unmodeled.make_unmodeled_ontology_class]
to produce a class that's fully serializable and ingestible via the normal
writing/reading workflow, with no adapter required.
"""

from typing import Any, Dict, List, Optional, Type

import pyarrow as pa

from mosaicolabs.enum.serialization_format import SerializationFormat

from .internal.helpers import _fix_empty_dicts
from .serializable import Serializable


def _diff_against_struct(
    data: Dict[str, Any],
    struct: pa.StructType,
    path: str = "",
    check_keys: bool = True,
) -> List[str]:
    """
    Recursively compares a raw payload dict against a pyarrow StructType.

    Walks `data` and `struct` in lockstep, following nested structs and list elements, and collects
    every mismatch found along the way instead of stopping at the first one.

    Args:
        data (Dict[str, Any]): The raw payload dict to validate (e.g. `Unmodeled.raw_data`).
        struct (pa.StructType): The pyarrow struct schema `data` is expected to conform to.
        path (str): The dotted field path accumulated so far, used to qualify nested
            field names in the returned error messages (e.g. `"gyro.x"`).
            Callers should omit this; it's populated internally during recursion.
        check_keys (bool): Whether to report missing required and unknown fields.
            Off inside list elements, where only shape mismatches are reported (see
            `_diff_value`). Callers should omit this.

    Returns:
        List[str]: A list of human-readable mismatch descriptions - missing required
            fields, unknown fields, and type mismatches on nested structs, lists and
            scalar values, including those inside a list element (reported with its
            index, e.g. `"points[0].pos"`). Empty if `data` fully matches `struct`.
    """
    errors: List[str] = []
    schema_fields = {field.name: field for field in struct}
    provided_keys = set(data.keys())
    schema_keys = set(schema_fields.keys())

    if check_keys:
        for name in sorted(schema_keys - provided_keys):
            if not schema_fields[name].nullable:
                errors.append(f"missing required field '{path}{name}'")

        for name in sorted(provided_keys - schema_keys):
            errors.append(f"unknown field '{path}{name}' (not present in schema)")

    for name in sorted(provided_keys & schema_keys):
        errors.extend(
            _diff_value(
                data[name], schema_fields[name].type, f"{path}{name}", check_keys
            )
        )

    return errors


def _is_list_type(arrow_type: pa.DataType) -> bool:
    return (
        pa.types.is_list(arrow_type)
        or pa.types.is_large_list(arrow_type)
        or pa.types.is_fixed_size_list(arrow_type)
    )


def _diff_value(
    value: Any, arrow_type: pa.DataType, label: str, check_keys: bool = True
) -> List[str]:
    """
    Compares one field value against its pyarrow type, descending into nested
    structs and into list elements.

    A scalar value is checked with the conversion pyarrow applies when the message
    is written, so a value pyarrow would reject (e.g. the string `"1.0"` for a
    `double` field) is reported with its field name.

    In a list, only the first non-None element is checked. Extra or missing keys
    there are not reported: pyarrow drops an extra key and fills a missing one with
    null, and adapters (e.g. the MCAP one) can produce elements with keys the derived
    schema does not list.

    Args:
        value (Any): The field value from the payload.
        arrow_type (pa.DataType): The pyarrow type the value is expected to have.
        label (str): The field path used in error messages, e.g. `"points[0].pos"`.
        check_keys (bool): Whether structs under this value report missing and
            unknown keys (see `_diff_against_struct`).

    Returns:
        List[str]: The mismatches found under this value.
    """
    if value is None:
        return []
    if isinstance(arrow_type, pa.StructType):
        if not isinstance(value, dict):
            return [
                f"field '{label}' expected a nested object matching "
                f"'{arrow_type}', got {type(value).__name__}"
            ]
        return _diff_against_struct(value, arrow_type, f"{label}.", check_keys)
    if not _is_list_type(arrow_type):
        return _diff_scalar(value, arrow_type, label)
    # pyarrow also accepts tuples and numpy arrays for a list field, so any
    # iterable other than a string, bytes or a dict is a list here.
    if isinstance(value, (str, bytes, dict)) or not hasattr(value, "__iter__"):
        return [
            f"field '{label}' expected a list of '{arrow_type.value_type}', "
            f"got {type(value).__name__}"
        ]
    # Only the first non-None element is checked: it catches the usual mistake (every
    # element wrong in the same way) without walking long lists on every message. A
    # list where only some elements are wrong is left to the writer, which fails on it.
    first = next(((i, item) for i, item in enumerate(value) if item is not None), None)
    if first is None:
        return []
    index, item = first
    return _diff_value(
        item, arrow_type.value_type, f"{label}[{index}]", check_keys=False
    )


def _diff_scalar(value: Any, arrow_type: pa.DataType, label: str) -> List[str]:
    """
    Checks that pyarrow can convert one scalar value to its field's type.

    Args:
        value (Any): The non-None field value from the payload.
        arrow_type (pa.DataType): The pyarrow type of the field.
        label (str): The field path used in the error message.

    Returns:
        List[str]: One mismatch if pyarrow rejects the value, else an empty list.
            A type pyarrow cannot build a single scalar of is not checked.
    """
    try:
        pa.scalar(value, type=arrow_type)
    except NotImplementedError:
        return []
    except (TypeError, ValueError, OverflowError):
        return [
            f"field '{label}' expected a value of type '{arrow_type}', "
            f"got {type(value).__name__}"
        ]
    return []


class Unmodeled(
    Serializable,
    skip_schema_generation=True,
    skip_query_proxy_ingestion=True,
):
    """
    Base class for ontology data that has no hand-authored Python class.

    Where a normal [`Serializable`][mosaicolabs.models.core.Serializable]
    subclass (e.g. `IMU`) declares one typed field per schema field, `Unmodeled`
    instead stores the entire payload in a single generic
    [`raw_data`][mosaicolabs.models.core.unmodeled.Unmodeled.raw_data] dict, and
    carries its actual Arrow schema as data (`__msco_pyarrow_struct__`) rather
    than deriving it from typed class fields. This lets a single class shape
    represent *any* ontology schema, decided entirely at runtime.

    Warning: Not meant to be subclassed directly
        Don't subclass `Unmodeled` by hand. Instead, use the
        [`make_unmodeled_ontology_class`][mosaicolabs.models.core.unmodeled.make_unmodeled_ontology_class]
        factory (or, in most cases, the higher-level
        [`resolve_ontology_class`][mosaicolabs.models.core.helpers.resolve_ontology_class]
        helper) to generate a properly-configured subclass for a specific
        ontology tag and pyarrow schema.

    ### Validation
    Every `Unmodeled` instance validates
    [`raw_data`][mosaicolabs.models.core.unmodeled.Unmodeled.raw_data] against
    the class's declared `__msco_pyarrow_struct__` schema at construction time -
    missing required fields, unknown fields, and type mismatches (on nested
    objects, lists and scalar values) all raise a `ValueError` immediately, rather than surfacing later as an
    opaque error during Arrow serialization.

    ### Querying with the **`.Q` Proxy**
    Classes generated via `make_unmodeled_ontology_class` are still fully
    queryable via the `.Q` proxy, exactly like a hand-authored ontology, since
    the proxy is built from the class's pyarrow schema rather than its Python
    field declarations.
    """

    raw_data: Dict[str, Any]
    """
    The full ontology payload, keyed by field name exactly as declared in the
    class's `__msco_pyarrow_struct__` schema. Nested struct fields are
    represented as nested dicts (e.g. `{"gyro": {"x": 1.0, "y": 2.0, "z": 3.0}}`).
    """

    def model_post_init(self, context: Any) -> None:
        """
        Validates `raw_data` against the class's declared pyarrow schema.

        Args:
            context (Any): The Pydantic validation context passed by the base class.

        Raises:
            ValueError: If `raw_data` is missing a required field, contains a
                field not present in the schema, or has a nested field whose
                value isn't a dict where the schema expects a nested struct.
                All mismatches found are reported together in one exception.
        """
        super().model_post_init(context)
        errors = _diff_against_struct(self.raw_data, self.__msco_pyarrow_struct__)
        if errors:
            raise ValueError(
                f"'{type(self).__name__}' raw_data does not match its declared "
                f"pyarrow schema:\n" + "\n".join(f"  - {e}" for e in errors)
            )

    def _encode(self) -> Dict[str, Any]:
        """Returns `raw_data` as-is: it's already a plain, flat-friendly dict."""
        return self.raw_data

    @classmethod
    def _decode(cls, *_, **kwargs) -> "Unmodeled":
        """
        Reconstructs an instance from decoded Arrow row data.

        Args:
            **kwargs: The decoded field values for this row, keyed by field name.

        Returns:
            Unmodeled: A new instance with `raw_data` set to `kwargs`, after normalizing
                away the Parquet/Arrow deserialization artifact where an all-`None`
                nested struct comes back as e.g. `{"x": None, "y": None}` instead of
                plain `None` (see `_fix_empty_dicts`).
        """
        fixed_kwargs = _fix_empty_dicts(kwargs) if kwargs else {}
        return cls(raw_data=fixed_kwargs)


def make_unmodeled_ontology_class(
    class_name: str,
    ontology_tag: Optional[str],
    serialization_format: SerializationFormat,
    pyarrow_schema: pa.StructType,
    registry_key: Optional[str] = None,
) -> Type[Unmodeled]:
    """
    Dynamically creates an [`Unmodeled`][mosaicolabs.models.core.unmodeled.Unmodeled]
    subclass for a specific pyarrow schema.

    This is the factory that turns an arbitrary Arrow schema into a class the
    SDK can serialize, ingest, query and retrieve just like any hand-authored
    ontology - the schema is attached to the generated class as data
    (`__msco_pyarrow_struct__`) instead of being derived from Python field
    declarations.

    Note: `registry_key` is for advanced use only
        Most callers should omit `registry_key` entirely. It exists so that
        [`resolve_ontology_class`][mosaicolabs.models.core.helpers.resolve_ontology_class]
        can create a *schema variant* of an existing `ontology_tag`: a second
        class reporting the same `ontology_tag` to the platform (so it remains
        discoverable under one consistent tag) while still occupying a
        distinct, collision-free key in the SDK's local class registry. See
        [`Serializable.__registry_key__`][mosaicolabs.models.core.Serializable]
        for the full rationale.

    Note: Schema generation is intentionally skipped
        The returned class is created with `skip_schema_generation=True`, so
        `pyarrow_schema` is used verbatim as `__msco_pyarrow_struct__` rather
        than being (re)derived from `Unmodeled.raw_data`'s `Dict[str, Any]`
        annotation, which wouldn't produce a useful schema on its own.
        `skip_query_proxy_ingestion` is left at its default (`False`), so the
        `.Q` query proxy is still generated from `pyarrow_schema`.

    Example:
        ```python
        import pyarrow as pa
        from mosaicolabs.enum import SerializationFormat
        from mosaicolabs.models.core.unmodeled import make_unmodeled_ontology_class

        UnmodeledGyro = make_unmodeled_ontology_class(
            class_name="UnmodeledGyro",
            ontology_tag="gyro_raw",
            serialization_format=SerializationFormat.Default,
            pyarrow_schema=pa.struct([
                pa.field("gyro", pa.struct([
                    pa.field("x", pa.float32()),
                    pa.field("y", pa.float32()),
                    pa.field("z", pa.float32()),
                ])),
            ]),
        )

        # Fully usable like any other ontology class, e.g.:
        # topic_writer.push(Message(timestamp_ns=..., data=UnmodeledGyro(
        #     raw_data={"gyro": {"x": 0.1, "y": 0.0, "z": -0.2}}
        # )))
        ```

    Args:
        class_name (str): The Python class name assigned to the generated class
            (e.g. shown in `repr()` and error messages).
        ontology_tag (Optional[str]): The unique ontology identifier to register the class
            under. If `None`, it's auto-generated from `class_name`, matching the behavior
            of a normal `Serializable` subclass.
        serialization_format (SerializationFormat): The batching/serialization strategy for topics
            using this ontology (see
            [`Serializable.__serialization_format__`][mosaicolabs.models.core.Serializable]).
        pyarrow_schema (pa.StructType): The Arrow struct schema describing the ontology's data
            payload, used verbatim as the class's `__msco_pyarrow_struct__`.
        registry_key (Optional[str]): Advanced/internal use - see the note above. Defaults to
            `None`, meaning the class's local registry key is `ontology_tag`
            itself (the common case for every direct caller of this factory).

    Returns:
        Type[Unmodeled]: A new `Unmodeled` subclass, already registered in the
            [`Serializable`][mosaicolabs.models.core.Serializable] factory under
            `registry_key` (or `ontology_tag`, if `registry_key` is omitted), and
            reporting `ontology_tag` to the platform either way.

    Raises:
        ValueError: If the resolved registry key is already registered for a
            different class.
    """
    return type(
        class_name,
        (Unmodeled,),
        {
            "__ontology_tag__": ontology_tag,
            "__registry_key__": registry_key,
            "__serialization_format__": serialization_format,
            "__msco_pyarrow_struct__": pyarrow_schema,
        },
        skip_schema_generation=True,  # keep skip_query_proxy_ingestion=False (default)
    )
