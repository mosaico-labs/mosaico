import pyarrow as pa
import pydantic
import pytest

from mosaicolabs.enum.serialization_format import SerializationFormat
from mosaicolabs.models.core.message import Message
from mosaicolabs.models.core.unmodeled import (
    Unmodeled,
    _diff_against_struct,
    make_unmodeled_ontology_class,
)

# Unmodeled ontology definition for local test usage
UnmodeledAcceleration = make_unmodeled_ontology_class(
    "UnmodeledAcceleration",
    None,
    SerializationFormat.Default,
    pa.struct(
        [
            pa.field(
                "acceleration",
                pa.struct(
                    [
                        # Left nullable (default) on purpose: exercises the "optional
                        # nested field can be omitted" case in the schema-mismatch tests.
                        pa.field("x", pa.float32()),
                        pa.field("y", pa.float32()),
                        pa.field("z", pa.float32()),
                    ]
                ),
                nullable=False,
                metadata={
                    "description": "Test Implementation of unmodeled accelerometer"
                },
            ),
        ]
    ),
)

# A second, distinct dynamic ontology with non-nullable nested fields, used to test
# that missing *required* nested fields are rejected (as opposed to the optional
# x/y/z fields above).
UnmodeledStrictVector = make_unmodeled_ontology_class(
    "UnmodeledStrictVector",
    "unmodeled_strict_vector",
    SerializationFormat.Default,
    pa.struct(
        [
            pa.field(
                "vector",
                pa.struct(
                    [
                        pa.field("x", pa.float32(), nullable=False),
                        pa.field("y", pa.float32(), nullable=False),
                    ]
                ),
                nullable=False,
            ),
        ]
    ),
)


def test_unmodeled_subclass_has_Q_proxy():
    # Unmodeled derived class has Q proxy (__skip_query_proxy_ingestion__ = False)
    assert hasattr(UnmodeledAcceleration, "Q")
    assert hasattr(UnmodeledStrictVector, "Q")
    # Unmodeled class does not have Q proxy (__skip_query_proxy_ingestion__ = True)
    assert not hasattr(Unmodeled, "Q")


def test_unmodeled_class_serializable():
    # Test Serializability of unmodeled ontology
    assert UnmodeledAcceleration.is_registered()

    # Test queryability of pyarrow schema
    assert "timestamp_ns" in UnmodeledAcceleration.Q._queryable_fields
    assert "acceleration" in UnmodeledAcceleration.Q._queryable_fields
    assert all(
        item in UnmodeledAcceleration.Q.acceleration._queryable_fields
        for item in ("x", "y", "z")
    )

    # If this is not an expression, will raise
    UnmodeledAcceleration.Q.timestamp_ns.eq(0)
    UnmodeledAcceleration.Q.acceleration.x.eq(0)

    raw_data = {"acceleration": {"x": 0, "y": 0, "z": 0}}
    # Test embedding into a Message
    msg = Message(
        timestamp_ns=123456789,
        data=UnmodeledAcceleration(raw_data=raw_data),
    )

    # Test retrieving from Message
    # Convert to Actual type
    umodeled_acc = msg.get_data(UnmodeledAcceleration)
    assert umodeled_acc is not None
    assert umodeled_acc.raw_data == raw_data

    # Test retrieving from Message
    # Convert to base type, common to all unmodeled ontologies
    umodeled_acc = msg.get_data(Unmodeled)
    assert umodeled_acc is not None
    assert umodeled_acc.raw_data == raw_data


def test_unmodeled_missing_required_top_level_field_raises():
    # 'acceleration' is a required (non-nullable) top-level field
    with pytest.raises(
        pydantic.ValidationError,
        match="missing required field 'acceleration'",
    ):
        UnmodeledAcceleration(raw_data={})


def test_unmodeled_unknown_field_raises():
    raw_data = {
        "acceleration": {"x": 0, "y": 0, "z": 0},
        # Not part of the declared schema
        "extra_unexpected_field": 1,
    }
    with pytest.raises(
        pydantic.ValidationError,
        match="unknown field 'extra_unexpected_field'",
    ):
        UnmodeledAcceleration(raw_data=raw_data)


def test_unmodeled_nested_field_wrong_type_raises():
    # 'acceleration' must be a nested object, not a scalar
    with pytest.raises(
        pydantic.ValidationError,
        match="field 'acceleration' expected a nested object",
    ):
        UnmodeledAcceleration(raw_data={"acceleration": 9.81})


def test_unmodeled_optional_nested_field_can_be_omitted():
    # x/y/z are nullable: omitting one is valid, unlike the required 'acceleration' struct itself
    umodeled_acc = UnmodeledAcceleration(raw_data={"acceleration": {"x": 1, "y": 2}})
    assert umodeled_acc.raw_data == {"acceleration": {"x": 1, "y": 2}}


def test_unmodeled_missing_required_nested_field_raises():
    # 'vector.y' is a required (non-nullable) nested field
    with pytest.raises(
        pydantic.ValidationError,
        match=r"missing required field 'vector\.y'",
    ):
        UnmodeledStrictVector(raw_data={"vector": {"x": 1}})


def test_unmodeled_multiple_mismatches_are_all_reported():
    # Missing required 'acceleration' AND an unknown top-level field at once:
    # both errors should be surfaced together in a single exception.
    with pytest.raises(pydantic.ValidationError) as exc_info:
        UnmodeledAcceleration(raw_data={"unexpected": 1})

    err_msg = str(exc_info.value)
    assert "missing required field 'acceleration'" in err_msg
    assert "unknown field 'unexpected'" in err_msg


def test_unmodeled_class_creation_with_empty_schema():
    # Regression test: a schema-less ontology (e.g. a heartbeat/trigger message with
    # only a timestamp and no payload fields) must not crash.
    EmptyOntology = make_unmodeled_ontology_class(
        "UnmodeledEmptySchema",
        "unmodeled_empty_schema",
        SerializationFormat.Default,
        pa.struct([]),
    )

    assert EmptyOntology.__msco_pyarrow_struct__ == pa.struct([])
    assert EmptyOntology.__skip_schema_generation__ is True

    # Must be constructible with an empty payload, with no fields to mismatch against
    instance = EmptyOntology(raw_data={})
    assert instance.raw_data == {}


# Schemas with structs inside lists, for the list-element checks below.
_POINT = pa.struct([pa.field("pos", pa.struct([pa.field("x", pa.float64())]))])
_POINTS_SCHEMA = pa.struct([pa.field("points", pa.list_(_POINT))])

UnmodeledPointCloud = make_unmodeled_ontology_class(
    "UnmodeledPointCloud",
    "unmodeled_point_cloud",
    SerializationFormat.Default,
    _POINTS_SCHEMA,
)


def test_diff_reports_struct_mismatch_inside_list_element():
    # The repro from #1319: 'pos' must be a nested object, got a float
    errors = _diff_against_struct({"points": [{"pos": 1.0}]}, _POINTS_SCHEMA)
    assert errors == [
        "field 'points[0].pos' expected a nested object matching "
        "'struct<x: double>', got float"
    ]


def test_diff_checks_only_the_first_non_none_list_element():
    # Every element wrong in the same way: one error, at the first non-None element.
    payload = {"points": [None, {"pos": "0"}, {"pos": "1"}]}
    errors = _diff_against_struct(payload, _POINTS_SCHEMA)
    assert len(errors) == 1
    assert errors[0].startswith("field 'points[1].pos' expected a nested object")
    # Only a later element wrong: left to the writer, which fails on it.
    payload = {"points": [{"pos": {"x": 1.0}}, {"pos": "0"}]}
    assert _diff_against_struct(payload, _POINTS_SCHEMA) == []


def test_diff_reports_extra_and_missing_keys_inside_list_elements():
    point = pa.struct([pa.field("x", pa.float64(), nullable=False)])
    schema = pa.struct([pa.field("points", pa.list_(point))])
    assert _diff_against_struct({"points": [{"y": 1.0}]}, schema) == [
        "missing required field 'points[0].x'",
        "unknown field 'points[0].y' (not present in schema)",
    ]
    assert _diff_against_struct(
        {"points": [{"x": 1.0, "covariance": [0.1]}]}, schema
    ) == ["unknown field 'points[0].covariance' (not present in schema)"]


def test_diff_reports_extra_keys_and_shape_mismatch_in_a_list_element():
    payload = {"points": [{"pos": 1.0, "covariance": [0.1]}]}
    assert _diff_against_struct(payload, _POINTS_SCHEMA) == [
        "unknown field 'points[0].covariance' (not present in schema)",
        "field 'points[0].pos' expected a nested object matching "
        "'struct<x: double>', got float",
    ]


def test_diff_accepts_a_numpy_array_as_a_list_of_structs():
    np = pytest.importorskip("numpy")
    payload = {"points": np.array([{"pos": {"x": 1.0}}], dtype=object)}
    assert _diff_against_struct(payload, _POINTS_SCHEMA) == []


def test_diff_reports_non_object_list_element():
    errors = _diff_against_struct({"points": ["0"]}, _POINTS_SCHEMA)
    assert errors == [
        "field 'points[0]' expected a nested object matching "
        "'struct<pos: struct<x: double>>', got str"
    ]


def test_diff_reports_non_list_value_for_a_list_of_structs():
    errors = _diff_against_struct({"points": {"pos": {"x": 1.0}}}, _POINTS_SCHEMA)
    assert len(errors) == 1
    assert errors[0].startswith("field 'points' expected a list of")
    assert errors[0].endswith("got dict")


@pytest.mark.parametrize(
    "list_type",
    [pa.list_(_POINT), pa.large_list(_POINT), pa.list_(_POINT, 2)],
    ids=["list", "large_list", "fixed_size_list"],
)
def test_diff_descends_into_every_list_kind(list_type):
    schema = pa.struct([pa.field("points", list_type)])
    errors = _diff_against_struct({"points": [{"pos": 3}, {"pos": {"x": 1.0}}]}, schema)
    assert len(errors) == 1
    assert errors[0].startswith("field 'points[0].pos'")


def test_diff_descends_into_lists_of_lists():
    schema = pa.struct([pa.field("grid", pa.list_(pa.list_(_POINT)))])
    errors = _diff_against_struct({"grid": [None, [None, {"pos": 2}]]}, schema)
    assert len(errors) == 1
    assert errors[0].startswith("field 'grid[1][1].pos'")


def test_diff_accepts_valid_lists_none_elements_and_scalar_lists():
    schema = pa.struct(
        [
            pa.field("points", pa.list_(_POINT)),
            pa.field("values", pa.list_(pa.float64())),
        ]
    )
    payload = {
        "points": [{"pos": {"x": 1.0}}, None, {"pos": None}],
        "values": [1.0, 2.0],
    }
    assert _diff_against_struct(payload, schema) == []
    assert _diff_against_struct({"points": None, "values": None}, schema) == []
    assert _diff_against_struct({"points": [], "values": []}, schema) == []


def test_unmodeled_list_element_mismatch_raises_with_path():
    with pytest.raises(
        pydantic.ValidationError,
        match=r"field 'points\[0\]\.pos' expected a nested object",
    ):
        UnmodeledPointCloud(raw_data={"points": [{"pos": 1.0}]})


def test_unmodeled_valid_list_of_structs_is_kept_unchanged():
    raw_data = {"points": [{"pos": {"x": 1.0}}, {"pos": {"x": 2.0}}]}
    assert UnmodeledPointCloud(raw_data=raw_data).raw_data == raw_data


def test_diff_rejects_scalar_with_wrong_type_in_nested_struct():
    errors = _diff_against_struct({"pos": {"x": "1.0"}}, _POINT)
    assert errors == ["field 'pos.x' expected a value of type 'double', got str"]


def test_diff_reports_each_field_with_its_own_path():
    schema = pa.struct([pa.field("a", pa.float64()), pa.field("b", pa.float64())])
    errors = _diff_against_struct({"a": "bad", "b": "bad"}, schema)
    assert errors == [
        "field 'a' expected a value of type 'double', got str",
        "field 'b' expected a value of type 'double', got str",
    ]


def test_diff_rejects_scalar_list_with_wrong_element_types():
    point = pa.struct(
        [
            pa.field("pos", pa.struct([pa.field("x", pa.float64())])),
            pa.field("covariance", pa.list_(pa.float64())),
        ]
    )
    schema = pa.struct([pa.field("points", pa.list_(point))])
    payload = {"points": [{"pos": {"x": 1.0}, "covariance": ["0.1"]}]}
    errors = _diff_against_struct(payload, schema)
    assert errors == [
        "field 'points[0].covariance[0]' expected a value of type 'double', got str"
    ]


def test_diff_reports_non_list_value_for_a_scalar_list():
    schema = pa.struct([pa.field("values", pa.list_(pa.float64()))])
    errors = _diff_against_struct({"values": 1.0}, schema)
    assert errors == ["field 'values' expected a list of 'double', got float"]


def test_diff_accepts_scalars_pyarrow_converts():
    schema = pa.struct(
        [
            pa.field("ratio", pa.float32()),
            pa.field("count", pa.int64()),
            pa.field("name", pa.string()),
            pa.field("stamp", pa.timestamp("ns")),
        ]
    )
    # An int for a float field and an int for a timestamp are converted by pyarrow.
    payload = {"ratio": 1, "count": 2, "name": "imu", "stamp": 123}
    assert _diff_against_struct(payload, schema) == []


def test_unmodeled_scalar_with_wrong_type_raises_with_path():
    with pytest.raises(
        pydantic.ValidationError,
        match=r"field 'acceleration\.x' expected a value of type 'float', got str",
    ):
        UnmodeledAcceleration(raw_data={"acceleration": {"x": "fast"}})


def test_diff_accepts_a_tuple_and_rejects_a_set_for_a_list():
    assert (
        _diff_against_struct({"points": ({"pos": {"x": 1.0}},)}, _POINTS_SCHEMA) == []
    )
    errors = _diff_against_struct({"points": {1.0}}, _POINTS_SCHEMA)
    assert len(errors) == 1
    assert errors[0].endswith("got set")
