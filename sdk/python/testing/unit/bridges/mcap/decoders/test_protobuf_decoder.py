import math
from typing import Optional

import pyarrow as pa
import pytest
from google.protobuf import (
    any_pb2,
    descriptor_pb2,
    descriptor_pool,
    empty_pb2,
    struct_pb2,
    timestamp_pb2,
    wrappers_pb2,
)
from google.protobuf.message_factory import GetMessageClass
from mcap.reader import DecodedMessageTuple
from mcap.records import Channel, Message, Schema
from mcap_protobuf.schema import build_file_descriptor_set

from mosaicolabs import Time
from mosaicolabs.bridges.mcap.decoders.protobuf.protobuf_decoder import (
    MCAPProtobufMsgDecoder,
)
from mosaicolabs.bridges.mcap.decoders.protobuf.rules_matcher import (
    _coerce_byte_field,
    _coerce_floating_point_field,
    _coerce_int64_field,
    _modify_duration_field,
    _modify_timestamp_field,
)
from mosaicolabs.bridges.protocols.mcap.converters.protobuf_converter import (
    ProtobufSchemaConverter,
)

from ...config import (
    IMU_PROTOBUF_CLS,
    IMU_PROTOBUF_MSGTYPE,
    MAGN_PROTOBUF_CLS,
    MAGN_PROTOBUF_MSGTYPE,
    VARIANT_PROTOBUF_CLS,
    VARIANT_PROTOBUF_MSGTYPE,
    make_imu_mcap,
    make_root_first_schema_def,
    make_variant_mcap,
)
from ...utils.generated.duration_pb2 import Entity, Scene
from ...utils.generated.well_known_types_pb2 import (
    BoolValueHolder,
    BytesValueHolder,
    DoubleValueHolder,
    EmptyHolder,
    FloatValueHolder,
    Int32ValueHolder,
    Int64ValueHolder,
    NullValueHolder,
    StringValueHolder,
    TimestampHolder,
    UInt32ValueHolder,
    UInt64ValueHolder,
)


def _decode(msg, msgtype: str, schema_def: Optional[bytes] = None) -> dict:
    """Runs `msg` through `MCAPProtobufMsgDecoder` exactly as `MCAPLoader.__iter__()` does:
    `register_schema()` once, then `decode()` per message. The schema is built from the
    class of `msg` unless `schema_def` is given."""
    schema = Schema(
        id=1,
        name=msgtype,
        encoding="protobuf",
        data=schema_def or build_file_descriptor_set(type(msg)).SerializeToString(),
    )
    channel = Channel(
        id=1, topic="t", message_encoding="protobuf", metadata={}, schema_id=1
    )
    message = Message(
        channel_id=1,
        log_time=0,
        publish_time=0,
        sequence=0,
        data=msg.SerializeToString(),
    )

    decoder = MCAPProtobufMsgDecoder()
    decoder.register_schema(schema)
    return decoder.decode(
        DecodedMessageTuple(
            schema=schema, channel=channel, message=message, decoded_message=msg
        )
    )


def _make_blobs_cls():
    """Builds, in memory, a `t.Blobs` message holding a `bytes` member of a `oneof` and a
    proto3 `optional bytes` field (backed by a synthetic oneof), so no `.proto` file needs to
    be compiled for it."""
    field_proto = descriptor_pb2.FieldDescriptorProto
    file_proto = descriptor_pb2.FileDescriptorProto(
        name="blobs_test.proto", package="t", syntax="proto3"
    )
    msg_proto = file_proto.message_type.add(name="Blobs")
    msg_proto.oneof_decl.add(name="payload")
    msg_proto.oneof_decl.add(name="_opt_blob")
    msg_proto.field.add(
        name="blob",
        number=1,
        type=field_proto.TYPE_BYTES,
        label=field_proto.LABEL_OPTIONAL,
        oneof_index=0,
    )
    msg_proto.field.add(
        name="text",
        number=2,
        type=field_proto.TYPE_STRING,
        label=field_proto.LABEL_OPTIONAL,
        oneof_index=0,
    )
    msg_proto.field.add(
        name="opt_blob",
        number=3,
        type=field_proto.TYPE_BYTES,
        label=field_proto.LABEL_OPTIONAL,
        oneof_index=1,
        proto3_optional=True,
    )

    pool = descriptor_pool.DescriptorPool()
    pool.Add(file_proto)
    return GetMessageClass(pool.FindMessageTypeByName("t.Blobs"))


BLOBS_MSGTYPE = "t.Blobs"
BLOBS_CLS = _make_blobs_cls()


def test_unset_singular_message_field_decodes_to_none():
    """Regression test: a singular (non-repeated) message field left unset on the wire has
    real presence, so `MessageToDict` omits it entirely; the decoder must still surface it as
    an explicit `None` rather than silently dropping the key."""
    msg = IMU_PROTOBUF_CLS(calibrated=True)

    result = _decode(msg, IMU_PROTOBUF_MSGTYPE)

    assert result["orientation"] is None
    assert result["angular_velocity"] is None
    assert result["linear_acceleration"] is None
    assert result["calibrated"] is True


def test_set_singular_message_field_decodes_to_dict():
    """A populated singular message field still decodes to its full nested dict."""
    msg = make_imu_mcap(Time(seconds=0, nanoseconds=0), "protobuf")

    result = _decode(msg, IMU_PROTOBUF_MSGTYPE)

    assert result["orientation"] == {"x": 0.0, "y": 1.0, "z": 0.0, "w": 1.0}


def test_oneof_absent_members():
    """For Oneof fields, exactly one member is set, the rest decode to `None`."""
    msg = make_variant_mcap(Time(seconds=0, nanoseconds=0), "protobuf")

    result = _decode(msg, VARIANT_PROTOBUF_MSGTYPE)

    members = {key: result[key] for key in ("text_value", "int_value", "bool_value")}
    assert sum(value is not None for value in members.values()) == 1


def test_unset_bytes_members_decode_to_none():
    """Regression test: an unset `bytes` member of a `oneof` (or an unset proto3 `optional
    bytes`) is omitted by `MessageToDict` and then filled with `None`; the base64 decoding of
    `bytes` fields must leave that `None` untouched instead of failing the whole message."""
    result = _decode(BLOBS_CLS(text="hi"), BLOBS_MSGTYPE)

    assert result["text"] == "hi"
    assert result["blob"] is None
    assert result["opt_blob"] is None


def test_set_bytes_members_decode_to_original_bytes():
    """Set `bytes` fields are base64-decoded back to their original value."""
    result = _decode(BLOBS_CLS(blob=b"\x00\x01", opt_blob=b"\xff"), BLOBS_MSGTYPE)

    assert result["blob"] == b"\x00\x01"
    assert result["opt_blob"] == b"\xff"
    assert result["text"] is None


@pytest.mark.parametrize(
    "callback",
    [
        _coerce_int64_field,
        _coerce_floating_point_field,
        _modify_timestamp_field,
        _modify_duration_field,
        _coerce_byte_field,
    ],
)
def test_transforming_callbacks_leave_none_untouched(callback):
    """A field already filled with `None` (e.g. an unset `oneof` member) has nothing to
    transform: every transforming callback must leave it as is, whatever the rules order."""
    data = {"k": None}

    callback(data, "k")

    assert data == {"k": None}


def test_any_field_keeps_original_bytes():
    """`google.protobuf.Any` is not unpacked: `value` stays the packed message's original wire
    bytes, exactly as they were serialized."""
    msg = make_variant_mcap(Time(seconds=0, nanoseconds=0), "protobuf")

    result = _decode(msg, VARIANT_PROTOBUF_MSGTYPE)

    assert result["details"] == {
        "type_url": msg.details.type_url,
        "value": msg.details.value,
    }


def test_any_field_with_unresolvable_type():
    """Regression test: the type packed into an Any is usually not part of the channel's schema
    (nor of the default descriptor pool), so decoding must never need to resolve it."""
    details = any_pb2.Any(
        type_url="type.googleapis.com/not.registered.Type", value=b"\x08\x01"
    )
    msg = VARIANT_PROTOBUF_CLS(int_value=1, details=details)

    result = _decode(msg, VARIANT_PROTOBUF_MSGTYPE)

    assert result["details"] == {"type_url": details.type_url, "value": details.value}


def test_any_round_trips_byte_identical():
    """Rebuilding the message from the decoded dict, as `UnmodeledAdapter.to_mcap()` does,
    serializes back to the original bytes, Any payload included."""
    msg = make_variant_mcap(Time(seconds=0, nanoseconds=0), "protobuf")

    result = _decode(msg, VARIANT_PROTOBUF_MSGTYPE)

    assert type(msg)(**result).SerializeToString() == msg.SerializeToString()


def test_undefined_list_is_empty():
    """Test that a protobuf field of type repeated when transformed into dict is
    an empty list rather than None, if NOT specified in protobuf"""

    single_reading = {
        "axis": "great_axis",
        "value": 2.0,
        "saturated": False,
    }

    msg = MAGN_PROTOBUF_CLS(readings=[single_reading])

    result = _decode(msg, MAGN_PROTOBUF_MSGTYPE)

    assert result["calibration_notes"] == []  # list
    assert result["readings"][0]["axis_value_covariance"] == []  # nested list


def test_rules_applied_to_nested_lists():
    """Checks that rules are applied also within nested lists (list of objects containing lists).
    In this test 2**53+1 is casted to a string when using MessageToDict and it is an element of a List
    nested within another List of AxisReading objects. If _coerce_int64_field would not be applied to 2**53+1
    it would result as a string in the assert"""

    single_reading = {
        "axis": "great_axis",
        "value": 2.0,
        "axis_value_covariance": [2**53, 2**53 + 1, 2**53 + 2],
    }

    msg = MAGN_PROTOBUF_CLS(readings=[single_reading])

    result = _decode(msg, MAGN_PROTOBUF_MSGTYPE)

    assert all(
        [
            type(cov) is int
            for reading in result["readings"]
            for cov in reading["axis_value_covariance"]
        ]
    )  # check that all elements have been casted to int from string


@pytest.mark.parametrize("value", [math.nan, math.inf, -math.inf])
def test_non_finite_floating_point_fields_decode_to_floats(value):
    """Regression test: protobuf's JSON mapping renders NaN and ±inf as the strings "NaN",
    "Infinity" and "-Infinity", which Arrow rejects in a float column and which aborted the
    ingestion of the whole file. The decoder must turn them back into floats in a `float`
    field, in a `double` field of a nested message, in a repeated field and in the elements
    of a repeated message."""
    msg = MAGN_PROTOBUF_CLS(
        temperature_celsius=value,
        magnetic_field={"x": value},
        magnetic_field_covariance=[value, 1.5],
        readings=[{"axis": "x", "value": value}],
    )

    result = _decode(msg, MAGN_PROTOBUF_MSGTYPE)

    decoded = [
        result["temperature_celsius"],
        result["magnetic_field"]["x"],
        *result["magnetic_field_covariance"],
        result["readings"][0]["value"],
    ]
    assert decoded == pytest.approx([value, value, value, 1.5, value], nan_ok=True)


SCENE_MSGTYPE = "mosaicolabs.testing.mcap.Scene"
SCENE_CLS = Scene
ENTITY_CLS = Entity


def test_duration_field_decodes_to_seconds_and_nanos():
    """`MessageToDict` renders a `Duration` as a string such as "1.500s", but its Arrow struct
    column expects `{"seconds", "nanos"}`: the decoder must convert it."""
    msg = SCENE_CLS(lifetime={"seconds": 1, "nanos": 500_000_000})

    result = _decode(msg, SCENE_MSGTYPE)

    assert result["lifetime"] == {"seconds": 1, "nanos": 500_000_000}


def test_negative_duration_keeps_sign():
    msg = SCENE_CLS(lifetime={"seconds": -1, "nanos": -500_000_000})

    result = _decode(msg, SCENE_MSGTYPE)

    assert result["lifetime"] == {"seconds": -1, "nanos": -500_000_000}


def test_unset_duration_decodes_to_none():
    result = _decode(SCENE_CLS(), SCENE_MSGTYPE)

    assert result["lifetime"] is None


def test_duration_in_repeated_nested_message():
    """Regression test: a `Duration` inside the elements of a repeated message (Foxglove's
    `SceneUpdate.entities[].lifetime`) is converted per element, unset ones stay `None`."""
    msg = SCENE_CLS(
        entities=[
            ENTITY_CLS(lifetime={"nanos": 200_000_000}),
            ENTITY_CLS(),
        ]
    )

    result = _decode(msg, SCENE_MSGTYPE)

    assert result["entities"][0]["lifetime"] == {"seconds": 0, "nanos": 200_000_000}
    assert result["entities"][1]["lifetime"] is None


def test_duration_in_oneof():
    set_result = _decode(SCENE_CLS(burst={"seconds": 2}), SCENE_MSGTYPE)
    unset_result = _decode(SCENE_CLS(label="x"), SCENE_MSGTYPE)

    assert set_result["burst"] == {"seconds": 2, "nanos": 0}
    assert unset_result["burst"] is None


def test_decoded_duration_message_builds_arrow_array():
    """The decoded dict must match the Arrow struct the schema converter derives, i.e. what
    the topic writer later feeds to pyarrow."""
    msg = SCENE_CLS(
        lifetime={"seconds": 1},
        entities=[ENTITY_CLS(lifetime={"nanos": 1})],
    )
    result = _decode(msg, SCENE_MSGTYPE)
    arrow_type = ProtobufSchemaConverter.convert_protobuf(
        build_file_descriptor_set(type(msg)).SerializeToString(), SCENE_MSGTYPE
    )

    array = pa.array([result], type=arrow_type)

    assert array.to_pylist()[0]["entities"][0]["lifetime"] == {"seconds": 0, "nanos": 1}


def _make_stamped_cls():
    """Builds, in memory, a `t.Stamped` message holding a `google.protobuf.Timestamp` field
    and a field of `custom.Timestamp`, a message of another package with the same short
    name, so no `.proto` file needs to be compiled for it."""
    field_proto = descriptor_pb2.FieldDescriptorProto
    timestamp_file = descriptor_pb2.FileDescriptorProto()
    timestamp_pb2.DESCRIPTOR.CopyToProto(timestamp_file)
    custom_file = descriptor_pb2.FileDescriptorProto(
        name="custom_timestamp_test.proto", package="custom", syntax="proto3"
    )
    custom_proto = custom_file.message_type.add(name="Timestamp")
    custom_proto.field.add(
        name="nanoseconds",
        number=1,
        type=field_proto.TYPE_UINT64,
        label=field_proto.LABEL_OPTIONAL,
    )
    custom_proto.field.add(
        name="clock",
        number=2,
        type=field_proto.TYPE_STRING,
        label=field_proto.LABEL_OPTIONAL,
    )
    file_proto = descriptor_pb2.FileDescriptorProto(
        name="stamped_test.proto",
        package="t",
        syntax="proto3",
        dependency=[timestamp_file.name, custom_file.name],
    )
    msg_proto = file_proto.message_type.add(name="Stamped")
    msg_proto.field.add(
        name="time",
        number=1,
        type=field_proto.TYPE_MESSAGE,
        type_name=".google.protobuf.Timestamp",
        label=field_proto.LABEL_OPTIONAL,
    )
    msg_proto.field.add(
        name="stamp",
        number=2,
        type=field_proto.TYPE_MESSAGE,
        type_name=".custom.Timestamp",
        label=field_proto.LABEL_OPTIONAL,
    )

    pool = descriptor_pool.DescriptorPool()
    for proto in (timestamp_file, custom_file, file_proto):
        pool.Add(proto)
    return GetMessageClass(pool.FindMessageTypeByName("t.Stamped"))


STAMPED_MSGTYPE = "t.Stamped"
STAMPED_CLS = _make_stamped_cls()


def test_google_timestamp_converted():
    """`MessageToDict` renders a `google.protobuf.Timestamp` as an RFC 3339 string, but its
    Arrow struct column expects `{"seconds", "nanos"}`: the decoder must convert it."""
    time = {"seconds": 1_700_000_000, "nanos": 500}

    result = _decode(STAMPED_CLS(time=time), STAMPED_MSGTYPE)

    assert result["time"] == time


def test_custom_timestamp_kept():
    """Regression test: a message named `Timestamp` outside the `google.protobuf` package is
    an ordinary message. It decodes to the dict of its own fields, each fixed by its own
    rules, here a `uint64` above 2**53 that the JSON mapping turns into a string."""
    stamp = {"nanoseconds": 1_700_000_000_123_456_789, "clock": "utc"}

    result = _decode(STAMPED_CLS(stamp=stamp), STAMPED_MSGTYPE)

    assert result["stamp"] == stamp


def test_root_first_schema():
    """A schema that lists a file before the ones it imports decodes like any other."""
    msg = STAMPED_CLS(time={"seconds": 1, "nanos": 2})

    result = _decode(msg, STAMPED_MSGTYPE, make_root_first_schema_def(STAMPED_CLS))

    assert result == _decode(msg, STAMPED_MSGTYPE)


def test_timestamps_build_arrow_array():
    """Both decoded timestamps match the Arrow structs the schema converter derives."""
    msg = STAMPED_CLS(
        time={"seconds": 1, "nanos": 2},
        stamp={"nanoseconds": 3, "clock": "utc"},
    )
    result = _decode(msg, STAMPED_MSGTYPE)
    arrow_type = ProtobufSchemaConverter.convert_protobuf(
        build_file_descriptor_set(type(msg)).SerializeToString(), STAMPED_MSGTYPE
    )

    array = pa.array([result], type=arrow_type)

    assert array.to_pylist() == [result]


WELL_KNOWN_TYPE_CASES = [
    (
        "Timestamp",
        TimestampHolder(data=timestamp_pb2.Timestamp(seconds=1_700_000_000, nanos=500)),
        {"seconds": 1_700_000_000, "nanos": 500},
    ),
    (
        "DoubleValue",
        DoubleValueHolder(data=wrappers_pb2.DoubleValue(value=1.5)),
        {"value": 1.5},
    ),
    (
        "FloatValue",
        FloatValueHolder(data=wrappers_pb2.FloatValue(value=1.5)),
        {"value": 1.5},
    ),
    (
        "Int64Value",
        Int64ValueHolder(data=wrappers_pb2.Int64Value(value=-(2**60))),
        {"value": -(2**60)},
    ),
    (
        "UInt64Value",
        UInt64ValueHolder(data=wrappers_pb2.UInt64Value(value=2**63)),
        {"value": 2**63},
    ),
    (
        "Int32Value",
        Int32ValueHolder(data=wrappers_pb2.Int32Value(value=-7)),
        {"value": -7},
    ),
    (
        "UInt32Value",
        UInt32ValueHolder(data=wrappers_pb2.UInt32Value(value=7)),
        {"value": 7},
    ),
    (
        "BoolValue",
        BoolValueHolder(data=wrappers_pb2.BoolValue(value=True)),
        {"value": True},
    ),
    (
        "StringValue",
        StringValueHolder(data=wrappers_pb2.StringValue(value="imu_link")),
        {"value": "imu_link"},
    ),
    (
        "BytesValue",
        BytesValueHolder(data=wrappers_pb2.BytesValue(value=b"\x00\xff")),
        {"value": b"\x00\xff"},
    ),
    ("NullValue", NullValueHolder(data=struct_pb2.NULL_VALUE), 0),
    ("Empty", EmptyHolder(data=empty_pb2.Empty()), {}),
]


@pytest.mark.parametrize(
    ("msg", "expected"),
    [pytest.param(msg, data, id=name) for name, msg, data in WELL_KNOWN_TYPE_CASES],
)
def test_well_known_type_builds_arrow_array(msg, expected):
    """A message holding a `google.protobuf` well-known type decodes to a dict that fits the
    Arrow struct the schema converter derives, i.e. what the topic writer later feeds to
    pyarrow, with the value kept in its protobuf field shape."""
    msgtype = msg.DESCRIPTOR.full_name
    result = _decode(msg, msgtype)
    arrow_type = ProtobufSchemaConverter.convert_protobuf(
        build_file_descriptor_set(type(msg)).SerializeToString(), msgtype
    )

    array = pa.array([result], type=arrow_type)

    assert array.to_pylist()[0] == {"data": expected}


@pytest.mark.parametrize(
    "msg", [pytest.param(msg, id=name) for name, msg, _ in WELL_KNOWN_TYPE_CASES]
)
def test_well_known_type_round_trips_byte_identical(msg):
    """Rebuilding a message holding a `google.protobuf` well-known type from its decoded dict,
    as `UnmodeledAdapter.to_mcap()` does, serializes back to the original bytes."""
    result = _decode(msg, msg.DESCRIPTOR.full_name)

    assert type(msg)(**result).SerializeToString() == msg.SerializeToString()


WRAPPER_CHANNEL_CASES = [
    ("DoubleValue", wrappers_pb2.DoubleValue(value=1.5), {"value": 1.5}),
    ("FloatValue", wrappers_pb2.FloatValue(value=1.5), {"value": 1.5}),
    ("Int64Value", wrappers_pb2.Int64Value(value=-(2**60)), {"value": -(2**60)}),
    ("UInt64Value", wrappers_pb2.UInt64Value(value=2**63), {"value": 2**63}),
    ("Int32Value", wrappers_pb2.Int32Value(value=-7), {"value": -7}),
    ("UInt32Value", wrappers_pb2.UInt32Value(value=7), {"value": 7}),
    ("BoolValue", wrappers_pb2.BoolValue(value=True), {"value": True}),
    ("StringValue", wrappers_pb2.StringValue(value="imu_link"), {"value": "imu_link"}),
    ("BytesValue", wrappers_pb2.BytesValue(value=b"\x00\xff"), {"value": b"\x00\xff"}),
]


@pytest.mark.parametrize(
    ("msg", "expected"),
    [pytest.param(msg, data, id=name) for name, msg, data in WRAPPER_CHANNEL_CASES],
)
def test_wrapper_type_channel_builds_arrow_array(msg, expected):
    """A channel whose message type is itself a wrapper type, such as
    `google.protobuf.DoubleValue`, decodes to a dict that fits the Arrow struct the schema
    converter derives, with the scalar kept under `value`."""
    msgtype = msg.DESCRIPTOR.full_name
    result = _decode(msg, msgtype)
    arrow_type = ProtobufSchemaConverter.convert_protobuf(
        build_file_descriptor_set(type(msg)).SerializeToString(), msgtype
    )

    array = pa.array([result], type=arrow_type)

    assert array.to_pylist()[0] == expected


@pytest.mark.parametrize(
    "msg", [pytest.param(msg, id=name) for name, msg, _ in WRAPPER_CHANNEL_CASES]
)
def test_wrapper_type_channel_round_trips_byte_identical(msg):
    """Rebuilding a message of a channel whose type is itself a wrapper type from its decoded
    dict, as `UnmodeledAdapter.to_mcap()` does, serializes back to the original bytes."""
    result = _decode(msg, msg.DESCRIPTOR.full_name)

    assert type(msg)(**result).SerializeToString() == msg.SerializeToString()
