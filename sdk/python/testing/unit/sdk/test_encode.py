import array
import decimal
import enum
import fractions
import random
import warnings
from collections import OrderedDict
from dataclasses import dataclass
from types import SimpleNamespace
from typing import (
    Any,
    Callable,
    Dict,
    List,
    Optional,
    Set,
    Tuple,
    Type,
    Union,
    cast,
)
from unittest.mock import patch

import numpy as np
import pyarrow as pa
import pytest
from pydantic import (
    ConfigDict,
    Field,
    RootModel,
    SerializeAsAny,
    computed_field,
    field_serializer,
    model_serializer,
)
from typing_extensions import TypeAliasType

import mosaicolabs as m
import mosaicolabs.bridges.ros.data_ontology  # noqa: F401
from mosaicolabs import Serializable, Unmodeled, _core
from mosaicolabs.handlers.internal.schema import encodes_by_fields, wire_schema
from mosaicolabs.models.core.base_model import BaseModel
from mosaicolabs.models.core.helpers import resolve_ontology_class
from testing.sdk_data import random_objects, random_value

LEAVES = [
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
    pa.binary(),
]


class Level(enum.IntEnum):
    LOW = 1


class Color(enum.Enum):
    RED = 1


class EncodePart(BaseModel):
    a: float
    tags: Optional[List[str]] = None


class EncodeWhole(Serializable):
    part: EncodePart
    parts: List[EncodePart] = []
    label: Optional[str] = None


@dataclass
class EncodeLike:
    a: float
    tags: Optional[List[str]] = None


class RefusedPart(BaseModel):
    a: float


class RefusedPoly(BaseModel):
    model_config = ConfigDict(polymorphic_serialization=True)
    a: float


class RefusedLoose(BaseModel):
    model_config = ConfigDict(extra="allow")
    a: float


class RefusedDumped(BaseModel):
    a: float

    @model_serializer
    def _dump(self) -> Dict[str, Any]:
        return {"a": self.a}


class RefusedRoot(RootModel[float]):
    pass


class RefusedNode(BaseModel):
    v: float
    child: Optional["RefusedNode"] = None


RefusedAlias = TypeAliasType("RefusedAlias", Optional["RefusedAlias"])  # pyright: ignore[reportGeneralTypeIssues]

PART = pa.struct([pa.field("a", pa.float64())])


class Stop:
    def __len__(self) -> int:
        return 2

    def __getitem__(self, i: int) -> int:
        raise KeyboardInterrupt


class StopIndex:
    def __index__(self) -> int:
        raise KeyboardInterrupt


def random_field(rng: random.Random, name: str, depth: int) -> pa.Field:
    r = rng.random()
    if depth > 2 or r < 0.55:
        t = rng.choice(LEAVES)
    elif r < 0.75:
        t = pa.struct(
            [random_field(rng, f"f{i}", depth + 1) for i in range(rng.randint(1, 4))]
        )
    elif r < 0.9:
        t = pa.list_(random_field(rng, "item", depth + 1))
    else:
        t = pa.list_(random_field(rng, "item", depth + 1), rng.randint(0, 3))
    return pa.field(name, t, rng.random() < 0.7)


def encode(schema: pa.Schema, rows: List[Any]) -> pa.RecordBatch:
    batch = pa.record_batch(_core.encode_rows(schema, list(range(len(rows))), rows))
    batch.validate(full=True)
    return batch


def today(schema: pa.Schema, rows: List[Dict[str, Any]]) -> pa.RecordBatch:
    return pa.RecordBatch.from_pylist(
        [{**row, "timestamp_ns": i} for i, row in enumerate(rows)], schema=schema
    )


def same(schema: pa.Schema, rows: List[Dict[str, Any]]) -> bool:
    expected, got = today(schema, rows), encode(schema, rows)
    return got.schema.equals(expected.schema) and got.equals(expected)


def column(t: pa.DataType, nullable: bool) -> pa.Schema:
    return pa.schema(
        [pa.field("timestamp_ns", pa.int64(), False), pa.field("v", t, nullable)]
    )


def outcome(convert: Any, schema: pa.Schema, row: Dict[str, Any]) -> Any:
    try:
        batch = convert(schema, [row])
    except Exception:
        return "error"
    if not schema.field("v").nullable and batch.column(1).null_count:
        return "error"
    return batch.column(1).to_pylist()


def test_all_classes() -> None:
    rng = random.Random(3)
    checked = 0
    for tag in sorted(Serializable._list_registered()):
        cls = Serializable._get_class_type(tag)
        assert cls is not None
        if issubclass(cls, Unmodeled) or not cls.__module__.startswith("mosaicolabs."):
            continue
        objects = random_objects(cls, 40, rng)
        assert len(objects) >= 10, tag
        assert same(wire_schema(cls), [o._encode() for o in objects]), tag
        checked += 1
    assert checked == 59


def test_model_rows() -> None:
    rng = random.Random(4)
    checked = 0
    for tag in sorted(Serializable._list_registered()):
        cls = Serializable._get_class_type(tag)
        assert cls is not None
        if issubclass(cls, Unmodeled) or not cls.__module__.startswith("mosaicolabs."):
            continue
        schema = wire_schema(cls)
        assert encodes_by_fields(cls, schema), tag
        objects = random_objects(cls, 40, rng)
        dumped = encode(schema, [o._encode() for o in objects])
        with patch.object(cls, "_encode", side_effect=AssertionError(tag)):
            direct = encode(schema, objects)
        assert direct.equals(dumped), tag
        checked += 1
    assert checked == 59


def ontology(name: str, fields: Dict[str, Any], **body: Any) -> Type[Serializable]:
    namespace = {"__annotations__": fields, "__module__": __name__, **body}
    return type(
        name,
        (Serializable,),
        namespace,
        skip_schema_generation=True,
        skip_query_proxy_ingestion=True,
    )


def payload(*fields: pa.Field) -> pa.Schema:
    return pa.schema([pa.field("timestamp_ns", pa.int64(), False), *fields])


def test_fields_refused() -> None:
    x = pa.field("x", pa.float64())
    leaf = pa.struct([pa.field("v", pa.float64())])
    node = pa.struct([pa.field("v", pa.float64()), pa.field("child", leaf)])
    halved = field_serializer("x")(lambda self, v: v / 2)
    cases = [
        (ontology("RefusedAliasField", {"x": float}, x=Field(alias="y")), [x]),
        (ontology("RefusedExcluded", {"x": float}, x=Field(exclude=True)), [x]),
        (ontology("RefusedHalved", {"x": float}, _halved=halved), [x]),
        (
            ontology(
                "RefusedComputed",
                {"x": float},
                y=computed_field(return_type=float)(property(lambda self: 1.0)),
            ),
            [x],
        ),
        (
            ontology(
                "RefusedExtra", {"x": float}, model_config=ConfigDict(extra="allow")
            ),
            [x],
        ),
        (ontology("RefusedLooseField", {"p": RefusedLoose}), [pa.field("p", PART)]),
        (
            ontology("RefusedDumpedItems", {"ps": List[RefusedDumped]}),
            [pa.field("ps", pa.list_(PART))],
        ),
        (
            ontology("RefusedRootField", {"r": RefusedRoot}),
            [pa.field("r", pa.float64())],
        ),
        (ontology("RefusedUnion", {"u": Union[int, str]}), [pa.field("u", pa.int64())]),
        (
            ontology("RefusedTuple", {"t": Tuple[float, float]}),
            [pa.field("t", pa.list_(pa.float64()))],
        ),
        (ontology("RefusedAny", {"a": Any}), [pa.field("a", pa.float64())]),
        (
            ontology("RefusedSet", {"s": Set[int]}),
            [pa.field("s", pa.list_(pa.int64()))],
        ),
        (ontology("RefusedPolyField", {"p": RefusedPoly}), [pa.field("p", PART)]),
        (
            ontology("RefusedAsAny", {"p": SerializeAsAny[RefusedPart]}),
            [pa.field("p", PART)],
        ),
        (ontology("RefusedOutside", {"x": float, "y": float}), [x]),
        (ontology("RefusedMissing", {"x": float}), [x, pa.field("z", pa.float64())]),
        (ontology("RefusedTree", {"n": RefusedNode}), [pa.field("n", node)]),
        (
            ontology("RefusedLoop", {"x": Optional[RefusedAlias]}, x=None),
            [pa.field("x", pa.int64())],
        ),
    ]
    plain = ontology("RefusedNone", {"p": RefusedPart, "xs": List[float]})
    assert encodes_by_fields(
        plain, payload(pa.field("p", PART), pa.field("xs", pa.list_(pa.float64())))
    )
    for cls, fields in cases:
        assert not encodes_by_fields(cls, payload(*fields)), cls.__name__


def attempt(row: Any) -> Any:
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            return encode(wire_schema(EncodeWhole), [row]).to_pylist()
    except m.InvalidArgumentError as e:
        return str(e)


def test_unvalidated_models() -> None:
    part, whole = EncodePart.model_construct, EncodeWhole.model_construct
    cases = [
        whole(parts=[]),
        whole(part={"a": 1.0}, parts=(part(a=2.0, tags=("x",)),)),
        whole(part=part(a="x"), parts=[]),
        whole(part=part(a=1.0, tags=[None]), parts=[]),
        whole(part=part(a=1.0), parts=[part()]),
        whole(part=part(a=1.0), parts=[], label=b"\xff"),
        whole(part=part(a=3), parts=[]),
        whole(part=SimpleNamespace(a=2.0, tags=None), parts=[]),
        whole(part=EncodeLike(a=2.5), parts=[]),
        whole(part=OrderedDict(a=3.0), parts=[]),
        whole(part=part(a=1.0), parts=(part(a=2.0),)),
        whole(part=part(a=1.0, tags=np.array(["x"])), parts=[]),
    ]
    for obj in cases:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            dumped = obj._encode()
        assert attempt(obj) == attempt(dumped)
    assert "got EncodePart" in attempt({"part": EncodePart(a=1.0)})


def test_random_unmodeled() -> None:
    rng = random.Random(5)
    for k in range(100):
        struct = pa.struct(
            [random_field(rng, f"c{i}", 0) for i in range(rng.randint(1, 6))]
        )
        cls = cast(
            Type[Unmodeled],
            resolve_ontology_class(ontology_tag=f"TestEncode{k}", schema=struct),
        )
        rows = [{f.name: random_value(rng, f, 0.3) for f in struct} for _ in range(12)]
        assert same(wire_schema(cls), [cls(raw_data=row)._encode() for row in rows]), (
            struct
        )


def test_conversions() -> None:
    pair = pa.struct([pa.field("a", pa.int64()), pa.field("b", pa.string())])
    cases = [
        (
            pa.int64(),
            [
                True,
                1.5,
                -1.5,
                np.float64(2.0),
                float("nan"),
                np.int32(3),
                Level.LOW,
                Color.RED,
                decimal.Decimal(2),
                "5",
                2**63,
            ],
        ),
        (
            pa.int64(),
            [
                memoryview(b"12"),
                array.array("B", b"12"),
                np.array(3),
                np.array(3.5),
                np.array([3]),
                fractions.Fraction(7, 2),
            ],
        ),
        (
            pa.int64(),
            [
                np.str_("1"),
                np.bytes_(b"1"),
                np.datetime64(1, "s"),
                np.timedelta64(1, "s"),
                np.void(b"1"),
                np.float16(1.5),
            ],
        ),
        (pa.int8(), [127, 128, -129]),
        (pa.uint8(), [-1, 255, 256]),
        (pa.uint64(), [2**64 - 1, 2**64]),
        (
            pa.float64(),
            [3, True, np.float32(1.5), "1.5", decimal.Decimal("1.5"), 10**400],
        ),
        (pa.float32(), [1e40, np.float64(1.25)]),
        (
            pa.float16(),
            [
                1.5,
                1e5,
                0.1,
                2**53,
                2**53 + 1,
                -(2**53) - 1,
                np.int64(2**60),
                70000,
                2049,
                -(2**63),
            ],
        ),
        (pa.bool_(), [True, 1, 1.0, np.bool_(False)]),
        (
            pa.string(),
            [
                "é",
                b"ab",
                b"\xff",
                bytearray(b"ab"),
                bytearray(b"\xff"),
                np.str_("x"),
                1,
            ],
        ),
        (
            pa.binary(),
            [
                b"ab",
                "é",
                bytearray(b"ab"),
                memoryview(b"ab"),
                np.array([1, 2], dtype=np.uint8),
                1,
            ],
        ),
        (
            pa.list_(pa.int64()),
            [
                (1, 2),
                {1},
                frozenset([1]),
                range(2),
                np.array([1, 2]),
                b"ab",
                {"a": 1},
                iter([1]),
                1,
                [None],
            ],
        ),
        (pa.list_(pa.string()), ["ab"]),
        (pa.list_(pa.float64(), 3), [[1.0, 2.0], (1, 2, 3), [1.0, None, 3.0]]),
        (
            pair,
            [
                {"a": 1, "b": "x", "c": 9},
                {},
                (1, "x"),
                (1,),
                [1, "x"],
                {b"a": 1, b"b": "x"},
                {1: 2},
            ],
        ),
        (
            pair,
            [
                [("a", 1), ("b", "x")],
                [("b", "x"), ("a", 1)],
                [("a", 1)],
                [("a", 1), ("b", "x"), ("c", 2)],
                [("a", 1), ("c", 2)],
            ],
        ),
        (
            pair,
            [
                [["a", 1]],
                [(b"a", 1), (b"b", "x")],
                [],
                range(0),
                "",
                "ab",
                [(1, 2)],
                [("a", 1, 2)],
                [(1, 2), ("a", 5)],
            ],
        ),
        (pa.list_(pair), [[[("a", 1), ("b", "x")], [("a", 2)]], [(1, "x"), (2, "y")]]),
    ]
    for t, values in cases:
        for nullable in (True, False):
            schema = column(t, nullable)
            for v in values:
                row = {"v": v}
                assert outcome(encode, schema, row) == outcome(today, schema, row), (
                    t,
                    nullable,
                    v,
                )


def test_numpy_arrays() -> None:
    cases = [
        (
            pa.list_(pa.float64()),
            [
                np.arange(50, dtype=np.float64),
                np.arange(50, dtype=np.float32),
                np.arange(50),
                np.arange(80.0)[::2],
                np.zeros((2, 2)),
                np.zeros(()),
                np.ma.array([1.0, 2.0], mask=[False, True]),
                np.array([True, False]),
                np.array([2**53 + 1]),
                np.ma.array([1, 2], mask=[False, True]),
            ],
        ),
        (
            pa.list_(pa.bool_()),
            [
                np.array([True, False] * 20),
                np.ma.array([True, False], mask=[False, True]),
                np.array([1, 0]),
            ],
        ),
        (
            pa.list_(pa.float16()),
            [
                np.arange(40, dtype=np.float16),
                np.ma.array([1.5, 2.5], mask=[False, True], dtype=np.float16),
                np.ma.array([1.5, 2.5], mask=[False, True]),
            ],
        ),
        (
            pa.list_(pa.float16(), 4),
            [np.zeros((2, 2), dtype=np.float16), np.zeros((2, 2), dtype=np.bool_)],
        ),
        (
            pa.list_(pa.uint8()),
            [
                np.arange(200, dtype=np.uint8),
                np.arange(3, dtype=np.int64),
                np.array([300]),
            ],
        ),
        (
            pa.list_(pa.int16()),
            [np.arange(40, dtype=np.int16), np.arange(40, dtype=np.int32) * 1000],
        ),
        (
            pa.list_(pa.float64(), 4),
            [
                np.array([[1.0, 2.0], [3.0, 4.0]]).T,
                np.zeros((2, 2), dtype=np.int64),
                np.zeros(3),
            ],
        ),
        (pa.list_(pa.list_(pa.float64(), 3)), [np.zeros((3, 3))]),
        (pa.list_(pa.string()), [np.array(["a", "b"])]),
    ]
    for t, values in cases:
        schema = column(t, True)
        for v in values:
            row = {"v": v}
            assert outcome(encode, schema, row) == outcome(today, schema, row), (t, v)


def test_long_lists() -> None:
    values = {
        pa.float64(): [0.5, 3, True, np.float32(1.5), "x", 2**53 + 1],
        pa.float32(): [0.5, 1e40, 2**24 + 1],
        pa.int64(): [7, 1.5, np.int32(3), True, "5", 2**63],
        pa.int8(): [7, 128],
        pa.uint16(): [7, -1, 65536],
        pa.bool_(): [True, 1, np.bool_(False)],
        pa.string(): ["é", b"ab", b"\xff", 1],
        pa.binary(): [b"ab", "é", bytearray(b"ab"), 1],
    }
    for t, items in values.items():
        for wrapper in (list, tuple):
            for v in items:
                for size in (40, None):
                    schema = column(pa.list_(t, size) if size else pa.list_(t), True)
                    row = {"v": wrapper([items[0]] * 39 + [v])}
                    assert outcome(encode, schema, row) == outcome(
                        today, schema, row
                    ), (t, wrapper, v, size)
            schema = column(pa.list_(pa.field("item", t, True)), True)
            row = {"v": wrapper([items[0]] * 39 + [None])}
            assert outcome(encode, schema, row) == outcome(today, schema, row), (
                t,
                wrapper,
            )


def test_encode_errors() -> None:
    schema = pa.schema(
        [
            pa.field("timestamp_ns", pa.int64(), False),
            pa.field("pose", pa.struct([pa.field("x", pa.float64(), False)])),
            pa.field("label", pa.string(), False),
            pa.field("ticks", pa.list_(pa.field("item", pa.int64(), False))),
            pa.field("fixed", pa.list_(pa.float64(), 2)),
            pa.field("small", pa.int8()),
            pa.field("bytes", pa.list_(pa.field("item", pa.int8(), False))),
        ]
    )
    cases = [
        ({}, "field 'label' is required"),
        ({"label": "a", "pose": {"x": None}}, "field 'pose.x' is required"),
        ({"label": "a", "ticks": [1, None]}, "field 'ticks' has a null item"),
        ({"label": "a", "fixed": [1.0]}, "field 'fixed': expected 2 values, got 1"),
        ({"label": 5}, "field 'label': expected a string, got int"),
        ({"label": "a", "small": 300}, "field 'small': value 300 does not fit int8"),
        ({"label": "a", "pose": 1.0}, "field 'pose': expected a dict, got float"),
        (
            {"label": "a", "pose": [1.0]},
            "field 'pose': expected a (name, value) pair, got float",
        ),
        (
            {"label": "a", "pose": [("y", 1.0)]},
            "field 'pose': expected the name 'x', got 'y'",
        ),
        ({"label": "a", "bytes": [1] * 40 + [None]}, "field 'bytes' has a null item"),
        (
            {"label": "a", "bytes": [1] * 40 + [300]},
            "field 'bytes': value 300 does not fit int8",
        ),
        (
            {"label": "a", "bytes": [1] * 40 + ["x"]},
            "field 'bytes': expected an integer, got str",
        ),
        (
            {"label": "a", "fixed": np.zeros(3)},
            "field 'fixed': expected 2 values, got 3",
        ),
        (
            {"label": "a", "ticks": np.zeros((2, 2), dtype=np.int64)},
            "field 'ticks': expected a 1-dimensional array, got 2 dimensions",
        ),
    ]
    for row, message in cases:
        with pytest.raises(m.InvalidArgumentError) as error:
            encode(schema, [row])
        assert str(error.value) == message


def test_struct_mismatch_in_list_item_named() -> None:
    point = pa.struct([pa.field("pos", pa.struct([pa.field("x", pa.float64())]))])
    schema = pa.schema(
        [
            pa.field("timestamp_ns", pa.int64(), False),
            pa.field("points", pa.list_(point)),
        ]
    )
    for points in ([{"pos": 1.0}], [{"pos": {"x": 1.0}}, {"pos": 2.0}]):
        with pytest.raises(m.InvalidArgumentError) as error:
            encode(schema, [{"points": points}])
        assert str(error.value) == "field 'points.pos': expected a dict, got float"


def test_byte_swapped() -> None:
    types = {
        ">f8": pa.float64(),
        ">f4": pa.float32(),
        ">f2": pa.float16(),
        ">i8": pa.int64(),
        ">i4": pa.int32(),
        ">i2": pa.int16(),
        ">u2": pa.uint16(),
    }
    for dtype, t in types.items():
        swapped = np.arange(40).astype(dtype)
        native = swapped.astype(swapped.dtype.newbyteorder("="))
        for list_type, shape in [
            (pa.list_(t), (40,)),
            (pa.list_(t, 40), (40,)),
            (pa.list_(t, 40), (4, 10)),
        ]:
            schema = column(list_type, True)
            got = outcome(encode, schema, {"v": swapped.reshape(shape)})
            assert got == outcome(
                today, schema, {"v": native.reshape(shape).ravel()}
            ), (dtype, list_type, shape)


def test_zero_sizes() -> None:
    cases = [
        (pa.list_(pa.int64(), 0), [[], (), np.zeros(0), None, [1]]),
        (pa.struct([]), [{}, {"a": 1}, (), [], None, (1,)]),
    ]
    for t, values in cases:
        for nullable in (True, False):
            schema = column(t, nullable)
            for v in values:
                row = {"v": v}
                assert outcome(encode, schema, row) == outcome(today, schema, row), (
                    t,
                    nullable,
                    v,
                )
            assert same(schema, [{"v": values[0]}] * 3)
        assert same(column(t, True), [{"v": values[0]}, {"v": None}, {"v": values[0]}])


def test_struct_forms() -> None:
    pair = pa.struct([pa.field("a", pa.int64()), pa.field("b", pa.string())])
    rows = [
        {"v": [{"a": 1, "b": "x"}, (2, "y"), [("a", 3)]]},
        {"v": [{"a": 4, b"b": "z"}]},
    ]
    batch = encode(column(pa.list_(pair), True), rows)
    assert batch.column(1).to_pylist() == [
        [{"a": 1, "b": "x"}, {"a": 2, "b": "y"}, {"a": 3, "b": None}],
        [{"a": 4, "b": "z"}],
    ]


def test_interrupt_raised() -> None:
    for t, v in [
        (pa.list_(pa.int64()), Stop()),
        (pa.int64(), StopIndex()),
        (pa.list_(pa.int64()), [1] * 40 + [StopIndex()]),
    ]:
        with pytest.raises(KeyboardInterrupt):
            encode(column(t, True), [{"v": v}])


def test_unsupported_types() -> None:
    schema = pa.schema(
        [
            pa.field("timestamp_ns", pa.int64(), False),
            pa.field("tags", pa.map_(pa.string(), pa.int64())),
        ]
    )
    with pytest.raises(m.InvalidArgumentError, match="do not support"):
        encode(schema, [{"tags": {"a": 1}}])


class InterruptedExport:
    def __arrow_c_array__(
        self, requested_schema: object = None
    ) -> Tuple[object, object]:
        raise KeyboardInterrupt


def test_interrupt_import() -> None:
    with pytest.raises(KeyboardInterrupt):
        _core.decode_png_batch(InterruptedExport())
    with pytest.raises(m.InvalidArgumentError, match="expected an Arrow record batch"):
        _core.decode_png_batch(object())


class Exported:
    def __init__(self, batch: pa.RecordBatch) -> None:
        self.pair = batch.__arrow_c_array__()

    def __arrow_c_schema__(self) -> object:
        return self.pair[0]

    def __arrow_c_array__(
        self, requested_schema: object = None
    ) -> Tuple[object, object]:
        return self.pair


@pytest.mark.parametrize(
    "read",
    [
        _core.decode_png_batch,
        _core.to_pylist,
        lambda batch: _core.encode_rows(batch, [], []),
    ],
    ids=["batch", "values", "schema"],
)
def test_consumed_schema(read: Callable[[object], object]) -> None:
    exported = Exported(pa.record_batch({"v": pa.array([1])}))
    pa.schema(exported)  # pyright: ignore[reportArgumentType]
    with pytest.raises(m.InvalidArgumentError, match="schema was already consumed"):
        read(exported)


def test_int_arguments() -> None:
    with pytest.raises(
        m.InvalidArgumentError, match="stride must be between 0 and 4294967295, not -1"
    ):
        m.encode_png(b"", 0, -1)
    with pytest.raises(m.InvalidArgumentError, match="'height' must be an int64"):
        m.encode_png(b"", 2**64, 0)
    with pytest.raises(
        m.InvalidArgumentError, match="'read_window_size' must be an int64"
    ):
        m.MosaicoClient.connect("127.0.0.1", 1, read_window_size=2**63)
    with pytest.raises(
        m.InvalidArgumentError, match="'max_streams_per_connection' must be an int64"
    ):
        m.MosaicoClient.connect("127.0.0.1", 1, max_streams_per_connection="8")  # pyright: ignore[reportArgumentType]
