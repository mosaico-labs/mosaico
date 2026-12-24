import datetime
import ipaddress
import logging
import mmap
import socket
import threading
from collections.abc import Callable
from pathlib import Path
from typing import Any, ClassVar, Dict, List, Optional, Tuple, Type, cast

import numpy as np
import pyarrow as pa
import pytest
from pydantic import ValidationError, field_serializer

import mosaicolabs as m
from mosaicolabs import (
    IMU,
    CompressedImage,
    GRPCCompression,
    GRPCCompressionAlgorithm,
    Header,
    Image,
    ImageFormat,
    Message,
    Quaternion,
    Serializable,
    Session,
    Time,
    Unmodeled,
    Vector3d,
)
from mosaicolabs.comm.mosaico_client import _compression, _notifications, _page_limit
from mosaicolabs.handlers import topic_reader, topic_writer
from mosaicolabs.handlers.helpers import _metadata_json
from mosaicolabs.handlers.internal import arrow
from mosaicolabs.handlers.internal.columns import columns
from mosaicolabs.handlers.internal.generic import spec_for
from mosaicolabs.handlers.internal.rows import validated
from mosaicolabs.handlers.internal.schema import (
    SPECS,
    OntologySpec,
    _type_problem,
    conform,
    fill,
    served_schema,
    wire_schema,
)
from mosaicolabs.handlers.sequence_handler import SequenceHandler
from mosaicolabs.handlers.sequence_reader import SequenceDataStreamer
from mosaicolabs.handlers.topic_writer import TopicWriter, _timestamps
from mosaicolabs.handlers.views import ImageView
from mosaicolabs.models.core.helpers import resolve_ontology_class


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def test_error_hierarchy() -> None:
    assert issubclass(m.ConnectError, ConnectionError)
    assert issubclass(m.InvalidArgumentError, ValueError)
    assert issubclass(m.StreamClosedError, ValueError)
    assert issubclass(m.SchemaError, ValueError)
    assert issubclass(m.PermissionDeniedError, PermissionError)
    assert not issubclass(m.UnauthenticatedError, m.PermissionDeniedError)
    assert issubclass(m.SequenceNotFoundError, m.NotFoundError)
    assert issubclass(m.TopicNotFoundError, m.NotFoundError)
    assert issubclass(m.TopicNotFoundError, ValueError)
    for error in (
        m.ConnectError,
        m.NotFoundError,
        m.SequenceNotFoundError,
        m.TopicNotFoundError,
        m.InvalidArgumentError,
        m.AlreadyExistsError,
        m.UnauthenticatedError,
        m.PermissionDeniedError,
        m.OntologyMismatchError,
        m.StateError,
        m.ServerError,
        m.StreamError,
        m.SchemaError,
        m.StreamClosedError,
    ):
        assert issubclass(error, m.MosaicoError)


def test_connect_errors() -> None:
    with pytest.raises(m.ConnectError):
        m.MosaicoClient.connect("127.0.0.1", free_port(), timeout=0.5)
    for host in ("", "http://localhost", "localhost/data", "localhost:6726"):
        with pytest.raises(m.InvalidArgumentError, match="^invalid host"):
            m.MosaicoClient.connect(host, 6726)
    with pytest.raises(m.InvalidArgumentError):
        m.MosaicoClient.connect("localhost", 0)
    with pytest.raises(m.InvalidArgumentError):
        m.MosaicoClient.connect("localhost", 6726, timeout=0)
    with pytest.raises(m.InvalidArgumentError):
        m.MosaicoClient.connect("localhost", 6726, compression="brotli")
    for size in (-1, 1024, (1 << 30) + 1, 1 << 40):
        with pytest.raises(m.InvalidArgumentError):
            m.MosaicoClient.connect("localhost", 6726, read_window_size=size)
    for streams in (-1, 0, 1 << 40):
        with pytest.raises(m.InvalidArgumentError):
            m.MosaicoClient.connect(
                "localhost", 6726, max_streams_per_connection=streams
            )


def test_connect_today_forms() -> None:
    port = free_port()
    forms: List[Tuple[Any, Any, Any]] = [
        ("127.0.0.1", str(port), False),
        (ipaddress.IPv4Address("127.0.0.1"), port, None),
        ("127.0.0.1", np.int64(port), 0),
    ]
    for host, value, tls in forms:
        with pytest.raises(m.ConnectError):
            m.MosaicoClient.connect(host, value, timeout=0.5, enable_tls=tls)
    for bad in (
        "x",
        "6726.0",
        " 6726",
        True,
        1.5,
        None,
        2**63,
        2**70,
        -(2**63) - 1,
        "99999999999999999999",
    ):
        with pytest.raises(m.InvalidArgumentError, match="port"):
            m.MosaicoClient.connect("127.0.0.1", cast(Any, bad))
    with pytest.raises(m.InvalidArgumentError, match="^timeout "):
        m.MosaicoClient.connect("127.0.0.1", port, timeout=1e-12)


def test_handler_cache_noops() -> None:
    client = m.MosaicoClient(cast(Any, object()))
    assert client.clear_sequence_handlers_cache() is None
    assert client.clear_topic_handlers_cache() is None


def test_stream_gzip_uncompressed(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.WARNING):
        assert _compression(GRPCCompressionAlgorithm.StreamGzip) is None
        assert (
            _compression(GRPCCompression(GRPCCompressionAlgorithm.StreamGzip)) is None
        )
    assert [record.levelno for record in caplog.records] == [
        logging.WARNING,
        logging.WARNING,
    ]
    assert all("StreamGzip" in record.getMessage() for record in caplog.records)


def test_sdk_logger_namespace() -> None:
    sdk = logging.getLogger("mosaicolabs")
    records: List[logging.LogRecord] = []
    handler = logging.Handler()
    handler.emit = records.append  # type: ignore[method-assign]
    sdk.addHandler(handler)
    try:
        _compression(GRPCCompressionAlgorithm.StreamGzip)
    finally:
        sdk.removeHandler(handler)
    assert [record.name for record in records] == ["mosaicolabs.comm.mosaico_client"]
    assert topic_writer.logger.name == "mosaicolabs.handlers.topic_writer"


def test_timestamps_not_converted() -> None:
    assert _timestamps([1, 2]).type == pa.int64()
    assert _timestamps(np.array([1, 2], np.int64)).to_pylist() == [1, 2]
    rejected = (
        np.array(["2026-01-01"], "datetime64[us]"),
        [1.5, 2.5],
        np.array([1.0]),
        np.array([1], np.int32),
        pa.array([1], pa.int32()),
        "not timestamps",
    )
    for value in rejected:
        with pytest.raises(m.InvalidArgumentError):
            _timestamps(value)


def test_view_types() -> None:
    assert _type_problem(pa.string(), pa.string_view(), "f", frozenset()) is None
    assert _type_problem(pa.binary(), pa.binary_view(), "f", frozenset()) is None
    assert _type_problem(pa.string(), pa.binary_view(), "f", frozenset()) is not None


def test_tls_cert_errors(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="does not exist"):
        m.MosaicoClient.connect(
            "localhost", free_port(), tls_cert_path=str(tmp_path / "missing.pem")
        )
    for path in ("", str(tmp_path)):
        with pytest.raises(m.InvalidArgumentError):
            m.MosaicoClient.connect("localhost", free_port(), tls_cert_path=path)


def test_from_env_options(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: List[Tuple[str, int, Dict[str, object]]] = []

    def fake(cls: type, host: str, port: int, **kwargs: object) -> None:
        calls.append((host, port, kwargs))

    monkeypatch.setattr(m.MosaicoClient, "connect", classmethod(fake))
    monkeypatch.delenv("MOSAICO_TLS_CERT_FILE", raising=False)
    monkeypatch.delenv("MOSAICO_API_KEY", raising=False)
    m.MosaicoClient.from_env("h", 1)
    monkeypatch.setenv("MOSAICO_TLS_CERT_FILE", "ca.pem")
    monkeypatch.setenv("MOSAICO_API_KEY", "key")
    m.MosaicoClient.from_env("h", 2, timeout=3)
    assert calls == [
        (
            "h",
            1,
            {"timeout": 5, "enable_tls": False, "tls_cert_path": None, "api_key": None},
        ),
        (
            "h",
            2,
            {
                "timeout": 3,
                "enable_tls": True,
                "tls_cert_path": "ca.pem",
                "api_key": "key",
            },
        ),
    ]


def test_from_env_errors(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("MOSAICO_TLS_CERT_FILE", str(tmp_path / "missing.pem"))
    with pytest.raises(FileNotFoundError, match="does not exist"):
        m.MosaicoClient.from_env("localhost", free_port())
    monkeypatch.setenv("MOSAICO_TLS_CERT_FILE", "")
    with pytest.raises(m.InvalidArgumentError):
        m.MosaicoClient.from_env("localhost", free_port())
    monkeypatch.delenv("MOSAICO_TLS_CERT_FILE")
    monkeypatch.setenv("MOSAICO_API_KEY", "bad key")
    with pytest.raises(m.InvalidArgumentError):
        m.MosaicoClient.from_env("localhost", free_port())


def test_tls_client_hello() -> None:
    received: List[bytes] = []
    with socket.socket() as server:
        server.bind(("127.0.0.1", 0))
        server.listen(4)
        server.settimeout(5)
        port = server.getsockname()[1]

        def accept() -> None:
            try:
                conn, _ = server.accept()
            except OSError:
                return
            with conn:
                conn.settimeout(3)
                try:
                    received.append(conn.recv(5))
                except OSError:
                    received.append(b"")

        thread = threading.Thread(target=accept, daemon=True)
        thread.start()
        with pytest.raises(m.ConnectError):
            m.MosaicoClient.connect("127.0.0.1", port, timeout=1, enable_tls=True)
        thread.join(5)
    assert received and received[0][:1] == b"\x16"


def test_empty_columns_types() -> None:
    served = served_schema(CompressedImage)
    assert served.field("data").type == pa.binary_view()
    assert served.field("format").type == pa.string_view()
    assert served.field("timestamp_ns").type == pa.int64()
    header = served.field("header").type
    assert isinstance(header, pa.StructType)
    assert header.field("frame_id").type == pa.string()
    expected = pa.schema([pa.field("a", pa.int64()), pa.field("s", pa.string())])
    assert (
        conform(expected, pa.schema([pa.field("a", pa.int64())])).field("s").type
        == pa.string_view()
    )


def test_png_layout() -> None:
    frame = (np.arange(30 * 40, dtype=np.uint32) % 251).astype(np.uint8).reshape(30, 40)
    image = Image.from_linear_pixels(
        frame, stride=40, height=30, width=40, encoding="mono8"
    )
    assert image.format is ImageFormat.PNG
    assert bytes(image.to_linear_pixels()) == frame.tobytes()
    assert (
        Image.from_linear_pixels(
            list(frame.tobytes()), 40, 30, 40, "mono8", format=ImageFormat.RAW
        ).data
        == frame.tobytes()
    )
    with pytest.raises(m.InvalidArgumentError):
        m.encode_png(frame, height=31, stride=40)
    with pytest.raises(m.InvalidArgumentError):
        Image.from_linear_pixels(frame, 40, 30, 40, "mono8", format=ImageFormat.JPEG)

    payload = pa.schema(list(Image.__msco_pyarrow_struct__))
    rows = [
        Image.from_linear_pixels(
            frame, 40, 30, 40, "mono8", format=ImageFormat.RAW
        ).model_dump()
        for _ in range(3)
    ]
    rows[1]["format"] = ImageFormat.JPEG
    rows[1]["data"] = b"jpeg"
    encoded = m.encode_png_batch(pa.RecordBatch.from_pylist(rows, schema=payload))
    assert encoded.column("format").to_pylist() == ["png", "jpeg", "png"]
    decoded = Image(**encoded.slice(2, 1).to_pylist()[0])
    assert bytes(decoded.to_linear_pixels()) == frame.tobytes()
    assert encoded.column("data")[1].as_py() == b"jpeg"


def test_png_copies_writable_buffer() -> None:
    frame = np.random.default_rng(5).integers(0, 255, (4000, 4000), dtype=np.uint8)
    original = frame.tobytes()
    start = threading.Event()

    def overwrite() -> None:
        start.wait()
        frame[:] = 255

    writer = threading.Thread(target=overwrite)
    writer.start()
    start.set()
    encoded = m.encode_png(frame, height=4000, stride=4000)
    writer.join()
    assert m.decode_png(encoded) == original


def test_png_strided_buffers() -> None:
    frame = (np.arange(30 * 40, dtype=np.uint32) % 251).astype(np.uint8).reshape(30, 40)
    for pixels in (frame[:, ::2], frame.T, np.asfortranarray(frame), frame[::3]):
        expected = bytes(pixels)
        height, stride = pixels.shape
        image = Image.from_linear_pixels(
            pixels, stride=stride, height=height, width=stride, encoding="mono8"
        )
        assert m.decode_png(image.data) == expected
        assert (
            m.decode_png(m.encode_png(pixels, height=height, stride=stride)) == expected
        )
        assert (
            Image.from_linear_pixels(
                pixels, stride, height, stride, "mono8", format=ImageFormat.RAW
            ).data
            == expected
        )
    encoded = m.encode_png(frame, height=30, stride=40)
    spread = np.zeros(2 * len(encoded), dtype=np.uint8)
    spread[::2] = np.frombuffer(encoded, dtype=np.uint8)
    assert m.decode_png(spread[::2]) == frame.tobytes()


def test_png_bad_buffers() -> None:
    released = memoryview(b"abcd")
    released.release()
    shared = mmap.mmap(-1, 16)
    shared.close()
    stamps = np.zeros(4, dtype="datetime64[ns]")
    for data in (released, shared, stamps):
        with pytest.raises(m.InvalidArgumentError, match="image data"):
            m.encode_png(cast(Any, data), 1, 4)
        with pytest.raises(m.InvalidArgumentError, match="image data"):
            m.decode_png(cast(Any, data))
        with pytest.raises(m.InvalidArgumentError, match="image data"):
            Image.from_linear_pixels(
                cast(Any, data), stride=4, height=1, width=4, encoding="mono8"
            )


def test_png_copies_readonly_views() -> None:
    frame = bytearray(
        np.random.default_rng(6).integers(0, 255, 4000 * 4000, dtype=np.uint8).tobytes()
    )
    original = bytes(frame)
    start = threading.Event()

    def overwrite() -> None:
        start.wait()
        frame[:] = b"\xff" * len(frame)

    writer = threading.Thread(target=overwrite)
    writer.start()
    start.set()
    encoded = m.encode_png(memoryview(frame).toreadonly(), height=4000, stride=4000)
    writer.join()
    assert m.decode_png(encoded) == original


def test_notification_times() -> None:
    utc = datetime.timezone.utc
    at = datetime.datetime(2026, 11, 29, 10, tzinfo=utc)
    base = int(at.timestamp()) * 10**9
    items = [
        ("seq", None, "error", "a", base + 500_000_999),
        ("seq", "/t", "error", "b", base),
    ]
    first, second = _notifications(items)
    assert first.created_datetime == datetime.datetime(
        2026, 11, 29, 10, 0, 0, 500000, tzinfo=utc
    )
    assert second.created_datetime == at
    assert (first.topic_name, second.topic_name) == (None, "/t")


class RowCore:
    generic = False

    def __init__(self) -> None:
        self.rows: List[pa.RecordBatch] = []

    def push_row(self, row: pa.RecordBatch) -> None:
        self.rows.append(row)


def test_push_row_path() -> None:
    tagged = cast(
        Type[Unmodeled],
        resolve_ontology_class(
            ontology_tag="TestRowTags",
            schema=pa.struct(
                [
                    pa.field("tags", pa.map_(pa.string(), pa.int64())),
                    pa.field("n", pa.int32()),
                ]
            ),
        ),
    )
    core = RowCore()
    writer = TopicWriter(core, tagged, wire_schema(tagged))  # pyright: ignore[reportArgumentType]
    writer.push(
        Message(timestamp_ns=1, data=tagged(raw_data={"tags": [("a", 1)], "n": 1}))
    )
    writer.push(Message(2, tagged(raw_data={"tags": [("b", 2)], "n": 2})))
    assert [row.schema for row in core.rows] == [wire_schema(tagged)] * 2
    assert [row.to_pylist() for row in core.rows] == [
        [{"timestamp_ns": 1, "tags": [("a", 1)], "n": 1}],
        [{"timestamp_ns": 2, "tags": [("b", 2)], "n": 2}],
    ]


class PushPlain(Serializable):
    x: float


class PushPlainChild(PushPlain):
    __ontology_tag__: ClassVar[Optional[str]] = "PushPlainChild"
    __registry_key__: ClassVar[Optional[str]] = None

    def _encode(self) -> Dict[str, Any]:
        return {"x": -self.x}


class PushHalved(Serializable):
    x: float

    @field_serializer("x")
    def _halved(self, value: float) -> float:
        return value / 2


class ValuesCore:
    generic = True

    def __init__(self, direct: bool = True) -> None:
        self.direct = direct
        self.rows: List[Any] = []

    def push_values(self, timestamp_ns: int, row: Any) -> bool:
        if not self.direct and not isinstance(row, dict):
            return False
        self.rows.append(row)
        return True


def test_push_by_fields() -> None:
    core = ValuesCore()
    plain = TopicWriter(core, PushPlain, wire_schema(PushPlain))  # pyright: ignore[reportArgumentType]
    halved = TopicWriter(core, PushHalved, wire_schema(PushHalved))  # pyright: ignore[reportArgumentType]
    first = PushPlain(x=1.0)
    plain.push(Message(1, first))
    plain.push(Message(2, PushPlainChild(x=2.0)))
    halved.push(Message(3, PushHalved(x=4.0)))
    assert core.rows[0] is first
    assert core.rows[1:] == [{"x": -2.0}, {"x": 2.0}]
    indirect = ValuesCore(direct=False)
    writer = TopicWriter(indirect, PushPlain, wire_schema(PushPlain))  # pyright: ignore[reportArgumentType]
    writer.push(Message(4, PushPlain(x=3.0)))
    assert indirect.rows == [{"x": 3.0}]


class PushViews(Serializable):
    name: str
    blob: bytes
    tags: List[str]


class BatchCore:
    generic = False

    def __init__(self) -> None:
        self.batches: List[pa.RecordBatch] = []

    def push_batch(self, batch: pa.RecordBatch) -> None:
        schema, array = batch.__arrow_c_array__()
        self.batches.append(pa.RecordBatch._import_from_c_capsule(schema, array))


def test_push_cast_views(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(topic_writer, "_SAFE_EXPORT", False)
    name = pa.array(["a", None, "bc"]).cast(pa.string_view())
    blob = pa.array([b"x", b"", None]).cast(pa.binary_view())
    tags = pa.array([["t"], [], None]).cast(pa.list_(pa.string_view()))
    stamps = pa.array([1, 2, 3], pa.int64())
    data = pa.RecordBatch.from_arrays([name, blob, tags], ["name", "blob", "tags"])
    stamped = pa.RecordBatch.from_arrays(
        [stamps, *data.columns], ["timestamp_ns", *data.schema.names]
    )
    core = BatchCore()
    writer = TopicWriter(core, PushViews, wire_schema(PushViews))  # pyright: ignore[reportArgumentType]
    writer.push_batch(stamps, data)
    writer.push_stream(pa.RecordBatchReader.from_batches(stamped.schema, [stamped]))
    writer.push_stream(pa.Table.from_batches([stamped]))
    writer.push_stream(stamped)
    rows = [
        {"timestamp_ns": 1, "name": "a", "blob": b"x", "tags": ["t"]},
        {"timestamp_ns": 2, "name": None, "blob": b"", "tags": []},
        {"timestamp_ns": 3, "name": "bc", "blob": None, "tags": None},
    ]
    assert [batch.to_pylist() for batch in core.batches] == [rows] * 4


class SessionsCore:
    sessions = [("seq:01", 5, None, ["/a"], False), ("seq:02", 7, 9, ["/b"], True)]
    skipped_topics: List[str] = []


def test_sessions_are_sdk() -> None:
    handler = SequenceHandler(None, SessionsCore())  # pyright: ignore[reportArgumentType]
    first, second = handler.sessions
    assert type(first) is Session
    assert first == Session(
        locator="seq:01",
        created_timestamp=5,
        locked=False,
        completed_timestamp=None,
        topics=["/a"],
    )
    assert second == Session(
        locator="seq:02",
        created_timestamp=7,
        locked=True,
        completed_timestamp=9,
        topics=["/b"],
    )


def test_png_empty_image() -> None:
    for height, stride in ((0, 0), (0, 10), (3, 0), (3, 4)):
        image = Image.from_linear_pixels(
            b"", stride=stride, height=height, width=0, encoding="mono8"
        )
        assert image.format is ImageFormat.RAW and image.data == b""
    with pytest.raises(m.InvalidArgumentError):
        m.encode_png(b"", height=0, stride=0)


def test_png_size_limit() -> None:
    largest = bytes(178_956_970)
    png = m.encode_png(largest, height=1, stride=len(largest))
    assert m.decode_png(png) == largest
    data = largest + b"\0"
    with pytest.raises(m.InvalidArgumentError, match="too large"):
        m.encode_png(data, height=1, stride=len(data))
    image = Image.from_linear_pixels(
        data, stride=len(data), height=1, width=len(data), encoding="mono8"
    )
    assert image.format is ImageFormat.RAW and image.data is data


def test_png_decoding() -> None:
    import io

    from PIL import Image as PILImage

    rng = np.random.default_rng(9)
    gray = rng.integers(0, 8, (30, 120), dtype=np.uint8)
    rgb = rng.integers(0, 255, (20, 16, 3), dtype=np.uint8)
    deep = rng.integers(0, 65535, (12, 10), dtype=np.uint16)
    small = (np.arange(5 * 13, dtype=np.uint8).reshape(5, 13) % 4) * 60
    images = [PILImage.fromarray(p) for p in (gray, rgb, deep)]
    images += [PILImage.fromarray(small).convert(mode) for mode in ("1", "LA", "RGBA")]
    options: List[Dict[str, int]] = [{}] * len(images)
    for mode, bits in (("L", 2), ("L", 4), ("P", 1), ("P", 2), ("P", 4)):
        images.append(PILImage.fromarray(small).convert(mode))
        options.append({"bits": bits})
    for image, extra in zip(images, options):
        buffer = io.BytesIO()
        image.save(buffer, format="PNG", **extra)
        sdk = Image(
            data=buffer.getvalue(),
            format=ImageFormat.PNG,
            width=1,
            height=1,
            stride=1,
            encoding="mono8",
        )
        assert m.decode_png(buffer.getvalue()) == bytes(sdk.to_linear_pixels()), (
            image.mode,
            extra,
        )
    with pytest.raises(m.InvalidArgumentError):
        m.decode_png(b"not a png")

    payload = pa.schema(list(Image.__msco_pyarrow_struct__))
    rows = [
        Image.from_linear_pixels(gray, 120, 30, 40, "rgb8").model_dump()
        for _ in range(3)
    ]
    rows[1]["format"] = ImageFormat.JPEG
    rows[1]["data"] = b"jpeg"
    decoded = m.decode_png_batch(pa.RecordBatch.from_pylist(rows, schema=payload))
    assert decoded.column("format").to_pylist() == ["raw", "jpeg", "raw"]
    assert decoded.column("data").to_pylist() == [
        gray.tobytes(),
        b"jpeg",
        gray.tobytes(),
    ]
    assert (
        m.decode_png_batch(m.encode_png_batch(decoded)).column("data").to_pylist()
        == decoded.column("data").to_pylist()
    )
    table = pa.Table.from_batches(
        [pa.RecordBatch.from_pylist(rows, schema=payload)] * 4
    )
    decoded_table = pa.Table.from_batches(m.decode_png_batches(table.to_batches()))
    assert decoded_table.num_rows == 12
    assert (
        decoded_table.column("data").to_pylist()
        == [gray.tobytes(), b"jpeg", gray.tobytes()] * 4
    )
    assert m.decode_png_batches([]) == []
    column = m.encode_png_column([(gray, 30, 120), (gray.tobytes(), 60, 60)])
    assert column.type == pa.binary() and len(column) == 2
    assert m.decode_png_column(column).to_pylist() == [gray.tobytes()] * 2
    assert (
        m.decode_png_column(
            [column[0].as_py(), bytearray(column[1].as_py())]
        ).to_pylist()
        == [gray.tobytes()] * 2
    )
    with pytest.raises(m.InvalidArgumentError, match="row 1"):
        m.decode_png_column([column[0].as_py(), b"not a png"])
    with pytest.raises(m.InvalidArgumentError):
        m.encode_png_column([(gray, 31, 120)])


def test_png_helpers_release_input() -> None:
    noise = np.random.default_rng(3).integers(0, 255, (300, 1000), dtype=np.uint8)
    payload = pa.schema(list(Image.__msco_pyarrow_struct__))
    cases: List[Tuple[ImageFormat, Callable[[pa.RecordBatch], object]]] = [
        (ImageFormat.RAW, m.encode_png_batch),
        (ImageFormat.PNG, m.decode_png_batch),
        (ImageFormat.PNG, lambda batch: m.decode_png_batches([batch])),
    ]
    for format, helper in cases:
        rows = [
            Image.from_linear_pixels(
                noise, 1000, 300, 1000, "mono8", format=format
            ).model_dump()
        ] * 6
        base = pa.total_allocated_bytes()
        batch = pa.RecordBatch.from_pylist(rows, schema=payload)
        size = pa.total_allocated_bytes() - base
        out = helper(batch)
        del batch
        assert pa.total_allocated_bytes() - base < size / 10, format
        del out


def test_png_threads() -> None:
    import os
    import subprocess
    import sys

    script = (
        "import numpy as np, pyarrow as pa, mosaicolabs as m\n"
        "from mosaicolabs import Image\n"
        "f = np.zeros((4, 6), np.uint8)\n"
        "rows = [Image.from_linear_pixels(f, 6, 4, 6, 'mono8', format='raw').model_dump()] * 3\n"
        "b = pa.RecordBatch.from_pylist(rows, schema=pa.schema(list(Image.__msco_pyarrow_struct__)))\n"
        "try:\n"
        "    print(m.encode_png_batch(b).column('format').to_pylist())\n"
        "except m.InvalidArgumentError as e:\n"
        "    print('error', e)\n"
    )
    for value, expected in (
        ("2", "['png', 'png', 'png']"),
        ("zero", "error MOSAICO_PNG_THREADS"),
    ):
        env = {**os.environ, "MOSAICO_PNG_THREADS": value}
        out = subprocess.run(
            [sys.executable, "-B", "-c", script],
            env=env,
            capture_output=True,
            text=True,
            check=True,
        )
        assert out.stdout.startswith(expected), out.stdout


def full_imu(i: int) -> IMU:
    header = Header(
        timestamp=Time(seconds=i, nanoseconds=7), frame_id="imu", sample_counter=i
    )
    cov = [float(i)] * 9
    return IMU(
        header=header,
        acceleration=Vector3d(
            x=i, y=0.5, z=9.81, header=header, covariance=cov, covariance_type=1
        ),
        angular_velocity=Vector3d(x=-i, y=0.0, z=0.1),
        orientation=Quaternion(
            x=0.0, y=0.0, z=0.0, w=1.0, covariance=cov, covariance_type=2
        ),
    )


def model_views(
    ontology: Type[Serializable],
    rows: List[Dict[str, object]],
    schema: Optional[pa.Schema] = None,
) -> Tuple[OntologySpec, List[object]]:
    spec = SPECS[ontology]
    received = schema or spec.schema
    batch = pa.RecordBatch.from_pylist(
        [{"timestamp_ns": i, **r} for i, r in enumerate(rows)], schema=received
    )
    timestamps = list(range(len(rows)))
    cols = columns(fill(batch, conform(spec.schema, received)), timestamps)
    return spec, [spec.view(cols, i) for i in range(len(rows))]


def test_get_data_models() -> None:
    sources: List[Serializable] = [
        full_imu(3),
        IMU(
            acceleration=Vector3d(x=1.0, y=2.0, z=3.0),
            angular_velocity=Vector3d(x=4.0, y=5.0, z=6.0),
        ),
        Image(
            data=b"\x00\x01" * 8,
            format=ImageFormat.RAW,
            width=4,
            height=2,
            stride=8,
            encoding="mono16",
            is_bigendian=False,
            header=Header(frame_id="cam"),
        ),
        Image(
            data=b"",
            format=ImageFormat.PNG,
            width=0,
            height=0,
            stride=0,
            encoding="rgb8",
        ),
        CompressedImage(
            data=b"\xff\xd8jpeg",
            format=ImageFormat.JPEG,
            header=Header(timestamp=Time(seconds=1, nanoseconds=2)),
        ),
    ]
    for source in sources:
        spec, (view,) = model_views(type(source), [source.model_dump()])
        built = spec.build(view)
        assert built == source
        assert type(built) is type(source)
        assert built.model_dump() == source.model_dump()


def test_image_bytes_reused() -> None:
    rows = [
        Image(
            data=bytes([i]) * 64,
            format=ImageFormat.RAW,
            width=8,
            height=8,
            stride=8,
            encoding="mono8",
        ).model_dump()
        for i in range(2)
    ]
    spec, (first, second) = model_views(Image, rows)
    assert isinstance(first, ImageView) and isinstance(second, ImageView)
    assert "data=<64 bytes>" in repr(first)
    assert first._c._last is None
    data = first.data
    assert first.data is data
    built = spec.build(first)
    assert isinstance(built, Image) and built.data is data
    assert second.data == bytes([1]) * 64
    assert first.data == bytes([0]) * 64
    _, (empty,) = model_views(CompressedImage, [{"data": None, "format": "jpeg"}])
    assert "data=<SchemaError>" in repr(empty)


def test_get_data_fresh() -> None:
    spec, (view,) = model_views(IMU, [full_imu(1).model_dump()])
    first = spec.build(view)
    second = spec.build(view)
    assert first == second and first is not second
    assert isinstance(first, IMU) and first.acceleration.covariance is not None
    first.acceleration.covariance[0] = 99.0
    first.header = None
    again = spec.build(view)
    assert again == second == full_imu(1)


def test_get_data_errors() -> None:
    imu = full_imu(1).model_dump()
    imu["acceleration"]["x"] = None
    spec, (view,) = model_views(IMU, [imu])
    with pytest.raises(m.SchemaError, match="acceleration.x"):
        spec.build(view)
    imu = full_imu(1).model_dump()
    imu["header"]["timestamp"]["nanoseconds"] = 1_000_000_000
    spec, (view,) = model_views(IMU, [imu])
    with pytest.raises(ValidationError, match="Nanoseconds"):
        spec.build(view)
    image = CompressedImage(data=b"x", format=ImageFormat.JPEG).model_dump()
    image["format"] = "bogus"
    spec, (view,) = model_views(CompressedImage, [image])
    with pytest.raises(m.SchemaError, match="unknown image format"):
        spec.build(view)
    image = CompressedImage(data=b"x", format=ImageFormat.JPEG).model_dump()
    image["data"] = None
    spec, (view,) = model_views(CompressedImage, [image])
    with pytest.raises(m.SchemaError, match="data"):
        spec.build(view)


def test_get_data_missing_optional() -> None:
    source = full_imu(2)
    received = pa.schema(
        [f for f in SPECS[IMU].schema if f.name not in ("orientation", "header")]
    )
    rows = [
        {
            k: v
            for k, v in source.model_dump().items()
            if k not in ("orientation", "header")
        }
    ]
    spec, (view,) = model_views(IMU, rows, received)
    assert spec.build(view) == source.model_copy(
        update={"orientation": None, "header": None}
    )


def test_get_data_fast_path() -> None:
    def slow(view: object) -> Serializable:
        raise AssertionError("slow path used")

    sources: List[Serializable] = [
        full_imu(4),
        CompressedImage(data=b"\xff\xd8", format=ImageFormat.JPEG),
        Image(
            data=b"\x01" * 6,
            format=ImageFormat.RAW,
            width=3,
            height=2,
            stride=3,
            encoding="mono8",
        ),
    ]
    for source in sources:
        _, (view,) = model_views(type(source), [source.model_dump()])
        assert validated(type(source), slow)(view) == source


def test_get_data_extra_columns() -> None:
    sources = [full_imu(i) for i in range(5)]
    base = SPECS[IMU].schema
    header = base.field("header").type
    assert isinstance(header, pa.StructType)
    time = header.field("timestamp").type
    assert isinstance(time, pa.StructType)
    extra_time = pa.struct([*time, pa.field("leap", pa.timestamp("ms"))])
    extra_header = pa.struct(
        [
            pa.field("timestamp", extra_time) if f.name == "timestamp" else f
            for f in header
        ]
    )
    received = pa.schema(
        [pa.field("header", extra_header) if f.name == "header" else f for f in base]
        + [pa.field("stamp", pa.timestamp("ms"))]
    )
    rows: List[Dict[str, object]] = []
    for s in sources:
        row = s.model_dump()
        assert isinstance(row["header"], dict)
        timestamp = row["header"]["timestamp"]
        assert isinstance(timestamp, dict)
        timestamp["leap"] = 2**62
        row["stamp"] = 2**62
        rows.append(row)
    spec, views = model_views(IMU, rows, received)
    assert [spec.build(v) for v in views] == sources


def test_get_data_many_rows() -> None:
    sources = [full_imu(i) for i in range(7)]
    spec, views = model_views(IMU, [s.model_dump() for s in sources])
    assert [spec.build(v) for v in reversed(views)] == sources[::-1]


def test_metadata_bad_key() -> None:
    with pytest.raises(m.InvalidArgumentError, match="'a.b'"):
        _metadata_json({"a.b": 1})
    with pytest.raises(m.InvalidArgumentError, match=r"'x\[0\]\.a--b'"):
        _metadata_json({"x": [{"a--b": 1}]})
    with pytest.raises(m.InvalidArgumentError, match="key 'n. ok .'"):
        _metadata_json({"n": {" ok ": {"": 1}}})
    with pytest.raises(m.InvalidArgumentError):
        _metadata_json([1])  # pyright: ignore[reportArgumentType]
    assert (
        _metadata_json({"valid-key 123": {"a_b": [{"c": 1}]}})
        == '{"valid-key 123": {"a_b": [{"c": 1}]}}'
    )
    assert _metadata_json({}) == "{}"
    assert _metadata_json(None) is None


def test_metadata_nan() -> None:
    with pytest.raises(m.InvalidArgumentError):
        _metadata_json({"x": float("nan")})
    with pytest.raises(m.InvalidArgumentError):
        _metadata_json({"x": [float("inf")]})
    with pytest.raises(TypeError):
        _metadata_json({"x": object()})


def test_page_limit_errors() -> None:
    assert _page_limit("limit", 0) == 0
    assert _page_limit("limit", np.int64(7)) == 7
    assert _page_limit("limit", 2**32 - 1) == 2**32 - 1
    with pytest.raises(m.InvalidArgumentError, match="limit must be >= 0, got -1"):
        _page_limit("limit", -1)
    with pytest.raises(m.InvalidArgumentError, match="at most 4294967295"):
        _page_limit("limit", 2**32)
    with pytest.raises(m.InvalidArgumentError, match="must be an int, not str"):
        _page_limit("limit", "x")
    with pytest.raises(m.InvalidArgumentError):
        _page_limit("limit", 1.5)
    for flag in (True, False, np.bool_(True)):
        with pytest.raises(m.InvalidArgumentError, match="must be an int, not"):
            _page_limit("limit", flag)


class _FakeStream:
    def __init__(self) -> None:
        self.closed = False

    def next_batch(self, seq: int, contended: bool = False) -> object:
        return object()

    def is_closed(self) -> bool:
        return self.closed

    def close(self) -> None:
        self.closed = True


def test_streamers_close_on_import_error(monkeypatch: pytest.MonkeyPatch) -> None:
    from types import SimpleNamespace

    def boom(raw: object, schema: pa.Schema) -> pa.RecordBatch:
        raise ValueError("bad batch")

    monkeypatch.setattr(topic_reader, "_import", boom)
    monkeypatch.setattr(arrow, "_import", boom)
    batches = _FakeStream()
    with pytest.raises(ValueError, match="bad batch"):
        next(topic_reader.TopicBatchStreamer(batches, pa.schema([])))  # pyright: ignore[reportArgumentType]
    assert batches.closed
    data = _FakeStream()
    spec = SimpleNamespace(view=None)
    streamer = topic_reader.TopicDataStreamer(data, spec, pa.schema([]), pa.schema([]))  # pyright: ignore[reportArgumentType]
    with pytest.raises(ValueError, match="bad batch"):
        next(streamer)
    assert data.closed
    with pytest.raises(m.StreamClosedError):
        next(streamer)


def test_null_timestamp_closes(monkeypatch: pytest.MonkeyPatch) -> None:
    from types import SimpleNamespace

    batch = pa.record_batch({"timestamp_ns": pa.array([1, None], pa.int64())})
    monkeypatch.setattr(arrow, "_import", lambda raw, schema: batch)
    data = _FakeStream()
    streamer = topic_reader.TopicDataStreamer(
        data, SimpleNamespace(view=None), batch.schema, batch.schema
    )  # pyright: ignore[reportArgumentType]
    with pytest.raises(m.SchemaError, match="timestamp_ns"):
        next(streamer)
    assert data.closed


class _ClosedElsewhere(_FakeStream):
    def __init__(self) -> None:
        super().__init__()
        self.closes = 0

    def is_closed(self) -> bool:
        return True

    def close(self) -> None:
        self.closes += 1


def test_closed_elsewhere_closes() -> None:
    from types import SimpleNamespace

    data = _ClosedElsewhere()
    streamer = topic_reader.TopicDataStreamer(
        data, SimpleNamespace(view=None), pa.schema([]), pa.schema([])
    )  # pyright: ignore[reportArgumentType]
    with pytest.raises(m.StreamClosedError):
        next(streamer)
    assert data.closes == 1
    windows = _ClosedElsewhere()
    merged = SequenceDataStreamer(windows, [], [])  # pyright: ignore[reportArgumentType]
    with pytest.raises(m.StreamClosedError):
        merged.next_timestamp()
    assert windows.closes == 1


class _Windows(_FakeStream):
    def __init__(self, window: object) -> None:
        super().__init__()
        self.window: Optional[object] = window

    def next_window(self, seq: int, contended: bool = False) -> Optional[object]:
        window, self.window = self.window, None
        return window


def _state(obj: object) -> Dict[str, Any]:
    names = {s for k in type(obj).__mro__ for s in getattr(k, "__slots__", ())}
    state = {s: getattr(obj, s, None) for s in names}
    return {**state, "__class__": type(obj), "__dict__": getattr(obj, "__dict__", None)}


def test_streamed_messages_match(monkeypatch: pytest.MonkeyPatch) -> None:
    tags = sorted(Serializable._list_registered())
    ontologies = [
        c
        for c in map(Serializable._get_class_type, tags)
        if c is not None and c.__module__.startswith("mosaicolabs.")
    ]
    assert len(ontologies) >= 59
    for ontology in ontologies:
        spec = spec_for(ontology)
        batch = pa.RecordBatch.from_pylist([{"timestamp_ns": 5}], schema=spec.schema)
        monkeypatch.setattr(arrow, "_import", lambda raw, schema, b=batch: b)
        topic = topic_reader.TopicDataStreamer(
            _FakeStream(), spec, batch.schema, batch.schema
        )  # pyright: ignore[reportArgumentType]
        reader = topic_reader._TopicReader(spec, batch.schema, batch.schema)
        windows = _Windows(([(0, object(), [5])], [0]))
        merged = SequenceDataStreamer(windows, [None], [reader])  # pyright: ignore[reportArgumentType]
        for msg, cols in (
            (next(topic), topic._cols),
            (next(merged)[1], merged._cols[0]),
        ):
            expected = Message(5, spec.view(cols, 0), _spec=spec)
            assert _state(msg.data) == _state(expected.data), ontology
            assert {**_state(msg), "data": None} == {**_state(expected), "data": None}


class _Exported(_FakeStream):
    schema = pa.schema([("timestamp_ns", pa.int64())])

    def __init__(self) -> None:
        super().__init__()
        self.seen: List[int] = []

    def export(self, seen: int) -> object:
        self.seen.append(seen)
        return object()


def test_export_after_interrupt(monkeypatch: pytest.MonkeyPatch) -> None:

    batch = pa.record_batch({"timestamp_ns": pa.array([1], pa.int64())})

    def interrupted(raw: object, schema: pa.Schema) -> pa.RecordBatch:
        raise KeyboardInterrupt

    stream = _Exported()
    streamer = topic_reader.TopicBatchStreamer(stream, batch.schema)  # pyright: ignore[reportArgumentType]
    monkeypatch.setattr(topic_reader, "_import", lambda raw, schema: batch)
    next(streamer)
    monkeypatch.setattr(topic_reader, "_import", interrupted)
    with pytest.raises(KeyboardInterrupt):
        next(streamer)
    assert not stream.closed
    streamer.__arrow_c_stream__()
    assert stream.seen == [1]


def test_message_from_object() -> None:
    imu = full_imu(1)
    message = m.Message(timestamp_ns=5, data=imu)
    assert message.get_data() is imu
    with pytest.warns(FutureWarning):
        assert message.get_data(IMU) is imu
    with pytest.warns(FutureWarning):
        assert message.get_data(CompressedImage) is None
    assert message.ontology_type() is IMU
    assert message.ontology_tag() == "IMU"
    with pytest.raises(m.InvalidArgumentError):
        m.Message(5, {"x": 1})


def test_message_equality() -> None:
    first, second = full_imu(1), full_imu(2)
    spec, (view, other) = model_views(IMU, [first.model_dump(), second.model_dump()])
    read = m.Message(5, view, _spec=spec)
    assert read == m.Message(5, first) and read == m.Message(5, view, _spec=spec)
    assert read != m.Message(6, first) and read != m.Message(5, other, _spec=spec)
    assert (
        read == Message(timestamp_ns=5, data=first)
        and Message(timestamp_ns=5, data=first) == read
    )
    assert read != "x" and read != Message(timestamp_ns=5, data=second)
    with pytest.raises(TypeError):
        hash(read)


def test_time_view_helpers() -> None:
    imu = full_imu(3)
    _, (view,) = model_views(IMU, [imu.model_dump()])
    stamp = cast(Any, view).header.timestamp
    time = imu.header.timestamp if imu.header is not None else None
    assert time is not None
    assert stamp.to_nanoseconds() == time.to_nanoseconds()
    assert stamp.to_milliseconds() == time.to_milliseconds()
    assert stamp.to_float() == time.to_float()
    assert stamp.to_datetime() == time.to_datetime()


def test_view_repr() -> None:
    imu = full_imu(1).model_dump()
    imu["acceleration"]["x"] = None
    _, (view,) = model_views(IMU, [imu])
    shown = repr(view)
    assert shown.startswith(
        "IMUView(header=HeaderView(timestamp=TimeView(seconds=1, nanoseconds=7), frame_id='imu'"
    )
    assert "x=<SchemaError>, y=0.5" in shown
    assert "z=0.0, w=1.0)" in shown
    _, (image,) = model_views(
        CompressedImage,
        [CompressedImage(data=b"abc", format=ImageFormat.JPEG).model_dump()],
    )
    assert "data=<3 bytes>" in repr(image)
    message = m.Message(5, image, _spec=SPECS[CompressedImage])
    assert repr(message).startswith("Message(timestamp_ns=5, data=CompressedImageView(")
