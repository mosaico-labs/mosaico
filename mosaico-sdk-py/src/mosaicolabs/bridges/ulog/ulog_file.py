"""
ULog file writer: the last step of the extraction (Mosaico -> `.ulg`).

A `.ulg` file is a 16-byte header followed by records, each made of the size of its
payload, its type and the payload:

- the definitions come first: flag bits (`B`), formats (`F`), info (`I`, `M`), initial
  and default parameters (`P`, `Q`);
- then the data: subscriptions (`A`), rows (`D`), logged strings (`L`, `C`), dropouts
  (`O`), parameters changed in flight (`P`) and sync marks (`S`).

`ULogFileWriter` takes the rows as Arrow batches, as the ingestion sends them. The rows of
a topic all have the same size, so a batch becomes the bytes of its records with a few
numpy copies, and the gathered batches are interleaved by timestamp with a sort, as in
the data section of a PX4 log. No Python object is created for a data row.
"""

import base64
import struct
from errno import EEXIST, ENOENT, ENOTEMPTY
from pathlib import Path
from typing import Callable, Dict, List, Optional, Tuple, Union

import numpy as np
import pyarrow as pa
from numpy.lib.stride_tricks import sliding_window_view
from pyulog import ULog

from ..protocols.ulog.converter import _PRIMITIVES
from .adapter_base import ULogSchemaMetadata

_NUMPY: Dict[str, np.dtype] = {
    name: np.dtype(arrow_type.to_pandas_dtype()).newbyteorder("<")
    for name, arrow_type in _PRIMITIVES.items()
}
"""ULog primitive types and their numpy counterpart, little-endian as in a `.ulg` file
(`char` is handled apart, as text)."""

_SYNC_PERIOD_US = 500_000
"""Time (us) covered by a sync record, the one of the logs written by PX4."""

_FLUSH_BYTES = 4 * 1024 * 1024
"""Amount of rows (bytes of their Arrow batches) gathered between two writes to the file."""

_Records = Union[np.ndarray, List[bytes]]
"""The records of a batch: a `(rows, size)` array of bytes, or a list when sizes differ."""


# --- Records of the definitions and of the `/ulog/*` topics ---


def _record(msg_type: int, payload: bytes) -> bytes:
    """A ULog record: the size of the payload, the record type and the payload."""
    return struct.pack("<HB", len(payload), msg_type) + payload


def _info(ulog_type: str, name: str, value) -> bytes:
    """The `<key size><type name><value>` body shared by the `I`, `M`, `P` and `Q` records."""
    key = f"{ulog_type} {name}".encode()
    if ulog_type.startswith("char["):
        value = value.encode()
    elif ulog_type in _NUMPY:
        # NOTE: the sequence metadata holds a non-finite float as null (see `_json_safe`)
        value = np.nan if value is None else value
        value = np.array(value, _NUMPY[ulog_type]).tobytes()
    else:
        value = base64.b64decode(value)  # raw bytes, held as base64 (see `_json_safe`)
    return bytes([len(key)]) + key + value


def _parameter(name: str, value) -> bytes:
    """A parameter is an `int32_t` or a `float`: its type is not stored, the value tells it."""
    is_int = isinstance(value, int) and -(2**31) <= value < 2**31
    return _info("int32_t" if is_int else "float", name, value)


def _logging(row: dict) -> bytes:
    """An `L` record, or a `C` one when the logged string has a tag."""
    head = struct.pack("<B", row["level"])
    if row["tag"] is not None:
        head += struct.pack("<H", row["tag"])
    return _record(
        ULog.MSG_TYPE_LOGGING if row["tag"] is None else ULog.MSG_TYPE_LOGGING_TAGGED,
        head + struct.pack("<Q", row["timestamp"]) + row["message"].encode(),
    )


def _dropout(row: dict) -> bytes:
    """An `O` record: the duration (ms) of a gap in the log."""
    return _record(ULog.MSG_TYPE_DROPOUT, struct.pack("<H", row["duration_ms"]))


def _changed_parameter(row: dict) -> bytes:
    """A `P` record of the data section: a parameter changed in flight."""
    value = row["value_float"] if row["value_int"] is None else row["value_int"]
    return _record(ULog.MSG_TYPE_PARAMETER, _parameter(row["name"], value))


_OTHER_RECORDS: Dict[str, Callable[[dict], bytes]] = {
    "ulog_logging": _logging,
    "ulog_dropouts": _dropout,
    "ulog_changed_parameters": _changed_parameter,
}
"""The records of the `/ulog/*` topics (see `_synthetic_topics`), which are not data rows."""


# --- Data rows: from Arrow batches to the bytes of their records ---


def _row_layout(formats: dict, name: str, top: bool = True) -> np.dtype:
    """
    The binary layout of a row of format `name`, as a numpy type nested as the format:
    an array for `T[N]`, a nested type for a nested format. The padding fields are part
    of it and are never filled, so they stay at zero.
    """
    fields = list(formats[name].fields)
    # The padding at the end of a row is not written, and pyulog rejects a row holding it
    while top and fields and fields[-1][2].startswith("_padding"):
        fields.pop()
    layout = []
    for ulog_type, size, field in fields:
        if ulog_type == "char":
            # Fixed-size bytes: a longer text is cut, a shorter one is zero-padded
            item, size = np.dtype(f"S{size or 1}"), 0
        elif ulog_type in _NUMPY:
            item = _NUMPY[ulog_type]
        else:
            item = _row_layout(formats, ulog_type, False)
        layout.append((field, item, (size,)) if size else (field, item))
    return np.dtype(layout)


def _fill(target: np.ndarray, column: pa.Array) -> None:
    """Copies an Arrow column into the numpy field `target`, which has the same nesting."""
    arrow_type = column.type
    if pa.types.is_fixed_size_list(arrow_type):
        _fill(target, column.flatten())
    elif pa.types.is_struct(arrow_type):
        for i in range(arrow_type.num_fields):
            _fill(target[arrow_type.field(i).name], column.field(i))
    elif pa.types.is_string(arrow_type):
        text = column.to_numpy(zero_copy_only=False).astype(str)
        target[...] = np.char.encode(text, "utf-8").reshape(target.shape)
    else:
        target[...] = column.to_numpy(zero_copy_only=False).reshape(target.shape)


def _interleave(blocks: List[Tuple[np.ndarray, _Records]]) -> np.ndarray:
    """
    Returns the bytes of the records of `blocks` sorted by timestamp. At the same
    timestamp the order of the blocks is kept, then the one of their rows.

    A stable sort of the timestamps gives the order of the records and, with the running
    sum of their sizes, the offset of each one in the output. Each block is then copied
    to the offsets of its records.

    Args:
        blocks (List[Tuple[np.ndarray, _Records]]): For each block, the timestamps of its
            records and the records.
    """
    stamps = np.concatenate([stamps for stamps, _ in blocks])
    sizes = np.concatenate(
        [
            np.full(len(records), records.shape[1])
            if isinstance(records, np.ndarray)
            else np.fromiter(map(len, records), np.int64, len(records))
            for _, records in blocks
        ]
    )
    order = np.argsort(stamps, kind="stable")
    starts = np.empty(len(order), np.int64)
    starts[order] = np.cumsum(sizes[order]) - sizes[order]  # where each record goes
    total = int(sizes.sum())
    out = np.empty(max(total, 8), np.uint8)
    # NOTE: records are copied 8 bytes at a time, through views of the 64-bit word that
    # starts at every byte: a byte at a time is simpler and about 8 times slower
    words = sliding_window_view(out, 8, writeable=True).view("<u8")[:, 0]
    first = 0
    for stamps, records in blocks:
        position = starts[first : first + len(stamps)]
        first += len(stamps)
        if isinstance(records, np.ndarray):
            size = records.shape[1]  # never below 11, the size of a sync record
            source = sliding_window_view(records, 8, axis=1).view("<u8")[:, :, 0]
            for k in (*range(0, size - 8, 8), size - 8):  # the last word may overlap
                words[position + k] = source[:, k]
        else:
            for start, record in zip(position, records):
                out[start : start + len(record)] = np.frombuffer(record, np.uint8)
    return out[:total]


# --- The writer ---


class ULogFileWriter:
    """
    Writes the rows of a sequence to `<path>/<path.name>.ulg`.

    The file-level records come from the sequence metadata, the formats from the `_ulog_`
    metadata of the topics, and both are written when the writer is created: a `.ulg` file
    holds them before the data. Each topic is then subscribed at its first batch.

    Rows are gathered and written interleaved by timestamp, `_FLUSH_BYTES` at a time, so
    memory does not grow with the file. Dropouts and parameters changed in flight have no
    time of their own in a `.ulg` file: a reader gives them the time of the last row read
    before them, so they are written after the rows with their timestamp.

    The file is written as `<path.name>.ulg.tmp` and renamed when the writer finishes. If
    the writer exits on an error, the temporary file is deleted: a failed or interrupted
    extraction leaves no partial file.
    """

    def __init__(
        self, path: Path, sequence_metadata: dict, topics: List[ULogSchemaMetadata]
    ):
        """
        Args:
            path (Path): The output directory, already validated by `_prepare_output_path()`.
                The file is written to `<path>/<path.name>.ulg`.
            sequence_metadata (dict): The `_ulog_` block of the sequence metadata, which
                holds the file-level ULog records (see `ULogLoader.sequence_metadata`).
            topics (List[ULogSchemaMetadata]): The `_ulog_` metadata of every topic to
                write. They are all needed here, since a format can only be defined
                before the first row.
        """
        try:
            path.mkdir(parents=True)
        except FileExistsError:
            if not path.is_dir():
                raise
            self._created_directory = False
        else:
            self._created_directory = True
        self._path = path / (path.name + ".ulg")
        """Where the file goes once it is complete."""
        self._formats: Dict[str, ULog.MessageFormat] = {}
        self._msg_ids: Dict[Tuple[str, int], int] = {}
        self._topics: List[Tuple[dict, Optional[np.dtype]]] = []
        """Per topic id: its `_ulog_` fields and the layout of its rows (data topics only)."""
        self._blocks: List[Tuple[bool, int, np.ndarray, _Records]] = []
        """The gathered batches: whether their time is estimated, topic id, timestamps
        and records."""
        self._pending_bytes = 0
        """Size of the batches received since the last write to the file."""
        self._synced = -1
        """The last half second of data that already has its sync record."""
        self._file = open(f"{self._path}.tmp", "wb")
        try:
            self._write_definitions(sequence_metadata, topics)
        except BaseException as error:
            self._discard(error)
            raise

    def _write_definitions(self, metadata: dict, topics: List[ULogSchemaMetadata]):
        """Writes the header of the file and its definitions section."""
        write = self._file.write
        # The start time of the original header, which pyulog gives to a record without
        # a time of its own written before any row. A sequence ingested before it was
        # stored starts at its first row.
        start_ns = metadata.get(
            "start_timestamp_ns",
            metadata.get("ingestion", {}).get("first_timestamp_ns", 0),
        )
        write(ULog.HEADER_BYTES + b"\x01" + struct.pack("<Q", start_ns // 1000))
        # Flag bits: the only one in use tells that the file has default parameters
        defaults = metadata.get("default_parameters", {})
        write(_record(ULog.MSG_TYPE_FLAG_BITS, bytes([bool(defaults)]) + bytes(39)))
        for topic in topics:
            fields = topic.fields
            definitions = [fields["format_def"], *fields["nested_formats"].values()]
            # A `/ulog/*` topic has no format behind it: its definition is empty
            for definition in filter(None, definitions):
                message_format = ULog.MessageFormat(definition.encode(), None)
                if message_format.name not in self._formats:
                    self._formats[message_format.name] = message_format
                    write(_record(ULog.MSG_TYPE_FORMAT, definition.encode()))
        types = metadata.get("info_types", {})
        for name, value in metadata.get("info", {}).items():
            write(_record(ULog.MSG_TYPE_INFO, _info(types[name], name, value)))
        types = metadata.get("info_multiple_types", {})
        for name, value_sets in metadata.get("info_multiple", {}).items():
            for values in value_sets:
                for i, value in enumerate(values):
                    # Every value after the first one continues the previous record
                    body = bytes([i > 0]) + _info(types[name], name, value)
                    write(_record(ULog.MSG_TYPE_INFO_MULTIPLE, body))
        for name, value in metadata.get("initial_parameters", {}).items():
            write(_record(ULog.MSG_TYPE_PARAMETER, _parameter(name, value)))
        for bit, values in defaults.items():
            for name, value in values.items():
                body = bytes([1 << int(bit)]) + _parameter(name, value)
                write(_record(ULog.MSG_TYPE_PARAMETER_DEFAULT, body))

    def register_or_get_msg_id(self, ulog_metadata: ULogSchemaMetadata) -> int:
        """
        Subscribes the topic described by `ulog_metadata`, or returns its id if already known.

        Args:
            ulog_metadata (ULogSchemaMetadata): The `_ulog_` metadata of the topic.

        Returns:
            int: The id of the topic, one per `(format, multi_id)` pair.
        """
        fields = ulog_metadata.fields
        name, multi_id = fields["message_name"], fields["multi_id"]
        if (name, multi_id) not in self._msg_ids:
            msg_id, layout = len(self._topics), None
            if fields["format_def"]:
                layout = _row_layout(self._formats, name)
                body = struct.pack("<BH", multi_id, msg_id) + name.encode()
                self._file.write(_record(ULog.MSG_TYPE_ADD_LOGGED_MSG, body))
            self._topics.append((fields, layout))
            self._msg_ids[name, multi_id] = msg_id
        return self._msg_ids[name, multi_id]

    def write(self, msg_id: int, batch: pa.RecordBatch):
        """
        Adds the rows of a batch of the topic `msg_id`: `timestamp_ns` plus the payload,
        sorted by time.

        Batches must come sorted by first timestamp, as `MosaicoToULogLoader` yields
        them: no row still to come is then earlier than the first one of a batch, so the
        gathered rows that come before it are complete and can be written.
        """
        if not batch.num_rows:
            return
        fields, layout = self._topics[msg_id]
        stamps = batch.column("timestamp_ns").to_numpy() // 1000
        if self._pending_bytes >= _FLUSH_BYTES:
            self._flush(stamps[0])
        self._pending_bytes += batch.nbytes

        if layout is not None:
            # A data record: the 3 bytes every record starts with, the topic id, the row
            size = layout.itemsize + 5
            head = struct.pack("<HBH", size - 3, ULog.MSG_TYPE_DATA, msg_id)
            records: _Records = np.zeros((batch.num_rows, size), np.uint8)
            records[:, :5] = np.frombuffer(head, np.uint8)
            rows = records[:, 5:].view(layout)[:, 0]
            rows["timestamp"] = stamps
            _fill(rows, batch.drop_columns(["timestamp_ns"]).to_struct_array())
        else:
            record = _OTHER_RECORDS[fields["message_name"]]
            records = []
            for row, timestamp in zip(batch.to_pylist(), stamps.tolist()):
                row["timestamp"] = timestamp
                records.append(record(row))
        estimated = bool(fields.get("timestamp_estimated"))
        self._blocks.append((estimated, msg_id, stamps, records))

    def _flush(self, end: Optional[int] = None):
        """
        Writes the gathered rows earlier than the timestamp `end` (us), or all of them
        if `None`, interleaved by timestamp.
        """
        # At the same timestamp rows go by topic id, whatever the order the batches came
        # in, and the records without a time of their own after the rows
        gathered = sorted(self._blocks, key=lambda block: block[:2])
        blocks, self._blocks, self._pending_bytes = [], [], 0
        for estimated, msg_id, stamps, records in gathered:
            count = len(stamps) if end is None else np.searchsorted(stamps, end)
            if count:
                blocks.append((stamps[:count], records[:count]))
            if count < len(stamps):
                rest = (estimated, msg_id, stamps[count:], records[count:])
                self._blocks.append(rest)
        if not blocks:
            return
        # One sync record for each new half second holding rows, as PX4 writes them: a
        # reader looks for the next one to recover from a corrupted record
        stamps = np.concatenate([stamps for stamps, _ in blocks])
        spans = np.unique(stamps // _SYNC_PERIOD_US)
        spans = spans[spans > self._synced]
        if len(spans):
            sync = _record(ULog.MSG_TYPE_SYNC, ULog.SYNC_BYTES)
            marks = np.tile(np.frombuffer(sync, np.uint8), (len(spans), 1))
            blocks.append(((spans + 1) * _SYNC_PERIOD_US - 1, marks))
            self._synced = int(spans[-1])
        self._file.write(_interleave(blocks))

    def finish(self):
        """Writes the rows still gathered, closes the file and gives it its final name."""
        if not self._file.closed:
            self._flush()
            self._file.close()
            Path(self._file.name).replace(self._path)

    def _discard(self, error: BaseException) -> None:
        temporary = Path(self._file.name)
        try:
            try:
                self._file.close()
            finally:
                temporary.unlink(missing_ok=True)
        except OSError as cleanup_error:
            error.add_note(f"Could not discard {temporary}: {cleanup_error}")

        if self._created_directory:
            try:
                self._path.parent.rmdir()
            except OSError as cleanup_error:
                if cleanup_error.errno not in (ENOENT, ENOTEMPTY, EEXIST):
                    error.add_note(f"Could not remove directory: {cleanup_error}")

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        try:
            if exc_type is None:
                self.finish()
        except BaseException as finish_error:
            exc = finish_error
            raise
        finally:
            if not self._file.closed:
                self._discard(exc)
