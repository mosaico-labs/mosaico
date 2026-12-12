import json
import struct
from types import SimpleNamespace
from unittest.mock import MagicMock

import pyarrow as pa
import pytest
from pyulog import ULog

from mosaicolabs import MosaicoClient
from mosaicolabs.bridges.topic_status import TopicStatus
from mosaicolabs.bridges.ulog import (
    MosaicoToULogLoader,
    ULogExtractorConfig,
    ULogFileWriter,
    ULogLoader,
    ULogSchemaMetadata,
    ULogSequenceExtractor,
)
from mosaicolabs.bridges.ulog.loader import _by_first_timestamp
from mosaicolabs.enum.serialization_format import SerializationFormat

MAX_BATCH_SIZE_BYTES = 64 * 1024 * 1024
"""Large enough for every topic of the generated file to fit in a single batch."""

ULOG_METADATA = {
    "message_name": "baro",
    "multi_id": 0,
    "format_def": "baro:uint64_t timestamp;float p;",
    "nested_formats": {},
}


class _Reader:
    """A topic as the server returns it: its rows in time order, `size` at a time."""

    def __init__(self, table: pa.Table, size: int):
        self._batches = iter(table.to_batches(max_chunksize=size))

    def _fetch_next_batch(self):
        return next(self._batches, None)


def _handler(ulog_metadata: dict) -> SimpleNamespace:
    """The `TopicHandler` attributes read by `MosaicoToULogLoader._resolve_topic`."""
    return SimpleNamespace(
        user_metadata={"_ulog_": ulog_metadata},
        ontology_tag="baro",
        ontology_schema=pa.struct([("p", pa.float32())]),
        serialization_format=SerializationFormat.Default,
    )


def _ingest(path) -> tuple:
    """
    What the injector sends to Mosaico for a file: the `_ulog_` block of the sequence
    and, per topic, its `_ulog_` metadata, its adapter and its rows.
    """
    with ULogLoader(path, MAX_BATCH_SIZE_BYTES) as loader:
        topics = {
            msg.topic_name: (
                loader.topic_schema_metadata(msg.topic_name),
                loader.resolve_adapter(msg.topic_name),
                pa.Table.from_batches(list(msg.data)),
            )
            for msg in loader
        }
        # The server stores the metadata as JSON
        sequence = json.loads(json.dumps(loader.sequence_metadata().fields))
    return sequence, topics


def _extract(saving_path, name: str, sequence: dict, topics: dict, order: list, size):
    """
    Writes `<saving_path>/<name>/<name>.ulg` as `ULogSequenceExtractor.run` does, the
    server returning the topics in the given order, `size` rows at a time, and the
    topics taking their ids in that order.
    """
    ms_loader = SimpleNamespace(
        topics=order,
        resolve_metadata=lambda topic: topics[topic][0],
        resolve_adapter=lambda topic: topics[topic][1],
        sequence_metadata=lambda: sequence,
    )
    extractor = ULogSequenceExtractor(
        ULogExtractorConfig(saving_path=saving_path, sequence_name=name)
    )
    extractor._ms_loader = ms_loader
    readers = {topic: _Reader(topics[topic][2], size) for topic in order}
    with extractor._open_writer(saving_path / name) as writer:
        # Topic ids in the given order too, so that a record without a time of its own
        # can have a lower id than the row it has to follow
        for topic in order:
            writer.register_or_get_msg_id(topics[topic][0])
        for topic, batch in _by_first_timestamp(readers):
            extractor._process_message(writer, ms_loader, topic, batch, MagicMock())
    assert not extractor.ignored_topics
    return saving_path / name / f"{name}.ulg"


def _data_timestamps(path) -> list:
    """The timestamps (us) of the data records of a file, in the order they are stored."""
    data, offset, stamps = path.read_bytes(), 16, []
    while offset < len(data):
        size, msg_type = struct.unpack_from("<HB", data, offset)
        if msg_type == ULog.MSG_TYPE_DATA:
            # The timestamp is the first field, after the record header and the topic id
            stamps.append(struct.unpack_from("<Q", data, offset + 5)[0])
        offset += 3 + size
    return stamps


def _kept(metadata: ULogSchemaMetadata) -> dict:
    """The `_ulog_` metadata of a topic without the counters of the rows it dropped."""
    return {
        key: value
        for key, value in metadata.fields.items()
        if not key.startswith("rows_dropped")
    }


# --- Loader ---


def test_resolve_topic():
    """A valid `_ulog_` block gives an adapter, a missing or wrong one is rejected."""
    loader = MosaicoToULogLoader(None, "flight")

    resolution = loader._resolve_topic(_handler(ULOG_METADATA))
    assert resolution.is_accepted
    assert resolution.native_msg_type == "baro"

    for malformed in ({}, {**ULOG_METADATA, "multi_id": "0"}):
        resolution = loader._resolve_topic(_handler(malformed))
        assert resolution.status is TopicStatus.MALFORMED_METADATA


# --- Writer ---


def test_round_trip(ulog_file, tmp_path, monkeypatch):
    """
    A file written from what the ingestion stores is ingested back unchanged: topics,
    formats, rows, timestamps and file-level records, with its data records in time
    order. It holds whatever the size of the batches and the order and ids of the
    topics, also when dropouts and changed parameters, which have no time of their own,
    come before the rows with the same timestamp.
    """
    sequence, topics = _ingest(ulog_file)
    # The writer writes to the file at every batch: as many partial writes as possible,
    # with the rows at the timestamp of the next batch held back each time
    monkeypatch.setattr("mosaicolabs.bridges.ulog.ulog_file._FLUSH_BYTES", 0)

    cases = (
        ("whole", list(topics), 100_000),
        ("backward", list(topics)[::-1], 3),
        ("rows", list(topics), 1),
        ("rows_backward", list(topics)[::-1], 1),
    )
    for name, order, size in cases:
        written = _extract(tmp_path, name, sequence, topics, order, size)
        stamps = _data_timestamps(written)
        assert stamps == sorted(stamps), name

        written_sequence, written_topics = _ingest(written)
        assert written_topics.keys() == topics.keys()
        for topic, (metadata, _, rows) in topics.items():
            assert written_topics[topic][2].to_pylist() == rows.to_pylist(), topic
            assert _kept(written_topics[topic][0]) == _kept(metadata), topic
        # The rows without a valid timestamp were dropped by the first ingestion
        assert written_sequence == {
            **sequence,
            "ingestion": {
                **sequence["ingestion"],
                "source_file": written.name,
                "rows_dropped_zero_ts": 0,
            },
        }


def test_parameter_changed_before_any_row(ulog_file, tmp_path):
    """
    A parameter changed before any data record takes the start time of the header, which
    can be later than the first rows (PX4 logs the last samples taken before it): written
    back with the original header, it keeps that time.
    """
    data = ulog_file.read_bytes()
    offset = 16
    while True:  # the data section starts with the first subscription
        size, msg_type = struct.unpack_from("<HB", data, offset)
        offset += 3 + size
        if msg_type == ULog.MSG_TYPE_ADD_LOGGED_MSG:
            break
    key = b"int32_t P_BOOT"
    parameter = struct.pack("<HBB", 1 + len(key) + 4, ULog.MSG_TYPE_PARAMETER, len(key))
    path = tmp_path / "late_start.ulg"
    path.write_bytes(
        data[:8]
        + struct.pack("<Q", 123)  # after the first rows, at no row's timestamp
        + data[16:offset]
        + parameter
        + key
        + struct.pack("<i", 7)
        + data[offset:]
    )

    sequence, topics = _ingest(path)
    written = _extract(tmp_path, "late_start", sequence, topics, list(topics), 100_000)
    written_sequence, written_topics = _ingest(written)

    changed = topics["/ulog/changed_parameters"][2]
    written_changed = written_topics["/ulog/changed_parameters"][2]
    assert changed["timestamp_ns"][0].as_py() == 123_000
    assert written_changed.to_pylist() == changed.to_pylist()
    assert written_sequence["start_timestamp_ns"] == sequence["start_timestamp_ns"]


def test_text_and_sync_records(tmp_path):
    """
    `char[N]` text is written as UTF-8 and cut to the size of the field, and a sync record
    closes every half second holding rows. A sequence without `_ulog_` block is written too.
    """
    metadata = ULogSchemaMetadata(
        message_name="note",
        multi_id=0,
        format_def="note:uint64_t timestamp;char[4] text;",
        nested_formats={},
    )
    rows = pa.RecordBatch.from_pydict(
        {
            "timestamp_ns": [1_000, 2_000, 600_000_000],
            "text": ["é!", "abcdef", ""],
        }
    )
    with ULogFileWriter(tmp_path / "flight", {}, [metadata]) as writer:
        msg_id = writer.register_or_get_msg_id(metadata)
        assert writer.register_or_get_msg_id(metadata) == msg_id
        writer.write(msg_id, rows)

    written = tmp_path / "flight" / "flight.ulg"
    assert list(written.parent.iterdir()) == [written]  # no temporary file left
    assert written.read_bytes().count(ULog.SYNC_BYTES) == 2
    with ULogLoader(written, MAX_BATCH_SIZE_BYTES) as loader:
        texts = [
            row["text"]
            for msg in loader
            for row in pa.Table.from_batches(list(msg.data)).to_pylist()
        ]
    assert texts == ["é!", "abcd", ""]


@pytest.mark.parametrize("preexisting", [False, True])
def test_failed_extraction_leaves_no_file(tmp_path, preexisting):
    """An error leaves no ULog file and removes only a new, empty directory."""
    output = tmp_path / "flight"
    if preexisting:
        output.mkdir()
    metadata = ULogSchemaMetadata(**ULOG_METADATA)
    rows = pa.RecordBatch.from_pydict({"timestamp_ns": [1_000], "p": [1.0]})
    with pytest.raises(ValueError, match="interrupted"):
        with ULogFileWriter(output, {}, [metadata]) as writer:
            writer.write(writer.register_or_get_msg_id(metadata), rows)
            raise ValueError("interrupted")
    if preexisting:
        assert list(output.iterdir()) == []
    else:
        assert not output.exists()


def test_failed_extraction_keeps_nonempty_directory(tmp_path):
    """A file added to the output directory during extraction is preserved."""
    output = tmp_path / "flight"
    sibling = output / "notes.txt"
    with pytest.raises(ValueError, match="interrupted"):
        with ULogFileWriter(output, {}, []):
            sibling.touch()
            raise ValueError("interrupted")
    assert list(output.iterdir()) == [sibling]


def test_failed_writer_initialization_leaves_no_output(tmp_path):
    """Invalid info metadata interrupts definition writing after the file opens."""
    output = tmp_path / "flight"
    with pytest.raises(KeyError, match="sys_name"):
        ULogFileWriter(output, {"info": {"sys_name": "PX4"}}, [])
    assert not output.exists()


# --- Extractor ---


def test_failing_topic_is_skipped(tmp_path):
    """A topic that cannot be converted is dropped once, and the bars keep moving."""
    extractor = ULogSequenceExtractor(
        ULogExtractorConfig(saving_path=tmp_path, sequence_name="flight")
    )
    writer, ms_loader, ui = MagicMock(), MagicMock(), MagicMock()
    to_native_batch = ms_loader.resolve_adapter.return_value.to_native_batch
    batch = pa.RecordBatch.from_pydict({"timestamp_ns": [1, 2, 3]})

    extractor._process_message(writer, ms_loader, "/baro/0", batch, ui)
    writer.write.assert_called_once_with(
        writer.register_or_get_msg_id.return_value, to_native_batch.return_value
    )
    ui.advance_all.assert_called_once_with("/baro/0", 3)

    to_native_batch.side_effect = ValueError("bad batch")
    for _ in range(2):
        extractor._process_message(writer, ms_loader, "/baro/0", batch, ui)

    assert extractor.ignored_topics == {"/baro/0"}
    assert to_native_batch.call_count == 2  # the batch after the failure is skipped
    assert writer.write.call_count == 1
    assert ui.advance_all.call_count == 1
    assert ui.advance_global.call_count == 2


def test_overwrite_keeps_previous_file_until_complete(tmp_path, monkeypatch):
    """With `overwrite`, the previous file stays until the new one is complete."""
    previous = tmp_path / "flight" / "flight.ulg"
    previous.parent.mkdir()
    previous.write_bytes(b"previous")
    monkeypatch.setattr(
        MosaicoClient, "connect", MagicMock(side_effect=ConnectionError)
    )
    extractor = ULogSequenceExtractor(
        ULogExtractorConfig(
            saving_path=tmp_path, sequence_name="flight", overwrite=True
        )
    )

    with pytest.raises(ConnectionError):
        extractor.run()
    assert previous.read_bytes() == b"previous"

    with ULogFileWriter(extractor._prepare_output_path(), {}, []):
        pass
    assert previous.read_bytes().startswith(b"ULog")
