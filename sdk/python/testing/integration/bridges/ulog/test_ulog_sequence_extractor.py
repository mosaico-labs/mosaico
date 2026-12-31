from collections import defaultdict

import numpy as np
import pyarrow as pa
import pytest
from pyulog import ULog

from mosaicolabs.bridges.base_injector import InjectionStatus
from mosaicolabs.bridges.ulog import ULogInjector, ULogLoader, ULogSequenceExtractor

MAX_BATCH_SIZE_BYTES = 64 * 1024 * 1024
"""Large enough for every topic of the two logs to fit in a single batch."""

# In both logs
TOPIC = "/sensor_combined/0"


def _ingest(path, topics=None) -> tuple:
    """
    What the ingestion reads from a file: the `_ulog_` block of the sequence and, per
    topic, its `_ulog_` metadata and its rows.
    """
    with ULogLoader(path, MAX_BATCH_SIZE_BYTES, topics) as loader:
        rows = {
            msg.topic_name: (
                loader.topic_schema_metadata(msg.topic_name).fields,
                pa.Table.from_batches(list(msg.data)).to_pylist(),
            )
            for msg in loader
        }
        return loader.sequence_metadata().fields, rows


def _written(config):
    """The file `ULogSequenceExtractor` writes for `config`."""
    return config.saving_path / config.sequence_name / f"{config.sequence_name}.ulg"


def _rows(ulog: ULog) -> dict:
    """
    The data rows of a file read with pyulog, per `(format name, multi_id)`: the
    subscriptions of a topic joined and sorted by timestamp, as the ingestion does.
    """
    parts = defaultdict(list)
    for data in ulog.data_list:
        parts[data.name, data.multi_id].append(data.data)
    rows = {}
    for topic, datasets in parts.items():
        fields = {f: np.concatenate([d[f] for d in datasets]) for f in datasets[0]}
        order = np.argsort(fields["timestamp"], kind="stable")
        rows[topic] = {f: values[order] for f, values in fields.items()}
    return rows


def _parameters(ulog: ULog) -> tuple:
    """
    The initial and the changed parameters, with the type of each value: `1 == 1.0`, so
    the values alone would not tell an `int32` from a `float`. Changed parameters with a
    zero timestamp are left out, as the ingestion drops them.
    """
    return (
        {
            name: (type(value), repr(value))
            for name, value in ulog.initial_parameters.items()
        },
        [(t, name, type(v), repr(v)) for t, name, v in ulog.changed_parameters if t],
    )


@pytest.fixture
def extractor_config(mosaico_client, ulog_config, default_ulog_extractor_config):
    """The configuration to extract the sample log, injected for the test as a sequence."""
    sequence_name = ulog_config.sequence_name
    default_ulog_extractor_config.sequence_name = sequence_name
    try:
        assert ULogInjector(ulog_config).run() is InjectionStatus.COMPLETED
        yield default_ulog_extractor_config
    finally:
        if mosaico_client.sequence_exists(sequence_name):
            mosaico_client.sequence_delete(sequence_name)


@pytest.mark.connection
def test_ulog_round_trip(ulog_file, extractor_config):
    """
    A log injected into Mosaico and extracted back, read with pyulog, differs from the
    source only by the rows with a zero timestamp, which the ingestion drops: in both
    sample logs, whole topics (`sensor_preflight`, `test_motor`). Parameters keep their
    types, and formats and file-level records are ingested unchanged.
    """
    ULogSequenceExtractor(extractor_config).run()
    written = _written(extractor_config)

    source, extracted = ULog(str(ulog_file)), ULog(str(written))
    rows, extracted_rows = _rows(source), _rows(extracted)
    assert extracted_rows.keys() <= rows.keys()
    for topic, data in rows.items():
        kept = data["timestamp"] != 0
        if not kept.any():
            assert topic not in extracted_rows, topic
            continue
        assert topic in extracted_rows, topic
        for field, values in data.items():
            np.testing.assert_array_equal(
                extracted_rows[topic][field], values[kept], err_msg=f"{topic} {field}"
            )
    assert _parameters(extracted) == _parameters(source)
    assert extracted.logged_messages == [
        m for m in source.logged_messages if m.timestamp
    ]
    assert extracted.logged_messages_tagged == {
        tag: kept
        for tag, messages in source.logged_messages_tagged.items()
        if (kept := [message for message in messages if message.timestamp])
    }
    assert extracted.dropouts == [d for d in source.dropouts if d.timestamp]

    sequence, topics = _ingest(ulog_file)
    written_sequence, written_topics = _ingest(written)
    for topic, (metadata, _) in topics.items():
        # The rows without a valid timestamp were dropped by the first ingestion
        for key in metadata:
            if not key.startswith("rows_dropped"):
                assert written_topics[topic][0][key] == metadata[key], (topic, key)
    for key in sequence:
        if key != "ingestion":
            assert written_sequence[key] == sequence[key], key
    for key in ("first_timestamp_ns", "last_timestamp_ns"):
        assert written_sequence["ingestion"][key] == sequence["ingestion"][key], key


def test_ulog_topics_and_time_window(ulog_file, extractor_config):
    """Only the requested topics and the rows of the requested time window are written."""
    _, topics = _ingest(ulog_file, TOPIC)
    rows = topics[TOPIC][1]
    start, end = rows[len(rows) // 4]["timestamp_ns"], rows[-1]["timestamp_ns"]

    extractor_config.topics = [TOPIC]
    extractor_config.start_timestamp_ns = start
    extractor_config.end_timestamp_ns = end  # exclusive
    ULogSequenceExtractor(extractor_config).run()

    _, written_topics = _ingest(_written(extractor_config))
    assert list(written_topics) == [TOPIC]
    assert repr(written_topics[TOPIC][1]) == repr(
        [row for row in rows if start <= row["timestamp_ns"] < end]
    )


def test_ulog_overwrite_dry_run_and_missing_sequence(extractor_config):
    """
    A dry run writes nothing, an existing output is replaced only with `overwrite`, and
    a sequence that does not exist is rejected.
    """
    extractor_config.dry_run = True
    ULogSequenceExtractor(extractor_config).run()
    assert not _written(extractor_config).exists()

    extractor_config.dry_run = False
    ULogSequenceExtractor(extractor_config).run()
    assert _written(extractor_config).exists()

    extractor_config.overwrite = False
    with pytest.raises(FileExistsError):
        ULogSequenceExtractor(extractor_config).run()

    extractor_config.overwrite = True
    ULogSequenceExtractor(extractor_config).run()
    assert _written(extractor_config).exists()

    extractor_config.sequence_name = "not-existing-sequence-name"
    with pytest.raises(ValueError):
        ULogSequenceExtractor(extractor_config).run()
