import pyarrow as pa
import pytest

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


def test_ulog_round_trip(ulog_file, extractor_config):
    """
    A log injected into Mosaico and extracted back is ingested unchanged: topics,
    formats, rows, timestamps and file-level records.
    """
    ULogSequenceExtractor(extractor_config).run()

    sequence, topics = _ingest(ulog_file)
    written_sequence, written_topics = _ingest(_written(extractor_config))

    assert written_topics.keys() == topics.keys()
    for topic, (metadata, rows) in topics.items():
        written_metadata, written_rows = written_topics[topic]
        # repr, since NaN values never compare equal
        assert repr(written_rows) == repr(rows), topic
        # The rows without a valid timestamp were dropped by the first ingestion
        for key in metadata:
            if not key.startswith("rows_dropped"):
                assert written_metadata[key] == metadata[key], (topic, key)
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
