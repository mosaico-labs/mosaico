import pytest

from mosaicolabs.bridges.base_injector import InjectionStatus
from mosaicolabs.bridges.ulog import ULogInjector, ULogLoader
from mosaicolabs.comm.mosaico_client import MosaicoClient

# In both logs, and without NaN values in its first row
FIRST_ROW_TOPIC = "/sensor_combined/0"


def test_ulog_injection(mosaico_client, ulog_config, monkeypatch):
    """The whole file lands on the server: topics, row counts, `_ulog_` and sequence metadata."""
    # A small batch limit, so that the larger topics are written in several chunks
    monkeypatch.setattr(MosaicoClient, "max_batch_size_bytes", 64 * 1024)
    ulog_file, sequence_name = ulog_config.file_path, ulog_config.sequence_name

    # A limit larger than any topic of the two logs: the first chunk has the first row
    with ULogLoader(ulog_file, 64 * 1024 * 1024) as loader:
        expected = {
            t: (
                loader.msg_count(t),
                loader.topic_schema_metadata(t)
                .update(source_file=ulog_file.name)
                .fields,
            )
            for t in loader.topics
        }
        first_row = next(
            next(msg.data) for msg in loader if msg.topic_name == FIRST_ROW_TOPIC
        ).slice(0, 1)

    try:
        assert ULogInjector(ulog_config).run() is InjectionStatus.COMPLETED

        seq = mosaico_client.sequence_handler(sequence_name)
        assert seq is not None
        assert sorted(seq.topics) == sorted(expected)
        assert "/ulog/logging" in seq.topics
        assert seq.user_metadata["_ulog_"]["ingestion"]["source_file"] == ulog_file.name

        for topic, (n_rows, ulog_meta) in expected.items():
            t_handler = seq.get_topic_handler(topic)
            assert t_handler.user_metadata["_ulog_"] == ulog_meta
            assert t_handler.get_data_streamer().msg_count == n_rows

        streamer = seq.get_topic_handler(FIRST_ROW_TOPIC).get_data_streamer()
        assert next(iter(streamer))._to_pa_record_batch().to_pylist() == (
            first_row.to_pylist()
        )
    finally:
        if mosaico_client.sequence_exists(sequence_name):
            mosaico_client.sequence_delete(sequence_name, recursive=True)


def test_ulog_dry_run_and_unsupported_update(ulog_config):
    """A dry run never connects; `update_if_exists` is rejected (one file = one sequence)."""
    ulog_config.dry_run = True
    assert ULogInjector(ulog_config).run() is InjectionStatus.DRY_RUN

    ulog_config.update_if_exists = True
    with pytest.raises(ValueError, match="update_if_exists"):
        ULogInjector(ulog_config).run()
