from contextlib import contextmanager
from types import SimpleNamespace

import pytest

import mosaicolabs.bridges.lerobot.injector as injector_module
from mosaicolabs.bridges.base_injector import InjectionStatus
from mosaicolabs.bridges.lerobot import (
    LeRobotInjectionConfig,
    LeRobotInjector,
    LeRobotQualityThresholds,
)
from mosaicolabs.enum.session_status import SessionStatus

from .config import (
    EPISODE_LENGTHS,
    STATE_COLUMN_NAME,
    lengthen_first_episode,
)


@pytest.fixture
def offline(monkeypatch):
    """Runs the injector without a server: the client only reports its batch size, and
    every episode that passes the validation is reported as uploaded."""

    @contextmanager
    def connect(**kwargs):
        yield SimpleNamespace(max_batch_size_bytes=4 * 1024 * 1024)

    monkeypatch.setattr(injector_module.MosaicoClient, "connect", connect)
    monkeypatch.setattr(
        LeRobotInjector, "_upload_episode", lambda self, mclient, loader, ui: True
    )


@pytest.fixture
def recording_client(monkeypatch):
    """Runs the injector without a server, recording the metadata of every sequence created."""
    sequences = {}

    class _SequenceWriter:
        status = SessionStatus.Finalized

        def __enter__(self):
            return self

        def __exit__(self, *exc_info):
            return False

    def sequence_create(sequence_name, metadata, on_error):
        sequences[sequence_name] = metadata
        return _SequenceWriter()

    @contextmanager
    def connect(**kwargs):
        yield SimpleNamespace(
            max_batch_size_bytes=4 * 1024 * 1024,
            sequence_create=sequence_create,
        )

    monkeypatch.setattr(injector_module.MosaicoClient, "connect", connect)
    monkeypatch.setattr(LeRobotInjector, "_upload_batch", lambda *args: None)
    return sequences


def _injector(root, episodes=None, dry_run=False) -> LeRobotInjector:
    return LeRobotInjector(
        LeRobotInjectionConfig(
            file_path=root, sequence_name="seq", episodes=episodes, dry_run=dry_run
        )
    )


def _fail_upload_of(monkeypatch, episode_index, error=None):
    """The upload of `episode_index` fails, or raises `error` if given."""

    def upload(self, mclient, loader, ui):
        if loader.episode_index != episode_index:
            return True
        if error is not None:
            raise error
        return False

    monkeypatch.setattr(LeRobotInjector, "_upload_episode", upload)


def test_failed_episodes_is_empty_before_a_run(lerobot_dataset):
    assert _injector(lerobot_dataset).failed_episodes == []


def test_no_failed_episodes_when_every_episode_is_ingested(offline, lerobot_dataset):
    injector = _injector(lerobot_dataset)

    assert injector.run() is InjectionStatus.COMPLETED
    assert injector.failed_episodes == []


def test_failed_episodes_lists_the_skipped_episode(offline, lerobot_dataset_factory):
    root = lerobot_dataset_factory()
    lengthen_first_episode(root)
    injector = _injector(root)

    assert injector.run() is InjectionStatus.PARTIAL
    assert injector.failed_episodes == [0]


def test_failed_episodes_lists_an_episode_that_failed_to_upload(
    monkeypatch, offline, lerobot_dataset
):
    _fail_upload_of(monkeypatch, 1)
    injector = _injector(lerobot_dataset)

    assert injector.run() is InjectionStatus.PARTIAL
    assert injector.failed_episodes == [1]
    assert injector.ingested_episodes == [0, 2]


def test_run_raises_when_every_episode_fails(monkeypatch, offline, lerobot_dataset):
    monkeypatch.setattr(
        LeRobotInjector, "_upload_episode", lambda self, mclient, loader, ui: False
    )
    injector = _injector(lerobot_dataset)

    with pytest.raises(RuntimeError):
        injector.run()
    assert injector.failed_episodes == list(range(len(EPISODE_LENGTHS)))


def test_every_ingested_episode_carries_its_quality_flags(
    recording_client, lerobot_dataset
):
    config = LeRobotInjectionConfig(
        file_path=lerobot_dataset,
        sequence_name="seq",
        quality_thresholds=LeRobotQualityThresholds(min_duration_s=0.3),
    )

    assert LeRobotInjector(config).run() is InjectionStatus.COMPLETED

    quality = {
        sequence_name: metadata["_lerobot_"]["quality"]
        for sequence_name, metadata in recording_client.items()
    }
    assert quality["seq_episode_000000"]["flags"] == []
    assert quality["seq_episode_000001"]["flags"] == []
    assert quality["seq_episode_000002"]["flags"] == ["short_episode"]
    for metadata in recording_client.values():
        assert "_quality_" not in metadata
    for block in quality.values():
        assert block["version"] == 1
        assert block["thresholds"]["min_duration_s"] == 0.3


def test_quality_checks_ignore_the_filtered_out_columns(
    recording_client, lerobot_dataset_factory
):
    root = lerobot_dataset_factory()
    config = LeRobotInjectionConfig(
        file_path=root,
        sequence_name="seq",
        column_names=[f"!{STATE_COLUMN_NAME}"],
        quality_thresholds=LeRobotQualityThresholds(min_duration_s=0.0),
    )

    assert LeRobotInjector(config).run() is InjectionStatus.COMPLETED

    for metadata in recording_client.values():
        quality = metadata["_lerobot_"]["quality"]
        assert quality["flags"] == []
        assert not any(STATE_COLUMN_NAME in check for check in quality["checks"])


def test_a_skipped_episode_is_not_assessed_for_quality(
    recording_client, capsys, lerobot_dataset_factory
):
    root = lerobot_dataset_factory()
    lengthen_first_episode(root)
    config = LeRobotInjectionConfig(file_path=root, sequence_name="seq")

    assert LeRobotInjector(config).run() is InjectionStatus.PARTIAL

    stderr = capsys.readouterr().err
    assert "Episode 0 quality flags" not in stderr
    assert "Quality flags: short_episode: 2 episode(s)" in stderr
    assert "seq_episode_000000" not in recording_client


def test_run_leaves_the_config_metadata_unchanged(recording_client, lerobot_dataset):
    metadata = {"operator": "John"}
    config = LeRobotInjectionConfig(
        file_path=lerobot_dataset,
        sequence_name="seq",
        metadata=metadata,
        quality_thresholds=LeRobotQualityThresholds(min_duration_s=0.3),
    )

    assert LeRobotInjector(config).run() is InjectionStatus.COMPLETED

    assert metadata == {"operator": "John"}
    assert recording_client["seq_episode_000002"]["operator"] == "John"
    assert recording_client["seq_episode_000001"]["_lerobot_"]["quality"]["flags"] == []
    assert recording_client["seq_episode_000002"]["_lerobot_"]["quality"]["flags"] == [
        "short_episode"
    ]


def test_only_the_selected_episodes_are_assessed_for_quality(
    recording_client, capsys, lerobot_dataset
):
    config = LeRobotInjectionConfig(
        file_path=lerobot_dataset,
        sequence_name="seq",
        episodes=[0, 1],
        quality_thresholds=LeRobotQualityThresholds(min_duration_s=0.3),
    )

    assert LeRobotInjector(config).run() is InjectionStatus.COMPLETED

    assert "Quality flags: none" in capsys.readouterr().err
    assert sorted(recording_client) == ["seq_episode_000000", "seq_episode_000001"]


def test_dry_run_prints_the_quality_flag_counts(capsys, lerobot_dataset):
    config = LeRobotInjectionConfig(
        file_path=lerobot_dataset,
        quality_thresholds=LeRobotQualityThresholds(min_duration_s=0.3),
        dry_run=True,
    )

    assert LeRobotInjector(config).run() is InjectionStatus.DRY_RUN

    assert "Quality flags: short_episode: 1 episode(s)" in capsys.readouterr().err


def test_a_flagged_episode_logs_one_warning(recording_client, capsys, lerobot_dataset):
    config = LeRobotInjectionConfig(
        file_path=lerobot_dataset,
        sequence_name="seq",
        quality_thresholds=LeRobotQualityThresholds(min_duration_s=0.3),
    )

    assert LeRobotInjector(config).run() is InjectionStatus.COMPLETED

    stderr = capsys.readouterr().err
    assert "Episode 2 quality flags: short_episode" in stderr
    assert "Episode 0 quality flags" not in stderr
    assert "Episode 1 quality flags" not in stderr


def test_ingested_episodes_is_empty_before_a_run(lerobot_dataset):
    assert _injector(lerobot_dataset).ingested_episodes == []


def test_only_the_selected_episodes_are_ingested(offline, lerobot_dataset):
    injector = _injector(lerobot_dataset, episodes=[0, 2])

    assert injector.run() is InjectionStatus.COMPLETED
    assert injector.ingested_episodes == [0, 2]


def test_an_episode_that_is_not_selected_is_not_checked(
    offline, lerobot_dataset_factory
):
    root = lerobot_dataset_factory()
    lengthen_first_episode(root)
    injector = _injector(root, episodes=[1, 2])

    assert injector.run() is InjectionStatus.COMPLETED
    assert injector.failed_episodes == []


def test_run_raises_when_every_selected_episode_fails(
    monkeypatch, offline, lerobot_dataset
):
    _fail_upload_of(monkeypatch, 1)
    injector = _injector(lerobot_dataset, episodes=[1])

    with pytest.raises(RuntimeError):
        injector.run()
    assert injector.failed_episodes == [1]


def test_run_raises_on_an_episode_that_is_not_in_the_dataset(offline, lerobot_dataset):
    with pytest.raises(ValueError):
        _injector(lerobot_dataset, episodes=[0, 9]).run()


def test_ingested_episodes_lists_the_episodes_before_an_interrupt(
    monkeypatch, offline, lerobot_dataset
):
    _fail_upload_of(monkeypatch, 1, KeyboardInterrupt())
    injector = _injector(lerobot_dataset)

    assert injector.run() is InjectionStatus.CANCELLED
    assert injector.ingested_episodes == [0]


def test_failed_episodes_lists_the_episodes_before_an_interrupt(
    monkeypatch, offline, lerobot_dataset_factory
):
    root = lerobot_dataset_factory()
    lengthen_first_episode(root)
    _fail_upload_of(monkeypatch, 2, KeyboardInterrupt())
    injector = _injector(root)

    assert injector.run() is InjectionStatus.CANCELLED
    assert injector.failed_episodes == [0]
    assert injector.ingested_episodes == [1]


def test_dry_run_lists_the_sequences_of_the_selected_episodes(capsys, lerobot_dataset):
    injector = _injector(lerobot_dataset, episodes=[0, 2], dry_run=True)

    assert injector.run() is InjectionStatus.DRY_RUN
    output = " ".join(capsys.readouterr().err.split())
    assert "'seq_episode_000000', 'seq_episode_000002'." in output
    assert "episode_000001" not in output


def test_dry_run_logs_an_episode_that_is_not_in_the_dataset(capsys, lerobot_dataset):
    injector = _injector(lerobot_dataset, episodes=[9], dry_run=True)

    with pytest.raises(ValueError):
        injector.run()
    output = " ".join(capsys.readouterr().err.split())
    # The traceback logged by `run()`, which the CLI relies on
    assert "ValueError: Episodes not found in the dataset: [9]" in output


def test_ingested_episodes_lists_the_episodes_before_a_fatal_error(
    monkeypatch, offline, lerobot_dataset
):
    _fail_upload_of(monkeypatch, 1, ConnectionError("lost"))
    injector = _injector(lerobot_dataset)

    with pytest.raises(ConnectionError):
        injector.run()
    assert injector.ingested_episodes == [0]
