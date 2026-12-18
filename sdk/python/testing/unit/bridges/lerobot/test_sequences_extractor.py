from contextlib import nullcontext
from typing import List, cast

import pytest

from mosaicolabs.bridges.lerobot import sequences_extractor
from mosaicolabs.bridges.lerobot.metadata import LeRobotDatasetMeta, LeRobotInfo
from mosaicolabs.bridges.lerobot.mosaico_loader import (
    LeRobotEpisodeStreamer,
    MosaicoToLeRobotLoader,
)
from mosaicolabs.bridges.lerobot.sequences_extractor import (
    ExtractionStatus,
    LeRobotExtractorConfig,
    LeRobotSequencesExtractor,
    lerobot_sequences_extractor,
)
from mosaicolabs.bridges.lerobot.ui_lerobot import LeRobotProgressManager
from testing.unit.bridges.lerobot.test_writer import (
    TASKS,
    _episode_indexes,
    _info,
    _streamers,
)


def _run_script(
    monkeypatch, tmp_path, status: ExtractionStatus, *args: str
) -> List[LeRobotExtractorConfig]:
    """Runs the script with `LeRobotSequencesExtractor.run` stubbed to return `status`, and
    returns the config it was run with."""
    configs: List[LeRobotExtractorConfig] = []

    def run(self):
        configs.append(self._cfg)
        return status

    monkeypatch.setattr(LeRobotSequencesExtractor, "run", run)
    lerobot_sequences_extractor(
        ["seq_a", "--lerobot-path", str(tmp_path / "out"), *args]
    )
    return configs


def test_partial_extraction_exits_non_zero(monkeypatch, tmp_path):
    with pytest.raises(SystemExit) as exc_info:
        _run_script(monkeypatch, tmp_path, ExtractionStatus.PARTIAL)

    assert exc_info.value.code == 1


def test_completed_extraction_does_not_exit(monkeypatch, tmp_path):
    _run_script(monkeypatch, tmp_path, ExtractionStatus.COMPLETED)


def test_script_limits_of_the_data_files(monkeypatch, tmp_path):
    (default,) = _run_script(monkeypatch, tmp_path, ExtractionStatus.COMPLETED)
    (given,) = _run_script(
        monkeypatch,
        tmp_path,
        ExtractionStatus.COMPLETED,
        "--chunks-size",
        "7",
        "--data-files-size-in-mb",
        "3",
        "--video-files-size-in-mb",
        "5",
    )

    assert (
        default.chunks_size,
        default.data_files_size_in_mb,
        default.video_files_size_in_mb,
    ) == (1000, 100, 200)
    assert (
        given.chunks_size,
        given.data_files_size_in_mb,
        given.video_files_size_in_mb,
    ) == (7, 3, 5)


@pytest.mark.parametrize(
    "flag", ["--chunks-size", "--data-files-size-in-mb", "--video-files-size-in-mb"]
)
def test_script_rejects_a_limit_that_is_not_positive(monkeypatch, tmp_path, flag):
    with pytest.raises(SystemExit) as exc_info:
        _run_script(monkeypatch, tmp_path, ExtractionStatus.COMPLETED, flag, "0")

    assert exc_info.value.code == 2


# --- _write_dataset ---


class _FakeLoader:
    """Stands for a resolved `MosaicoToLeRobotLoader`: the parts `_write_dataset` uses."""

    def __init__(self, info: LeRobotInfo, streamers: List[LeRobotEpisodeStreamer]):
        self.info = info
        self.tasks = TASKS
        self.episodes = [s.episode_metadata for s in streamers]
        self._streamers = streamers

    def __iter__(self):
        return iter(self._streamers)


class _NoUi:
    """Stands for a `LeRobotProgressManager` showing nothing."""

    def __getattr__(self, name):
        return lambda *args, **kwargs: None


def test_write_dataset_stores_the_data_file_of_each_episode(tmp_path, monkeypatch):
    """The `data/chunk_index` and `data/file_index` of `meta/episodes` are those of the data
    file each episode was written to: with a limit of 1 byte, every episode after the first
    one starts a new data file, and a new chunk after `chunks_size` files."""
    monkeypatch.setattr("mosaicolabs.bridges.lerobot.writer._BYTES_PER_MB", 1)
    info = _info(chunks_size=2, data_files_size_in_mb=1)
    loader = _FakeLoader(info, _streamers([3, 2, 4]))
    extractor = LeRobotSequencesExtractor(
        LeRobotExtractorConfig(saving_path=tmp_path, sequence_names=[])
    )

    # Duck-typed: `_write_dataset` only uses what the fakes expose
    extractor._write_dataset(
        cast(MosaicoToLeRobotLoader, loader),
        tmp_path,
        cast(LeRobotProgressManager, _NoUi()),
    )

    meta = LeRobotDatasetMeta.load(tmp_path)
    episodes = [meta.episodes_map[i] for i in range(3)]
    assert [(e.data_chunk_index, e.data_file_index) for e in episodes] == [
        (0, 0),
        (0, 1),
        (1, 0),
    ]
    for episode in episodes:
        data_path = info.get_path_to_data(
            tmp_path, episode.data_chunk_index, episode.data_file_index
        )
        assert set(_episode_indexes(data_path)) == {episode.episode_index}


def test_write_dataset_writes_the_limits_of_the_data_files(tmp_path):
    """The `chunks_size` and `data_files_size_in_mb` of the loader `info` are written to
    `meta/info.json`."""
    loader = _FakeLoader(
        _info(chunks_size=2, data_files_size_in_mb=50), _streamers([3])
    )
    extractor = LeRobotSequencesExtractor(
        LeRobotExtractorConfig(saving_path=tmp_path, sequence_names=[])
    )

    extractor._write_dataset(
        cast(MosaicoToLeRobotLoader, loader),
        tmp_path,
        cast(LeRobotProgressManager, _NoUi()),
    )

    meta = LeRobotDatasetMeta.load(tmp_path)
    assert (meta.info.chunks_size, meta.info.data_files_size_in_mb) == (2, 50)


class _StopRun(Exception):
    """Stops `run` once the loader is created."""


@pytest.mark.parametrize(
    "limits, expected",
    [
        ({}, (1000, 100, 200)),
        (
            {"chunks_size": 7, "data_files_size_in_mb": 3, "video_files_size_in_mb": 5},
            (7, 3, 5),
        ),
    ],
    ids=["defaults", "config"],
)
def test_run_gives_the_limits_of_the_config_to_the_loader(
    monkeypatch, tmp_path, limits, expected
):
    """The limits of the config, LeRobot's defaults if not set, are given to the loader, which
    writes them to the `info` of the exported dataset."""
    loader_kwargs = {}

    def fake_loader(client, sequence_names, **kwargs):
        loader_kwargs.update(kwargs)
        raise _StopRun

    monkeypatch.setattr(sequences_extractor, "MosaicoToLeRobotLoader", fake_loader)
    monkeypatch.setattr(
        sequences_extractor.MosaicoClient, "connect", lambda **kwargs: nullcontext()
    )
    extractor = LeRobotSequencesExtractor(
        LeRobotExtractorConfig(saving_path=tmp_path, sequence_names=["seq_a"], **limits)
    )

    with pytest.raises(_StopRun):
        extractor.run()

    assert (
        loader_kwargs["chunks_size"],
        loader_kwargs["data_files_size_in_mb"],
        loader_kwargs["video_files_size_in_mb"],
    ) == expected


@pytest.mark.parametrize(
    "name", ["chunks_size", "data_files_size_in_mb", "video_files_size_in_mb"]
)
def test_config_rejects_a_limit_that_is_not_positive(tmp_path, name):
    with pytest.raises(ValueError, match=f"`{name}` must be greater than 0"):
        LeRobotExtractorConfig(saving_path=tmp_path, sequence_names=[], **{name: 0})


@pytest.mark.parametrize(
    "name", ["chunks_size", "data_files_size_in_mb", "video_files_size_in_mb"]
)
def test_loader_rejects_a_limit_that_is_not_positive(name):
    """Checked when the loader is created, before any sequence is fetched."""
    with pytest.raises(ValueError, match=f"`{name}` must be greater than 0"):
        MosaicoToLeRobotLoader(
            cast(sequences_extractor.MosaicoClient, None), [], **{name: 0}
        )
