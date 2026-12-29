"""
Integration tests of the LeRobot dataset extraction: the example dataset is ingested by the
`LeRobotInjector`, one sequence per episode, then exported back by the
`LeRobotSequencesExtractor` and compared with it.
"""

import io
import json
import shutil
from dataclasses import replace
from pathlib import Path
from typing import Dict, Iterator, List, Optional, Sequence

import av
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest
from PIL import Image as PILImage

from mosaicolabs.bridges.base_injector import InjectionStatus
from mosaicolabs.bridges.lerobot import writer
from mosaicolabs.bridges.lerobot.injector import (
    LeRobotInjectionConfig,
    LeRobotInjector,
)
from mosaicolabs.bridges.lerobot.metadata import LeRobotDatasetMeta
from mosaicolabs.bridges.lerobot.reader import LeRobotReader
from mosaicolabs.bridges.lerobot.sequences_extractor import (
    _VIDEO_SAMPLES_FILE,
    ExtractionStatus,
    LeRobotExtractorConfig,
    LeRobotSequencesExtractor,
)
from mosaicolabs.bridges.lerobot.validation import validate_episode
from mosaicolabs.comm import MosaicoClient
from testing.unit.bridges.lerobot.config import (
    ACTION_COLUMN_NAME,
    EPISODE_LENGTHS,
    IMAGE_HEIGHT,
    IMAGE_WIDTH,
    VIDEO_COLUMN_NAME,
    VIDEO_PIXEL_TOLERANCE,
    episode_frames,
    make_lerobot_dataset,
    video_frame_value,
)

SEQUENCE_PREFIX = "lerobot_extraction"

FILTERED_SEQUENCE_PREFIX = "lerobot_extraction_filtered"
"""The prefix of the sequences ingested without the `action` column."""

VIDEO_SEQUENCE_PREFIX = "lerobot_extraction_video"
"""The prefix of the sequences ingested from the example dataset with a video feature."""

MAX_BATCH_SIZE_BYTES = 64 * 1024 * 1024
"""Large enough for every episode of the example dataset to fit in a single batch."""


def _sequence_names(prefix: str) -> List[str]:
    """The sequences the episodes of the example dataset are ingested as with `prefix`, in
    episode order."""
    return [
        f"{prefix}_episode_{episode_index:06d}"
        for episode_index in range(len(EPISODE_LENGTHS))
    ]


SEQUENCE_NAMES = _sequence_names(SEQUENCE_PREFIX)
"""The sequences the episodes of the example dataset are ingested as, in episode order."""

MISSING_SEQUENCE_NAME = f"{SEQUENCE_PREFIX}_missing"

EXPORTED_DATA_FILE = Path("data/chunk-000/file-000.parquet")
"""The data file of the exported dataset, holding all its episodes."""


def _delete_sequences(sequence_names, host, port, api_key_manage, tls_cert_path):
    with MosaicoClient.connect(
        host=host, port=port, tls_cert_path=tls_cert_path, api_key=api_key_manage
    ) as client:
        for sequence_name in sequence_names:
            if client.sequence_exists(sequence_name):
                client.sequence_delete(sequence_name)


def _ingested_sequences(
    prefix: str,
    column_names: Optional[List[str]],
    host,
    port,
    api_key_manage,
    with_tls,
    tls_cert_path,
    lerobot_dataset,
) -> Iterator[List[str]]:
    """Ingests the example LeRobot dataset as the sequences of `prefix`, keeping the columns
    selected by `column_names` (all if None). The sequences are deleted before ingesting and
    after the caller is done with them."""
    sequence_names = _sequence_names(prefix)
    _delete_sequences(sequence_names, host, port, api_key_manage, tls_cert_path)

    status = LeRobotInjector(
        LeRobotInjectionConfig(
            file_path=lerobot_dataset,
            sequence_name=prefix,
            column_names=column_names,
            host=host,
            port=port,
            mosaico_api_key=api_key_manage,
            tls_cert_path=tls_cert_path,
            enable_tls=with_tls,
        )
    ).run()
    assert status is InjectionStatus.COMPLETED

    yield sequence_names

    _delete_sequences(sequence_names, host, port, api_key_manage, tls_cert_path)


def _original_data(root: Path, schema: pa.Schema) -> pa.Table:
    """The rows of the data files of a dataset, in episode order, with the columns and types of
    `schema`."""
    meta = LeRobotDatasetMeta.load(root)
    data_files = dict.fromkeys(meta.get_parquet_file(i) for i in meta.episode_indexes)
    return (
        pa.concat_tables(pq.read_table(f) for f in data_files)
        .select(schema.names)
        .cast(schema)
    )


def _episode_rows(table: pa.Table, episode_index: int) -> pa.Table:
    return table.filter(pc.equal(table.column("episode_index"), episode_index))


def _files(root: Path) -> Dict[Path, bytes]:
    """The content of each file under `root`, by its path relative to `root`."""
    return {p.relative_to(root): p.read_bytes() for p in root.rglob("*") if p.is_file()}


def _tmp_folders(saving_path: Path) -> List[Path]:
    """The temporary folders of the extractions to `saving_path` left next to it."""
    return list(saving_path.parent.glob(f".{saving_path.name}.*"))


@pytest.fixture(scope="module")
def ingested_sequences(
    host, port, api_key_manage, with_tls, tls_cert_path, lerobot_dataset
) -> Iterator[List[str]]:
    """Ingests the example LeRobot dataset, whose sequences are deleted before and after the
    tests of the module."""
    yield from _ingested_sequences(
        SEQUENCE_PREFIX,
        None,
        host,
        port,
        api_key_manage,
        with_tls,
        tls_cert_path,
        lerobot_dataset,
    )


@pytest.fixture(scope="module")
def ingested_filtered_sequences(
    host, port, api_key_manage, with_tls, tls_cert_path, lerobot_dataset
) -> Iterator[List[str]]:
    """Ingests the example LeRobot dataset without its `action` column, whose sequences are
    deleted before and after the tests of the module."""
    yield from _ingested_sequences(
        FILTERED_SEQUENCE_PREFIX,
        [f"!{ACTION_COLUMN_NAME}"],
        host,
        port,
        api_key_manage,
        with_tls,
        tls_cert_path,
        lerobot_dataset,
    )


@pytest.fixture
def extractor_config(
    host, port, api_key_manage, with_tls, tls_cert_path, tmp_path, ingested_sequences
) -> LeRobotExtractorConfig:
    """The config exporting all the ingested sequences to a new folder."""
    return LeRobotExtractorConfig(
        saving_path=tmp_path / "export",
        sequence_names=ingested_sequences,
        host=host,
        port=port,
        mosaico_api_key=api_key_manage,
        tls_cert_path=tls_cert_path,
        enable_tls=with_tls,
    )


@pytest.fixture(scope="module")
def lerobot_video_dataset(tmp_path_factory) -> Path:
    """The example LeRobot dataset with the video feature `VIDEO_COLUMN_NAME`."""
    return make_lerobot_dataset(tmp_path_factory.mktemp("video"), with_video=True)


@pytest.fixture(scope="module")
def ingested_video_sequences(
    host, port, api_key_manage, with_tls, tls_cert_path, lerobot_video_dataset
) -> Iterator[List[str]]:
    """Ingests the example LeRobot dataset with a video feature, whose sequences are deleted
    before and after the tests of the module."""
    yield from _ingested_sequences(
        VIDEO_SEQUENCE_PREFIX,
        None,
        host,
        port,
        api_key_manage,
        with_tls,
        tls_cert_path,
        lerobot_video_dataset,
    )


@pytest.fixture
def video_extractor_config(
    extractor_config, ingested_video_sequences
) -> LeRobotExtractorConfig:
    """The config exporting all the sequences ingested with a video feature to a new folder."""
    return replace(extractor_config, sequence_names=ingested_video_sequences)


@pytest.fixture
def exported_video_dataset(video_extractor_config, monkeypatch) -> Path:
    """Exports the sequences ingested with a video feature, returning the dataset root.
    The video is encoded at crf 10: the export re-encodes the decoded frames, and at a higher
    crf the small colour change between frames is lost."""
    codec_options = writer._video_codec_options
    monkeypatch.setattr(
        writer,
        "_video_codec_options",
        lambda codec, info: {**codec_options(codec, info), "crf": "10"},
    )
    status = LeRobotSequencesExtractor(video_extractor_config).run()
    assert status is ExtractionStatus.COMPLETED
    return video_extractor_config.saving_path / video_extractor_config.dataset_name


def _video_files(root: Path) -> List[Path]:
    """The `.mp4` files of the video feature `VIDEO_COLUMN_NAME` of a dataset."""
    return sorted((root / "videos" / VIDEO_COLUMN_NAME).rglob("*.mp4"))


def _video_feature(root: Path) -> Dict:
    """The video feature `VIDEO_COLUMN_NAME` in the `meta/info.json` of a dataset."""
    info = json.loads((root / "meta" / "info.json").read_text())
    return info["features"][VIDEO_COLUMN_NAME]


@pytest.fixture
def failing_stats(monkeypatch) -> List[Path]:
    """Makes the extraction fail once its data files are written, when computing the stats of
    its episodes. Returns the data files found written when failing."""
    written: List[Path] = []

    def _fail(data_path: Path, *args, **kwargs):
        if data_path.is_file():
            written.append(data_path)
        raise RuntimeError("Injected failure")

    monkeypatch.setattr(
        "mosaicolabs.bridges.lerobot.sequences_extractor.compute_episode_stats", _fail
    )
    return written


@pytest.mark.connection
def test_extraction_recreates_the_dataset(extractor_config, lerobot_dataset):
    """Tests that exporting all the sequences recreates the ingested dataset: its metadata,
    and its rows in a single data file"""
    saving_path = extractor_config.saving_path / extractor_config.dataset_name

    extractor = LeRobotSequencesExtractor(extractor_config)

    assert extractor.run() is ExtractionStatus.COMPLETED
    assert extractor.dropped_sequences == []
    meta = extractor.meta

    assert LeRobotDatasetMeta.load(saving_path) == meta
    assert [e.length for e in meta.episodes_map.values()] == EPISODE_LENGTHS
    assert sorted(
        p.relative_to(saving_path) for p in (saving_path / "data").rglob("*.parquet")
    ) == [EXPORTED_DATA_FILE]

    # `task_index` included: it is rebuilt from the `task` of each frame (see `LeRobotWriter`)
    exported = pq.read_table(saving_path / EXPORTED_DATA_FILE)
    assert exported.equals(_original_data(lerobot_dataset, exported.schema))


def test_extraction_of_a_filtered_ingestion_recreates_the_filtered_dataset(
    extractor_config, ingested_filtered_sequences, lerobot_dataset
):
    """Tests that exporting the sequences ingested without a column recreates the ingested
    dataset without that column: in its metadata (features and episode stats) and in its rows"""
    config = replace(extractor_config, sequence_names=ingested_filtered_sequences)
    saving_path = extractor_config.saving_path / extractor_config.dataset_name

    extractor = LeRobotSequencesExtractor(config)

    assert extractor.run() is ExtractionStatus.COMPLETED
    meta = extractor.meta
    assert LeRobotDatasetMeta.load(saving_path) == meta
    assert [e.length for e in meta.episodes_map.values()] == EPISODE_LENGTHS
    original_meta = LeRobotDatasetMeta.load(lerobot_dataset)
    assert [f.key for f in meta.info.features] == [
        f.key for f in original_meta.info.features if f.key != ACTION_COLUMN_NAME
    ]
    for episode in meta.episodes_map.values():
        assert ACTION_COLUMN_NAME not in episode.stats

    exported = pq.read_table(saving_path / EXPORTED_DATA_FILE)
    assert ACTION_COLUMN_NAME not in exported.column_names
    assert exported.equals(_original_data(lerobot_dataset, exported.schema))


def test_extraction_drops_the_missing_sequences(extractor_config):
    """Tests that a sequence that does not exist is dropped, without stopping the extraction,
    and reported as a partial extraction"""
    config = replace(
        extractor_config,
        sequence_names=[MISSING_SEQUENCE_NAME, SEQUENCE_NAMES[0]],
    )
    extractor = LeRobotSequencesExtractor(config)

    assert extractor.run() is ExtractionStatus.PARTIAL
    assert extractor.dropped_sequences == [MISSING_SEQUENCE_NAME]
    meta = extractor.meta

    assert [e.length for e in meta.episodes_map.values()] == [EPISODE_LENGTHS[0]]

    saving_path = extractor_config.saving_path / extractor_config.dataset_name

    exported = pq.read_table(saving_path / EXPORTED_DATA_FILE)
    assert exported.num_rows == EPISODE_LENGTHS[0]


def test_extraction_without_any_sequence_raises(extractor_config):
    """Tests that an extraction with no sequence to export raises, writing nothing"""
    config = replace(extractor_config, sequence_names=[MISSING_SEQUENCE_NAME])

    with pytest.raises(RuntimeError, match="No episode to export"):
        LeRobotSequencesExtractor(config).run()

    saving_path = extractor_config.saving_path / extractor_config.dataset_name

    assert not saving_path.exists()


def test_extraction_refuses_an_existing_folder(extractor_config):
    """Tests that an existing folder is not replaced without `overwrite`"""
    saving_path = extractor_config.saving_path / extractor_config.dataset_name
    saving_path.mkdir(parents=True)

    with pytest.raises(FileExistsError, match="already exists"):
        LeRobotSequencesExtractor(extractor_config).run()


def test_extraction_overwrites_an_existing_dataset(extractor_config):
    """Tests that an existing LeRobot dataset is replaced with `overwrite`"""
    saving_path = extractor_config.saving_path / extractor_config.dataset_name
    (saving_path / "meta" / "episodes").mkdir(parents=True)
    (saving_path / "meta" / "info.json").write_text("{}")
    (saving_path / "data").mkdir(parents=True)
    stale_file = saving_path / "stale.txt"
    stale_file.write_text("A previous extraction")

    LeRobotSequencesExtractor(replace(extractor_config, overwrite=True)).run()

    assert not stale_file.exists()
    assert (saving_path / EXPORTED_DATA_FILE).is_file()
    assert not _tmp_folders(saving_path)


def test_extraction_overwrites_an_empty_folder(extractor_config):
    """Tests that an existing empty folder is replaced with `overwrite`: it is not a LeRobot
    dataset, but replacing it loses nothing"""
    saving_path = extractor_config.saving_path / extractor_config.dataset_name
    saving_path.mkdir(parents=True)

    status = LeRobotSequencesExtractor(replace(extractor_config, overwrite=True)).run()

    assert status is ExtractionStatus.COMPLETED
    assert (saving_path / EXPORTED_DATA_FILE).is_file()
    assert not _tmp_folders(saving_path)


def test_failed_extraction_leaves_the_existing_dataset_untouched(
    extractor_config, lerobot_dataset, failing_stats
):
    """Tests that an extraction failing with `overwrite` discards its partial files and leaves
    the dataset it would have replaced untouched"""
    saving_path = extractor_config.saving_path / extractor_config.dataset_name
    shutil.copytree(lerobot_dataset, saving_path)
    original = _files(saving_path)

    with pytest.raises(RuntimeError, match="Injected failure"):
        LeRobotSequencesExtractor(replace(extractor_config, overwrite=True)).run()

    assert _files(saving_path) == original
    assert not _tmp_folders(saving_path)


def test_failed_extraction_writes_nothing(extractor_config, failing_stats):
    """Tests that an extraction failing to a new folder discards its partial files, without
    creating the folder"""
    saving_path = extractor_config.saving_path / extractor_config.dataset_name

    with pytest.raises(RuntimeError, match="Injected failure"):
        LeRobotSequencesExtractor(extractor_config).run()

    assert failing_stats, "The extraction failed before writing its data files"
    assert not saving_path.exists()
    assert not _tmp_folders(saving_path)


def test_extraction_refuses_to_overwrite_a_folder_that_is_not_a_dataset(
    extractor_config,
):
    """Tests that a non-empty folder that is not a LeRobot dataset is not replaced, even
    with `overwrite`"""
    saving_path = extractor_config.saving_path / extractor_config.dataset_name
    saving_path.mkdir(parents=True)
    other_file = saving_path / "other.txt"
    other_file.write_text("Not a LeRobot dataset")

    with pytest.raises(ValueError, match="not a LeRobot dataset"):
        LeRobotSequencesExtractor(replace(extractor_config, overwrite=True)).run()

    assert other_file.exists()


def test_extraction_recreates_the_video_feature(
    video_extractor_config, lerobot_video_dataset
):
    """Tests that exporting the sequences ingested with a video feature recreates it: in
    `meta/info.json`, as `.mp4` files, and as the time range of each episode in them"""
    saving_path = (
        video_extractor_config.saving_path / video_extractor_config.dataset_name
    )

    extractor = LeRobotSequencesExtractor(video_extractor_config)

    assert extractor.run() is ExtractionStatus.COMPLETED
    assert extractor.dropped_sequences == []
    assert _video_feature(saving_path) == _video_feature(lerobot_video_dataset)
    assert _video_files(saving_path)

    exported = LeRobotDatasetMeta.load(saving_path).episodes_map.values()
    source = LeRobotDatasetMeta.load(lerobot_video_dataset).episodes_map.values()
    assert [e.length for e in exported] == [e.length for e in source]
    for exported_episode, source_episode in zip(exported, source):
        video = exported_episode.videos_metadata[VIDEO_COLUMN_NAME]
        source_video = source_episode.videos_metadata[VIDEO_COLUMN_NAME]
        assert (
            video.to_timestamp - video.from_timestamp
            == source_video.to_timestamp - source_video.from_timestamp
        )


def _expected_video_stats(indexes: Sequence[int]) -> Dict[str, np.ndarray]:
    """The min, max and mean per channel of the frames `indexes`, in [0, 1], of shape
    `(3, 1, 1)` as LeRobot stores the stats of an image."""
    pixels = np.array([video_frame_value(index) for index in indexes]) / 255
    return {
        name: reduce(pixels, axis=0).reshape(3, 1, 1)
        for name, reduce in (("min", np.min), ("max", np.max), ("mean", np.mean))
    }


def test_extraction_recreates_the_video_frames(exported_video_dataset):
    """Tests that the exported video holds, for each episode, one frame per row with the
    pixels of the ingested frame"""
    reader = LeRobotReader(exported_video_dataset, MAX_BATCH_SIZE_BYTES)

    for episode_index in reader.episode_indexes:
        assert validate_episode(reader, episode_index) == []

        indexes = episode_frames(episode_index)
        batches = reader.iter_video_by_name_batches(episode_index, VIDEO_COLUMN_NAME)
        images = pa.concat_batches([b.data for b in batches]).column("data").to_pylist()
        assert len(images) == len(indexes)
        for index, image in zip(indexes, images):
            np.testing.assert_allclose(
                np.asarray(PILImage.open(io.BytesIO(image)), dtype=int),
                np.full((IMAGE_HEIGHT, IMAGE_WIDTH, 3), video_frame_value(index)),
                atol=VIDEO_PIXEL_TOLERANCE,
                err_msg=f"frame {index}",
            )


def test_extraction_encodes_the_video_as_lerobot(
    exported_video_dataset, lerobot_video_dataset
):
    """Tests that the exported `.mp4` files are encoded as the ingested ones: same codec and
    pixel format, same size and fps, a keyframe every 2 frames"""
    with av.open(str(_video_files(lerobot_video_dataset)[0])) as container:
        source = container.streams.video[0]
        source_codec = source.codec_context.name
        source_pix_fmt = source.codec_context.pix_fmt
        source_size = (source.width, source.height)
        source_rate = source.average_rate

    paths = _video_files(exported_video_dataset)
    assert paths
    for path in paths:
        with av.open(str(path)) as container:
            stream = container.streams.video[0]
            assert stream.codec_context.name == source_codec, path
            assert stream.codec_context.pix_fmt == source_pix_fmt, path
            assert (stream.width, stream.height) == source_size, path
            assert stream.average_rate == source_rate, path

            flags = [p.is_keyframe for p in container.demux(stream) if p.size]
            keyframes = [i for i, is_keyframe in enumerate(flags) if is_keyframe]
            # An episode may also start on a keyframe: no frame is more than 1 past one
            assert keyframes[:1] == [0], path
            gaps = zip(keyframes, keyframes[1:] + [len(flags)])
            assert all(b - a <= 2 for a, b in gaps), path


def test_extraction_computes_the_stats_of_the_video_feature(exported_video_dataset):
    """Tests that the exported video feature has stats, in each episode and in
    `meta/stats.json`, computed from its ingested frames"""
    meta = LeRobotDatasetMeta.load(exported_video_dataset)
    # The ingested frames were decoded from the lossy source video
    atol = VIDEO_PIXEL_TOLERANCE / 255

    for episode_index, episode in meta.episodes_map.items():
        # Every episode is shorter than 100 frames: all its frames are sampled
        indexes = episode_frames(episode_index)
        stats = episode.stats[VIDEO_COLUMN_NAME]
        assert stats["count"] == [len(indexes)]
        for name, expected in _expected_video_stats(indexes).items():
            np.testing.assert_allclose(stats[name], expected, atol=atol, err_msg=name)

    dataset_stats = json.loads(
        (exported_video_dataset / "meta" / "stats.json").read_text()
    )
    stats = dataset_stats[VIDEO_COLUMN_NAME]
    assert stats["count"] == [sum(EPISODE_LENGTHS)]
    for name, expected in _expected_video_stats(range(sum(EPISODE_LENGTHS))).items():
        np.testing.assert_allclose(stats[name], expected, atol=atol, err_msg=name)


def test_extraction_deletes_the_video_samples_file(exported_video_dataset):
    """Tests that the file holding the sampled video frames for the stats is not left in
    the exported dataset"""
    assert not (exported_video_dataset / _VIDEO_SAMPLES_FILE).exists()
