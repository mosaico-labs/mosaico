"""
LeRobot dataset metadata.

This module reads the `meta/` folder of a LeRobot v3.0 dataset and exposes it as typed objects:

- `LeRobotFeature` (`feature.py`): one entry of the `features` dict of `meta/info.json`.
- `LeRobotEpisode` (`episode.py`): one row of the `meta/episodes/chunk-XXX/file-XXX.parquet` files.
- `LeRobotInfo` (`info.py`): the content of `meta/info.json`.
- `LeRobotStats` (`stats.py`): the stats of a feature, in an episode or in the dataset.
- `LeRobotDatasetMeta`: the whole `meta/` folder (`info.json`, the tasks and the episodes),
  read from a dataset folder (`load`) or written to one (`dump`). The stats of an episode
  are those it was read with, or computed from the data files when it has none, and
  `stats.json` is combined from them, when requested (see `stats.py`).
"""

import json
import shutil
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from .episode import LeRobotEpisode, LeRobotEpisodeVideo
from .feature import LeRobotFeature
from .info import LeRobotInfo
from .stats import LeRobotStats

_META_DIR = "meta"
_EPISODES_DIR = "episodes"
_DATA_DIR = "data"
_EPISODES_FILE = "chunk-{chunk_index:03d}/file-{file_index:03d}.parquet"
_INFO_FILE = "info.json"
_STATS_FILE = "stats.json"
_TASKS_FILE = "tasks.parquet"


def _load_json_object(path: Path) -> Dict[str, Any]:
    """Loads a JSON file, raising if its top-level value is not an object."""
    with open(path, "r", encoding="utf-8") as f:
        content = json.load(f)

    if not isinstance(content, dict):
        raise ValueError(
            f"'{path}' is expected to hold a JSON object, but holds a "
            f"`{type(content).__name__}`."
        )
    return content


def _write_parquet(rows: List[Dict[str, Any]], path: Path) -> None:
    """Writes `rows` as a parquet file, with the columns of every row (a missing value is null)."""
    columns = list(dict.fromkeys(key for row in rows for key in row))
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        pa.table({col: [row.get(col) for row in rows] for col in columns}), path
    )


@dataclass(frozen=True)
class LeRobotDatasetMeta:
    """
    The content of the `meta/` folder of a LeRobot v3.0 dataset.
    """

    root: Path
    """The root folder of the dataset."""

    info: LeRobotInfo
    """The content of `meta/info.json`."""

    tasks: List[str]
    """The content of `meta/tasks.parquet`: the dataset tasks, in task index order."""

    episodes_map: Dict[int, LeRobotEpisode]
    """The dataset episodes, keyed by episode index."""

    @property
    def features(self) -> List[LeRobotFeature]:
        """
        The dataset features, in the order of `features` in `meta/info.json`. This is a copy:
        `drop_features` returns the metadata without the given features.
        """
        return list(self.info.features)

    @property
    def codebase_version(self) -> str:
        """The LeRobot dataset format version (`codebase_version` in `meta/info.json`)."""
        return self.info.codebase_version

    @property
    def n_episodes(self) -> int:
        """The total number of episodes (`total_episodes` in `meta/info.json`)."""
        return self.info.total_episodes

    @property
    def episode_indexes(self) -> List[int]:
        """The indexes of the episodes defined in `meta/episodes`, in increasing order."""
        return list(self.episodes_map.keys())

    @property
    def fps(self) -> int:
        """The dataset frame rate (`fps` in `meta/info.json`)."""
        return self.info.fps

    @property
    def column_names(self) -> List[str]:
        """
        The data columns read by the bridge: the image, video and timeseries features. The
        `timestamp` column (the time of every message) and the position of the frames (`index`,
        `frame_index` and `episode_index`, rebuilt on export) are excluded.
        """
        return [
            feature.key
            for feature in self.features
            if feature.is_image() or feature.is_video() or feature.is_timeseries()
        ]

    def get_parquet_file(self, episode_index: int) -> Path:
        """
        Returns the path of the data parquet file holding an episode, as LeRobot finds it: the
        `data_path` template of `meta/info.json` filled with the `data/chunk_index` and
        `data/file_index` of the episode. The file can hold other episodes too.

        Args:
            episode_index (int): The episode index.

        Returns:
            Path: The path of the data file, under `root`.

        Raises:
            ValueError: If the episode is not defined in `meta/episodes`.
        """
        episode = self.episodes_map.get(episode_index)
        if episode is None:
            raise ValueError(
                f"Episode {episode_index} is not defined in 'meta/episodes'."
            )

        return self.info.get_path_to_data(
            self.root, episode.data_chunk_index, episode.data_file_index
        )

    def get_episode_video(
        self, episode_index: int, feature_key: str
    ) -> LeRobotEpisodeVideo:
        """
        Returns the video metadata of an episode for a video feature: the `videos/<feature_key>/...`
        columns of its row in `meta/episodes`.

        Args:
            episode_index (int): The episode index.
            feature_key (str): The video feature (e.g. `observation.images.front`).

        Returns:
            LeRobotEpisodeVideo: The video metadata of the episode.

        Raises:
            ValueError: If the episode is not defined in `meta/episodes`, `feature_key` is not a
                feature of the dataset or not a video feature, or the episode has no video of
                `feature_key`.
        """
        episode = self.episodes_map.get(episode_index)
        if episode is None:
            raise ValueError(
                f"Episode {episode_index} is not defined in '{_META_DIR}/{_EPISODES_DIR}'"
            )

        found_feature = next((f for f in self.features if f.key == feature_key), None)

        if found_feature is None:
            raise ValueError(
                f"The dataset has no feature '{feature_key}' in '{_META_DIR}/{_INFO_FILE}'"
            )

        if not found_feature.is_video():
            raise ValueError(
                f"Feature '{feature_key}' is not a video feature: its dtype is '{found_feature.dtype}'"
            )

        video = episode.videos_metadata.get(feature_key)
        if video is None:
            raise ValueError(
                f"Episode {episode_index} has no video of '{feature_key}' in '{_META_DIR}/{_EPISODES_DIR}'"
            )

        return video

    def get_video_file(self, episode_index: int, feature_key: str) -> Path:
        """
        Returns the path of the video file holding a camera of an episode, as LeRobot finds it:
        the `video_path` template of `meta/info.json` filled with `feature_key` and the
        `videos/<feature_key>/chunk_index` and `file_index` of the episode. The file can hold other
        episodes too.

        Args:
            episode_index (int): The episode index.
            feature_key (str): The video feature (e.g. `observation.images.front`).

        Returns:
            Path: The path of the video file, under `root`.

        Raises:
            ValueError: If `get_episode_video` fails, or the dataset has no `video_path` template.
        """
        video_metadata = self.get_episode_video(episode_index, feature_key)
        return self.info.get_path_to_video(
            self.root,
            feature_key,
            video_metadata.chunk_index,
            video_metadata.file_index,
        )

    def read_schema(self) -> pa.Schema:
        """
        Reads the `pyarrow` schema of the data files from the footer of the data file of the
        first episode: LeRobot writes every data file with the same features.

        Returns:
            pa.Schema: The schema of the data files.

        Raises:
            FileNotFoundError: If the data file of the first episode is missing.
            ValueError: If the dataset has no episode.
        """
        if not self.episode_indexes:
            raise ValueError(
                f"The LeRobot dataset '{self.root}' has no episode in 'meta/episodes': the "
                "schema of its data files cannot be read."
            )

        return pq.read_schema(self.get_parquet_file(self.episode_indexes[0]))

    def n_frames(self, episode_index: Optional[int] = None) -> int:
        """
        Returns the number of frames of an episode (its `length` in `meta/episodes`), or of
        every episode if `episode_index` is `None`.

        Args:
            episode_index (Optional[int]): The episode to count (every episode if `None`).

        Returns:
            int: The number of frames, or 0 if the episode is not defined in `meta/episodes`.
        """
        if episode_index is None:
            return sum(episode.length for episode in self.episodes_map.values())

        episode = self.episodes_map.get(episode_index)
        return episode.length if episode is not None else 0

    def compute_stats(self) -> Optional[Dict[str, Any]]:
        """
        Combines the stats of the episodes into those of the dataset (the content of
        `meta/stats.json`), or `None` if no feature has stats. No data file is read: the
        episodes hold their stats already (on export, computed from the written data, see
        `compute_episode_stats`).

        A feature is combined over the episodes that have stats for it, and a feature without
        any (e.g. a `string`) is left out, as LeRobot does.

        Returns:
            Optional[Dict[str, Any]]: By feature with stats, its stats over the dataset.

        Raises:
            ValueError: If the stats of a feature in an episode are missing or not feasible
                (see `LeRobotStats.from_dict`), or of different shapes in two episodes.
        """
        dataset_stats: Dict[str, Dict[str, List]] = {}
        for feature in self.features:
            # The stats of the feature in each episode that has them
            feature_stats = [
                LeRobotStats.from_dict(episode.stats[feature.key])
                for episode in self.episodes_map.values()
                if feature.key in episode.stats
            ]
            if feature_stats:
                aggregated = LeRobotStats.aggregate(feature_stats)
                dataset_stats[feature.key] = aggregated.to_dict()

        return dataset_stats or None

    def drop_features(self, to_drop: List[str]) -> "LeRobotDatasetMeta":
        """
        Returns a copy of the dataset metadata without the given features: removed from `info`
        and from the stats of every episode. Unknown features are ignored, and this metadata is
        left unchanged, so that it can be shared.

        Args:
            to_drop (List[str]): The names of the features to drop.

        Returns:
            LeRobotDatasetMeta: The dataset metadata without the given features.
        """
        return replace(
            self,
            info=self.info.drop_features(to_drop),
            episodes_map={
                index: episode.drop_features(to_drop)
                for index, episode in self.episodes_map.items()
            },
        )

    @staticmethod
    def is_dataset(path: Path) -> bool:
        """
        Returns whether `path` is the root folder of a LeRobot dataset: it holds
        `meta/info.json`, `meta/episodes/` and `data/`. Only the layout is checked,
        not the content.

        Args:
            path (Path): The folder to check.

        Returns:
            bool: `True` if `path` has the layout of a LeRobot dataset, `False` otherwise.
        """
        meta = path / _META_DIR
        info = meta / _INFO_FILE
        episodes = meta / _EPISODES_DIR
        data = path / _DATA_DIR
        return info.is_file() and episodes.is_dir() and data.is_dir()

    @classmethod
    def load(cls, root: Path) -> "LeRobotDatasetMeta":
        """
        Loads the `meta/` folder of a LeRobot dataset.

        Args:
            root (Path): The root folder of the dataset.

        Returns:
            LeRobotDatasetMeta: The dataset metadata.

        Raises:
            FileNotFoundError: If `meta/`, `meta/info.json`, `meta/tasks.parquet` or the episodes
                parquet files are missing.
            ValueError: If the dataset format version is not supported, or the metadata is malformed.
        """
        meta_dir = Path(root) / _META_DIR
        # `info.json` is parsed, and its version checked, before reading the episodes, whose
        # layout differs in other versions
        info = cls._load_info(meta_dir)

        episodes_files = sorted((meta_dir / _EPISODES_DIR).rglob("*.parquet"))
        if not episodes_files:
            raise FileNotFoundError(
                f"No episodes parquet file found in '{meta_dir / _EPISODES_DIR}'."
            )

        episodes = [
            LeRobotEpisode.from_row(row)
            for episodes_file in episodes_files
            for row in pq.read_table(episodes_file).to_pylist()
        ]
        tasks = pd.read_parquet(meta_dir / _TASKS_FILE).index.tolist()

        return cls.from_data(root, info, episodes, tasks)

    @classmethod
    def from_data(
        cls,
        root: Path,
        info: LeRobotInfo,
        episodes: List[LeRobotEpisode],
        tasks: List[str],
    ) -> "LeRobotDatasetMeta":
        """
        Creates the metadata of a LeRobot dataset from its content, without reading any file.

        Args:
            root (Path): The root folder of the dataset.
            info (LeRobotInfo): The content of `meta/info.json`.
            episodes (List[LeRobotEpisode]): The episodes of the dataset.
            tasks (List[str]): The dataset tasks, in task index order.

        Returns:
            LeRobotDatasetMeta: The dataset metadata.

        Raises:
            ValueError: If an episode is defined more than once.
        """
        episodes_map: Dict[int, LeRobotEpisode] = {}
        for episode in episodes:
            if episode.episode_index in episodes_map:
                raise ValueError(
                    f"Episode {episode.episode_index} is defined more than once in "
                    f"the LeRobot dataset '{root}'."
                )
            episodes_map[episode.episode_index] = episode

        return cls(
            root=Path(root),
            info=info,
            tasks=tasks,
            episodes_map=dict(sorted(episodes_map.items())),
        )

    def dump(self) -> None:
        """
        Writes the `meta/` folder of the dataset under `root`, as `load` reads it:

        - `info.json`, and `stats.json` if `compute_stats` is not `None`;
        - `tasks.parquet`: `tasks`, indexed by task as LeRobot reads them;
        - the episodes parquet files, each episode in the one given by its
          `meta/episodes/chunk_index` and `meta/episodes/file_index` (0 if not set), with
          the stats it holds.

        No data file is read: the episodes are written with the stats they hold (on export,
        computed from the written data, see `compute_episode_stats`). The `meta/` folder is
        removed first: no file of a previous dump is left for `load` to read back.

        Raises:
            ValueError: If the stats of a feature in an episode are missing or not feasible.
        """
        stats = self.compute_stats()

        meta_dir = self.root / _META_DIR

        if meta_dir.exists():
            shutil.rmtree(meta_dir)

        meta_dir.mkdir(parents=True, exist_ok=True)

        (meta_dir / _INFO_FILE).write_text(json.dumps(self.info.to_dict(), indent=4))
        if stats is not None:
            (meta_dir / _STATS_FILE).write_text(json.dumps(stats, indent=4))

        pd.DataFrame(
            {"task_index": range(len(self.tasks))},
            index=pd.Index(self.tasks, name="task"),
        ).to_parquet(meta_dir / _TASKS_FILE)

        # The `meta/episodes` rows, grouped by the episodes file holding them
        files: Dict[Tuple[int, int], List[Dict[str, Any]]] = {}
        for episode in self.episodes_map.values():
            chunk_index = episode.meta_episodes_chunk_index or 0
            file_index = episode.meta_episodes_file_index or 0
            files.setdefault((chunk_index, file_index), []).append(episode.to_row())

        for (chunk_index, file_index), rows in files.items():
            file_name = _EPISODES_FILE.format(
                chunk_index=chunk_index, file_index=file_index
            )
            _write_parquet(rows, meta_dir / _EPISODES_DIR / file_name)

    @staticmethod
    def _load_info(meta_dir: Path) -> LeRobotInfo:
        """
        Loads `meta/info.json`. `meta/stats.json` is not read: the stats of the dataset are
        combined from those of its episodes.

        Args:
            meta_dir (Path): The `meta/` folder of the dataset.

        Returns:
            LeRobotInfo: The parsed `info.json`.

        Raises:
            FileNotFoundError: If `meta_dir` or `meta/info.json` is missing.
            ValueError: If `info.json` does not hold a JSON object, or is not a supported
                LeRobot info (see `LeRobotInfo.from_dict`).
        """
        if not meta_dir.is_dir():
            raise FileNotFoundError(f"'{meta_dir}' is not a directory.")

        info_path = meta_dir / _INFO_FILE
        if not info_path.is_file():
            raise FileNotFoundError(f"'{info_path}' not found.")
        return LeRobotInfo.from_dict(_load_json_object(info_path))
