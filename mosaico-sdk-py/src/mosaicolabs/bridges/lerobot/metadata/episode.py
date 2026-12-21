"""
The episodes of a LeRobot dataset: the rows of the `meta/episodes/chunk-XXX/file-XXX.parquet`
files.
"""

from dataclasses import asdict, dataclass, field, fields, replace
from typing import Any, ClassVar, Dict, List, Optional

_STATS_COLUMN_PREFIX = "stats/"
_VIDEOS_COLUMN_PREFIX = "videos/"


@dataclass(frozen=True)
class LeRobotEpisodeVideo:
    """
    The video metadata of an episode for one video feature: which `.mp4` file holds its
    frames (`chunk_index`, `file_index`) and which time range of that file is the episode
    (`from_timestamp` to `to_timestamp`). One video file can hold several episodes back to back.

    Read from the `videos/<feature>/<field>` columns of the episode row in `meta/episodes`.
    """

    chunk_index: int
    """The chunk index of the video file holding the episode."""

    file_index: int
    """The file index of the video file holding the episode."""

    from_timestamp: float
    """The time of the first frame of the episode in the video file, in seconds."""

    to_timestamp: float
    """The time of the end of the episode in the video file, in seconds."""

    @classmethod
    def from_dict(
        cls, feature_key: str, video: Dict[str, Any]
    ) -> "LeRobotEpisodeVideo":
        """
        Creates a `LeRobotEpisodeVideo` from the `videos/<feature_key>/<field>` columns of an
        episode row.

        Args:
            feature_key (str): The video feature (e.g. `observation.images.front`).
            video (Dict[str, Any]): Its columns, keyed by field (`chunk_index`, `file_index`,
                `from_timestamp`, `to_timestamp`).

        Returns:
            LeRobotEpisodeVideo: The parsed video metadata.

        Raises:
            ValueError: If a field is missing.
        """
        missing = [f.name for f in fields(cls) if f.name not in video]
        if missing:
            raise ValueError(
                f"Video '{feature_key}' has no {missing} in 'meta/episodes'."
            )

        return cls(
            chunk_index=video["chunk_index"],
            file_index=video["file_index"],
            from_timestamp=video["from_timestamp"],
            to_timestamp=video["to_timestamp"],
        )


@dataclass(frozen=True)
class LeRobotEpisode:
    """
    An episode of a LeRobot dataset: one row of the `meta/episodes/*.parquet` files.

    LeRobot flattens the nested episode information into column names separated by `/`
    (e.g. `data/chunk_index`, `stats/observation.state/mean`,
    `videos/observation.images.front/chunk_index`).
    """

    episode_index: int
    """The episode index."""

    tasks: List[str]
    """The natural-language tasks performed in the episode."""

    length: int
    """The number of frames of the episode."""

    data_chunk_index: int
    """The chunk index of the data parquet file holding the episode (`data/chunk_index`)."""

    data_file_index: int
    """The file index of the data parquet file holding the episode (`data/file_index`)."""

    dataset_from_index: int
    """The global index of the first frame of the episode (inclusive)."""

    dataset_to_index: int
    """The global index of the last frame of the episode (exclusive)."""

    meta_episodes_chunk_index: Optional[int] = None
    """The chunk index of the episodes parquet file holding this row (`meta/episodes/chunk_index`)."""

    meta_episodes_file_index: Optional[int] = None
    """The file index of the episodes parquet file holding this row (`meta/episodes/file_index`)."""

    stats: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    """
    The per-feature statistics of the episode (the `stats/<feature>/<stat>` columns), empty if
    not known yet: they are then computed from the data file.
    """

    videos_metadata: Dict[str, LeRobotEpisodeVideo] = field(default_factory=dict)
    """
    The location of the episode in the video file of each video feature (the
    `videos/<feature>/<field>` columns), keyed by feature. Empty if the dataset has no video.
    """

    _REQUIRED_COLUMNS: ClassVar[Dict[str, str]] = {
        "episode_index": "episode_index",
        "tasks": "tasks",
        "length": "length",
        "data/chunk_index": "data_chunk_index",
        "data/file_index": "data_file_index",
        "dataset_from_index": "dataset_from_index",
        "dataset_to_index": "dataset_to_index",
    }
    _OPTIONAL_COLUMNS: ClassVar[Dict[str, str]] = {
        "meta/episodes/chunk_index": "meta_episodes_chunk_index",
        "meta/episodes/file_index": "meta_episodes_file_index",
    }

    @classmethod
    def from_row(cls, row: Dict[str, Any]) -> "LeRobotEpisode":
        """
        Creates a `LeRobotEpisode` from a row of the `meta/episodes/*.parquet` files.

        Args:
            row (Dict[str, Any]): The row, as returned by `pyarrow.Table.to_pylist()`.

        Returns:
            LeRobotEpisode: The parsed episode.

        Raises:
            ValueError: If a required column is missing, or the `videos/<feature>/<field>`
                columns of a video feature miss a field (see `LeRobotEpisodeVideo.from_dict`).
        """
        missing = [col for col in cls._REQUIRED_COLUMNS if col not in row]
        if missing:
            raise ValueError(
                f"Episode row is missing the required columns {missing}. "
                f"Available columns: {sorted(row)}"
            )

        values: Dict[str, Any] = {
            attr: row[col] for col, attr in cls._REQUIRED_COLUMNS.items()
        }
        values.update(
            {
                attr: row[col]
                for col, attr in cls._OPTIONAL_COLUMNS.items()
                if col in row
            }
        )

        stats: Dict[str, Dict[str, Any]] = {}
        videos: Dict[str, Dict[str, Any]] = {}
        for col, value in row.items():
            # Feature names contain '.', not '/': the stat or field name is the last component
            if col.startswith(_STATS_COLUMN_PREFIX):
                feature, _, stat = col[len(_STATS_COLUMN_PREFIX) :].rpartition("/")
                stats.setdefault(feature, {})[stat] = value
            elif col.startswith(_VIDEOS_COLUMN_PREFIX):
                feature_key, _, name = col[len(_VIDEOS_COLUMN_PREFIX) :].rpartition("/")
                videos.setdefault(feature_key, {})[name] = value

        return cls(
            stats=stats,
            videos_metadata={
                feature_key: LeRobotEpisodeVideo.from_dict(feature_key, video)
                for feature_key, video in videos.items()
            },
            **values,
        )

    def to_row(self) -> Dict[str, Any]:
        """
        Returns the episode as a row of the `meta/episodes/*.parquet` files: the opposite of
        `from_row`. The optional columns are only set if not `None`, and the stats and videos
        are flattened into `stats/<feature>/<stat>` and `videos/<feature>/<field>` columns.

        Returns:
            Dict[str, Any]: The row, as `pyarrow.Table.from_pylist()` takes it.
        """
        row: Dict[str, Any] = {
            col: getattr(self, attr) for col, attr in self._REQUIRED_COLUMNS.items()
        }
        row.update(
            {
                col: getattr(self, attr)
                for col, attr in self._OPTIONAL_COLUMNS.items()
                if getattr(self, attr) is not None
            }
        )
        for feature_key, feature_stats in self.stats.items():
            for stat, value in feature_stats.items():
                row[f"{_STATS_COLUMN_PREFIX}{feature_key}/{stat}"] = value
        for feature_key, video in self.videos_metadata.items():
            for name, value in asdict(video).items():
                row[f"{_VIDEOS_COLUMN_PREFIX}{feature_key}/{name}"] = value
        return row

    @property
    def sampled_frame_indices(self) -> List[int]:
        """
        The frames whose images go into the stats of the episode, as LeRobot picks them:
        evenly spaced from the first frame to the last. All the frames of an episode shorter
        than 100 frames, else `length ** 0.75` of them, at least 100 and at most 10,000.

        Returns:
            List[int]: The `frame_index` of the sampled frames, in increasing order.
        """
        num_samples = max(min(100, self.length), min(int(self.length**0.75), 10_000))
        step = (self.length - 1) / max(num_samples - 1, 1)

        return [round(i * step) for i in range(num_samples)]

    def drop_features(self, to_drop: List[str]) -> "LeRobotEpisode":
        """
        Returns a copy of the episode without the stats and videos of the given features.
        Unknown features are ignored, and this episode is left unchanged.

        Args:
            to_drop (List[str]): The names of the features to drop.

        Returns:
            LeRobotEpisode: The episode without the stats and videos of the given features.
        """
        return replace(
            self,
            stats={
                key: value for key, value in self.stats.items() if key not in to_drop
            },
            videos_metadata={
                key: value
                for key, value in self.videos_metadata.items()
                if key not in to_drop
            },
        )
