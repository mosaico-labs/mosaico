"""
Fakes of the Mosaico streaming read by `LeRobotEpisodeStreamer`, shared by the unit tests of
the streamer and of the writer: only the batches the topics return matter here.

The real streaming is tested by the integration tests of the LeRobot extraction.
"""

from typing import Dict, List, Optional, cast

import pyarrow as pa

from mosaicolabs import SequenceHandler, TopicBatchStreamer
from mosaicolabs.bridges.lerobot.metadata import LeRobotEpisode
from mosaicolabs.bridges.lerobot.mosaico_loader import LeRobotEpisodeStreamer

SEQUENCE_NAME = "sequence"
"""The name of the sequence of the faked episodes."""


class FakeTopicStreamer:
    """Stands for a `TopicBatchStreamer`: returns its batches, then stops."""

    def __init__(self, batches: List[pa.RecordBatch]):
        self._batches = iter(batches)

    def __next__(self) -> pa.RecordBatch:
        return next(self._batches)

    def close(self):
        pass


class FakeSequenceHandler:
    """Stands for a `SequenceHandler`: the parts `LeRobotEpisodeStreamer` uses."""

    def __init__(self, name: str):
        self._name = name

    @property
    def name(self) -> str:
        return self._name

    def close(self):
        pass


class FakeEpisodeStreamer(LeRobotEpisodeStreamer):
    """A `LeRobotEpisodeStreamer` whose topics stream the given batches. Its streams are
    returned as they are: the episode can be streamed once."""

    def __init__(
        self,
        episode: LeRobotEpisode,
        batches_by_topic: Dict[str, List[pa.RecordBatch]],
    ):
        super().__init__(
            cast(SequenceHandler, FakeSequenceHandler(SEQUENCE_NAME)), episode
        )
        self._streamers = {
            topic: FakeTopicStreamer(batches)
            for topic, batches in batches_by_topic.items()
        }

    def _open_streamers(self) -> Dict[str, TopicBatchStreamer]:
        return cast(Dict[str, TopicBatchStreamer], self._streamers)


def episode_streamer(
    batches_by_topic: Dict[str, List[pa.RecordBatch]],
    length: int,
    dataset_to_index: Optional[int] = None,
    episode_index: int = 0,
    dataset_from_index: int = 0,
) -> LeRobotEpisodeStreamer:
    """
    The episode `episode_index` of a dataset, starting at row `dataset_from_index`, streamed
    from `batches_by_topic` (each batch with its `timestamp_ns` column).

    `dataset_to_index` is `dataset_from_index + length` by default: give another one for an
    episode whose metadata do not match its rows.
    """
    episode = LeRobotEpisode(
        episode_index=episode_index,
        tasks=["task"],
        length=length,
        data_chunk_index=0,
        data_file_index=0,
        dataset_from_index=dataset_from_index,
        dataset_to_index=(
            dataset_from_index + length
            if dataset_to_index is None
            else dataset_to_index
        ),
    )
    return FakeEpisodeStreamer(episode, batches_by_topic)
