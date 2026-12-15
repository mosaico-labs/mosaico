"""
Writer of the LeRobot dataset extraction: writes the episodes streamed from Mosaico (see
`LeRobotEpisodeStreamer`) to the data parquet files and the video files of the exported
dataset.

It is the opposite of `LeRobotReader`: the data columns are rebuilt from the topics of the
sequences, with the types LeRobot writes them with (see
`LeRobotSchemaConverter.to_lerobot_pyarrow`).
"""

import os
from dataclasses import replace
from fractions import Fraction
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple, cast

import av
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from PIL import Image as PILImage

from mosaicolabs import CompressedImage

from ..helpers import _dotted_name_to_topic_name
from ..protocols.lerobot import LeRobotSchemaConverter
from .helpers import _from_timestamp_ns
from .metadata import LeRobotEpisode, LeRobotFeature, LeRobotInfo
from .metadata.episode import LeRobotEpisodeVideo
from .mosaico_loader import (
    _DEFAULT_CHUNKS_SIZE,
    _DEFAULT_DATA_FILES_SIZE_IN_MB,
    _DEFAULT_VIDEO_FILES_SIZE_IN_MB,
    LeRobotEpisodeStreamer,
    _check_files_limit,
)
from .reader import (
    _NESTED_NAME_SEP,
    _NOT_FOUND,
    _TASK_COLUMN,
    _TIMESERIES_MSCO_TOPIC_NAME,
)
from .ui_lerobot import LeRobotProgressManager

_IMAGE_DATA_FIELD = "data"
"""The field of the `CompressedImage` ontology holding the content of the image file."""

_IMAGE_FORMAT_FIELD = "format"
"""The field of the `CompressedImage` ontology holding the format of the image (e.g. `png`)."""

_FRAME_INDEX_WIDTH = 6
"""The number of digits of the frame index in the name of an image (`frame-000012.png`)."""

_ROW_GROUP_MAX_BYTES = 64 * 1024 * 1024
"""The size of the rows buffered before they are written as one row group of a data file: it
bounds the memory held while writing an episode, whatever its length."""

_BYTES_PER_MB = 1024**2
"""The bytes of a MB, as LeRobot counts them for `data_files_size_in_mb`."""

_TMP_SUFFIX = ".tmp"
"""The suffix of the file a data file is written to, until it is complete (see `_tmp_path`)."""

_VIDEO_CODEC = "libsvtav1"
"""The codec of the videos when the feature `info` has none, LeRobot's default."""

_VIDEO_PIX_FMT = "yuv420p"
"""The pixel format of the videos when the feature `info` has none, LeRobot's default."""

_VIDEO_CODEC_ALIASES = {"av1": "libsvtav1"}
"""The encoders of the codecs stored in `video.codec`, which names the stream codec
(LeRobot's `VIDEO_CODECS_ALIASES`)."""

_DEPTH_VIDEO_CODEC = "hevc"
"""The codec of the depth map videos, LeRobot's default (`DepthEncoderConfig`)."""

_DEPTH_VIDEO_PIX_FMT = "gray12le"
"""The pixel format of the depth map videos, LeRobot's default (`DepthEncoderConfig`)."""

_DEPTH_VIDEO_EXTRA_OPTIONS = {"x265-params": "lossless=1"}
"""The extra encoder options of the depth map videos, LeRobot's default (`DepthEncoderConfig`)."""

_VIDEO_ENCODER_KEYS = {
    "video.codec",
    "video.pix_fmt",
    "video.g",
    "video.crf",
    "video.preset",
    "video.fast_decode",
    "video.video_backend",
    "video.extra_options",
}
"""The `info` keys LeRobot writes from the encoder (`VideoEncoderConfig`), not from the stream."""


def _video_codec(feature: LeRobotFeature) -> str:
    """Returns the encoder of the video `feature`, from the `video.codec` of its `info`."""
    codec = (feature.info or {}).get("video.codec", _VIDEO_CODEC)
    return _VIDEO_CODEC_ALIASES.get(codec, codec)


def _video_codec_options(codec: str, info: Dict[str, Any]) -> Dict[str, str]:
    """
    Returns the options of the `codec` encoder from the `video.*` keys of the feature `info`,
    with LeRobot's defaults for the missing ones (`get_codec_options` in `lerobot/configs/video.py`).
    """
    fast_decode = info.get("video.fast_decode", 0)
    options = {
        "g": info.get("video.g", 2),
        "crf": info.get("video.crf", 30),
        "preset": info.get("video.preset", 12 if codec == "libsvtav1" else None),
    }
    if codec == "libsvtav1":
        options["svtav1-params"] = f"fast-decode={max(0, min(2, fast_decode))}"
    elif fast_decode:
        options["tune"] = "fastdecode"
    for key, value in (info.get("video.extra_options") or {}).items():
        options.setdefault(key, value)
    return {key: str(value) for key, value in options.items() if value is not None}


def _can_encode(feature: LeRobotFeature, fps: int) -> bool:
    """
    Returns whether PyAV opens the encoder of the video `feature` at `fps`, with the size,
    codec, pixel format and options of its `info`.
    """
    info = feature.info or {}
    codec = _video_codec(feature)
    try:
        ctx = cast(av.VideoCodecContext, av.CodecContext.create(codec, "w"))
        ctx.width, ctx.height = info["video.width"], info["video.height"]
        ctx.rate = Fraction(fps)
        ctx.pix_fmt = info.get("video.pix_fmt", _VIDEO_PIX_FMT)
        ctx.options = _video_codec_options(codec, info)
        ctx.open()
    except (av.FFmpegError, ValueError):
        return False
    return True


def _video_enc_fallback(feature: LeRobotFeature) -> LeRobotFeature:
    """
    Returns the video `feature` with the encoder keys of its `info` (`_VIDEO_ENCODER_KEYS`) set
    to the fallback encoding: the exported videos fall back to it when their own codec fails to
    encode. The stream keys and the depth quantization keys are kept. Depth maps and other videos
    have different fallbacks. Any other feature is returned unchanged.
    """
    if not feature.is_video() or feature.info is None:
        return feature
    info = {k: v for k, v in feature.info.items() if k not in _VIDEO_ENCODER_KEYS}
    if feature.is_depth_map():
        return replace(
            feature,
            info={
                **info,
                "video.codec": _DEPTH_VIDEO_CODEC,
                "video.pix_fmt": _DEPTH_VIDEO_PIX_FMT,
                "video.extra_options": _DEPTH_VIDEO_EXTRA_OPTIONS,
            },
        )
    return replace(
        feature,
        info={**info, "video.codec": _VIDEO_CODEC, "video.pix_fmt": _VIDEO_PIX_FMT},
    )


def _to_timeseries_column(timeseries: pa.RecordBatch, key: str) -> pa.Array:
    """
    Returns the column of a timeseries feature from the batch of the timeseries topic, where
    the dotted names are nested into structs (see `_timeseries_fields_to_msco_schema`):
    `observation.state` is the field `state` of the column `observation`.

    Args:
        timeseries (pa.RecordBatch): The rows of the timeseries topic.
        key (str): The key of the feature (e.g. `observation.state`).

    Returns:
        pa.Array: The column of the feature.

    Raises:
        ValueError: If the field of the feature is missing from the timeseries topic.
    """
    missing = ValueError(
        f"Feature '{key}': topic '{_TIMESERIES_MSCO_TOPIC_NAME}' has no field '{key}'."
    )

    name, *children = key.split(_NESTED_NAME_SEP)
    if timeseries.schema.get_field_index(name) == _NOT_FOUND:
        raise missing
    column = timeseries.column(name)

    for child in children:
        if (
            not pa.types.is_struct(column.type)
            or column.type.get_field_index(child) == _NOT_FOUND
        ):
            raise missing
        # Unlike `StructArray.field`, `struct_field` applies the nulls of the struct
        column = pc.struct_field(column, child)
    return column


def _to_image_column(image: pa.RecordBatch, frame_index: pa.Array) -> pa.StructArray:
    """
    Converts the batch of a camera topic (the `CompressedImage` ontology) back into an image
    column: the opposite of `_adapt_image_rb_to_schema`.

    `data` becomes `bytes` as it is, and `header` is dropped. Of the original `path`, only the
    extension was kept (`format`): it is rebuilt as LeRobot names the images it embeds,
    `frame-{frame_index:06d}.{format}`, or `None` if `format` is empty (a `path` with no
    extension, or no `path`).

    The frames without an image, ingested with an empty `data` (the `CompressedImage` fields
    cannot be null), are null. An image file of 0 bytes is null too: it holds no image.

    Args:
        image (pa.RecordBatch): The rows of the camera topic.
        frame_index (pa.Array): The `frame_index` of the rows.

    Returns:
        pa.StructArray: The image column: a struct of `bytes` and `path`.
    """

    # Mosaico can stream the columns as views (`binary_view`, `string_view`), which the compute
    # functions below do not support: the casts are free on the plain types
    data = image.column(_IMAGE_DATA_FIELD).cast(pa.binary())
    image_format = image.column(_IMAGE_FORMAT_FIELD).cast(pa.string())

    # An empty `format` is no `format`: the `path` is then null (`emit_null` below)
    image_format = pc.if_else(
        pc.equal(image_format, ""), pa.scalar(None, image_format.type), image_format
    )
    frame_name = pc.utf8_lpad(
        frame_index.cast(pa.string()), width=_FRAME_INDEX_WIDTH, padding="0"
    )
    # The last argument of `binary_join_element_wise` is the separator
    path = pc.binary_join_element_wise(
        "frame-", frame_name, ".", image_format, "", null_handling="emit_null"
    )
    # A frame without an image was ingested with an empty `data`
    no_image = pc.equal(data, b"")

    return pa.StructArray.from_arrays(
        [data, path], names=LeRobotSchemaConverter.IMAGE_ARROW_TYPE.names, mask=no_image
    )


def _to_task_index_column(timeseries: pa.RecordBatch, tasks: List[str]) -> pa.Array:
    """
    Converts the `task` field of the timeseries topic (the task of each frame, ingested in
    place of `task_index`) back into the `task_index` column:
    the position of the task in `tasks`, as LeRobot reads it from `meta/tasks.parquet`.

    Args:
        timeseries (pa.RecordBatch): The rows of the timeseries topic.
        tasks (List[str]): The tasks of the exported dataset, in task index order (see
            `LeRobotDatasetMeta.tasks`).

    Returns:
        pa.Array: The `task_index` of the rows.

    Raises:
        ValueError: If the timeseries topic has no `task` field, or a frame has no task or a
            task not in `tasks`.
    """

    task = _to_timeseries_column(timeseries, _TASK_COLUMN).cast(pa.string())

    task_index = pc.index_in(task, value_set=pa.array(tasks, pa.string()))
    # `index_in` gives a null for a task not in `tasks`, and for a null task
    if task_index.null_count > 0:
        unknown_tasks = pc.unique(pc.filter(task, pc.is_null(task_index)))
        raise ValueError(
            f"Frames hold tasks not defined in the exported dataset: "
            f"{unknown_tasks.to_pylist()} (its tasks are those of its episodes in "
            "'meta/episodes')."
        )
    return task_index


def _next_file_index(
    chunk_index: int, file_index: int, chunks_size: int
) -> Tuple[int, int]:
    """
    Returns the data or video file after the one at `chunk_index` and `file_index`, as LeRobot
    numbers them: the next file of the chunk, or the first file of the next chunk once the
    chunk holds `chunks_size` files.

    Args:
        chunk_index (int): The chunk of the current file.
        file_index (int): The current file in its chunk.
        chunks_size (int): The maximum number of files of a chunk.

    Returns:
        Tuple[int, int]: The `chunk_index` and `file_index` of the next file.
    """
    if file_index == chunks_size - 1:
        return chunk_index + 1, 0
    return chunk_index, file_index + 1


def _tmp_path(data_path: Path) -> Path:
    """
    Returns the file a data file is written to (`file-000.parquet.tmp`), renamed to
    `data_path` once complete (see `LeRobotWriter._close_file`).

    Args:
        data_path (Path): The data parquet file.

    Returns:
        Path: The temporary file of `data_path`.
    """
    return data_path.with_name(data_path.name + _TMP_SUFFIX)


def _commit_tmp(path: Path, save: bool) -> None:
    """
    Renames the temporary file of `path` to `path`, or deletes it. The rename is atomic,
    so `path` is never seen half-written.
    """
    if save:
        _tmp_path(path).replace(path)
    else:
        _tmp_path(path).unlink(missing_ok=True)


class _VideoEncoder:
    """
    Encodes decoded images (`CompressedImage.to_image()`) into a video stream at a certain FPS rate,
    with the codec, pixel format and encoder options of the `info` of `feature`. The frame size is taken from the
    first image.
    """

    def __init__(
        self, container: av.container.OutputContainer, fps: int, feature: LeRobotFeature
    ):
        info = feature.info or {}
        codec = _video_codec(feature)
        self.container = container
        self.stream = cast(
            av.VideoStream,
            container.add_stream(
                codec, rate=fps, options=_video_codec_options(codec, info)
            ),
        )
        self.stream.pix_fmt = info.get("video.pix_fmt", _VIDEO_PIX_FMT)
        self.is_depth_map = feature.is_depth_map()
        self.frames = 0
        """The number of frames that came out of the encoder."""
        self.frames_pts = 0
        """The number of frames going into the encoder."""
        self.size_in_bytes = 0
        """The size of the frames muxed into the container: the file on disk lags behind it."""
        self.fps = fps
        self.offset_s = 0.0
        """Where the current episode starts in the video, in seconds."""

    def encode(self, image: PILImage.Image):
        """Encodes `image` as the next frame of the video."""

        if self.is_depth_map:
            np_image = np.asarray(image)
            frame = av.VideoFrame.from_ndarray(
                np_image, format=cast(str, self.stream.pix_fmt)
            )

        else:
            frame = av.VideoFrame.from_image(image.convert("RGB"))

        frame.pts = self.frames_pts
        self.frames_pts += 1

        if not self.stream.codec_context.is_open:  # add_stream defaults to 640x480
            self.stream.width, self.stream.height = image.width, image.height

        self._mux(self.stream.encode(frame))

    def end_episode(self) -> Tuple[float, float]:
        """Returns where the episode lies in the video, in seconds; the next one starts at its end."""
        from_timestamp = self.offset_s
        self.offset_s = self.frames_pts / self.fps
        return from_timestamp, self.offset_s

    def close(self):
        """Muxes the frames still buffered in the codec, then closes the container."""
        try:
            self._mux(self.stream.encode())
        finally:
            self.container.close()
            del self.container

    def _mux(self, packets):
        self.container.mux(packets)
        self.frames += len(packets)
        self.size_in_bytes += sum(p.size for p in packets)


class LeRobotWriter:
    """
    Writes the data of the episodes of an exported LeRobot dataset to its data parquet files,
    and the frames of its video features to its video files.

    The schema of the files is built from the features of the dataset (see `schema`), before
    any episode is written. The episodes are written one after the other to the current data
    file, and a new data file is started before an episode that would make the current one
    exceed `data_files_size_in_mb`, as LeRobot does (see `_get_or_create_writer`). An episode is
    never split across two data files.

    The video files follow the same rule with `video_files_size_in_mb`, each camera on its own
    (see `_get_or_create_encoders`).

    A data or video file is written to a temporary file next to it (see `_tmp_path`), renamed
    once it is complete: when the next episode goes to another file, or when the writer is
    closed with no error. When the `with` block exits on an error, the temporary files are
    deleted, but the complete files are kept: the caller cleans up after a failure, for example
    by writing to a temporary root.

    ```python
    with LeRobotWriter(info, root, tasks) as writer:
        episodes = [writer.write_episode(streamer, ui=None) for streamer in loader]
    ```
    """

    def __init__(self, info: LeRobotInfo, root: Path, tasks: List[str]):
        """
        Args:
            info (LeRobotInfo): The `info` of the exported dataset: its features, in the order
                of `meta/info.json` (the video features are not stored in the data files, but
                in the video files), the `data_path` and `video_path` templates of its files,
                and its `chunks_size`, `data_files_size_in_mb` and `video_files_size_in_mb`
                (LeRobot's defaults if missing).
            root (Path): The root folder of the exported dataset.
            tasks (List[str]): The tasks of the exported dataset, in task index order: the
                `task_index` of a frame is the position of its task in this list.

        Raises:
            ValueError: If a feature has an unsupported `dtype` or `shape` (see
                `LeRobotSchemaConverter.to_lerobot_pyarrow`), or if `chunks_size`,
                `data_files_size_in_mb` or `video_files_size_in_mb` is not greater than 0.
        """
        _check_files_limit("chunks_size", info.chunks_size)
        _check_files_limit("data_files_size_in_mb", info.data_files_size_in_mb)
        _check_files_limit("video_files_size_in_mb", info.video_files_size_in_mb)

        # The videos whose encoder PyAV cannot open fall back to another one
        info = replace(
            info,
            features=[
                f
                if not f.is_video() or _can_encode(f, info.fps)
                else _video_enc_fallback(f)
                for f in info.features
            ],
        )
        self._info = info
        """The `info` of the exported dataset, giving the paths of its data and video files, with
        the fallback encoding of the videos whose encoder cannot be opened (see `_can_encode`)."""
        self._root = root
        """The root folder of the exported dataset."""
        self._features = [f for f in info.features if not f.is_video()]
        """The features stored in the data file: all but the videos."""
        self._tasks = tasks
        """The tasks of the exported dataset, in task index order."""
        self._schema = LeRobotSchemaConverter.to_lerobot_pyarrow(self._features)
        """The schema of the data parquet file, a field per feature of `_features`."""
        self._chunks_size = info.chunks_size or _DEFAULT_CHUNKS_SIZE
        """The maximum number of data files of a chunk."""
        self._data_files_size_in_mb = (
            info.data_files_size_in_mb or _DEFAULT_DATA_FILES_SIZE_IN_MB
        )
        """The size, in MB, beyond which a new data file is started."""
        self._video_files_size_in_mb = (
            info.video_files_size_in_mb or _DEFAULT_VIDEO_FILES_SIZE_IN_MB
        )
        """The size, in MB, beyond which a new video file is started."""
        self._current_index: int = 0
        """The `index` of the next row: its position in the exported dataset."""
        self._data_index: Tuple[int, int] = (0, 0)
        """The `chunk_index` and `file_index` of the current data file."""
        self._video_index: Dict[str, Tuple[int, int]] = {
            f.key: (0, 0) for f in info.features if f.is_video()
        }
        """The `chunk_index` and `file_index` of the current video file of each camera, by feature key."""
        if any(_video_codec(f) == "libsvtav1" for f in info.features if f.is_video()):
            # silences the encoder logs
            os.environ.setdefault("SVT_LOG", "1")
        self._file_writer: Optional[pq.ParquetWriter] = None
        """The writer of the current data file, or `None` if it is not open yet."""
        self._video_encoders: Dict[str, _VideoEncoder] = {}
        """The encoder of the current video file of each camera, by feature key, once open."""
        self._file_rows: int = 0
        """The number of rows written to the current data file."""

    def _data_path(self) -> Path:
        """Returns the path of the current data file (see `LeRobotInfo.get_path_to_data`)."""
        chunk_index, file_index = self._data_index
        return self._info.get_path_to_data(self._root, chunk_index, file_index)

    def _video_path(self, video_key: str) -> Path:
        """Returns the path of the current video file of `video_key` (see `LeRobotInfo.get_path_to_video`)."""
        chunk_index, file_index = self._video_index[video_key]
        return self._info.get_path_to_video(
            self._root, video_key, chunk_index, file_index
        )

    def _close_file(self, save: bool) -> None:
        """
        Closes the current data file, writing its footer: a parquet file cannot be read until
        then, nor reopened to append more rows.

        Args:
            save (bool): Whether to rename the temporary file to the data file, or to delete it.
        """
        if self._file_writer is None:
            return

        self._file_writer.close()
        self._file_writer = None
        self._file_rows = 0

        _commit_tmp(self._data_path(), save)

    def _close_video(self, video_key: str, save: bool) -> None:
        """Closes the current video file of `video_key`: an mp4 file cannot be read until its
        encoder is flushed and its container closed."""
        # Flushes the codec, then closes; kept on failure so a second `close` can retry
        self._video_encoders[video_key].close()
        del self._video_encoders[video_key]
        _commit_tmp(self._video_path(video_key), save)

    def _get_or_create_encoders(self, length: int) -> Dict[str, _VideoEncoder]:
        """
        Returns the encoder of the video file of the next episode for each camera, as
        `_get_or_create_writer` chooses the data file: the current video file, unless its
        size, plus the average size of its frames times `length`, would reach
        `video_files_size_in_mb`. Each camera starts its next file on its own.

        The size is the one of the frames muxed so far (see `_VideoEncoder.size_in_bytes`):
        the frames still buffered in the codec are not counted, so the limit is approximate.

        Args:
            length (int): The number of frames of the next episode.

        Returns:
            Dict[str, _VideoEncoder]: The encoder of each camera, by feature key, writing to the
                temporary file of its video file (see `_tmp_path`).
        """
        for video_key in self._video_index:
            encoder = self._video_encoders.get(video_key)
            if encoder is not None and encoder.frames > 0:
                size_in_mb = encoder.size_in_bytes / _BYTES_PER_MB
                size_per_frame = size_in_mb / encoder.frames

                if size_in_mb + size_per_frame * length >= self._video_files_size_in_mb:
                    self._close_video(video_key, save=True)
                    self._video_index[video_key] = _next_file_index(
                        *self._video_index[video_key], self._chunks_size
                    )

            if video_key not in self._video_encoders:
                video_path = self._video_path(video_key)
                video_path.parent.mkdir(parents=True, exist_ok=True)
                container = av.open(str(_tmp_path(video_path)), "w", format="mp4")
                feature = next(f for f in self._info.features if f.key == video_key)
                self._video_encoders[video_key] = _VideoEncoder(
                    container, fps=self._info.fps, feature=feature
                )

        return self._video_encoders

    def _get_or_create_writer(self, length: int) -> pq.ParquetWriter:
        """
        Returns the writer of the data file of the next episode, as LeRobot chooses it: the
        current data file, unless its size, plus the average size of its rows times `length`,
        would reach `data_files_size_in_mb`. The current data file is then closed and the next
        one is started (see `_next_file_index`). The first data file holds at least the first
        episode, whatever its size.

        As in LeRobot, the limit is approximate: the size of the current data file is read
        while it is still open, before its footer is written, and the next episode is estimated
        from the average size of its rows, so a data file can end up above the limit.

        Args:
            length (int): The number of rows of the next episode.

        Returns:
            pq.ParquetWriter: The writer of the data file of the episode, writing to its
                temporary file (see `_tmp_path`).
        """
        if self._file_writer is not None and self._file_rows > 0:
            size_in_mb = _tmp_path(self._data_path()).stat().st_size / _BYTES_PER_MB
            size_per_row = size_in_mb / self._file_rows

            if size_in_mb + size_per_row * length >= self._data_files_size_in_mb:
                self._close_file(save=True)
                self._data_index = _next_file_index(
                    *self._data_index, self._chunks_size
                )

        if self._file_writer is None:
            data_path = self._data_path()
            data_path.parent.mkdir(parents=True, exist_ok=True)
            self._file_writer = pq.ParquetWriter(_tmp_path(data_path), self._schema)

        return self._file_writer

    def _to_lerobot_rb(
        self,
        episode: LeRobotEpisode,
        timestamps_ns: pa.Array,
        batches: Dict[str, pa.RecordBatch],
    ) -> pa.RecordBatch:
        """
        Converts a slice of an episode, as streamed from Mosaico (see
        `LeRobotEpisodeStreamer`), into rows of the data file: the opposite of `LeRobotReader`.

        The slices must be converted in order: the rows are placed at `_current_index`, the
        position of the next row in the exported dataset, which then moves past them.

        Each column is built from its feature:
        - `timestamp`: from `timestamps_ns`, back into seconds;
        - `episode_index`, `index` and `frame_index`: generated, as the episodes are
          renumbered in the exported dataset (they are not stored in Mosaico);
        - `task_index`: from the `task` field of the timeseries topic, as the position of the
          task in the tasks of the exported dataset (see `_to_task_index_column`);
        - an image: from its own topic (see `_to_image_column`);
        - a timeseries: from the timeseries topic (see `_to_timeseries_column`).

        Each column is then cast to its type in `schema`.

        Args:
            episode (LeRobotEpisode): The episode of the rows, renumbered in the exported
                dataset.
            timestamps_ns (pa.Array): The `timestamp_ns` of the rows, shared by all the topics.
            batches (Dict[str, pa.RecordBatch]): A batch per topic holding the rows, without
                `timestamp_ns`.

        Returns:
            pa.RecordBatch: The rows, with the schema of the data file.

        Raises:
            ValueError: If the rows do not fall within the episode at `_current_index` (a slice
                converted out of order, or an episode with more or fewer rows than its
                `length`), a feature is not supported, the field of a timeseries (or `task`)
                is missing from the timeseries topic, or a frame has a task not defined in the
                exported dataset.
            KeyError: If the topic of a feature is missing from `batches`.
            pa.ArrowInvalid: If a column cannot be cast to its type in `schema`.
        """
        batch_rows = len(timestamps_ns)

        # `frame_index` is the position of the row in its episode
        frame_index_start = self._current_index - episode.dataset_from_index
        if frame_index_start < 0 or frame_index_start + batch_rows > episode.length:
            raise ValueError(
                f"Rows {self._current_index} to {self._current_index + batch_rows} do not "
                f"fall within episode {episode.episode_index} (rows "
                f"{episode.dataset_from_index} to {episode.dataset_to_index})."
            )
        index = pa.array(
            np.arange(self._current_index, self._current_index + batch_rows)
        )
        frame_index = pa.array(
            np.arange(frame_index_start, frame_index_start + batch_rows)
        )

        columns: List[pa.Array] = []
        for feature, field in zip(self._features, self._schema, strict=True):
            if feature.is_timestamp():
                column = _from_timestamp_ns(timestamps_ns)
            elif feature.is_episode_index():
                column = pa.repeat(episode.episode_index, batch_rows)
            elif feature.is_index():
                column = index
            elif feature.is_frame_index():
                column = frame_index
            elif feature.is_task_index():
                column = _to_task_index_column(
                    batches[_TIMESERIES_MSCO_TOPIC_NAME], self._tasks
                )
            elif feature.is_image():
                msco_topic_name = _dotted_name_to_topic_name(feature.key)
                column = _to_image_column(batches[msco_topic_name], frame_index)
            elif feature.is_timeseries():
                timeseries = batches[_TIMESERIES_MSCO_TOPIC_NAME]
                column = _to_timeseries_column(timeseries, feature.key)
            else:
                raise ValueError(
                    f"Feature '{feature.key}' is not supported (dtype '{feature.dtype}')."
                )

            columns.append(column.cast(field.type))

        # Compose the final RecordBatch to be written in the parquet file
        lerobot_batch = pa.RecordBatch.from_arrays(columns, schema=self._schema)

        # The next rows start after these ones
        self._current_index += batch_rows

        return lerobot_batch

    def _to_lerobot_mp4(
        self,
        video_encoders: Dict[str, _VideoEncoder],
        timestamps_ns: pa.Array,
        batches: Dict[str, pa.RecordBatch],
    ) -> None:
        """
        Encodes the frames of one slice into the video of each camera.

        Args:
            video_encoders (Dict[str, _VideoEncoder]): The encoder of each camera, by feature key.
            timestamps_ns (pa.Array): The `timestamp_ns` of the rows of the slice.
            batches (Dict[str, pa.RecordBatch]): The slice, by Mosaico topic.

        Raises:
            ValueError: If a camera has not as many rows as the slice, or no frame, or one
                that cannot be decoded, at a row of the slice.
        """
        for video_key, encoder in video_encoders.items():
            images = batches[_dotted_name_to_topic_name(video_key)]
            data = images.column(_IMAGE_DATA_FIELD).to_pylist()
            formats = images.column(_IMAGE_FORMAT_FIELD).to_pylist()
            if len(data) != len(timestamps_ns):
                raise ValueError(
                    f"'{video_key}' has {len(data)} rows in a slice of {len(timestamps_ns)}."
                )

            for i, (image, fmt) in enumerate(zip(data, formats)):
                if not image:  # b"": no frame
                    raise ValueError(
                        f"'{video_key}' has no frame at row {i} of the slice."
                    )

                decoded = CompressedImage(data=image, format=fmt).to_image()
                if decoded is None:
                    raise ValueError(
                        f"'{video_key}' has a frame that cannot be decoded at row {i} of the slice."
                    )

                encoder.encode(decoded)

    # --- Public API --- #

    @property
    def info(self) -> LeRobotInfo:
        """
        The `info` of the dataset as written: the video features whose encoder PyAV cannot open
        have the fallback encoding (see `_video_enc_fallback`).
        """
        return self._info

    @property
    def schema(self) -> pa.Schema:
        """The schema of the data parquet file: a column per feature, except the videos."""
        return self._schema

    def write_episode(
        self,
        streamer: LeRobotEpisodeStreamer,
        ui: Optional[LeRobotProgressManager],
    ) -> LeRobotEpisode:
        """
        Writes an episode, streamed from its Mosaico sequence, to its data parquet file (see
        `_get_or_create_writer`), and its frames to the video file of each camera (see
        `_get_or_create_encoders`).

        The episode is converted slice by slice, as streamed, and the slices are buffered up
        to `_ROW_GROUP_MAX_BYTES`, then written as one row group: the memory held is bounded
        by that limit, never by the whole episode, which can be very large.

        The episodes must be written in the order of the exported dataset, each one starting at
        the row the previous one ended at. A failed episode stops the export: the data files
        are deleted when the `with` block exits on its error, none is left.

        Args:
            streamer (LeRobotEpisodeStreamer): The episode, as yielded by the loader.
            ui (Optional[LeRobotProgressManager]): The progress bars, whose topic bars are
                advanced by the rows of each slice converted, or `None` for no progress bars.

        Returns:
            LeRobotEpisode: The episode, with the `data/chunk_index` and `data/file_index` of
                the data file it was written to, and the `videos_metadata` of the video file
                of each camera. The episode of the streamer is left unchanged.

        Raises:
            ValueError: If the episode does not end at its `dataset_to_index`, a slice
                cannot be converted (see `_to_lerobot_rb`), or a camera has no frame at a
                row (see `_to_lerobot_mp4`).
            KeyError: If a topic of the episode is missing (see `_to_lerobot_rb`). The
                `MosaicoToLeRobotLoader` drops such sequences beforehand (see `_check_topics`).
        """
        episode = streamer.episode_metadata

        file_writer = self._get_or_create_writer(episode.length)
        video_encoders = self._get_or_create_encoders(episode.length)

        # The slices not written yet: kept as a list, not concatenated, to copy them only once
        buffer: List[pa.RecordBatch] = []
        buffer_bytes = 0

        for ts, b in streamer:
            lerobot_rb = self._to_lerobot_rb(episode, ts, b)
            buffer.append(lerobot_rb)
            buffer_bytes += lerobot_rb.nbytes

            if buffer_bytes >= _ROW_GROUP_MAX_BYTES:
                # The buffered slices, written as one row group
                file_writer.write_table(pa.Table.from_batches(buffer, self._schema))
                buffer, buffer_bytes = [], 0

            self._to_lerobot_mp4(video_encoders, ts, b)

            advance = len(ts)
            topics = [topic for topic in b]

            if ui is not None:
                ui.advance_all_topics(topics, advance)

        # The last rows of the episode: a row group never holds two episodes
        if buffer:
            file_writer.write_table(pa.Table.from_batches(buffer, self._schema))

        # The next episode starts where this one ends in the metadata
        if self._current_index != episode.dataset_to_index:
            raise ValueError(
                f"Sequence '{streamer.sequence_name}': episode {episode.episode_index} ends at "
                f"row {self._current_index}, while it should end at row "
                f"{episode.dataset_to_index} (its `length` is {episode.length})."
            )
        self._file_rows += episode.length

        videos_metadata: Dict[str, LeRobotEpisodeVideo] = {}
        for video_key, encoder in video_encoders.items():
            video_chunk_index, video_file_index = self._video_index[video_key]
            from_timestamp, to_timestamp = encoder.end_episode()
            videos_metadata[video_key] = LeRobotEpisodeVideo(
                chunk_index=video_chunk_index,
                file_index=video_file_index,
                from_timestamp=from_timestamp,
                to_timestamp=to_timestamp,
            )

        chunk_index, file_index = self._data_index
        return replace(
            episode,
            data_chunk_index=chunk_index,
            data_file_index=file_index,
            videos_metadata=videos_metadata,
        )

    def close(self, save_files: bool = True) -> None:
        """
        Closes the current data parquet file (see `_close_file`) and the current video file of
        each camera (see `_close_video`). Calling `close` again does nothing.

        Args:
            save_files (bool): Whether to keep the current files, or to delete them.
        """
        try:
            self._close_file(save=save_files)
        finally:
            for video_key in list(self._video_encoders):
                self._close_video(video_key, save=save_files)

    def __enter__(self) -> "LeRobotWriter":
        """Context manager support."""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """
        Closes the current data file when the `with` block exits: it is kept only if it
        exits with no error, and deleted otherwise (see `close`).
        """
        self.close(save_files=exc_type is None)
