"""
The features of a LeRobot dataset: the entries of the `features` dict of `meta/info.json`.
"""

import os
from dataclasses import dataclass, field, replace
from typing import Any, Dict, Optional, Tuple, cast

import av

_TIMESTAMP_COLUMN_NAME = "timestamp"
_INDEX_COLUMN = "index"
_FRAME_INDEX_COLUMN = "frame_index"
_EPISODE_INDEX_COLUMN = "episode_index"
_TASK_INDEX_COLUMN = "task_index"

_DEFAULT_TOLERANCE_S = 1e-4
"""The LeRobot default (`LeRobotDataset(tolerance_s=1e-4)`), for timestamps and video frames."""

_VIDEO_CODEC = "libsvtav1"
"""The codec of the videos when the feature `info` has none, LeRobot's default."""

_VIDEO_CODEC_ALIASES = {"av1": "libsvtav1"}
"""The encoders of the codecs stored in `video.codec`, which names the stream codec
(LeRobot's `VIDEO_CODECS_ALIASES`)."""

_VIDEO_PIX_FMT = "yuv420p"
"""The pixel format of the videos when the feature `info` has none, LeRobot's default."""

_DEPTH_VIDEO_ENCODING = {
    "video.codec": "hevc",
    "video.pix_fmt": "gray12le",
    "video.extra_options": {"x265-params": "lossless=1"},
}
"""The encoding of the depth map videos, LeRobot's default (`DepthEncoderConfig`)."""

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

_MAX_ARRAY_DIMENSIONS = 5
"""The maximum number of dimensions of a feature value."""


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
        os.environ.setdefault("SVT_LOG", "1")
        options["svtav1-params"] = f"fast-decode={max(0, min(2, fast_decode))}"
    elif fast_decode:
        options["tune"] = "fastdecode"
    for key, value in (info.get("video.extra_options") or {}).items():
        options.setdefault(key, value)
    return {key: str(value) for key, value in options.items() if value is not None}


@dataclass(frozen=True)
class LeRobotFeature:
    """
    A feature of a LeRobot dataset, as described in the `features` dict of `meta/info.json`.

    Two features are equal if they hold the same data: the same key, dtype, shape and names,
    and both or neither a depth map (see `__eq__`). The rest of `info` (e.g. the video
    encoding) is ignored, so that datasets differing only there can be merged.
    """

    key: str
    """The feature name (e.g. `observation.state`), which is also the name of its parquet column."""

    dtype: str
    """The LeRobot data type (e.g. `float32`, `int64`, `image`, `video`)."""

    shape: Tuple[int, ...]
    """The shape of a single value of the feature."""

    names: Optional[Any] = None
    """The names of the feature dimensions (a list, a dict of lists or `None`)."""

    info: Optional[Dict[str, Any]] = field(default=None, compare=False)
    """Additional information about the feature (e.g. video encoding parameters). Only its
    depth map flag takes part in equality (see `__eq__`)."""

    def __eq__(self, other: object) -> bool:
        """
        Whether the two features hold the same data: the same `key`, `dtype`, `shape` and
        `names`, and both or neither a depth map (see `is_depth_map`).

        Of `info`, only the depth map flag is compared: it changes what the values are, while
        the rest of `info` (e.g. the video encoding) only describes how they are stored.
        """
        if not isinstance(other, LeRobotFeature):
            return NotImplemented
        return (
            self.key == other.key
            and self.dtype == other.dtype
            and self.shape == other.shape
            and self.names == other.names
            and self.is_depth_map() == other.is_depth_map()
        )

    def __post_init__(self):
        """
        Checks that the shape of the feature is supported: any shape for an image or a video,
        otherwise a scalar, a vector or an array of 2 to 5 dimensions.

        Raises:
            ValueError: If the shape is not supported (e.g. `()`, `(0,)` or more than 5
                dimensions).
        """
        if not self.is_image() and not self.is_video():
            if (
                not self.is_scalar()
                and not self.is_list()
                and not self.is_nested_list()
            ):
                raise ValueError(
                    f"The `{self.key}` feature has {self.shape} shape that is unsupported."
                )

    @classmethod
    def from_dict(cls, key: str, feature: Dict[str, Any]) -> "LeRobotFeature":
        """
        Creates a `LeRobotFeature` from its `meta/info.json` description.

        Args:
            key (str): The feature name.
            feature (Dict[str, Any]): The feature description (`dtype`, `shape`, `names`, `info`).

        Returns:
            LeRobotFeature: The parsed feature.

        Raises:
            ValueError: If the description has no `dtype` or no `shape`, or its shape is not
                supported (see `__post_init__`).
        """
        if "dtype" not in feature:
            raise ValueError(f"Feature '{key}' has no 'dtype' in 'meta/info.json'.")

        if "shape" not in feature:
            raise ValueError(f"Feature '{key}' has no 'shape' in 'meta/info.json'.")

        return cls(
            key=key,
            dtype=feature["dtype"],
            shape=tuple(feature.get("shape") or ()),
            names=feature.get("names"),
            info=feature.get("info"),
        )

    def is_image(self) -> bool:
        """Whether the feature is an image embedded in the data parquet files."""
        return self.dtype == "image"

    def is_video(self) -> bool:
        """Whether the feature is stored in separate video files."""
        return self.dtype == "video"

    def is_depth_map(self) -> bool:
        """
        Whether the feature is flagged as a depth map in its `info`, as LeRobot reads it
        (`is_depth_map` in `lerobot/configs/video.py`).
        """
        info = self.info or {}
        return bool(info.get("is_depth_map") or info.get("video.is_depth_map"))

    def video_codec(self) -> str:
        """
        The encoder of the video, from the `video.codec` of its `info`.

        Raises:
            ValueError: If the feature is not a video.
        """
        if not self.is_video():
            raise ValueError(f"The `{self.key}` feature is not a video.")
        codec = (self.info or {}).get("video.codec", _VIDEO_CODEC)
        return _VIDEO_CODEC_ALIASES.get(codec, codec)

    def with_openable_encoder(self, fps: int) -> "LeRobotFeature":
        """
        Returns the feature if it is not a video or if the PyAV of this machine opens its encoder
        at `fps`; otherwise a copy with the fallback encoding (see `_video_enc_fallback`). This
        feature is left unchanged.

        Args:
            fps (int): The frame rate of the dataset, the one the video is encoded at.
        """
        if not self.is_video() or self._can_open_video_encoder(fps):
            return self
        return self._video_enc_fallback()

    def _can_open_video_encoder(self, fps: int) -> bool:
        """
        Returns whether PyAV opens the encoder of the video at `fps` with the size, codec,
        pixel format and options of its `info`. A depth map without a pixel format cannot be encoded:
        the default one, `yuv420p`, cannot hold its values.
        """
        info = self.info or {}
        codec = self.video_codec()
        try:
            ctx = cast(av.VideoCodecContext, av.CodecContext.create(codec, "w"))
            ctx.width, ctx.height = info["video.width"], info["video.height"]
            ctx.rate = fps
            ctx.pix_fmt = (
                info["video.pix_fmt"]
                if self.is_depth_map()
                else info.get("video.pix_fmt", _VIDEO_PIX_FMT)
            )
            ctx.options = _video_codec_options(codec, info)
            ctx.open()
        except (av.FFmpegError, ValueError, KeyError):
            return False
        return True

    def _video_enc_fallback(self) -> "LeRobotFeature":
        """
        Returns the video with the encoder keys of its `info` (`_VIDEO_ENCODER_KEYS`) set to the
        fallback encoding. The stream keys and the depth quantization keys are kept. Depth maps
        and other videos have different fallbacks.
        """
        if self.info is None:
            return self
        info = {k: v for k, v in self.info.items() if k not in _VIDEO_ENCODER_KEYS}
        fallback = (
            _DEPTH_VIDEO_ENCODING
            if self.is_depth_map()
            else {"video.codec": _VIDEO_CODEC, "video.pix_fmt": _VIDEO_PIX_FMT}
        )
        return replace(self, info={**info, **fallback})

    def is_timestamp(self) -> bool:
        """Whether the feature is the `timestamp` column (seconds since the episode start)."""
        return self.key == _TIMESTAMP_COLUMN_NAME

    def is_index(self) -> bool:
        """Whether the feature is the `index` column."""
        return self.key == _INDEX_COLUMN

    def is_frame_index(self) -> bool:
        """Whether the feature is the `frame_index` column."""
        return self.key == _FRAME_INDEX_COLUMN

    def is_episode_index(self) -> bool:
        """Whether the feature is the `episode_index` column."""
        return self.key == _EPISODE_INDEX_COLUMN

    def is_task_index(self) -> bool:
        """Whether the feature is the `task_index` column."""
        return self.key == _TASK_INDEX_COLUMN

    def is_timeseries(self) -> bool:
        """
        Whether the feature is a timeseries: neither an image, a video, the timestamp, nor the
        position of the frame (`index`, `frame_index` and `episode_index`), which is rebuilt on export.
        """
        return (
            not self.is_image()
            and not self.is_video()
            and not self.is_timestamp()
            and not self.is_index()
            and not self.is_frame_index()
            and not self.is_episode_index()
        )

    def is_scalar(self) -> bool:
        """Whether the feature is a scalar: a single value, of shape `(1,)`."""
        return (
            not self.is_image()
            and not self.is_video()
            and len(self.shape) == 1
            and self.shape[0] == 1
        )

    def is_list(self) -> bool:
        """Whether the feature is a vector: a fixed size list, of shape `(n,)` with `n > 1`."""
        return (
            not self.is_image()
            and not self.is_video()
            and len(self.shape) == 1
            and self.shape[0] > 1
        )

    def is_nested_list(self) -> bool:
        """Whether the feature is an array of 2 to 5 dimensions: a nested list, one level per
        dimension."""
        return (
            not self.is_image()
            and not self.is_video()
            and 2 <= len(self.shape) <= _MAX_ARRAY_DIMENSIONS
        )

    def to_dict(self) -> Dict[str, Any]:
        """
        Returns the feature description, as in `meta/info.json`: the `key` is the name the
        description is stored under, and `info` is only set if not `None`.
        """
        description: Dict[str, Any] = {
            "dtype": self.dtype,
            "shape": list(self.shape),
            "names": self.names,
        }
        if self.info is not None:
            description["info"] = self.info
        return description
