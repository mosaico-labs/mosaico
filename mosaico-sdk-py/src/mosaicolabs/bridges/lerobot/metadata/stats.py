"""
The stats of a LeRobot dataset, computed as LeRobot does (`lerobot/datasets/compute_stats.py`):
those of each episode (the `stats/<feature>/<stat>` columns of `meta/episodes`) from its rows in
the data files (see `compute_episode_stats`), and those of the dataset (`meta/stats.json`)
combined from those of its episodes (see `LeRobotStats.aggregate`). The stats of a feature are
held by a `LeRobotStats`.
"""

import io
import itertools
import math
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, Iterator, List, Optional, Tuple, Union

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
from PIL import Image as PILImage

from .episode import LeRobotEpisode
from .feature import _EPISODE_INDEX_COLUMN, _FRAME_INDEX_COLUMN, LeRobotFeature

_NO_STATS_DTYPES = ("string", "language")
"""The `dtype` of the features LeRobot computes no stats for."""

_IMAGE_BYTES_FIELD = "bytes"
"""The field of an image column holding the content of the image file."""

_IMAGE_TARGET_SIZE = 150
"""The size an image is downsampled to on its longer side, for the stats (`target_size` of
`auto_downsample_height_width` in LeRobot)."""

_IMAGE_DOWNSAMPLE_THRESHOLD = 300
"""The size of the longer side from which an image is downsampled, for the stats
(`max_size_threshold` of `auto_downsample_height_width` in LeRobot)."""

_STATS_QUANTILES = {"q01": 0.01, "q10": 0.10, "q50": 0.50, "q90": 0.90, "q99": 0.99}
"""The quantiles of the stats, by name (`DEFAULT_QUANTILES` in LeRobot)."""

_QUANTILE_BINS = 5000
"""The number of bins of the histogram the quantiles are estimated from (`num_quantile_bins` of
`RunningQuantileStats` in LeRobot)."""

_QUANTILE_RANGE_PADDING = 1e-10
"""How far the histogram of the quantiles extends below the min and above the max, as in
LeRobot."""

_IMAGE_BATCH_SIZE = 32
"""The number of images read and decoded at a time, for the stats."""

_DEPTH_QMAX = 4095
"""The highest code of a frame of a depth-map video, whose depth is quantized to 12 bits
(`DEPTH_QMAX` in LeRobot)."""

_DEPTH_QUANTIZER = {"depth_min": 0.01, "depth_max": 10.0, "shift": 3.5, "use_log": True}
"""The parameters of the depth quantizer when the feature `info` has none, LeRobot's defaults,
in metres (`DepthEncoderConfig` in `lerobot/configs/video.py`)."""


def _is_quantile(name: str) -> bool:
    """Whether a stat is one of the quantiles LeRobot computes (`_STATS_QUANTILES`)."""
    return name in _STATS_QUANTILES


def _decode_image(
    column: Union[pa.Array, pa.ChunkedArray], is_depth_map: bool
) -> np.ndarray:
    """
    Decodes the images of a column into the values their stats are computed over: a row per
    pixel of every image, and a column per channel.

    Each image is decoded as LeRobot loads it: as RGB, or in its own dtype if the feature is
    flagged as a depth map. It is then downsampled by striding, when its longer side is
    `_IMAGE_DOWNSAMPLE_THRESHOLD` pixels or more, to about `_IMAGE_TARGET_SIZE` pixels on
    that side.

    Args:
        column (Union[pa.Array, pa.ChunkedArray]): The images, at least one and none null:
            structs whose `bytes` field holds the content of the image file (e.g. PNG).
        is_depth_map (bool): Whether the feature of the images is flagged as a depth map (see
            `LeRobotFeature.is_depth_map`).

    Returns:
        np.ndarray: The pixels of the images, of shape `(pixels, channels)`, in the dtype of the images (e.g. uint8).

    Examples:
        ```
        2 RGB images of 4 x 4:        2 * 16 = 32 rows of 3 channels, in uint8    (32, 3)
        1 RGB image of 640 x 480:     downsampled by 640 // 150 = 4,
                                      to 160 x 120 = 19,200 rows                  (19200, 3)
        1 depth map of 4 x 4, flagged: 16 rows of 1 channel                       (16, 1)
        ```
    """
    pixels: List[np.ndarray] = []
    for data in pc.struct_field(column, _IMAGE_BYTES_FIELD).to_pylist():
        pil_image = PILImage.open(io.BytesIO(data))

        if not is_depth_map:
            pil_image = pil_image.convert("RGB")

        # (height, width, channels): a depth map has no channel axis, it gets one
        image = np.atleast_3d(np.asarray(pil_image))

        # Subsampling: if the longer side is 300 px or more, stride it down to about 150 px
        long_side = max([pil_image.width, pil_image.height])
        stride = (
            long_side // _IMAGE_TARGET_SIZE
            if long_side >= _IMAGE_DOWNSAMPLE_THRESHOLD
            else 1
        )
        image = image[::stride, ::stride]

        # Final shape needs to be: Rows x Channels, kept in the dtype of the image for now
        channels = image.shape[-1]
        pixels.append(image.reshape(-1, channels))

    return np.concatenate(pixels)


def _dequantize_depth(codes: np.ndarray, info: Dict[str, Any]) -> np.ndarray:
    """
    Turns the codes of the frames of a depth-map video back into depth, as LeRobot does when
    it loads the video (`dequantize_depth` in `lerobot/datasets/depth_utils.py`), in the
    `depth_unit` of the feature `info`, millimetres if it has none: the unit LeRobot keeps the
    stats of a depth map in.

    Args:
        codes (np.ndarray): The codes, from 0 to `_DEPTH_QMAX`.
        info (Dict[str, Any]): The `info` of the feature, with the parameters of the quantizer
            (`video.depth_min`, `video.depth_max`, `video.shift` and `video.use_log`).

    Returns:
        np.ndarray: The depth of each code, in the shape of `codes`.

    Raises:
        ValueError: If the `depth_unit` of `info` is neither `m` nor `mm`.
    """
    unit = info.get("depth_unit") or "mm"
    if unit not in ("m", "mm"):
        raise ValueError(f"The depth unit {unit!r} is neither 'm' nor 'mm'.")

    depth_min, depth_max, shift, use_log = (
        default if info.get(f"video.{name}") is None else info[f"video.{name}"]
        for name, default in _DEPTH_QUANTIZER.items()
    )
    low, high = (
        (math.log(depth_min + shift), math.log(depth_max + shift))
        if use_log
        else (depth_min, depth_max)
    )
    # In float32 from the scaled codes on, as LeRobot: its depth, rounded to mm, is the same
    depth = (codes * ((high - low) / _DEPTH_QMAX)).astype(np.float32) + low
    if use_log:
        depth = np.exp(depth) - shift
    depth = np.clip(depth, depth_min, depth_max)
    return np.rint(depth * 1000) if unit == "mm" else depth


def _to_matrix(feature: LeRobotFeature, column: pa.ChunkedArray) -> np.ndarray:
    """
    Converts the column of a timeseries feature into the matrix its stats are computed over,
    as LeRobot does: a column per element of the last axis of the feature, and a row per frame
    (per frame and position on the other axes, for an array of 2 or more dimensions). Its
    values are flattened, frame after frame, then cut into rows of `feature.shape[-1]` values.

    Args:
        feature (LeRobotFeature): The feature of the column, a timeseries.
        column (pa.ChunkedArray): The column of the feature in the episode, a value per frame.

    Returns:
        np.ndarray: The matrix, of shape `(rows, feature.shape[-1])`.

    Examples:
        How the column is reshaped, over a few frames:

        ```
        scalar, shape (1,), e.g. `timestamp`: a single column
            column     [0.0, 0.1, 0.2]
            reshaped   [[0.0],
                        [0.1],
                        [0.2]]                            (3, 1): stats of 1 value

        vector, shape (2,), e.g. 2 joints: a column per joint
            column     [[1, 10], [2, 20], [3, 30]]
            flattened  [1, 10, 2, 20, 3, 30]
            reshaped   [[1, 10],
                        [2, 20],
                        [3, 30]]                          (3, 2): stats of 2 values

        array, shape (2, 3), e.g. 2 points of (x, y, z): a row per point of each frame, a
        column per coordinate
            column     [[[0, 1, 2], [10, 11, 12]], [[100, 101, 102], [110, 111, 112]]]
            flattened  [0, 1, 2, 10, 11, 12, 100, 101, 102, 110, 111, 112]
            reshaped   [[  0,   1,   2],
                        [ 10,  11,  12],
                        [100, 101, 102],
                        [110, 111, 112]]                  (4, 3): stats of 3 values
        ```

        The stats of the array are then those of each coordinate, over every point of every
        frame: e.g. its mean is `[55, 56, 57]`.
    """
    if pa.types.is_list(column.type) or pa.types.is_fixed_size_list(column.type):
        column = pc.list_flatten(column, recursive=True)

    width = feature.shape[-1] if feature.shape else 1
    return column.to_numpy().reshape(-1, width)


def _quantile_edges(minimum: float, maximum: float) -> Optional[np.ndarray]:
    """
    Returns the edges of the histogram the quantiles of a column are estimated from, as
    LeRobot lays them out: `_QUANTILE_BINS` bins of the same width, from just below the min
    to just above the max.

    Args:
        minimum (float): The min of the column.
        maximum (float): The max of the column.

    Returns:
        Optional[np.ndarray]: The edges, of shape `(_QUANTILE_BINS + 1,)`, or None if the min
            or the max is not finite (NaN or infinite): the bins cannot be laid out, and the
            quantiles of the column are NaN.
    """
    if not (np.isfinite(minimum) and np.isfinite(maximum)):
        return None

    return np.linspace(
        minimum - _QUANTILE_RANGE_PADDING,
        maximum + _QUANTILE_RANGE_PADDING,
        _QUANTILE_BINS + 1,
    )


def _histogram_quantile(
    histogram: np.ndarray, edges: np.ndarray, target: float
) -> float:
    """
    Estimates a quantile from a histogram, as LeRobot does (`_compute_single_quantile` of
    `RunningQuantileStats`). The quantile is in the first bin where the cumulative count
    reaches `target`: between the edges of that bin, in proportion to the part of its count
    that is needed. If that bin is the first one, the quantile is its left edge.

    Args:
        histogram (np.ndarray): The count of values in each bin, of shape `(_QUANTILE_BINS,)`.
        edges (np.ndarray): The edges of the bins, of shape `(_QUANTILE_BINS + 1,)`.
        target (float): `q * n`, for the quantile `q` (at most 1) of `n` values.

    Returns:
        float: The quantile.

    Examples:
        The q50 of `[0, 1, 1, 2, 7]`, with bins of width `w` (about 7 / 5000) from just below
        0: the count reaches 2.5 in the bin of the two 1s (bin 714), after 1 value. 1.5 of
        its 2 values are needed.

        ```
        cumulative count   1, 1, ..., 1, 3, 3, ...   (3 from bin 714)
        quantile           left edge of bin 714 + 0.75 * w   = 714.75 * w = about 1.0007
        ```
    """
    cumulative = np.cumsum(histogram)
    index = int(np.searchsorted(cumulative, target))
    if index == 0:
        return float(edges[0])

    count_before = cumulative[index - 1]
    fraction = (target - count_before) / (cumulative[index] - count_before)
    return float(edges[index] + fraction * (edges[index + 1] - edges[index]))


def _estimate_quantiles(
    histograms: List[Optional[np.ndarray]],
    edges: List[Optional[np.ndarray]],
    count: int,
    mean: np.ndarray,
) -> Dict[str, np.ndarray]:
    """
    Estimates the quantiles of `_STATS_QUANTILES` of each column from its histogram (see
    `_histogram_quantile`). As in LeRobot, with fewer than 2 values every quantile is the mean.

    Args:
        histograms (List[Optional[np.ndarray]]): The histogram of each column, None for a
            column without edges.
        edges (List[Optional[np.ndarray]]): The edges of the bins of each column (see
            `_quantile_edges`).
        count (int): The number of values of each column.
        mean (np.ndarray): The mean of each column, of shape `(columns,)`.

    Returns:
        Dict[str, np.ndarray]: Each quantile, by name, of shape `(columns,)`, NaN for a column
            without edges.
    """
    if count < 2:
        return {name: mean.copy() for name in _STATS_QUANTILES}

    return {
        name: np.array(
            [
                np.nan
                if column_edges is None
                else _histogram_quantile(histogram, column_edges, q * count)
                for histogram, column_edges in zip(histograms, edges)
            ]
        )
        for name, q in _STATS_QUANTILES.items()
    }


def _column_edges(
    minimum: np.ndarray, maximum: np.ndarray
) -> List[Optional[np.ndarray]]:
    """
    Returns the edges of the histogram of each column, from its min and max (see
    `_quantile_edges`), None for a column whose min or max is not finite.
    """
    return [_quantile_edges(low, high) for low, high in zip(minimum, maximum)]


def _stats_dict(
    minimum: np.ndarray,
    maximum: np.ndarray,
    mean: np.ndarray,
    std: np.ndarray,
    histograms: List[Optional[np.ndarray]],
    edges: List[Optional[np.ndarray]],
    count: int,
) -> Dict[str, np.ndarray]:
    """
    Gathers the stats of each column: min, max, mean, std and the quantiles of
    `_STATS_QUANTILES`, estimated from the histograms (see `_estimate_quantiles`).

    Args:
        minimum (np.ndarray): The min of each column, of shape `(columns,)`.
        maximum (np.ndarray): The max of each column, of shape `(columns,)`.
        mean (np.ndarray): The mean of each column, of shape `(columns,)`.
        std (np.ndarray): The std of each column, of shape `(columns,)`.
        histograms (List[Optional[np.ndarray]]): The histogram of each column, None for a
            column without edges.
        edges (List[Optional[np.ndarray]]): The edges of the bins of each column (see
            `_column_edges`).
        count (int): The number of values of each column.

    Returns:
        Dict[str, np.ndarray]: Each stat, by name, of shape `(columns,)`.
    """
    return {
        "min": minimum,
        "max": maximum,
        "mean": mean,
        "std": std,
        **_estimate_quantiles(histograms, edges, count, mean),
    }


def _compute_stats(values: np.ndarray, shape: Tuple[int, ...]) -> Dict[str, np.ndarray]:
    """
    Computes the stats of a matrix, per column: min, max, mean, std (divided by n) and the
    quantiles of `_STATS_QUANTILES`, in `float64`. The quantiles are estimated from a
    histogram, as LeRobot does (see `_histogram_quantile`).

    Args:
        values (np.ndarray): The matrix, of shape `(rows, columns)`, with at least one row
            (see `_to_matrix`).
        shape (Tuple[int, ...]): The shape each stat is reshaped to, from `(columns,)`: e.g.
            `(-1,)` for a timeseries.

    Returns:
        Dict[str, np.ndarray]: Each stat, of shape `shape`.
    """
    values = values.astype(np.float64, copy=False)
    minimum, maximum, mean = values.min(axis=0), values.max(axis=0), values.mean(axis=0)

    edges = _column_edges(minimum, maximum)
    histograms = [
        None if column_edges is None else np.histogram(column, bins=column_edges)[0]
        for column, column_edges in zip(values.T, edges)
    ]

    stats = _stats_dict(
        minimum, maximum, mean, values.std(axis=0), histograms, edges, len(values)
    )
    return {name: value.reshape(shape) for name, value in stats.items()}


def _check_pixels(pixels: np.ndarray, first: np.ndarray) -> None:
    """
    Checks that the pixels of a batch of images are like those of the first batch: of the same
    dtype, with the same number of channels.

    Args:
        pixels (np.ndarray): The pixels of the batch, of shape `(pixels, channels)`.
        first (np.ndarray): The pixels of the first batch.

    Raises:
        ValueError: If the pixels are of another dtype, or have another number of channels.
    """
    if pixels.dtype != first.dtype or pixels.shape[1] != first.shape[1]:
        raise ValueError(
            "The images of the feature are not all alike: some have "
            f"{first.shape[1]} channels of {first.dtype}, others {pixels.shape[1]} channels "
            f"of {pixels.dtype}."
        )


def _is_counted(dtype: np.dtype) -> bool:
    """
    Whether the stats of pixels of `dtype` are computed from a count per value (see
    `_image_stats_from_counts`): unsigned integers of at most 16 bits, such as RGB images and
    16-bit depth maps, whose values are few.
    """
    return bool(np.issubdtype(dtype, np.unsignedinteger)) and dtype.itemsize <= 2


def _image_stats_from_counts(
    batches: Iterable[np.ndarray],
    first: np.ndarray,
    dequantize: Optional[Callable[[np.ndarray], np.ndarray]] = None,
) -> Dict[str, np.ndarray]:
    """
    Computes the stats of the pixels of images, per channel, in a single pass: each channel
    keeps a count per value (256 for 8 bits), whatever the number of images, and every stat
    is computed from the counts.

    The histogram of the quantiles is rebuilt from the counts, each value falling into the
    bin it would fall into on its own, so the quantiles are those LeRobot estimates over all
    the pixels at once.

    Args:
        batches (Iterable[np.ndarray]): The pixels of the images, a batch at a time, the
            first one included, each of shape `(pixels, channels)` (see `_decode_image`).
        first (np.ndarray): The pixels of the first batch, unsigned integers (see
            `_is_counted`).
        dequantize (Optional[Callable[[np.ndarray], np.ndarray]]): Turns the pixel values
            into the values the stats are computed over, in the same order (e.g.
            `_dequantize_depth`), or None to keep them.

    Returns:
        Dict[str, np.ndarray]: Each stat, of shape `(channels,)`.

    Raises:
        ValueError: If the images are not all alike (see `_check_pixels`).
    """
    num_values = np.iinfo(first.dtype).max + 1
    counts = np.zeros((first.shape[1], num_values), dtype=np.int64)
    for pixels in batches:
        _check_pixels(pixels, first)
        for channel, channel_pixels in enumerate(pixels.T):
            counts[channel] += np.bincount(channel_pixels, minlength=num_values)

    count = int(counts[0].sum())
    values = np.arange(num_values, dtype=np.float64)
    if dequantize is not None:
        values = dequantize(values).astype(np.float64)
    is_present = counts > 0

    minimum = values[np.argmax(is_present, axis=1)]
    maximum = values[num_values - 1 - np.argmax(is_present[:, ::-1], axis=1)]
    mean = counts @ values / count
    # As LeRobot: the variance is the mean of the squares minus the square of the mean
    variance = counts @ values**2 / count - mean**2

    edges = _column_edges(minimum, maximum)
    histograms = [
        np.histogram(
            values[present], bins=channel_edges, weights=channel_counts[present]
        )[0]
        for channel_counts, present, channel_edges in zip(counts, is_present, edges)
    ]

    std = np.sqrt(np.maximum(variance, 0))
    return _stats_dict(minimum, maximum, mean, std, histograms, edges, count)


def _image_stats_in_two_passes(
    first_pass: Iterable[np.ndarray],
    read_pixels: Callable[[], Iterable[np.ndarray]],
    first: np.ndarray,
) -> Dict[str, np.ndarray]:
    """
    Computes the stats of the pixels of images, per channel, in two passes over the images,
    for pixels that cannot be counted per value (e.g. `float32` depth maps): the first for
    the min, max, mean and std, the second for the histogram of the quantiles, whose bins
    then are known. Only a batch of images is in memory at a time.

    Args:
        first_pass (Iterable[np.ndarray]): The pixels of the images, a batch at a time, the
            first one included, each of shape `(pixels, channels)` (see `_decode_image`).
        read_pixels (Callable[[], Iterable[np.ndarray]]): Reads the pixels of the images again,
            for the second pass.
        first (np.ndarray): The pixels of the first batch.

    Returns:
        Dict[str, np.ndarray]: Each stat, of shape `(channels,)`.

    Raises:
        ValueError: If the images are not all alike (see `_check_pixels`).
    """
    channels = first.shape[1]
    minimum = np.full(channels, np.inf)
    maximum = np.full(channels, -np.inf)
    total = np.zeros(channels)
    total_of_squares = np.zeros(channels)
    count = 0
    for pixels in first_pass:
        _check_pixels(pixels, first)
        values = pixels.astype(np.float64)
        minimum = np.minimum(minimum, values.min(axis=0))
        maximum = np.maximum(maximum, values.max(axis=0))
        total += values.sum(axis=0)
        total_of_squares += (values**2).sum(axis=0)
        count += len(values)

    mean = total / count
    # As LeRobot: the variance is the mean of the squares minus the square of the mean
    variance = total_of_squares / count - mean**2

    edges = _column_edges(minimum, maximum)
    histograms: List[Optional[np.ndarray]] = [
        None if channel_edges is None else np.zeros(_QUANTILE_BINS, dtype=np.int64)
        for channel_edges in edges
    ]
    for pixels in read_pixels():
        for histogram, channel_pixels, channel_edges in zip(
            histograms, pixels.T, edges
        ):
            if histogram is not None:
                histogram += np.histogram(
                    channel_pixels.astype(np.float64), bins=channel_edges
                )[0]

    std = np.sqrt(np.maximum(variance, 0))
    return _stats_dict(minimum, maximum, mean, std, histograms, edges, count)


def _compute_image_stats(
    read_pixels: Callable[[], Iterable[np.ndarray]],
    dequantize: Optional[Callable[[np.ndarray], np.ndarray]] = None,
) -> Optional[Dict[str, np.ndarray]]:
    """
    Computes the stats of the pixels of images, per channel, as LeRobot does over all the
    pixels at once, but reading the images a batch at a time: from a count per value for
    unsigned integers (see `_image_stats_from_counts`), else in two passes (see
    `_image_stats_in_two_passes`).

    Args:
        read_pixels (Callable[[], Iterable[np.ndarray]]): Reads the pixels of the images, a
            batch at a time, each of shape `(pixels, channels)` (see `_decode_image`). It is
            called once for unsigned integers, twice otherwise.
        dequantize (Optional[Callable[[np.ndarray], np.ndarray]]): Turns the pixel values,
            unsigned integers, into the values the stats are computed over (e.g.
            `_dequantize_depth`), or None to keep them.

    Returns:
        Optional[Dict[str, np.ndarray]]: Each stat, of shape `(channels, 1, 1)`, or None if
            there is no image.

    Raises:
        ValueError: If the images are not all alike (see `_check_pixels`), or `dequantize`
            is given and the pixels are not unsigned integers of at most 16 bits.
    """
    batches = iter(read_pixels())
    first = next(batches, None)
    if first is None:
        return None

    first_pass = itertools.chain([first], batches)
    if _is_counted(first.dtype):
        stats = _image_stats_from_counts(first_pass, first, dequantize)
    elif dequantize is not None:
        raise ValueError(
            f"The images hold pixels of {first.dtype}, not the quantized codes of a "
            "depth-map video."
        )
    else:
        stats = _image_stats_in_two_passes(first_pass, read_pixels, first)

    return {name: value.reshape(-1, 1, 1) for name, value in stats.items()}


def _decode_images(
    read_images: Callable[[], Iterable[Union[pa.Array, pa.ChunkedArray]]],
    is_depth_map: bool,
) -> Iterator[np.ndarray]:
    """
    Decodes images a batch at a time (see `_decode_image`), leaving out the null ones (the
    frames without an image).

    Args:
        read_images (Callable[[], Iterable[Union[pa.Array, pa.ChunkedArray]]]): Reads the
            images, a batch at a time.
        is_depth_map (bool): Whether the feature of the images is flagged as a depth map.

    Returns:
        Iterator[np.ndarray]: The pixels of each batch with an image, of shape
            `(pixels, channels)`.
    """
    for column in read_images():
        column = column.drop_null()
        if len(column) > 0:
            yield _decode_image(column, is_depth_map)


@dataclass(frozen=True, eq=False)
class LeRobotStats:
    """
    The stats of a feature, as LeRobot computes them: in an episode (its `stats/<feature>/...`
    columns of `meta/episodes`) or in the dataset (its entry of `meta/stats.json`).

    Each stat holds a value per element of the last axis of the feature, of shape
    `(shape[-1],)`, for a timeseries, or a value per channel, of shape `(channels, 1, 1)`, for
    an image.

    The quantiles are those of `_STATS_QUANTILES`, by name: the LeRobot versions before them
    wrote none.

    The stats are checked to be feasible on creation (see `__post_init__`).

    `eq=False`: the `__eq__` generated by `dataclass` cannot compare numpy arrays.
    """

    min: np.ndarray
    """The lowest value."""

    max: np.ndarray
    """The highest value."""

    mean: np.ndarray
    """The mean."""

    std: np.ndarray
    """The standard deviation (divided by n)."""

    count: int
    """The number of frames the stats are of."""

    quantiles: Dict[str, np.ndarray] = field(default_factory=dict)
    """The quantiles, by name (e.g. `q01`), possibly none."""

    def __post_init__(self):
        """
        Checks that the stats are feasible: all of the same shape, of at least one frame, with
        no min higher than its max and no negative std. A NaN value (e.g. of a feature holding
        NaN) passes these checks.

        Raises:
            ValueError: If the stats are not feasible.
        """
        stats = {
            "min": self.min,
            "max": self.max,
            "mean": self.mean,
            "std": self.std,
            **self.quantiles,
        }
        shapes = {name: value.shape for name, value in stats.items()}
        if len(set(shapes.values())) > 1:
            raise ValueError(f"The stats are not all of the same shape: {shapes}.")

        if self.count < 1:
            raise ValueError(
                f"The stats are of {self.count} frames, instead of 1 or more."
            )

        # Checked as violations, so that NaN (whose comparisons are all false) passes
        if np.any(self.min > self.max):
            raise ValueError(f"The min {self.min} is higher than the max {self.max}.")
        if np.any(self.std < 0):
            raise ValueError(f"The std {self.std} is negative.")

    @classmethod
    def from_column(
        cls, feature: LeRobotFeature, column: pa.ChunkedArray, count: int
    ) -> "LeRobotStats":
        """
        Computes the stats of a timeseries feature from its column in an episode, as LeRobot
        does: over every frame, a value per element of the last axis of the feature (see
        `_to_matrix`), of shape `(shape[-1],)`.

        Args:
            feature (LeRobotFeature): The feature of the column, a timeseries (not an image,
                a video, a `string` or a `language`).
            column (pa.ChunkedArray): The column of the feature in the episode, a value per
                frame, with at least one value and none null.
            count (int): The number of frames of the episode.

        Returns:
            LeRobotStats: The stats of the feature in the episode.
        """
        stats = _compute_stats(_to_matrix(feature, column), (-1,))
        return cls.from_dict({**stats, "count": count})

    @classmethod
    def from_images(
        cls,
        feature: LeRobotFeature,
        read_images: Callable[[], Iterable[Union[pa.Array, pa.ChunkedArray]]],
        count: int,
    ) -> Optional["LeRobotStats"]:
        """
        Computes the stats of an image feature from its sampled images in an episode, as
        LeRobot does: over every pixel of the images, a value per channel (see
        `_decode_image`), of shape `(channels, 1, 1)`, as LeRobot stores them. Except for
        depth maps, the stats are then divided by 255, into `[0, 1]`, as LeRobot does. The
        frames of a depth-map video hold quantized codes: they are turned back into depth
        first (see `_dequantize_depth`).

        The images are read a batch at a time, so the memory used does not grow with the
        number of images (see `_compute_image_stats`).

        Args:
            feature (LeRobotFeature): The feature of the images.
            read_images (Callable[[], Iterable[Union[pa.Array, pa.ChunkedArray]]]): Reads the
                sampled images of the feature in the episode, a batch at a time, a null value
                for a frame without an image. It is called once for 8-bit and 16-bit
                images, twice for the others (e.g. `float32` depth maps).
            count (int): The number of frames of the episode: all of them, not only the
                sampled ones, as LeRobot counts them.

        Returns:
            Optional[LeRobotStats]: The stats of the feature in the episode, or None if no
                sampled frame has an image.

        Raises:
            ValueError: If the images do not all have the same dtype and number of channels,
                or the feature is a depth-map video whose images are not 16-bit codes, or
                whose `depth_unit` is neither `m` nor `mm`.
        """
        dequantize = (
            partial(_dequantize_depth, info=feature.info or {})
            if feature.is_video() and feature.is_depth_map()
            else None
        )
        stats = _compute_image_stats(
            partial(_decode_images, read_images, feature.is_depth_map()), dequantize
        )
        if stats is None:
            return None

        # As LeRobot: the stats of the pixels are divided by 255
        if not feature.is_depth_map():
            stats = {name: value / 255.0 for name, value in stats.items()}

        return cls.from_dict({**stats, "count": count})

    @classmethod
    def from_dict(cls, stats: Dict[str, Any]) -> "LeRobotStats":
        """
        Reads the stats of a feature from a dict, as `LeRobotEpisode.stats` holds them (see
        `to_dict`). A null quantile is skipped, and a key that is not a stat is ignored.

        Args:
            stats (Dict[str, Any]): The stats, by name, as (nested) lists or numpy arrays,
                with `count` as `[frames]` or `frames`.

        Returns:
            LeRobotStats: The stats, in `float64`.

        Raises:
            ValueError: If one of min, max, mean, std and count is missing or null, or the
                stats are not feasible (see `__post_init__`).
        """
        missing = [
            name
            for name in ("min", "max", "mean", "std", "count")
            if stats.get(name) is None
        ]
        if missing:
            raise ValueError(f"The stats {missing} are missing.")

        return cls(
            min=np.asarray(stats["min"], dtype=np.float64),
            max=np.asarray(stats["max"], dtype=np.float64),
            mean=np.asarray(stats["mean"], dtype=np.float64),
            std=np.asarray(stats["std"], dtype=np.float64),
            count=int(np.squeeze(stats["count"])),
            quantiles={
                name: np.asarray(value, dtype=np.float64)
                for name, value in stats.items()
                if _is_quantile(name) and value is not None
            },
        )

    def to_dict(self) -> Dict[str, List]:
        """
        Returns the stats as a dict, as `LeRobotEpisode.stats` holds those of a feature and
        `meta/stats.json` stores them: by name, as (nested) lists, with `count` as `[frames]`.
        """
        return {
            "min": self.min.tolist(),
            "max": self.max.tolist(),
            "mean": self.mean.tolist(),
            "std": self.std.tolist(),
            **{name: value.tolist() for name, value in self.quantiles.items()},
            "count": [self.count],
        }

    @classmethod
    def aggregate(cls, stats: List["LeRobotStats"]) -> "LeRobotStats":
        """
        Combines the stats of a feature in several episodes into those over all of them, as
        LeRobot does:

        - min, max: the lowest min, the highest max;
        - mean: the mean of the episodes, weighted by their count;
        - std: from the variance of each episode around the combined mean (its own variance,
          plus the square of the distance of its mean), weighted by its count;
        - count: the sum;
        - quantiles: they cannot be combined exactly, the widest range is kept. Up to q50 the
          lowest among the episodes, above the highest. Only those all the episodes have are
          kept.

        Args:
            stats (List[LeRobotStats]): The stats of the feature in each episode, at least
                one, all of the same shape.

        Returns:
            LeRobotStats: The stats over all the episodes.

        Raises:
            ValueError: If `stats` is empty, or its stats are not all of the same shape.

        Examples:
            A feature of a single value, in an episode `[1, 2, 3]` and in one `[10, 20]`:

            ```
            count   3 + 2                                           = 5
            mean    (3 * 2 + 2 * 15) / 5                            = 7.2
            std     sqrt((3 * (0.67 + 5.2²) + 2 * (25 + 7.8²)) / 5) = 7.14  (exact)
            q50     min(2, 10)                                      = 2     (exact: 3)
            ```
        """
        if not stats:
            raise ValueError("There are no stats to aggregate.")

        counts = np.array([s.count for s in stats])
        means = np.stack([s.mean for s in stats])
        mean = np.average(means, axis=0, weights=counts)

        # The variance of each episode around the combined mean, weighted by its frames
        stds = np.stack([s.std for s in stats])
        variance = np.average(stds**2 + (means - mean) ** 2, axis=0, weights=counts)

        quantiles: Dict[str, np.ndarray] = {}
        for name in stats[0].quantiles:
            if not all(name in s.quantiles for s in stats):
                continue
            values = np.stack([s.quantiles[name] for s in stats])
            is_low = _STATS_QUANTILES[name] <= 0.5
            quantiles[name] = values.min(axis=0) if is_low else values.max(axis=0)

        return cls(
            min=np.stack([s.min for s in stats]).min(axis=0),
            max=np.stack([s.max for s in stats]).max(axis=0),
            mean=mean,
            std=np.sqrt(variance),
            count=int(counts.sum()),
            quantiles=quantiles,
        )


def _read_images(
    data_file: ds.Dataset, key: str, rows: ds.Expression
) -> Iterator[pa.Array]:
    """
    Reads the images of a feature in a data file, `_IMAGE_BATCH_SIZE` rows at most at a time.

    Args:
        data_file (ds.Dataset): The data file.
        key (str): The column of the feature.
        rows (ds.Expression): The rows to read (e.g. the sampled frames of an episode).

    Returns:
        Iterator[pa.Array]: The images of each batch of rows, a null value for a frame
            without an image.
    """
    for batch in data_file.to_batches(
        columns=[key], filter=rows, batch_size=_IMAGE_BATCH_SIZE
    ):
        yield batch.column(key)


# ----- Public API functions


def compute_episode_stats(
    data_path: Path,
    episode: LeRobotEpisode,
    features: List[LeRobotFeature],
    video_samples_path: Optional[Path] = None,
) -> Dict[str, Dict[str, Any]]:
    """
    Computes the stats of an episode from its rows in its data file: those of
    each timeseries over all its frames, and those of each image over the
    sampled frames that have one (see `LeRobotEpisode.sampled_frame_indices`). The stats
    of each video are computed from the source images of its sampled frames, in
    `video_samples_path`.

    Args:
        data_path (Path): The data file holding the episode, possibly with other episodes.
        episode (LeRobotEpisode): The episode.
        features (List[LeRobotFeature]): The features of the dataset.
        video_samples_path (Optional[Path]): The source images of the sampled frames of the
            videos, by `episode_index` (see `LeRobotWriter`), or None without a video.

    Returns:
        Dict[str, Dict[str, Any]]: By feature with stats, its stats as `LeRobotEpisode.stats`
            holds them (see `LeRobotStats.to_dict`).

    Raises:
        ValueError: If a feature is a video and `video_samples_path` is None.
        RuntimeError: If the data file does not hold `length` rows of the episode, or
            `video_samples_path` does not hold a row per sampled frame of the episode.
        FileNotFoundError: If the data file or `video_samples_path` is missing.
        pa.ArrowInvalid: If the data file is not a readable parquet file (e.g. still being
            written).
    """
    features = [f for f in features if f.dtype not in _NO_STATS_DTYPES]
    if video_samples_path is None and any(f.is_video() for f in features):
        raise ValueError(
            "The stats of a video need the source images of its sampled frames: "
            "`video_samples_path` is None."
        )

    data_file = ds.dataset(data_path, format="parquet")

    # The data file can hold other episodes: only the rows of this one are read
    is_considered_episode = ds.field(_EPISODE_INDEX_COLUMN) == episode.episode_index
    num_frames = data_file.count_rows(filter=is_considered_episode)

    if num_frames != episode.length:
        raise RuntimeError(
            f"Episode {episode.episode_index} has {num_frames} rows in the data file "
            f"'{data_path}', not its length {episode.length}: its stats cannot be computed."
        )

    is_sampled = is_considered_episode & ds.field(_FRAME_INDEX_COLUMN).isin(
        episode.sampled_frame_indices
    )

    samples_file = None
    if video_samples_path is not None:
        samples_file = ds.dataset(video_samples_path, format="parquet")
        num_samples = samples_file.count_rows(filter=is_considered_episode)
        if num_samples != len(episode.sampled_frame_indices):
            raise RuntimeError(
                f"Episode {episode.episode_index} has {num_samples} rows in the video "
                f"samples file '{video_samples_path}', not its "
                f"{len(episode.sampled_frame_indices)} sampled frames: its stats cannot be computed."
            )

    stats: Dict[str, Dict[str, Any]] = {}
    for feature in features:
        if feature.is_image() or feature.is_video():
            # Images are read on the sampled frames only, a batch at a time: the samples
            # file holds only those
            source, rows = (
                (samples_file, is_considered_episode)
                if feature.is_video()
                else (data_file, is_sampled)
            )
            feature_stats = LeRobotStats.from_images(
                feature, partial(_read_images, source, feature.key, rows), num_frames
            )
            if feature_stats is None:
                # No sampled frame has an image (a frame without one is null): no stats
                continue
        else:
            rows = data_file.to_table(
                columns=[feature.key], filter=is_considered_episode
            )
            feature_stats = LeRobotStats.from_column(
                feature, rows.column(feature.key), num_frames
            )

        stats[feature.key] = feature_stats.to_dict()

    return stats
