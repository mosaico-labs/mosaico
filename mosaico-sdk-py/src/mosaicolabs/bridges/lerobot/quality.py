"""
Quality flags of the LeRobot episodes.

An episode that passes the ingestion checks, and is therefore well formed, can still be useless
for training: too short, a placeholder task, a black or blank camera, a frozen signal, or an
`action` that does not match `observation.state`. The checks in this module read only metadata
(the features of `meta/info.json` and the `stats/` columns of `meta/episodes`), so they never open
a data or video file. They flag such episodes without skipping them: the result is stored on each
sequence under the reserved `_quality_` key (see `LeRobotQualityMetadata`).

The checks that need a single feature are skipped, and left out of `checks`, when its stats are
missing, empty or non-finite: older datasets and some video features have no stats.
"""

import math
import re
from dataclasses import dataclass, field
from typing import Any, ClassVar, Dict, List, Optional, Pattern

import numpy as np

from ..base_schema_metadata import BaseSchemaMetadata
from .metadata import LeRobotEpisode, LeRobotFeature
from .metadata.stats import _NO_STATS_DTYPES

_OBSERVATION_STATE_KEY = "observation.state"
_ACTION_KEY = "action"

_STATE_ACTION_MISMATCH = "state_action_mismatch"
_SHORT_EPISODE = "short_episode"
_PLACEHOLDER_TASK = "placeholder_task"
_BLACK_CAMERA = "black_camera"
_BLANK_CAMERA = "blank_camera"
_CONSTANT_SIGNAL = "constant_signal"

_DEFAULT_MIN_DURATION_S = 1.0
"""The shortest episode, in seconds, that is not `short_episode`."""

_DEFAULT_PLACEHOLDER_TASK_PATTERN = r"^(task|default|test|none|null|todo)?[_\-\s]?\d*$"
"""The tasks that are placeholders when they match it, ignoring case (e.g. `task_3`, `TODO` and
the bare number `3`). An empty task is always a placeholder, even if a custom pattern does not
match it."""

_DEFAULT_BLACK_CAMERA_MAX = 0.02
"""The value the `max` of every camera channel must be below for the camera to be `black_camera`.
The channel values are in `[0, 1]`."""

_DEFAULT_BLANK_CAMERA_STD = 0.005
"""The value the `std` of every camera channel must be below for the camera to be `blank_camera`."""


@dataclass(frozen=True)
class LeRobotQualityThresholds:
    """
    The thresholds of the LeRobot quality flags.

    The instances are validated when created (see `__post_init__`), so an invalid threshold is
    reported before any episode is read. The values are stored on each sequence with the flags
    (see `LeRobotQualityMetadata`), so a flag can be read without knowing the defaults of the
    release that set it.
    """

    min_duration_s: float = _DEFAULT_MIN_DURATION_S
    """The shortest episode, in seconds, that is not `short_episode`. A value of `0` means the
    flag can never be set."""

    placeholder_task_pattern: str = _DEFAULT_PLACEHOLDER_TASK_PATTERN
    """The regular expression a task matches when it is a placeholder, ignoring case. An empty
    task is always a placeholder (see `check_episode`)."""

    black_camera_max: float = _DEFAULT_BLACK_CAMERA_MAX
    """The value the `max` of every camera channel must be below for the camera to be
    `black_camera`. The channel values are in `[0, 1]`."""

    blank_camera_std: float = _DEFAULT_BLANK_CAMERA_STD
    """The value the `std` of every camera channel must be below for the camera to be
    `blank_camera`."""

    def __post_init__(self):
        """
        Checks that the thresholds are usable.

        Raises:
            ValueError: If a float is not finite or is negative, or if
                `placeholder_task_pattern` is not a valid regular expression.
        """
        for name in ("min_duration_s", "black_camera_max", "blank_camera_std"):
            value = getattr(self, name)
            if not math.isfinite(value) or value < 0:
                raise ValueError(
                    f"'{name}' must be a finite, non-negative number, got {value!r}."
                )

        try:
            re.compile(self.placeholder_task_pattern)
        except (re.error, OverflowError) as e:
            raise ValueError(
                f"'placeholder_task_pattern' is not a valid regular expression: '{e}'"
            ) from e


@dataclass(frozen=True)
class QualityReport:
    """
    The quality checks that ran on a dataset or an episode, and the flags they found.

    A check that did not run (e.g. because the stats it reads are missing) is left out of
    `checks`, so that an empty `flags` is not confused with a feature that was never checked.
    The checks of a single feature are named after it (e.g. `black_camera:observation.images.front`).
    """

    checks: List[str] = field(default_factory=list)
    """The identifiers of the checks that ran, e.g. `short_episode`."""

    flags: List[str] = field(default_factory=list)
    """The identifiers of the checks that failed, a subset of `checks`."""

    def merge(self, other: "QualityReport") -> "QualityReport":
        """
        Combines this report with another one, keeping the checks and flags of both.

        Args:
            other (QualityReport): The report to merge.

        Returns:
            QualityReport: A new report with the checks and flags of both reports.
        """
        return QualityReport(
            checks=[*self.checks, *other.checks],
            flags=[*self.flags, *other.flags],
        )


class LeRobotQualityMetadata(BaseSchemaMetadata):
    """
    The reserved `_quality_` metadata block of the sequences created by the LeRobot bridge.

    It holds the version of the checks, the thresholds they ran with, the checks that ran and the
    flags they found. It is built from a `QualityReport` and the thresholds of the injection:

    Example:
        ```python
        from dataclasses import asdict

        LeRobotQualityMetadata(
            version=1,
            thresholds=asdict(LeRobotQualityThresholds()),
            checks=report.checks,
            flags=report.flags,
        ).to_dict()
        ```
    """

    KEY: ClassVar[str] = "_quality_"
    """The reserved metadata key."""


def check_dataset(features: Dict[str, LeRobotFeature]) -> QualityReport:
    """
    Runs the dataset-wide quality checks, which are computed once for the whole dataset.

    `state_action_mismatch` runs only when both `observation.state` and `action` are features. It
    flags them when their `shape` differs, or when both have `names` and those differ.

    Args:
        features (Dict[str, LeRobotFeature]): The features of `meta/info.json`, keyed by name.

    Returns:
        QualityReport: The checks that ran, and the flags they found.
    """
    if _ACTION_KEY not in features or _OBSERVATION_STATE_KEY not in features:
        return QualityReport()

    action = features[_ACTION_KEY]
    state = features[_OBSERVATION_STATE_KEY]
    mismatched = action.shape != state.shape or (
        action.names is not None
        and state.names is not None
        and action.names != state.names
    )

    return QualityReport(
        checks=[_STATE_ACTION_MISMATCH],
        flags=[_STATE_ACTION_MISMATCH] if mismatched else [],
    )


def check_episode(
    episode: LeRobotEpisode,
    stats: Dict[str, Dict[str, Any]],
    features: Dict[str, LeRobotFeature],
    fps: float,
    thresholds: LeRobotQualityThresholds,
) -> QualityReport:
    """
    Runs the quality checks on one episode, from its metadata only.

    `short_episode` runs only when `fps` is positive. `placeholder_task` always runs. The
    per-feature checks run on the features that have usable stats in `stats`: a feature with no
    stats, or with `None`, empty or non-finite ones, is left out of `checks`.

    Args:
        episode (LeRobotEpisode): The episode row, with its `tasks` and `length`.
        stats (Dict[str, Dict[str, Any]]): The per-feature stats of the episode, keyed by feature
            name.
        features (Dict[str, LeRobotFeature]): The features of `meta/info.json`, keyed by name.
        fps (float): The dataset frame rate.
        thresholds (LeRobotQualityThresholds): The thresholds of the checks.

    Returns:
        QualityReport: The checks that ran, and the flags they found.
    """
    checks: List[str] = []
    flags: List[str] = []

    if fps > 0:
        checks.append(_SHORT_EPISODE)
        if episode.length / fps < thresholds.min_duration_s:
            flags.append(_SHORT_EPISODE)

    checks.append(_PLACEHOLDER_TASK)
    pattern = re.compile(thresholds.placeholder_task_pattern, re.IGNORECASE)
    if any(_is_placeholder_task(task, pattern) for task in episode.tasks):
        flags.append(_PLACEHOLDER_TASK)

    for feature in features.values():
        feature_stats = stats.get(feature.key, {})
        if feature.is_image() or feature.is_video():
            feature_report = _check_camera(feature, feature_stats, thresholds)
        elif _has_constant_signal_check(feature):
            feature_report = _check_constant_signal(feature, feature_stats)
        else:
            continue

        checks.extend(feature_report.checks)
        flags.extend(feature_report.flags)

    return QualityReport(checks=checks, flags=flags)


def _is_placeholder_task(task: str, pattern: Pattern[str]) -> bool:
    """Whether `task` is empty or matches the placeholder pattern, ignoring case."""
    stripped = task.strip()
    return not stripped or pattern.fullmatch(stripped) is not None


def _has_constant_signal_check(feature: LeRobotFeature) -> bool:
    """
    Whether `constant_signal` runs on `feature`: it skips images and videos, the dtypes LeRobot
    computes no stats for (strings and language features), and the bookkeeping columns, which are
    constant by construction.
    """
    return not (
        feature.is_image()
        or feature.is_video()
        or feature.dtype in _NO_STATS_DTYPES
        or feature.is_timestamp()
        or feature.is_index()
        or feature.is_frame_index()
        or feature.is_episode_index()
        or feature.is_task_index()
    )


def _stat_values(feature_stats: Dict[str, Any], name: str) -> Optional[np.ndarray]:
    """
    Returns a stat of a feature as a flat float array, or `None` if it is missing, `None`, empty
    or holds a non-finite value: its check is then skipped.
    """
    value = feature_stats.get(name)
    if value is None:
        return None

    values = np.asarray(value, dtype=float).ravel()
    if values.size == 0 or not bool(np.isfinite(values).all()):
        return None
    return values


def _check_camera(
    feature: LeRobotFeature,
    feature_stats: Dict[str, Any],
    thresholds: LeRobotQualityThresholds,
) -> QualityReport:
    """
    Runs the camera checks on one image or video feature: `black_camera` and `blank_camera`.

    A depth map is skipped: its values are distances, not colours, so a near-zero scene is valid.
    `blank_camera` is not flagged on a black camera, but it is still listed in `checks`.
    """
    if feature.is_depth_map():
        return QualityReport()

    checks: List[str] = []
    flags: List[str] = []

    max_values = _stat_values(feature_stats, "max")
    is_black = max_values is not None and bool(
        np.all(max_values < thresholds.black_camera_max)
    )
    if max_values is not None:
        checks.append(f"{_BLACK_CAMERA}:{feature.key}")
        if is_black:
            flags.append(f"{_BLACK_CAMERA}:{feature.key}")

    std_values = _stat_values(feature_stats, "std")
    if std_values is not None:
        checks.append(f"{_BLANK_CAMERA}:{feature.key}")
        if not is_black and bool(np.all(std_values < thresholds.blank_camera_std)):
            flags.append(f"{_BLANK_CAMERA}:{feature.key}")

    return QualityReport(checks=checks, flags=flags)


def _check_constant_signal(
    feature: LeRobotFeature, feature_stats: Dict[str, Any]
) -> QualityReport:
    """
    Runs `constant_signal` on one feature: it flags a signal whose `min` and `max` are equal on
    every element. A vector with only some constant elements is not flagged.
    """
    min_values = _stat_values(feature_stats, "min")
    max_values = _stat_values(feature_stats, "max")
    if min_values is None or max_values is None:
        return QualityReport()

    check = f"{_CONSTANT_SIGNAL}:{feature.key}"
    return QualityReport(
        checks=[check],
        flags=[check] if np.array_equal(min_values, max_values) else [],
    )
