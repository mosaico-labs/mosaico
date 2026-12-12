import math

import pytest

from mosaicolabs.bridges.lerobot.metadata import LeRobotEpisode, LeRobotFeature
from mosaicolabs.bridges.lerobot.quality import (
    LeRobotQualityThresholds,
    QualityReport,
    check_dataset,
    check_episode,
)
from mosaicolabs.bridges.lerobot.schema_metadata import LeRobotSchemaMetadata

ACTION = "action"
STATE = "observation.state"
CAMERA = "observation.images.front"


def _feature(
    key: str, dtype: str = "float32", shape=(2,), names=None, info=None
) -> LeRobotFeature:
    return LeRobotFeature(key=key, dtype=dtype, shape=shape, names=names, info=info)


def _camera(dtype: str = "image", info=None) -> LeRobotFeature:
    return _feature(
        CAMERA,
        dtype=dtype,
        shape=(4, 4, 3),
        info=info or {"is_depth_map": False},
    )


def _episode(tasks=("Pick up the cube",), length: int = 100) -> LeRobotEpisode:
    """An episode of `length` frames at the default `min_duration_s`, so that it is not short."""
    return LeRobotEpisode(
        episode_index=0,
        tasks=list(tasks),
        length=length,
        data_chunk_index=0,
        data_file_index=0,
        dataset_from_index=0,
        dataset_to_index=length,
    )


FEATURES = {
    ACTION: _feature(ACTION, names=["a", "b"]),
    STATE: _feature(STATE, names=["a", "b"]),
}


def _report(
    tasks=("Pick up the cube",),
    length: int = 100,
    stats=None,
    features=None,
    fps: float = 16,
    thresholds=None,
) -> QualityReport:
    return check_episode(
        _episode(tasks, length),
        {} if stats is None else stats,
        features or dict(FEATURES),
        fps,
        thresholds or LeRobotQualityThresholds(),
    )


def test_short_episode_flags_an_episode_shorter_than_the_threshold():
    report = _report(length=4, thresholds=LeRobotQualityThresholds(min_duration_s=0.3))

    assert "short_episode" in report.checks
    assert report.flags == ["short_episode"]


def test_short_episode_ignores_an_episode_long_enough():
    report = _report(length=5, thresholds=LeRobotQualityThresholds(min_duration_s=0.3))

    assert "short_episode" in report.checks
    assert report.flags == []


@pytest.mark.parametrize("task", ["", "   ", "task_3", "TODO"])
def test_placeholder_task_flags_placeholder_tasks(task):
    report = _report(tasks=[task])

    assert "placeholder_task" in report.checks
    assert report.flags == ["placeholder_task"]


def test_placeholder_task_ignores_a_real_task():
    report = _report(tasks=["Pick up the cube"])

    assert "placeholder_task" in report.checks
    assert report.flags == []


@pytest.mark.parametrize("dtype", ["image", "video"])
def test_black_camera_flags_a_camera_whose_channels_are_all_below_the_threshold(dtype):
    stats = {CAMERA: {"max": [[[0.0]], [[0.01]], [[0.019]]]}}

    report = _report(
        stats=stats,
        features={CAMERA: _camera(dtype)},
    )

    assert f"black_camera:{CAMERA}" in report.checks
    assert report.flags == [f"black_camera:{CAMERA}"]


def test_black_camera_ignores_a_camera_with_a_bright_channel():
    stats = {CAMERA: {"max": [[[0.0]], [[0.02]], [[0.0]]]}}

    report = _report(
        stats=stats,
        features={CAMERA: _camera()},
    )

    assert f"black_camera:{CAMERA}" in report.checks
    assert report.flags == []


def test_blank_camera_flags_a_camera_whose_channels_are_all_below_the_threshold():
    stats = {CAMERA: {"max": [[[0.5]], [[0.5]], [[0.5]]], "std": [[[0.001]]] * 3}}

    report = _report(
        stats=stats,
        features={CAMERA: _camera()},
    )

    assert f"blank_camera:{CAMERA}" in report.checks
    assert report.flags == [f"blank_camera:{CAMERA}"]


def test_blank_camera_ignores_a_camera_with_varying_content():
    stats = {CAMERA: {"max": [[[0.5]], [[0.5]], [[0.5]]], "std": [[[0.5]]] * 3}}

    report = _report(
        stats=stats,
        features={CAMERA: _camera()},
    )

    assert f"blank_camera:{CAMERA}" in report.checks
    assert report.flags == []


def test_blank_camera_is_not_flagged_when_the_camera_is_black():
    stats = {CAMERA: {"max": [[[0.0]]] * 3, "std": [[[0.0]]] * 3}}

    report = _report(
        stats=stats,
        features={CAMERA: _camera()},
    )

    assert f"black_camera:{CAMERA}" in report.checks
    assert f"blank_camera:{CAMERA}" in report.checks
    assert report.flags == [f"black_camera:{CAMERA}"]


def test_constant_signal_flags_a_signal_constant_on_every_element():
    stats = {STATE: {"min": [1.0, -1.0], "max": [1.0, -1.0]}}

    report = _report(stats=stats)

    assert f"constant_signal:{STATE}" in report.checks
    assert report.flags == [f"constant_signal:{STATE}"]


def test_constant_signal_ignores_a_signal_constant_on_one_element_only():
    stats = {STATE: {"min": [1.0, 0.0], "max": [1.0, 2.0]}}

    report = _report(stats=stats)

    assert f"constant_signal:{STATE}" in report.checks
    assert report.flags == []


@pytest.mark.parametrize("key", ["task_index", "episode_index"])
def test_constant_signal_ignores_bookkeeping_columns(key):
    stats = {key: {"min": [1.0], "max": [1.0]}}

    report = _report(
        stats=stats,
        features={key: _feature(key, dtype="int64", shape=(1,))},
    )

    assert f"constant_signal:{key}" not in report.checks
    assert report.flags == []


def test_state_action_mismatch_flags_different_shapes():
    features = {
        ACTION: _feature(ACTION, shape=(2,), names=["a", "b"]),
        STATE: _feature(STATE, shape=(3,), names=["a", "b", "c"]),
    }

    report = check_dataset(features)

    assert report.checks == ["state_action_mismatch"]
    assert report.flags == ["state_action_mismatch"]


def test_state_action_mismatch_flags_different_names():
    features = {
        ACTION: _feature(ACTION, shape=(2,), names=["x", "y"]),
        STATE: _feature(STATE, shape=(2,), names=["a", "b"]),
    }

    report = check_dataset(features)

    assert report.checks == ["state_action_mismatch"]
    assert report.flags == ["state_action_mismatch"]


def test_state_action_mismatch_ignores_matching_features():
    report = check_dataset(dict(FEATURES))

    assert report.checks == ["state_action_mismatch"]
    assert report.flags == []


def test_state_action_mismatch_does_not_run_without_both_features():
    report = check_dataset({STATE: FEATURES[STATE]})

    assert report.checks == []
    assert report.flags == []


def test_feature_without_stats_is_left_out_of_the_checks():
    report = _report(stats={}, features={CAMERA: _camera(), STATE: FEATURES[STATE]})

    assert not any(
        check.startswith(("black_camera:", "blank_camera:", "constant_signal:"))
        for check in report.checks
    )
    assert report.flags == []


@pytest.mark.parametrize(
    "stat", [None, math.nan, [], [[]], [math.nan], [0.0, math.inf]]
)
def test_feature_with_unusable_stats_is_left_out_of_the_checks(stat):
    stats = {
        CAMERA: {"max": stat, "std": stat},
        STATE: {"min": stat, "max": stat},
    }

    report = _report(stats=stats, features={CAMERA: _camera(), STATE: FEATURES[STATE]})

    assert not any(
        check.startswith(("black_camera:", "blank_camera:", "constant_signal:"))
        for check in report.checks
    )
    assert report.flags == []


def test_depth_map_camera_near_zero_is_not_black():
    depth_map = _camera(info={"is_depth_map": True})
    stats = {CAMERA: {"max": [[[0.0]]], "std": [[[0.0]]]}}

    report = _report(
        stats=stats,
        features={CAMERA: depth_map},
    )

    assert report.checks == ["short_episode", "placeholder_task"]
    assert report.flags == []


def test_zero_fps_skips_short_episode_without_raising():
    report = _report(fps=0, thresholds=LeRobotQualityThresholds(min_duration_s=100.0))

    assert "short_episode" not in report.checks
    assert report.flags == []


@pytest.mark.parametrize(
    "thresholds",
    [
        {"black_camera_max": math.nan},
        {"black_camera_max": math.inf},
        {"blank_camera_std": -0.1},
        {"min_duration_s": -1.0},
        {"placeholder_task_pattern": "("},
        {"placeholder_task_pattern": "a{999999999999999999999}"},
    ],
)
def test_invalid_thresholds_are_rejected(thresholds):
    with pytest.raises(ValueError):
        LeRobotQualityThresholds(**thresholds)


def test_quality_is_nested_under_the_reserved_lerobot_key():
    report = QualityReport(checks=["short_episode"], flags=["short_episode"])
    quality = {
        "version": 1,
        "thresholds": {"min_duration_s": 0.3},
        "checks": report.checks,
        "flags": report.flags,
    }

    metadata = LeRobotSchemaMetadata(quality=quality).to_dict()

    assert metadata == {"_lerobot_": {"quality": quality}}
    assert LeRobotSchemaMetadata.restore(metadata)["quality"] == quality
