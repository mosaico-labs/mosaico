import json
import sys
from pathlib import Path

import pytest
from rosbags.rosbag2 import StoragePlugin
from rosbags.typesys import Stores
from typer.testing import CliRunner

import mosaicolabs.bridges.lerobot as lerobot_bridge
import mosaicolabs.bridges.lerobot.injector as lerobot_legacy
import mosaicolabs.bridges.mcap as mcap_bridge
import mosaicolabs.bridges.ros as ros_bridge
import mosaicolabs_cli.commands.watchdog as watchdog_cmd
from mosaicolabs.bridges.base_injector import InjectionStatus
from mosaicolabs.bridges.lerobot import LeRobotQualityThresholds
from mosaicolabs.watchdog.watchdog import WatchdogConfig, WatchdogError, WatchdogMode
from mosaicolabs_cli.main import app

runner = CliRunner()


def _plain_error(text: str) -> str:
    """The CLI error text with the rich box borders and line wrapping removed."""
    return " ".join(text.replace("│", " ").split())


CONNECTION_ENV = (
    "MOSAICO_DAEMON_URL",
    "MOSAICO_API_KEY",
    "MOSAICO_TLS",
    "MOSAICO_CERT_PATH",
    "MOSAICO_PROFILE",
)


@pytest.fixture
def no_profile_env(monkeypatch, tmp_path):
    monkeypatch.setenv("MOSAICO_CONFIG_PATH", str(tmp_path / "empty.toml"))
    for var in CONNECTION_ENV:
        monkeypatch.delenv(var, raising=False)


@pytest.fixture
def profile_env(no_profile_env, monkeypatch):
    monkeypatch.setenv("MOSAICO_DAEMON_URL", "bridge.test:1234")
    monkeypatch.setenv("MOSAICO_API_KEY", "secret")


@pytest.fixture
def input_file(tmp_path):
    path = tmp_path / "recording.mcap"
    path.write_bytes(b"")
    return path


class _FakeRunner:
    """Records the config it was built with instead of touching a file or server."""

    configs: list = []
    outcome = None

    def __init__(self, config):
        type(self).configs.append(config)

    def run(self):
        if isinstance(type(self).outcome, BaseException):
            raise type(self).outcome
        return type(self).outcome


@pytest.fixture
def fake(monkeypatch):
    _FakeRunner.configs = []
    _FakeRunner.outcome = None
    for module, name in [
        (ros_bridge, "RosbagInjector"),
        (ros_bridge, "ROSSequenceExtractor"),
        (mcap_bridge, "MCAPInjector"),
        (mcap_bridge, "MCAPSequenceExtractor"),
        (lerobot_bridge, "LeRobotInjector"),
        (lerobot_bridge, "LeRobotSequencesExtractor"),
        (watchdog_cmd, "Watchdog"),
    ]:
        monkeypatch.setattr(module, name, _FakeRunner)
    return _FakeRunner


BRIDGES = ["ros", "mcap"]
ACTIONS = ["inject", "extract"]


class TestHelp:
    def test_groups_listed_in_main_help(self):
        result = runner.invoke(app, ["--help"])
        assert result.exit_code == 0
        for action in ACTIONS:
            assert action in result.output

    @pytest.mark.parametrize("action", ACTIONS)
    def test_group_help_lists_formats(self, action):
        result = runner.invoke(app, [action, "--help"])
        assert result.exit_code == 0
        for bridge in BRIDGES:
            assert bridge in result.output

    @pytest.mark.parametrize("bridge", BRIDGES)
    @pytest.mark.parametrize("command", ACTIONS)
    def test_command_help(self, no_profile_env, bridge, command):
        result = runner.invoke(app, [command, bridge, "--help"])
        assert result.exit_code == 0
        assert "USAGE" in result.output


class TestRequiresProfile:
    @pytest.mark.parametrize("bridge", BRIDGES)
    def test_extract_without_profile_exits(self, no_profile_env, fake, bridge):
        result = runner.invoke(app, ["extract", bridge, "my_seq"])
        assert result.exit_code == 1
        assert fake.configs == []

    @pytest.mark.parametrize("bridge", BRIDGES)
    def test_inject_without_profile_exits(
        self, no_profile_env, fake, input_file, bridge
    ):
        result = runner.invoke(app, ["inject", bridge, str(input_file), "-n", "seq"])
        assert result.exit_code == 1
        assert fake.configs == []

    @pytest.mark.parametrize("bridge", BRIDGES)
    def test_inject_dry_run_needs_no_profile(
        self, no_profile_env, fake, input_file, bridge
    ):
        fake.outcome = InjectionStatus.DRY_RUN
        result = runner.invoke(
            app, ["inject", bridge, str(input_file), "-n", "seq", "--dry-run"]
        )
        assert result.exit_code == 0, result.output
        (cfg,) = fake.configs
        assert cfg.dry_run is True
        assert cfg.host == "localhost"


class TestRosInject:
    def test_defaults(self, profile_env, fake, input_file):
        fake.outcome = InjectionStatus.COMPLETED
        result = runner.invoke(app, ["inject", "ros", str(input_file), "-n", "seq"])
        assert result.exit_code == 0, result.output

        (cfg,) = fake.configs
        assert isinstance(cfg, ros_bridge.ROSInjectionConfig)
        assert cfg.file_path == input_file
        assert cfg.sequence_name == "seq"
        assert cfg.host == "bridge.test"
        assert cfg.port == 1234
        assert cfg.mosaico_api_key == "secret"
        assert cfg.ros_distro is Stores.EMPTY
        assert cfg.topics is None
        assert cfg.topic_metadata is None
        assert cfg.update_if_exists is False
        assert cfg.dry_run is False
        assert cfg.log_level == "INFO"

    def test_options(self, profile_env, fake, input_file, tmp_path):
        topic_md_file = tmp_path / "topic_md.json"
        topic_md_file.write_text(json.dumps({"/imu": {"unit": "rad/s"}}))

        result = runner.invoke(
            app,
            [
                "inject",
                "ros",
                str(input_file),
                "--name",
                "seq",
                "--ros-distro",
                "ros2_humble",
                "-t",
                "/cam/*",
                "--topics",
                "!/cam/debug*",
                "--metadata",
                '{"driver": "alice"}',
                "--topic-metadata",
                str(topic_md_file),
                "--update-if-exists",
                "--log",
                "warning",
            ],
        )
        assert result.exit_code == 0, result.output

        (cfg,) = fake.configs
        assert cfg.ros_distro is Stores.ROS2_HUMBLE
        assert cfg.topics == ["/cam/*", "!/cam/debug*"]
        assert cfg.metadata == {"driver": "alice"}
        assert cfg.topic_metadata == {"/imu": {"unit": "rad/s"}}
        assert cfg.update_if_exists is True
        assert cfg.log_level == "WARNING"

    def test_invalid_metadata(self, profile_env, fake, input_file):
        result = runner.invoke(
            app,
            ["inject", "ros", str(input_file), "-n", "seq", "--metadata", "{nope"],
        )
        assert result.exit_code == 2
        assert fake.configs == []

    def test_missing_file(self, profile_env, fake, tmp_path):
        result = runner.invoke(
            app, ["inject", "ros", str(tmp_path / "missing.bag"), "-n", "seq"]
        )
        assert result.exit_code == 2
        assert fake.configs == []

    @pytest.mark.parametrize(
        "outcome, exit_code",
        [
            (RuntimeError("upload failed"), 1),
            (KeyboardInterrupt(), 130),
            (InjectionStatus.CANCELLED, 130),
        ],
    )
    def test_failure_exit_codes(
        self, profile_env, fake, input_file, outcome, exit_code
    ):
        fake.outcome = outcome
        result = runner.invoke(app, ["inject", "ros", str(input_file), "-n", "seq"])
        assert result.exit_code == exit_code


class TestRosExtract:
    def test_defaults(self, profile_env, fake):
        result = runner.invoke(app, ["extract", "ros", "my_seq"])
        assert result.exit_code == 0, result.output

        (cfg,) = fake.configs
        assert isinstance(cfg, ros_bridge.ROSExtractorConfig)
        assert cfg.sequence_name == "my_seq"
        assert cfg.saving_path == Path(".")
        assert cfg.host == "bridge.test"
        assert cfg.port == 1234
        assert cfg.mosaico_api_key == "secret"
        assert cfg.enable_tls is False
        assert cfg.tls_cert_path is None
        assert cfg.topics is None
        assert cfg.ros_distro is Stores.ROS2_JAZZY
        assert cfg.storage_plugin is StoragePlugin.MCAP
        assert cfg.log_level == "INFO"
        assert cfg.overwrite is False
        assert cfg.dry_run is False

    def test_options(self, profile_env, fake, tmp_path):
        result = runner.invoke(
            app,
            [
                "extract",
                "ros",
                "my_seq",
                "--rosbag-path",
                str(tmp_path),
                "--ros_distro",
                "ROS1_NOETIC",
                "--storage-plugin",
                "SQLITE3",
                "--topics",
                "/cam/*",
                "-t",
                "!/cam/debug*",
                "--start-timestamp-ns",
                "10",
                "--end_timestamp_ns",
                "20",
                "--overwrite",
                "--dry-run",
                "--log",
                "debug",
            ],
        )
        assert result.exit_code == 0, result.output

        (cfg,) = fake.configs
        assert cfg.saving_path == tmp_path
        assert cfg.ros_distro is Stores.ROS1_NOETIC
        assert cfg.storage_plugin is StoragePlugin.SQLITE3
        assert cfg.topics == ["/cam/*", "!/cam/debug*"]
        assert cfg.start_timestamp_ns == 10
        assert cfg.end_timestamp_ns == 20
        assert cfg.overwrite is True
        assert cfg.dry_run is True
        assert cfg.log_level == "DEBUG"

    def test_invalid_distro(self, profile_env, fake):
        result = runner.invoke(
            app, ["extract", "ros", "my_seq", "--ros-distro", "NOPE"]
        )
        assert result.exit_code != 0
        assert fake.configs == []


class TestMcapInject:
    def test_options(self, profile_env, fake, input_file):
        fake.outcome = InjectionStatus.COMPLETED
        result = runner.invoke(
            app,
            [
                "inject",
                "mcap",
                str(input_file),
                "-n",
                "seq",
                "-c",
                "front_car.*",
                "--channels",
                "!front_car.debug",
                "--metadata",
                '{"driver": "alice"}',
            ],
        )
        assert result.exit_code == 0, result.output

        (cfg,) = fake.configs
        assert isinstance(cfg, mcap_bridge.MCAPInjectionConfig)
        assert cfg.file_path == input_file
        assert cfg.sequence_name == "seq"
        assert cfg.host == "bridge.test"
        assert cfg.port == 1234
        assert cfg.channels == ["front_car.*", "!front_car.debug"]
        assert cfg.metadata == {"driver": "alice"}


class TestMcapExtract:
    def test_options(self, profile_env, fake, tmp_path):
        result = runner.invoke(
            app,
            [
                "extract",
                "mcap",
                "my_seq",
                "--mcap_path",
                str(tmp_path),
                "--topics",
                "/imu",
                "--dry-run",
            ],
        )
        assert result.exit_code == 0, result.output

        (cfg,) = fake.configs
        assert isinstance(cfg, mcap_bridge.MCAPExtractorConfig)
        assert cfg.sequence_name == "my_seq"
        assert cfg.saving_path == tmp_path
        assert cfg.host == "bridge.test"
        assert cfg.port == 1234
        assert cfg.topics == ["/imu"]
        assert cfg.dry_run is True

    @pytest.mark.parametrize(
        "error", [FileExistsError("already exists"), ValueError("no such sequence")]
    )
    def test_expected_errors_exit_cleanly(self, profile_env, fake, error):
        fake.outcome = error
        result = runner.invoke(app, ["extract", "mcap", "my_seq"])
        assert result.exit_code == 1
        assert str(error) in result.output


class TestLeRobotInject:
    def test_defaults(self, profile_env, fake, tmp_path):
        fake.outcome = InjectionStatus.COMPLETED
        result = runner.invoke(app, ["inject", "lerobot", str(tmp_path)])
        assert result.exit_code == 0, result.output

        (cfg,) = fake.configs
        assert isinstance(cfg, lerobot_bridge.LeRobotInjectionConfig)
        assert cfg.file_path == tmp_path
        assert cfg.sequence_name == ""
        assert cfg.host == "bridge.test"
        assert cfg.column_names is None
        assert cfg.episodes is None
        assert cfg.metadata == {}
        assert cfg.topic_metadata is None
        assert cfg.quality_thresholds == LeRobotQualityThresholds()

    def test_options(self, profile_env, fake, tmp_path):
        result = runner.invoke(
            app,
            [
                "inject",
                "lerobot",
                str(tmp_path),
                "-n",
                "seq",
                "-c",
                "observation.*",
                "--column-names",
                "!observation.images.*",
                "--episodes",
                "0",
                "--episodes",
                "3",
                "--metadata",
                '{"driver": "alice"}',
                "--topic-metadata",
                '{"/timeseries": {"unit": "m"}}',
                "--log",
                "warning",
            ],
        )
        assert result.exit_code == 0, result.output

        (cfg,) = fake.configs
        assert cfg.sequence_name == "seq"
        assert cfg.column_names == ["observation.*", "!observation.images.*"]
        assert cfg.episodes == [0, 3]
        assert cfg.metadata == {"driver": "alice"}
        assert cfg.topic_metadata == {"/timeseries": {"unit": "m"}}
        assert cfg.log_level == "WARNING"

    def test_quality_threshold_options_reach_config(self, profile_env, fake, tmp_path):
        result = runner.invoke(
            app,
            [
                "inject",
                "lerobot",
                str(tmp_path),
                "--min-duration-s",
                "0.5",
                "--placeholder-task-pattern",
                "^pick",
                "--black-camera-max",
                "0.01",
                "--blank-camera-std",
                "0.001",
            ],
        )
        assert result.exit_code == 0, result.output

        (cfg,) = fake.configs
        assert cfg.quality_thresholds == LeRobotQualityThresholds(
            min_duration_s=0.5,
            placeholder_task_pattern="^pick",
            black_camera_max=0.01,
            blank_camera_std=0.001,
        )

    @pytest.mark.parametrize(
        "option, value, message",
        [
            (
                "--placeholder-task-pattern",
                "(",
                "'placeholder_task_pattern' is not a valid regular expression",
            ),
            (
                "--black-camera-max",
                "nan",
                "'black_camera_max' must be a finite, non-negative number",
            ),
            (
                "--blank-camera-std",
                "-1",
                "'blank_camera_std' must be a finite, non-negative number",
            ),
            (
                "--min-duration-s",
                "-1",
                "'min_duration_s' must be a finite, non-negative number",
            ),
        ],
    )
    def test_invalid_quality_threshold_is_rejected(
        self, profile_env, fake, tmp_path, option, value, message
    ):
        result = runner.invoke(app, ["inject", "lerobot", str(tmp_path), option, value])
        assert result.exit_code == 2
        assert message in _plain_error(result.stderr)
        assert fake.configs == []

    def test_without_profile_exits(self, no_profile_env, fake, tmp_path):
        result = runner.invoke(app, ["inject", "lerobot", str(tmp_path)])
        assert result.exit_code == 1
        assert fake.configs == []

    def test_dry_run_needs_no_profile(self, no_profile_env, fake, tmp_path):
        fake.outcome = InjectionStatus.DRY_RUN
        result = runner.invoke(app, ["inject", "lerobot", str(tmp_path), "--dry-run"])
        assert result.exit_code == 0, result.output
        (cfg,) = fake.configs
        assert cfg.dry_run is True
        assert cfg.host == "localhost"

    def test_partial_injection_exits_non_zero(self, profile_env, fake, tmp_path):
        fake.outcome = InjectionStatus.PARTIAL
        result = runner.invoke(app, ["inject", "lerobot", str(tmp_path)])
        assert result.exit_code == 1

    def test_file_rejected(self, profile_env, fake, input_file):
        result = runner.invoke(app, ["inject", "lerobot", str(input_file)])
        assert result.exit_code == 2
        assert fake.configs == []


class TestLeRobotExtract:
    def test_defaults(self, profile_env, fake):
        result = runner.invoke(app, ["extract", "lerobot", "my_seq"])
        assert result.exit_code == 0, result.output

        (cfg,) = fake.configs
        assert isinstance(cfg, lerobot_bridge.LeRobotExtractorConfig)
        assert cfg.sequence_names == ["my_seq"]
        assert cfg.saving_path == Path(".")
        assert cfg.dataset_name == "LeRobotDataset"
        assert cfg.host == "bridge.test"
        assert cfg.port == 1234
        assert cfg.mosaico_api_key == "secret"
        assert cfg.overwrite is False
        assert cfg.chunks_size == 1000
        assert cfg.data_files_size_in_mb == 100
        assert cfg.video_files_size_in_mb == 200
        assert cfg.log_level == "INFO"

    def test_options(self, profile_env, fake, tmp_path):
        result = runner.invoke(
            app,
            [
                "extract",
                "lerobot",
                "ep_0",
                "ep_1",
                "ep_2",
                "--saving-path",
                str(tmp_path),
                "-n",
                "pusht",
                "--overwrite",
                "--chunks-size",
                "7",
                "--data-files-size-in-mb",
                "3",
                "--video-files-size-in-mb",
                "5",
                "--log",
                "debug",
            ],
        )
        assert result.exit_code == 0, result.output

        (cfg,) = fake.configs
        assert cfg.sequence_names == ["ep_0", "ep_1", "ep_2"]
        assert cfg.saving_path == tmp_path
        assert cfg.dataset_name == "pusht"
        assert cfg.overwrite is True
        assert cfg.chunks_size == 7
        assert cfg.data_files_size_in_mb == 3
        assert cfg.video_files_size_in_mb == 5
        assert cfg.log_level == "DEBUG"

    @pytest.mark.parametrize(
        "flag",
        ["--chunks-size", "--data-files-size-in-mb", "--video-files-size-in-mb"],
    )
    def test_limit_not_positive(self, profile_env, fake, flag):
        result = runner.invoke(app, ["extract", "lerobot", "my_seq", flag, "0"])
        assert result.exit_code == 2
        assert fake.configs == []

    def test_without_profile_exits(self, no_profile_env, fake):
        result = runner.invoke(app, ["extract", "lerobot", "my_seq"])
        assert result.exit_code == 1
        assert fake.configs == []

    @pytest.mark.parametrize(
        "status, exit_code",
        [
            (lerobot_bridge.ExtractionStatus.COMPLETED, 0),
            (lerobot_bridge.ExtractionStatus.PARTIAL, 1),
        ],
    )
    def test_status_exit_codes(self, profile_env, fake, status, exit_code):
        fake.outcome = status
        result = runner.invoke(app, ["extract", "lerobot", "ep_0", "ep_1"])
        assert result.exit_code == exit_code, result.output

    @pytest.mark.parametrize(
        "error",
        [
            FileExistsError("already exists"),
            FileNotFoundError("no such folder"),
            ValueError("no valid sequence"),
            KeyError("missing key"),
            RuntimeError("write failed"),
        ],
    )
    def test_expected_errors_exit_cleanly(self, profile_env, fake, error):
        fake.outcome = error
        result = runner.invoke(app, ["extract", "lerobot", "my_seq"])
        assert result.exit_code == 1
        assert str(error) in result.output


class TestWatchdogMonitor:
    @pytest.fixture(autouse=True)
    def no_logging_setup(self, monkeypatch):
        # The real setup would leave the shared "mosaicolabs" logger configured for
        # the tests that run after this one.
        monkeypatch.setattr(watchdog_cmd, "setup_sdk_logging", lambda **kwargs: None)

    def test_help(self, no_profile_env):
        result = runner.invoke(app, ["watchdog", "monitor", "--help"])
        assert result.exit_code == 0
        assert "Usage" in result.output

    def test_defaults(self, profile_env, fake, tmp_path):
        result = runner.invoke(app, ["watchdog", "monitor", str(tmp_path)])
        assert result.exit_code == 0, result.output

        (cfg,) = fake.configs
        assert isinstance(cfg, WatchdogConfig)
        assert cfg.path_to_monitor == tmp_path
        assert cfg.mode is WatchdogMode.SINGLEPASS
        assert cfg.polling_interval_s == 5.0
        assert cfg.glob_pattern is None
        assert cfg.min_file_age_s == 30.0
        assert cfg.on_error is WatchdogError.QUARANTINE
        assert cfg.retry_number == 2
        assert cfg.max_queue_size == 100
        assert cfg.host == "bridge.test"
        assert cfg.port == 1234
        assert cfg.mosaico_api_key == "secret"
        assert cfg.enable_tls is False
        assert cfg.tls_cert_path is None
        assert cfg.log_level == "INFO"

    def test_options(self, profile_env, fake, tmp_path):
        result = runner.invoke(
            app,
            [
                "watchdog",
                "monitor",
                str(tmp_path),
                "--mode",
                "daemon",
                "--polling-interval",
                "1.5",
                "--glob-pattern",
                "run_*/*.mcap",
                "--min-file-age",
                "0",
                "--on-error",
                "retry",
                "--retry-number",
                "5",
                "--max-queue-size",
                "10",
                "--log",
                "debug",
            ],
        )
        assert result.exit_code == 0, result.output

        (cfg,) = fake.configs
        assert cfg.mode is WatchdogMode.DAEMON
        assert cfg.polling_interval_s == 1.5
        assert cfg.glob_pattern == "run_*/*.mcap"
        assert cfg.min_file_age_s == 0.0
        assert cfg.on_error is WatchdogError.RETRY
        assert cfg.retry_number == 5
        assert cfg.max_queue_size == 10
        assert cfg.log_level == "DEBUG"

    def test_without_profile_exits(self, no_profile_env, fake, tmp_path):
        result = runner.invoke(app, ["watchdog", "monitor", str(tmp_path)])
        assert result.exit_code == 1
        assert fake.configs == []

    def test_file_rejected(self, profile_env, fake, input_file):
        result = runner.invoke(app, ["watchdog", "monitor", str(input_file)])
        assert result.exit_code == 2
        assert fake.configs == []

    def test_invalid_mode(self, profile_env, fake, tmp_path):
        result = runner.invoke(
            app, ["watchdog", "monitor", str(tmp_path), "--mode", "forever"]
        )
        assert result.exit_code == 2
        assert fake.configs == []

    def test_error_exits_cleanly(self, profile_env, fake, tmp_path):
        fake.outcome = RuntimeError("cannot read the state file")
        result = runner.invoke(app, ["watchdog", "monitor", str(tmp_path)])
        assert result.exit_code == 1
        assert "cannot read the state file" in result.output

    def test_interrupted(self, profile_env, fake, tmp_path):
        fake.outcome = KeyboardInterrupt()
        result = runner.invoke(app, ["watchdog", "monitor", str(tmp_path)])
        assert result.exit_code == 130


class TestLeRobotLegacyInjector:
    """The `mosaicolabs.lerobot_injector` argparse entry point."""

    @pytest.fixture
    def legacy(self, monkeypatch):
        _FakeRunner.configs = []
        _FakeRunner.outcome = None
        monkeypatch.setattr(lerobot_legacy, "LeRobotInjector", _FakeRunner)
        return lerobot_legacy

    def test_options_reach_config(self, legacy, monkeypatch, tmp_path):
        monkeypatch.setattr(
            sys,
            "argv",
            [
                "mosaicolabs.lerobot_injector",
                str(tmp_path),
                "--min-duration-s",
                "0.5",
                "--placeholder-task-pattern",
                "^pick",
                "--black-camera-max",
                "0.01",
                "--blank-camera-std",
                "0.001",
            ],
        )
        legacy.lerobot_injector()

        (cfg,) = _FakeRunner.configs
        assert cfg.quality_thresholds == LeRobotQualityThresholds(
            min_duration_s=0.5,
            placeholder_task_pattern="^pick",
            black_camera_max=0.01,
            blank_camera_std=0.001,
        )

    @pytest.mark.parametrize(
        "option, value, message",
        [
            (
                "--placeholder-task-pattern",
                "(",
                "'placeholder_task_pattern' is not a valid regular expression",
            ),
            (
                "--black-camera-max",
                "nan",
                "'black_camera_max' must be a finite, non-negative number",
            ),
            (
                "--blank-camera-std",
                "-1",
                "'blank_camera_std' must be a finite, non-negative number",
            ),
        ],
    )
    def test_invalid_threshold_is_rejected(
        self, legacy, monkeypatch, capsys, tmp_path, option, value, message
    ):
        monkeypatch.setattr(
            sys,
            "argv",
            ["mosaicolabs.lerobot_injector", str(tmp_path), option, value],
        )
        with pytest.raises(SystemExit) as exc_info:
            legacy.lerobot_injector()

        assert exc_info.value.code == 2
        assert message in capsys.readouterr().err
        assert _FakeRunner.configs == []
