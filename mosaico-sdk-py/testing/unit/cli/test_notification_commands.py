import datetime
from unittest.mock import MagicMock

import pytest
from typer.testing import CliRunner

from mosaicolabs.comm.notifications import Notification, NotificationType
from mosaicolabs_cli.main import app
from mosaicolabs_cli.utils import notifications as notifications_module

runner = CliRunner()

CREATED = datetime.datetime(2026, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc)


def _notification(sequence, message, topic=None):
    return Notification(
        sequence_name=sequence,
        topic_name=topic,
        type=NotificationType.Error,
        message=message,
        created_datetime=CREATED,
    )


@pytest.fixture
def client(monkeypatch, tmp_path):
    monkeypatch.setenv("MOSAICO_CONFIG_PATH", str(tmp_path / "config.toml"))
    monkeypatch.setenv("MOSAICO_DAEMON_URL", "localhost:6726")
    monkeypatch.delenv("MOSAICO_API_KEY", raising=False)
    monkeypatch.delenv("MOSAICO_TLS", raising=False)
    monkeypatch.delenv("MOSAICO_CERT_PATH", raising=False)

    mock = MagicMock()
    mock.__enter__.return_value = mock
    mock.__exit__.return_value = False
    monkeypatch.setattr(notifications_module, "_connect", lambda profile: mock)
    return mock


class TestSequenceNotificationLs:
    def test_lists_as_csv(self, client):
        client.list_sequence_notifications.side_effect = lambda name: [
            _notification(name, "ingestion failed, topic /imu")
        ]

        result = runner.invoke(
            app, ["sequence", "notification", "ls", "run_1", "run_2"]
        )

        assert result.exit_code == 0, result.output
        assert result.output.splitlines() == [
            'run_1,error,2026-01-02T03:04:05+00:00,"ingestion failed, topic /imu"',
            'run_2,error,2026-01-02T03:04:05+00:00,"ingestion failed, topic /imu"',
        ]

    def test_table_output(self, client):
        client.list_sequence_notifications.return_value = [
            _notification("run_1", "boom")
        ]

        result = runner.invoke(
            app, ["sequence", "notification", "ls", "run_1", "-o", "table"]
        )

        assert result.exit_code == 0, result.output
        assert "run_1" in result.output
        assert "boom" in result.output

    def test_table_output_empty(self, client):
        client.list_sequence_notifications.return_value = []

        result = runner.invoke(
            app, ["sequence", "notification", "ls", "run_1", "-o", "table"]
        )

        assert result.exit_code == 0
        assert "No notifications found" in result.output

    def test_reads_ls_output_from_stdin(self, client):
        client.list_sequence_notifications.return_value = []

        result = runner.invoke(
            app,
            ["sequence", "notification", "ls"],
            input="run_1,100,200\nrun_2,300,400\nrun_1,100,200\n",
        )

        assert result.exit_code == 0, result.output
        names = [c.args[0] for c in client.list_sequence_notifications.call_args_list]
        assert names == ["run_1", "run_2"]

    def test_no_locators(self, client):
        result = runner.invoke(app, ["sequence", "notification", "ls"], input="")

        assert result.exit_code == 1
        client.list_sequence_notifications.assert_not_called()

    def test_error_on_one_sequence_continues(self, client):
        def list_(name):
            if name == "missing":
                raise RuntimeError("not found")
            return [_notification(name, "boom")]

        client.list_sequence_notifications.side_effect = list_

        result = runner.invoke(
            app, ["sequence", "notification", "ls", "missing", "run_1"]
        )

        assert result.exit_code == 1
        assert "run_1,error" in result.output


class TestSequenceNotificationPurge:
    def test_force(self, client):
        result = runner.invoke(
            app, ["sequence", "notification", "purge", "run_1", "run_2", "-f"]
        )

        assert result.exit_code == 0, result.output
        names = [c.args[0] for c in client.clear_sequence_notifications.call_args_list]
        assert names == ["run_1", "run_2"]

    def test_confirm_yes(self, client):
        result = runner.invoke(
            app, ["sequence", "notification", "purge", "run_1"], input="y\n"
        )

        assert result.exit_code == 0, result.output
        client.clear_sequence_notifications.assert_called_once_with("run_1")

    def test_confirm_no(self, client):
        result = runner.invoke(
            app, ["sequence", "notification", "purge", "run_1"], input="n\n"
        )

        assert result.exit_code == 0
        assert "aborted" in result.output
        client.clear_sequence_notifications.assert_not_called()

    def test_stdin_requires_force(self, client):
        result = runner.invoke(
            app, ["sequence", "notification", "purge"], input="run_1,1,2\n"
        )

        assert result.exit_code == 1
        client.clear_sequence_notifications.assert_not_called()

    def test_stdin_with_force(self, client):
        result = runner.invoke(
            app, ["sequence", "notification", "purge", "-f"], input="run_1,1,2\n"
        )

        assert result.exit_code == 0, result.output
        client.clear_sequence_notifications.assert_called_once_with("run_1")


class TestTopicNotificationLs:
    def test_lists_topics(self, client):
        client.list_topic_notifications.side_effect = lambda seq, topic: [
            _notification(seq, "bad frame", topic=topic)
        ]

        result = runner.invoke(
            app, ["topic", "notification", "ls", "run_1/imu/raw", "/run_2/gps"]
        )

        assert result.exit_code == 0, result.output
        calls = [c.args for c in client.list_topic_notifications.call_args_list]
        assert calls == [("run_1", "/imu/raw"), ("run_2", "/gps")]
        assert result.output.splitlines() == [
            "run_1/imu/raw,error,2026-01-02T03:04:05+00:00,bad frame",
            "run_2/gps,error,2026-01-02T03:04:05+00:00,bad frame",
        ]

    def test_reads_topic_ls_output_from_stdin(self, client):
        client.list_topic_notifications.return_value = []

        result = runner.invoke(
            app, ["topic", "notification", "ls"], input="run_1/imu,10,20\n"
        )

        assert result.exit_code == 0, result.output
        client.list_topic_notifications.assert_called_once_with("run_1", "/imu")

    def test_invalid_locator(self, client):
        result = runner.invoke(app, ["topic", "notification", "ls", "run_1"])

        assert result.exit_code == 1
        client.list_topic_notifications.assert_not_called()


class TestTopicNotificationPurge:
    def test_stdin_with_force(self, client):
        result = runner.invoke(
            app,
            ["topic", "notification", "purge", "-f"],
            input="run_1/imu,10,20\nrun_1/gps,10,20\n",
        )

        assert result.exit_code == 0, result.output
        calls = [c.args for c in client.clear_topic_notifications.call_args_list]
        assert calls == [("run_1", "/imu"), ("run_1", "/gps")]

    def test_stdin_requires_force(self, client):
        result = runner.invoke(
            app, ["topic", "notification", "purge"], input="run_1/imu,10,20\n"
        )

        assert result.exit_code == 1
        client.clear_topic_notifications.assert_not_called()

    def test_failure_sets_exit_code(self, client):
        client.clear_topic_notifications.side_effect = RuntimeError("denied")

        result = runner.invoke(
            app, ["topic", "notification", "purge", "run_1/imu", "-f"]
        )

        assert result.exit_code == 1
