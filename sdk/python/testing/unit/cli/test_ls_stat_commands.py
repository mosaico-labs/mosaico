import json
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from typer.testing import CliRunner

from mosaicolabs import (
    ConnectError,
    InvalidArgumentError,
    PermissionDeniedError,
    SequenceNotFoundError,
    ServerError,
    TopicNotFoundError,
)
from mosaicolabs_cli.commands import sequence as sequence_module, topic as topic_module
from mosaicolabs_cli.main import app

runner = CliRunner()

METADATA = {"project": "Apollo"}

REFUSALS = [
    InvalidArgumentError("run_1 is malformed"),
    PermissionDeniedError("run_1 is protected"),
    ServerError("run_1 holds bad metadata"),
]


class _FakeHandler:
    """A sequence or topic handler whose `user_metadata` counts its reads. If the given
    user metadata is an exception, reading it raises the exception."""

    def __init__(self, name, user_metadata=METADATA):
        self.name = name
        self.total_size_bytes = 0
        self.created_timestamp = 0
        self.timestamp_ns_min = 1
        self.timestamp_ns_max = 2
        self.topics = []
        self.ontology_tag = "imu"
        self._user_metadata = user_metadata
        self.metadata_reads = 0

    @property
    def user_metadata(self):
        self.metadata_reads += 1
        if isinstance(self._user_metadata, Exception):
            raise self._user_metadata
        return self._user_metadata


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
    fake_client = SimpleNamespace(connect=lambda **kwargs: mock)
    monkeypatch.setattr(sequence_module, "MosaicoClient", fake_client)
    monkeypatch.setattr(topic_module, "MosaicoClient", fake_client)
    return mock


def _sequences(client, *handlers):
    by_name = {h.name: h for h in handlers}
    client.query.return_value = [
        SimpleNamespace(sequence=SimpleNamespace(name=h.name), topics=[])
        for h in handlers
    ]
    client.sequence_handler.side_effect = lambda name: by_name[name]


def _topics(client, sequence_name, *handlers):
    by_name = {h.name: h for h in handlers}
    client.query.return_value = [
        SimpleNamespace(
            sequence=SimpleNamespace(name=sequence_name),
            topics=[SimpleNamespace(name=f"/{h.name}") for h in handlers],
        )
    ]
    client.topic_handler.side_effect = lambda sequence, topic: by_name[
        topic.lstrip("/")
    ]


class TestSequenceLs:
    def test_reads_user_metadata_only_when_shown(self, client):
        handler = _FakeHandler("run_1")
        _sequences(client, handler)

        result = runner.invoke(app, ["sequence", "ls", "-o", "json"])
        assert result.exit_code == 0, result.output
        assert handler.metadata_reads == 0

        result = runner.invoke(app, ["sequence", "ls", "--long", "-o", "json"])
        assert result.exit_code == 0, result.output
        assert handler.metadata_reads == 1
        assert "Apollo" in result.stdout

    def test_skips_a_sequence_whose_user_metadata_cant_be_read(self, client):
        _sequences(
            client,
            _FakeHandler("run_ok"),
            _FakeHandler("run_gone", user_metadata=SequenceNotFoundError("gone")),
        )

        result = runner.invoke(app, ["sequence", "ls", "--long", "-o", "json"])

        assert result.exit_code == 0, result.output
        assert "run_ok" in result.stdout
        assert "run_gone" not in result.output

    @pytest.mark.parametrize("error", REFUSALS, ids=lambda e: type(e).__name__)
    def test_keeps_a_sequence_whose_user_metadata_fails_otherwise(self, client, error):
        _sequences(client, _FakeHandler("run_1", user_metadata=error))

        result = runner.invoke(app, ["sequence", "ls", "--long", "-o", "json"])

        assert result.exit_code == 0, result.output
        records = json.loads(result.stdout)
        assert [r["locator"] for r in records] == ["run_1"]
        assert records[0]["user_metadata"] is None
        assert f"Cannot read the user metadata: {error}" in result.stderr

    def test_stops_when_the_connection_is_lost(self, client):
        error = ConnectError("connection lost")
        _sequences(client, _FakeHandler("run_1", user_metadata=error))

        result = runner.invoke(app, ["sequence", "ls", "--long", "-o", "json"])

        assert result.exception is error


class TestSequenceStat:
    def test_csv_does_not_read_user_metadata(self, client):
        handler = _FakeHandler("run_1")
        _sequences(client, handler)

        result = runner.invoke(app, ["sequence", "stat", "run_1,1,2", "-o", "csv"])

        assert result.exit_code == 0, result.output
        assert handler.metadata_reads == 0

    def test_reports_a_sequence_whose_user_metadata_cant_be_read(self, client):
        _sequences(
            client,
            _FakeHandler("run_ok"),
            _FakeHandler("run_gone", user_metadata=SequenceNotFoundError("gone")),
        )

        result = runner.invoke(
            app, ["sequence", "stat", "run_ok,1,2", "run_gone,1,2", "-o", "json"]
        )

        assert result.exit_code == 1
        assert "run_ok" in result.stdout
        assert "Sequence 'run_gone' not found." in result.stderr


class TestTopicLs:
    def test_reads_user_metadata_only_when_shown(self, client):
        handler = _FakeHandler("imu")
        _topics(client, "run_1", handler)

        result = runner.invoke(app, ["topic", "ls", "-o", "json"])
        assert result.exit_code == 0, result.output
        assert handler.metadata_reads == 0

        result = runner.invoke(app, ["topic", "ls", "--long", "-o", "json"])
        assert result.exit_code == 0, result.output
        assert handler.metadata_reads == 1
        assert "Apollo" in result.stdout

    def test_reports_a_topic_whose_user_metadata_cant_be_read(self, client):
        _topics(
            client,
            "run_1",
            _FakeHandler("imu"),
            _FakeHandler("gps", user_metadata=TopicNotFoundError("gone")),
        )

        result = runner.invoke(app, ["topic", "ls", "--long", "-o", "json"])

        assert result.exit_code == 0, result.output
        assert "run_1/imu" in result.stdout
        assert "run_1/gps" not in result.stdout
        assert "Topic '/gps' in sequence 'run_1' not found." in result.stderr

    @pytest.mark.parametrize("error", REFUSALS, ids=lambda e: type(e).__name__)
    def test_keeps_a_topic_whose_user_metadata_fails_otherwise(self, client, error):
        _topics(client, "run_1", _FakeHandler("imu", user_metadata=error))

        result = runner.invoke(app, ["topic", "ls", "--long", "-o", "json"])

        assert result.exit_code == 0, result.output
        records = json.loads(result.stdout)
        assert [r["locator"] for r in records] == ["run_1/imu"]
        assert records[0]["user_metadata"] is None
        assert f"Cannot read the user metadata: {error}" in result.stderr

    @pytest.mark.parametrize("limit, expected", [(1, 1), (3, 3), (9, 4)])
    def test_limit_counts_topics(self, client, limit, expected):
        client.query.return_value = [
            SimpleNamespace(
                sequence=SimpleNamespace(name=sequence),
                topics=[SimpleNamespace(name="/imu"), SimpleNamespace(name="/gps")],
            )
            for sequence in ("run_1", "run_2")
        ]
        client.topic_handler.side_effect = lambda sequence, topic: _FakeHandler(topic)

        result = runner.invoke(
            app, ["topic", "ls", "--limit", str(limit), "-o", "json"]
        )

        assert result.exit_code == 0, result.output
        locators = [r["locator"] for r in json.loads(result.stdout)]
        every_topic = ["run_1/imu", "run_1/gps", "run_2/imu", "run_2/gps"]
        assert locators == every_topic[:expected]
        assert client.topic_handler.call_count == expected


class TestTopicStat:
    def test_csv_does_not_read_user_metadata(self, client):
        handler = _FakeHandler("imu")
        _topics(client, "run_1", handler)

        result = runner.invoke(app, ["topic", "stat", "run_1/imu,1,2", "-o", "csv"])

        assert result.exit_code == 0, result.output
        assert handler.metadata_reads == 0

    def test_reports_a_topic_whose_user_metadata_cant_be_read(self, client):
        _topics(
            client,
            "run_1",
            _FakeHandler("imu"),
            _FakeHandler("gps", user_metadata=TopicNotFoundError("gone")),
        )

        result = runner.invoke(
            app, ["topic", "stat", "run_1/imu,1,2", "run_1/gps,1,2", "-o", "json"]
        )

        assert result.exit_code == 1
        assert "run_1/imu" in result.stdout
        assert "Topic 'run_1/gps' not found." in result.stderr
