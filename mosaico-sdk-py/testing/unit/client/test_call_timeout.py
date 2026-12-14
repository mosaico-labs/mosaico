import sys
import threading
import time
from typing import List, Set

import click
import pyarrow.flight as fl
import pytest
from mcap.writer import Writer as McapWriter
from typer.testing import CliRunner

from mosaicolabs import IMU, MosaicoClient, SessionLevelErrorPolicy
from mosaicolabs.bridges.base_injector import InjectionStatus
from mosaicolabs.bridges.lerobot import (
    LeRobotExtractorConfig,
    LeRobotInjectionConfig,
    LeRobotInjector,
    LeRobotSequencesExtractor,
)
from mosaicolabs.bridges.lerobot.injector import lerobot_injector
from mosaicolabs.bridges.lerobot.sequences_extractor import lerobot_sequences_extractor
from mosaicolabs.bridges.mcap import (
    MCAPExtractorConfig,
    MCAPInjectionConfig,
    MCAPInjector,
    MCAPSequenceExtractor,
)
from mosaicolabs.bridges.mcap.injector import mcap_injector
from mosaicolabs.bridges.mcap.sequence_extractor import mcap_sequence_extractor
from mosaicolabs.bridges.ros import (
    RosbagInjector,
    ROSExtractorConfig,
    ROSInjectionConfig,
    ROSSequenceExtractor,
)
from mosaicolabs.bridges.ros.injector import ros_injector
from mosaicolabs.bridges.ros.sequence_extractor import ros_sequence_extractor
from mosaicolabs.bridges.ulog import (
    ULogExtractorConfig,
    ULogInjectionConfig,
    ULogInjector,
    ULogSequenceExtractor,
)
from mosaicolabs.bridges.ulog.injector import ulog_injector
from mosaicolabs.bridges.ulog.sequence_extractor import ulog_sequence_extractor
from mosaicolabs.handlers import TopicHandler
from mosaicolabs.proto.v1 import responses_pb2
from mosaicolabs.watchdog.watchdog import WatchdogConfig, main as watchdog_main
from mosaicolabs_cli.main import app

# Upper bound for a hanging request, so that a missing deadline fails the test
# instead of blocking it forever.
_HANG_S = 10

CALL_TIMEOUT_S = 0.5


class _SilentServer(fl.FlightServerBase):
    """Flight server that never answers the requests named in `hang`."""

    def __init__(self):
        super().__init__("grpc://127.0.0.1:0")
        self.hang: Set[str] = set()
        self.actions: List[str] = []
        self.release = threading.Event()
        self.hang_lookups_after_finalize = False

    def _maybe_hang(self, name: str):
        if name in self.hang:
            self.release.wait(_HANG_S)

    def do_action(self, context, action):
        self.actions.append(action.type)
        self._maybe_hang(action.type)
        if action.type == "session_finalize" and self.hang_lookups_after_finalize:
            self.hang.add("get_flight_info")
        if action.type == "info":
            body = responses_pb2.ServerInfo(version="0.0.0").SerializeToString()
        elif action.type == "session_create":
            body = responses_pb2.SessionCreate(
                uuid="uuid", locator="seq:session"
            ).SerializeToString()
        elif action.type == "topic_create":
            body = responses_pb2.ResourceUuid(uuid="uuid").SerializeToString()
        else:
            body = b""
        return [fl.Result(body)]

    def do_put(self, context, descriptor, reader, writer):
        reader.read_all()

    def get_flight_info(self, context, descriptor):
        self._maybe_hang("get_flight_info")
        raise fl.FlightServerError("not found")

    def get_schema(self, context, descriptor):
        self._maybe_hang("get_schema")
        raise fl.FlightServerError("not found")

    def list_flights(self, context, criteria):
        self._maybe_hang("list_flights")
        return iter([])


@pytest.fixture
def server():
    server = _SilentServer()
    yield server
    server.release.set()
    server.shutdown()


def _connect(server, **kwargs) -> MosaicoClient:
    return MosaicoClient.connect("127.0.0.1", server.port, **kwargs)


@pytest.mark.parametrize(
    "hanging, call",
    [
        ("sequence_delete", lambda c: c.sequence_delete("seq")),
        ("get_flight_info", lambda c: c.sequence_exists("seq")),
        ("get_flight_info", lambda c: c.topic_exists("seq", "/topic")),
        ("get_flight_info", lambda c: c.sequence_handler("seq")),
        ("get_flight_info", lambda c: c.topic_handler("seq", "/topic")),
        (
            "get_schema",
            lambda c: TopicHandler._get_schema(
                "seq", "/topic", c._connection.flight_client
            ),
        ),
        ("list_flights", lambda c: c.list_sequences_page()),
    ],
    ids=[
        "sequence_delete",
        "sequence_exists",
        "topic_exists",
        "sequence_handler",
        "topic_handler",
        "get_schema",
        "list_sequences_page",
    ],
)
def test_unanswered_call_raises_after_call_timeout(server, hanging, call):
    # Regression test for #1436
    with _connect(server, call_timeout=CALL_TIMEOUT_S) as client:
        server.hang.add(hanging)
        start = time.monotonic()
        with pytest.raises(fl.FlightTimedOutError):
            call(client)

    assert time.monotonic() - start < _HANG_S / 2


def test_call_timeout_applies_with_an_api_key(server):
    api_key = "msco_vy9lqa7u4lr7w3vimhz5t8bvvc0xbmk2_9c94a86"
    with _connect(server, api_key=api_key, call_timeout=CALL_TIMEOUT_S) as client:
        server.hang.add("sequence_delete")
        with pytest.raises(fl.FlightTimedOutError):
            client.sequence_delete("seq")


def test_calls_have_no_time_limit_by_default(server):
    with _connect(server) as client:
        server.hang.add("sequence_delete")
        threading.Timer(1.0, server.release.set).start()

        client.sequence_delete("seq")


def test_timed_out_topic_create_raises_instead_of_skipping_the_topic(server):
    with _connect(server, call_timeout=CALL_TIMEOUT_S) as client:
        server.hang.add("topic_create")
        with pytest.raises(fl.FlightTimedOutError):
            with client.sequence_create("seq", {}) as writer:
                writer.topic_create("/imu", {}, IMU)


def test_timed_out_finalize_applies_the_session_error_policy(server):
    with _connect(server, call_timeout=CALL_TIMEOUT_S) as client:
        server.hang.add("session_finalize")
        with pytest.raises(Exception, match="Error sending 'finalize'"):
            with client.sequence_create(
                "seq", {}, on_error=SessionLevelErrorPolicy.Delete
            ):
                pass

    assert "session_abort" in server.actions


def test_connect_does_not_outlast_timeout_when_the_server_never_answers(server):
    server.hang.add("info")
    start = time.monotonic()

    with pytest.raises(ConnectionError, match="did not become available within 1s"):
        _connect(server, timeout=1)

    assert time.monotonic() - start < _HANG_S / 2


@pytest.mark.parametrize("call_timeout", [0, -1])
def test_call_timeout_must_be_positive(call_timeout):
    with pytest.raises(ValueError, match="call_timeout"):
        MosaicoClient.connect("127.0.0.1", 1, call_timeout=call_timeout)


@pytest.mark.parametrize(
    "injector_class, config_class",
    [
        (RosbagInjector, ROSInjectionConfig),
        (MCAPInjector, MCAPInjectionConfig),
        (ULogInjector, ULogInjectionConfig),
        (LeRobotInjector, LeRobotInjectionConfig),
    ],
)
def test_injector_passes_call_timeout_to_the_client(
    monkeypatch, tmp_path, injector_class, config_class
):
    class _Connected(Exception):
        pass

    received = {}

    def connect(**kwargs):
        received.update(kwargs)
        raise _Connected

    monkeypatch.setattr(MosaicoClient, "connect", connect)
    config = config_class(
        file_path=tmp_path / "recording", sequence_name="seq", call_timeout=30
    )

    with pytest.raises(_Connected):
        injector_class(config).run()

    assert received["call_timeout"] == 30


class _Connected(Exception):
    pass


@pytest.fixture
def connect_kwargs(monkeypatch, tmp_path):
    """Stops at `MosaicoClient.connect` and records the arguments it was given."""
    received = {}

    def connect(**kwargs):
        received.update(kwargs)
        raise _Connected

    monkeypatch.setattr(MosaicoClient, "connect", connect)
    monkeypatch.chdir(tmp_path)
    return received


@pytest.mark.parametrize("dry_run", [False, True])
@pytest.mark.parametrize(
    "extractor_class, config_class",
    [
        (ROSSequenceExtractor, ROSExtractorConfig),
        (MCAPSequenceExtractor, MCAPExtractorConfig),
        (ULogSequenceExtractor, ULogExtractorConfig),
    ],
)
def test_extractor_passes_call_timeout_to_the_client(
    connect_kwargs, tmp_path, extractor_class, config_class, dry_run
):
    config = config_class(
        saving_path=tmp_path / "out",
        sequence_name="seq",
        dry_run=dry_run,
        call_timeout=30,
    )

    with pytest.raises(_Connected):
        extractor_class(config).run()

    assert connect_kwargs["call_timeout"] == 30


def test_lerobot_extractor_passes_call_timeout_to_the_client(connect_kwargs, tmp_path):
    config = LeRobotExtractorConfig(
        saving_path=tmp_path, sequence_names=["seq"], call_timeout=30
    )

    with pytest.raises(_Connected):
        LeRobotSequencesExtractor(config).run()

    assert connect_kwargs["call_timeout"] == 30


@pytest.mark.parametrize(
    "script, argv",
    [
        (ros_injector, ["bag.mcap", "--name", "seq"]),
        (mcap_injector, ["file.mcap", "--name", "seq"]),
        (ulog_injector, ["flight.ulg", "--name", "seq"]),
        (lerobot_injector, ["dataset"]),
        (ros_sequence_extractor, ["seq", "--dry-run"]),
        (mcap_sequence_extractor, ["seq", "--dry-run"]),
        (ulog_sequence_extractor, ["seq", "--dry-run"]),
        (lerobot_sequences_extractor, ["seq", "--lerobot-path", "."]),
    ],
    ids=lambda value: getattr(value, "__name__", ""),
)
def test_script_passes_call_timeout_to_the_client(
    monkeypatch, connect_kwargs, script, argv
):
    monkeypatch.setattr(sys, "argv", ["script", *argv, "--call-timeout", "30"])

    # Some scripts turn the error into an exit code, others let it through
    with pytest.raises((_Connected, SystemExit)):
        script()

    assert connect_kwargs["call_timeout"] == 30


def test_watchdog_passes_call_timeout_to_the_client(monkeypatch, tmp_path):
    received = {}

    def connect(**kwargs):
        received.update(kwargs)
        raise _Connected

    monkeypatch.setattr(MosaicoClient, "connect", connect)
    (tmp_path / "recording.bag").write_bytes(b"")
    argv = ["script", str(tmp_path), "--min-file-age", "0", "--call-timeout", "30"]
    monkeypatch.setattr(sys, "argv", argv)

    watchdog_main()

    assert received["call_timeout"] == 30


@pytest.mark.parametrize(
    "command",
    [
        ["sequence", "ls"],
        ["sequence", "stat", "seq,,"],
        ["topic", "ls"],
        ["topic", "stat", "seq/topic,,"],
        ["topic", "mcat", "seq/topic,,"],
        ["inject", "ros", "recording.mcap", "-n", "seq"],
        ["extract", "ros", "seq"],
    ],
    ids=lambda command: " ".join(command[:2]),
)
@pytest.mark.parametrize("from_env", [False, True], ids=["option", "env"])
def test_cli_passes_call_timeout_to_the_client(
    monkeypatch, connect_kwargs, tmp_path, command, from_env
):
    monkeypatch.setenv("MOSAICO_CONFIG_PATH", str(tmp_path / "empty.toml"))
    monkeypatch.setenv("MOSAICO_DAEMON_URL", "mosaico.test:1234")
    monkeypatch.delenv("MOSAICO_CALL_TIMEOUT", raising=False)
    (tmp_path / "recording.mcap").write_bytes(b"")
    if from_env:
        monkeypatch.setenv("MOSAICO_CALL_TIMEOUT", "30")
        args = command
    else:
        args = ["--call-timeout", "30", *command]

    result = CliRunner().invoke(app, args)

    assert connect_kwargs.get("call_timeout") == 30, result.output


def test_cli_rejects_a_call_timeout_that_is_not_positive(monkeypatch, tmp_path):
    monkeypatch.setenv("MOSAICO_CONFIG_PATH", str(tmp_path / "empty.toml"))

    result = CliRunner().invoke(app, ["--call-timeout", "0", "sequence", "ls"])

    assert result.exit_code == 2
    assert "must be positive" in click.unstyle(result.output)


# One message each: (file profile, schema name, schema encoding, schema,
# message encoding, message)
_JSON_MESSAGE = (
    "",
    "Text",
    "jsonschema",
    b'{"type": "object", "properties": {"data": {"type": "string"}}}',
    "json",
    b'{"data": "a"}',
)
_ROS_MESSAGE = (
    "ros2",
    "std_msgs/msg/String",
    "ros2msg",
    b"string data",
    "cdr",
    b"\x00\x01\x00\x00\x02\x00\x00\x00a\x00",
)


@pytest.mark.parametrize(
    "injector_class, config_class, message",
    [
        (MCAPInjector, MCAPInjectionConfig, _JSON_MESSAGE),
        (RosbagInjector, ROSInjectionConfig, _ROS_MESSAGE),
    ],
    ids=["mcap", "ros"],
)
def test_timeout_after_the_upload_does_not_fail_the_injection(
    server, tmp_path, injector_class, config_class, message
):
    profile, schema_name, schema_encoding, schema, message_encoding, data = message
    path = tmp_path / "recording.mcap"
    with open(path, "wb") as stream:
        writer = McapWriter(stream)
        writer.start(profile=profile)
        schema_id = writer.register_schema(schema_name, schema_encoding, schema)
        channel_id = writer.register_channel("/text", message_encoding, schema_id)
        writer.add_message(channel_id, log_time=1, data=data, publish_time=1)
        writer.finish()
    # The lookup made for the summary, once the sequence is finalized
    server.hang_lookups_after_finalize = True
    config = config_class(
        file_path=path,
        sequence_name="seq",
        host="127.0.0.1",
        port=server.port,
        call_timeout=CALL_TIMEOUT_S,
    )

    assert injector_class(config).run() is InjectionStatus.COMPLETED
    assert "session_finalize" in server.actions


@pytest.mark.parametrize("call_timeout", [0, -1])
def test_watchdog_rejects_an_invalid_call_timeout_before_touching_files(
    monkeypatch, tmp_path, call_timeout
):
    (tmp_path / "recording.bag").write_bytes(b"")
    argv = ["script", str(tmp_path), "--min-file-age", "0"]
    monkeypatch.setattr(sys, "argv", [*argv, "--call-timeout", str(call_timeout)])

    with pytest.raises(SystemExit) as exit_info:
        watchdog_main()

    assert exit_info.value.code == 2
    assert [p.name for p in tmp_path.iterdir()] == ["recording.bag"]
    with pytest.raises(ValueError, match="call_timeout"):
        WatchdogConfig(path_to_monitor=tmp_path, call_timeout=call_timeout)
