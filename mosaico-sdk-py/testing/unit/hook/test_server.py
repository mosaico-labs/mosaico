import http.client
import json
import queue
import subprocess
import sys
import textwrap
import threading
from typing import Dict

import pytest

from mosaicolabs.hook import Event, HookServer, SessionUploaded, TopicUploaded
from mosaicolabs.hook.server import MAX_BODY_SIZE, _listening_message

from .test_events import SESSION_UPLOADED, TOPIC_UPLOADED

TIMEOUT = 5


@pytest.fixture
def hook():
    """A `HookServer` listening on a free port, as `(hook, port)`."""
    hook = HookServer()
    server = hook._bind("127.0.0.1", 0)
    thread = threading.Thread(
        target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True
    )
    thread.start()

    yield hook, server.server_address[1]

    server.shutdown()
    server.close()
    thread.join(TIMEOUT)


def post(port: int, payload=None, headers=None, body: bytes | None = None) -> int:
    """Sends a request and returns the response status."""
    if body is None:
        body = json.dumps(payload).encode()

    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=TIMEOUT)
    try:
        connection.putrequest("POST", "/")
        if headers is None:
            headers = {"Content-Length": str(len(body))}
        for name, value in headers.items():
            connection.putheader(name, value)
        connection.endheaders(body)
        return connection.getresponse().status
    finally:
        connection.close()


def event(payload: dict, event_id: str) -> dict:
    return {**payload, "id": event_id}


def collect(hook: HookServer) -> "queue.Queue[Event]":
    received: "queue.Queue[Event]" = queue.Queue()
    hook(received.put)
    return received


def take(received: "queue.Queue[Event]", count: int) -> Dict[str, Event]:
    """
    Waits for `count` events and returns them by id: events are handled concurrently,
    so they can arrive in any order.
    """
    events = [received.get(timeout=TIMEOUT) for _ in range(count)]
    return {e.id: e for e in events}


def test_every_receiver_gets_every_event(hook):
    hook, port = hook
    first, second = collect(hook), collect(hook)

    assert post(port, event(TOPIC_UPLOADED, "1")) == 200
    assert post(port, event(SESSION_UPLOADED, "2")) == 200

    for received in (first, second):
        events = take(received, 2)
        topic, session = events["1"], events["2"]
        assert isinstance(topic, TopicUploaded)
        assert topic.topic_name == "/front_camera"
        assert isinstance(session, SessionUploaded)
        assert session.topics == ["/front_camera", "/imu"]


def test_receivers_run_in_registration_order(hook):
    hook, port = hook
    calls = []
    done = threading.Event()
    hook(lambda e: calls.append("first"))
    hook(lambda e: (calls.append("second"), done.set()))

    assert post(port, event(TOPIC_UPLOADED, "1")) == 200

    assert done.wait(TIMEOUT)
    assert calls == ["first", "second"]


def test_decorator_returns_the_function():
    hook = HookServer()

    def receiver(e: Event) -> str:
        return "called"

    assert hook(receiver) is receiver
    assert receiver(None) == "called"


def test_decorator_rejects_non_callables():
    with pytest.raises(TypeError):
        HookServer()("not a function")


def test_replies_before_a_slow_receiver_finishes(hook):
    hook, port = hook
    release = threading.Event()
    finished = threading.Event()

    @hook
    def slow(e: Event):
        release.wait(TIMEOUT)
        finished.set()

    assert post(port, event(TOPIC_UPLOADED, "1")) == 200
    assert not finished.is_set()

    release.set()
    assert finished.wait(TIMEOUT)


def test_a_raising_receiver_does_not_stop_the_others(hook):
    hook, port = hook

    @hook
    def broken(e: Event):
        raise RuntimeError("boom")

    received = collect(hook)

    assert post(port, event(TOPIC_UPLOADED, "1")) == 200
    assert post(port, event(TOPIC_UPLOADED, "2")) == 200

    assert set(take(received, 2)) == {"1", "2"}


def test_an_unknown_type_runs_nothing(hook):
    hook, port = hook
    received = collect(hook)

    unknown = {"id": "1", "type": "sequence_deleted", "data": {}}
    assert post(port, unknown) == 200
    assert post(port, event(TOPIC_UPLOADED, "2")) == 200

    assert received.get(timeout=TIMEOUT).id == "2"
    assert received.empty()


def test_any_path_is_accepted(hook):
    hook, port = hook
    received = collect(hook)
    body = json.dumps(event(TOPIC_UPLOADED, "1")).encode()

    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=TIMEOUT)
    connection.request("POST", "/mosaico/hook", body=body)
    assert connection.getresponse().status == 200
    connection.close()

    assert received.get(timeout=TIMEOUT).id == "1"


@pytest.mark.parametrize(
    ("headers", "body", "status"),
    [
        ({}, b"", 411),
        ({"Content-Length": "many"}, b"", 400),
        ({"Content-Length": str(MAX_BODY_SIZE + 1)}, b"", 413),
        ({"Content-Length": "8"}, b"not json", 400),
    ],
)
def test_bad_requests_are_rejected(hook, headers, body, status):
    hook, port = hook
    received = collect(hook)

    assert post(port, headers=headers, body=body) == status
    assert received.empty()


def test_listening_message():
    assert (
        _listening_message("127.0.0.1", 8080) == "Listening on http://127.0.0.1:8080/"
    )

    everywhere = _listening_message("0.0.0.0", 8080)
    assert "all interfaces, port 8080" in everywhere
    assert "mosaicod hook create http://" in everywhere


def start(setup: str = "", log_level: str | None = None) -> str:
    """
    Runs `HookServer.start` with `log_level` in a new Python, where nothing but `setup`
    touches logging, stops it as Ctrl-C would as soon as it listens, and returns its
    stderr.
    """
    script = setup + textwrap.dedent(
        f"""
        from mosaicolabs.hook import HookServer
        from mosaicolabs.hook.server import _Server

        def serve_forever(self, poll_interval=0.5):
            raise KeyboardInterrupt

        _Server.serve_forever = serve_forever
        HookServer().start(port=0, log_level={log_level!r})
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=60,
        check=True,
    )
    assert result.stdout == ""
    return result.stderr


def test_start_sets_up_logging():
    stderr = start()

    assert "SDK Logging initialized at level: INFO" in stderr
    assert "Listening on http://127.0.0.1:" in stderr


def test_start_keeps_configured_logging():
    stderr = start(
        "import logging\n"
        "logging.basicConfig(level=logging.INFO, format='configured: %(message)s')\n"
    )

    assert stderr.startswith("configured: Listening on http://127.0.0.1:")
    assert "SDK Logging initialized" not in stderr


def test_start_log_level_overrides_configured_logging():
    stderr = start(
        "import logging\n"
        "logging.basicConfig(level=logging.INFO, format='configured: %(message)s')\n",
        log_level="debug",
    )

    assert "SDK Logging initialized at level: DEBUG" in stderr
    assert "Listening on http://127.0.0.1:" in stderr
    assert "configured:" not in stderr
