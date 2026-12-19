import logging
import socket
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from typing import Any, Dict, List, Optional

import pytest

import mosaicolabs as m

Connect = Callable[..., m.MosaicoClient]


@pytest.fixture(autouse=True)
def sdk_logger_propagates() -> Iterator[None]:
    logger = logging.getLogger("mosaicolabs")
    propagate, level = logger.propagate, logger.level
    logger.propagate = True
    logger.setLevel(logging.NOTSET)
    yield
    logger.propagate = propagate
    logger.setLevel(level)


@pytest.fixture(scope="session")
def server_options(
    host: str, port: int, tls_cert_path: Any, api_key_manage: Any, compression: Any
) -> Dict[str, Any]:
    return {
        "host": host,
        "port": port,
        "tls_cert_path": tls_cert_path,
        "api_key": api_key_manage,
        "compression": compression,
    }


@pytest.fixture(scope="session")
def client(server_options: Dict[str, Any]) -> Iterator[m.MosaicoClient]:
    with m.MosaicoClient.connect(**server_options) as c:
        yield c


@pytest.fixture
def connect(server_options: Dict[str, Any]) -> Connect:
    def factory(**overrides: Any) -> m.MosaicoClient:
        return m.MosaicoClient.connect(**{**server_options, **overrides})

    return factory


@pytest.fixture
def name(client: m.MosaicoClient) -> Iterator[str]:
    value = f"pytest_{uuid.uuid4().hex[:12]}"
    yield value
    try:
        client.sequence_delete(value)
    except m.MosaicoError:
        pass


class Proxy:
    def __init__(self, host: str, port: int) -> None:
        self._host = host
        self._port = port
        self._listener = socket.create_server(("127.0.0.1", 0))
        self._listener.settimeout(0.1)
        self.port: int = self._listener.getsockname()[1]
        self._replies = threading.Event()
        self._replies.set()
        self._closed = threading.Event()
        self._lock = threading.Lock()
        self._sockets: List[socket.socket] = []
        self.reply_delay = 0.0
        self.upstream: List[int] = []
        threading.Thread(target=self._accept, daemon=True).start()

    def hold_replies(self) -> None:
        self._replies.clear()

    def release_replies(self) -> None:
        self._replies.set()

    @property
    def connections(self) -> int:
        return len(self._sockets) // 2

    def cut_last(self) -> None:
        for sock in self._sockets[-2:]:
            _shut(sock)

    def close(self) -> None:
        with self._lock:
            self._closed.set()
            sockets = list(self._sockets)
        self._listener.close()
        for sock in sockets:
            _shut(sock)
            sock.close()
        self._replies.set()

    def _accept(self) -> None:
        while not self._closed.is_set():
            try:
                downstream, _ = self._listener.accept()
            except TimeoutError:
                continue
            except OSError:
                return
            with self._lock:
                if self._closed.is_set():
                    downstream.close()
                    return
                upstream = socket.create_connection((self._host, self._port))
                self._sockets.extend((downstream, upstream))
            threading.Thread(
                target=_pipe,
                args=(downstream, upstream, None, None, self.upstream.append),
                daemon=True,
            ).start()
            threading.Thread(
                target=_pipe,
                args=(upstream, downstream, self._replies, lambda: self.reply_delay),
                daemon=True,
            ).start()


def _pipe(
    source: socket.socket,
    sink: socket.socket,
    gate: Optional[threading.Event],
    delay: Optional[Callable[[], float]] = None,
    count: Optional[Callable[[int], None]] = None,
) -> None:
    try:
        while data := source.recv(1 << 16):
            if count is not None:
                count(len(data))
            if gate is not None:
                gate.wait()
            if delay is not None and (pause := delay()):
                time.sleep(pause)
            sink.sendall(data)
    except OSError:
        pass
    _shut(source)
    _shut(sink)


def _shut(sock: socket.socket) -> None:
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass


@pytest.fixture
def proxy(host: str, port: int, with_tls: bool) -> Iterator[Proxy]:
    if with_tls:
        pytest.skip(
            "proxied clients connect to 127.0.0.1, which the TLS certificate does not cover"
        )
    value = Proxy(host, port)
    yield value
    value.close()
