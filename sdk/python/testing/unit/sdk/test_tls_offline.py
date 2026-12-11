import ssl
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Optional

import pyarrow.flight as fl
import pytest

import mosaicolabs as m

from .fake_flight import FakeServer

CERTS = Path(__file__).parent / "tls"


@contextmanager
def tls_server(name: str) -> Iterator[FakeServer]:
    pair = fl.CertKeyPair(
        (CERTS / f"{name}.pem").read_text(), (CERTS / f"{name}.key").read_text()
    )
    server = FakeServer(pair)
    try:
        yield server
    finally:
        server.shutdown()


def test_tls_ca_trusted() -> None:
    with tls_server("server") as server:
        with m.MosaicoClient.connect(
            "localhost", server.port, tls_cert_path=str(CERTS / "ca.pem")
        ) as client:
            assert client.info().version == "0.9.0-fake"


@pytest.mark.parametrize(
    "served, trusted, message",
    [
        ("server", "server.pem", "not signed by the given CA certificate"),
        ("server", None, "not signed by a CA trusted by the system"),
        ("ca", "ca.pem", "is a CA certificate"),
        ("nosan", "ca.pem", "has no subjectAltName"),
    ],
)
def test_tls_untrusted(served: str, trusted: Optional[str], message: str) -> None:
    path = None if trusted is None else str(CERTS / trusted)
    with tls_server(served) as server:
        with pytest.raises(m.ConnectError, match=message):
            m.MosaicoClient.connect(
                "localhost", server.port, enable_tls=True, tls_cert_path=path
            )


def test_tls_cert_not_pem(tmp_path: Path) -> None:
    der = tmp_path / "ca.der"
    der.write_bytes(ssl.PEM_cert_to_DER_cert((CERTS / "ca.pem").read_text()))
    with tls_server("server") as server:
        with pytest.raises(m.InvalidArgumentError, match="openssl x509 -inform der"):
            m.MosaicoClient.connect("localhost", server.port, tls_cert_path=str(der))
