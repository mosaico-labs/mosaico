import socket

import pytest

from mosaicolabs.comm.mosaico_client import MosaicoClient


def test_timeout():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    with pytest.raises(ConnectionError, match="within 2s"):
        MosaicoClient.connect(host="127.0.0.1", port=port, timeout=2)
