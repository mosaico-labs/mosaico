import os
import signal

import pyarrow as pa
import pyarrow.flight as fl
import pytest

from mosaicolabs.comm.middlewares import MosaicoAuthMiddlewareFactory

pytestmark = pytest.mark.skipif(
    not hasattr(signal, "SIGUSR1"), reason="needs POSIX signals"
)

SCHEMA = pa.schema([("value", pa.int64())])
DESCRIPTOR = fl.FlightDescriptor.for_path("resource")


class SignalReceived(Exception):
    pass


def _signal_client():
    os.kill(os.getpid(), signal.SIGUSR1)


class SignallingServer(fl.FlightServerBase):
    """Flight server that signals the test process before answering a call."""

    def get_flight_info(self, context, descriptor):
        _signal_client()
        return fl.FlightInfo(SCHEMA, descriptor, [], -1, -1)

    def do_action(self, context, action):
        _signal_client()
        return [fl.Result(b"")]

    def do_get(self, context, ticket):
        _signal_client()
        return fl.RecordBatchStream(SCHEMA.empty_table())

    def do_put(self, context, descriptor, reader, writer):
        reader.read_all()
        _signal_client()


def _do_put(client):
    writer, _ = client.do_put(DESCRIPTOR, SCHEMA)
    writer.close()


@pytest.fixture
def raising_signal_handler():
    def handler(signum, frame):
        raise SignalReceived()

    previous = signal.signal(signal.SIGUSR1, handler)
    yield
    signal.signal(signal.SIGUSR1, previous)


@pytest.mark.parametrize(
    "call",
    [
        pytest.param(
            lambda client: client.get_flight_info(DESCRIPTOR), id="get_flight_info"
        ),
        pytest.param(
            lambda client: list(client.do_action(fl.Action("action", b""))),
            id="do_action",
        ),
        pytest.param(
            lambda client: client.do_get(fl.Ticket(b"ticket")).read_all(), id="do_get"
        ),
        pytest.param(_do_put, id="do_put"),
    ],
)
def test_signal_handler_exception_reaches_caller(raising_signal_handler, call):
    # Regression test for #1437
    with SignallingServer("grpc://127.0.0.1:0") as server:
        with fl.connect(
            f"grpc://127.0.0.1:{server.port}",
            middleware=[MosaicoAuthMiddlewareFactory("api-key")],
        ) as client:
            with pytest.raises(SignalReceived):
                call(client)
