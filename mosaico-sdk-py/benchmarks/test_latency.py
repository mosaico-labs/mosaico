import pytest

from mosaicolabs import IMU, MosaicoClient, QueryOntologyCatalog, QuerySequence

from ._data import SIZES, START_NS, Case, ensure_sequence

pytestmark = pytest.mark.benchmark(group="latency")

LATENCY_CASE = Case("imu", SIZES["10k"])


def test_connect(benchmark, host: str, port: int):
    benchmark(lambda: MosaicoClient.connect(host=host, port=port).close())


def test_open_topic(benchmark, client: MosaicoClient):
    ensure_sequence(client, LATENCY_CASE)

    def open_topic():
        client.clear_sequence_handlers_cache()
        client.clear_topic_handlers_cache()
        sequence_handler = client.sequence_handler(LATENCY_CASE.sequence_name)
        assert sequence_handler is not None
        return sequence_handler.get_topic_handler(LATENCY_CASE.topic_names[0])

    assert benchmark(open_topic).name == LATENCY_CASE.topic_names[0]


def test_first_message(benchmark, client: MosaicoClient):
    ensure_sequence(client, LATENCY_CASE)

    def first_message():
        client.clear_topic_handlers_cache()
        topic_handler = client.topic_handler(
            LATENCY_CASE.sequence_name, LATENCY_CASE.topic_names[0]
        )
        assert topic_handler is not None
        message = next(iter(topic_handler.get_data_streamer()))
        topic_handler.close()
        return message

    assert benchmark(first_message).timestamp_ns == START_NS


@pytest.mark.parametrize("target", ["metadata", "data"])
def test_query(benchmark, client: MosaicoClient, target: str):
    ensure_sequence(client, LATENCY_CASE)
    by_name = QuerySequence().with_name(LATENCY_CASE.sequence_name)
    if target == "metadata":
        queries = [by_name.with_user_metadata("benchmark_rows", eq=LATENCY_CASE.rows)]
    else:
        queries = [by_name, QueryOntologyCatalog(IMU.Q.acceleration.x.gt(2.0))]
    response = benchmark(lambda: client.query(*queries))
    assert response is not None and len(response) == 1
