"""Benchmarks of the Python SDK against a running mosaicod.

Run them from `mosaico-sdk-py/`, against a release build of mosaicod with normal
logging (`scripts/dev_env` starts a debug build with trace logging):

    uv run --locked --extra cli --group bench pytest benchmarks

Useful options of pytest-benchmark:

- `--benchmark-disable` runs every case once, as a quick check.
- `--benchmark-autosave` saves a run under `.benchmarks/`. A later run compares
  with it through `--benchmark-compare=NNNN --benchmark-compare-fail=min:10%`:
  compare the fastest rounds, since the medians of the short cases are noisy. Runs
  of another `DATA_VERSION` are refused.
- `--benchmark-json PATH` writes every round and the `extra_info` of each case:
  `rows`, the rows of one round, and `cpu_s`, the client CPU time of each measured
  round. Rows per second are `rows / stats.median`, and the CPU cores used are
  `sum(cpu_s) / stats.total`.

The read benchmarks write the sequences they need the first time and leave them on
the server, under names starting with `benchmark_`. The write benchmarks delete the
sequences they write, but the server frees their files only when
`mosaicod cleanup` runs.
"""

import uuid
from importlib.metadata import version
from typing import Iterator, List

import pytest

from mosaicolabs import MosaicoClient

from ._data import DATA_VERSION
from ._measure import Measure, Setup

_SERVER_VERSION = pytest.StashKey[str]()


def pytest_addoption(parser):
    parser.addoption(
        "--host",
        action="store",
        default="localhost",
        type=str,
        help="Host of the mosaicod to benchmark.",
    )
    parser.addoption(
        "--port",
        action="store",
        default=6726,
        type=int,
        help="Port of the mosaicod to benchmark.",
    )


def pytest_configure(config):
    if not config.pluginmanager.hasplugin("benchmark"):
        raise pytest.UsageError(
            "The benchmarks need pytest-benchmark: run them with "
            "`uv run --locked --extra cli --group bench pytest benchmarks`."
        )


@pytest.hookimpl(optionalhook=True)
def pytest_benchmark_update_json(config, output_json):
    output_json["mosaico"] = {
        "sdk_version": version("mosaicolabs"),
        "server_version": config.stash.get(_SERVER_VERSION, None),
        "data_version": DATA_VERSION,
    }


@pytest.hookimpl(optionalhook=True)
def pytest_benchmark_compare_machine_info(compared_benchmark):
    saved = compared_benchmark.get("mosaico", {}).get("data_version")
    if saved != DATA_VERSION:
        raise pytest.UsageError(
            f"The saved run measured data version {saved} and this run measures "
            f"data version {DATA_VERSION}: their times are not comparable."
        )


@pytest.fixture(scope="session")
def host(request) -> str:
    return request.config.getoption("--host")


@pytest.fixture(scope="session")
def port(request) -> int:
    return request.config.getoption("--port")


@pytest.fixture(scope="session")
def client(request, host, port) -> Iterator[MosaicoClient]:
    with MosaicoClient.connect(host=host, port=port) as mosaico_client:
        request.config.stash[_SERVER_VERSION] = mosaico_client.info().version
        yield mosaico_client


@pytest.fixture
def measure(benchmark) -> Measure:
    return Measure(benchmark)


@pytest.fixture
def scratch_sequence(client) -> Iterator[Setup]:
    created: List[str] = []

    def setup():
        _delete_sequences(client, created)
        sequence_name = f"benchmark_scratch_{uuid.uuid4().hex[:12]}"
        created.append(sequence_name)
        return (sequence_name,), {}

    yield setup
    _delete_sequences(client, created)


def _delete_sequences(client: MosaicoClient, sequence_names: List[str]) -> None:
    for sequence_name in sequence_names:
        if client.sequence_exists(sequence_name):
            client.sequence_delete(sequence_name)
    sequence_names.clear()
