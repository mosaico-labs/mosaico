import pytest

from mosaicolabs import MosaicoClient

from ._data import (
    MULTI_TOPICS,
    Case,
    arrow_batches,
    cases,
    write_batches,
    write_sequence,
)
from ._measure import Measure, Setup

pytestmark = pytest.mark.benchmark(group="write")


@pytest.mark.parametrize(
    "case", cases() + cases(kinds=("imu",), sizes=("10k",), topics=(MULTI_TOPICS,))
)
def test_push(
    measure: Measure, client: MosaicoClient, scratch_sequence: Setup, case: Case
):
    measure(
        lambda sequence_name: write_sequence(client, sequence_name, case),
        rows=case.rows,
        setup=scratch_sequence,
    )


@pytest.mark.parametrize("case", cases(kinds=("imu", "ticks", "jpeg"), sizes=("1M",)))
def test_push_batch(
    measure: Measure, client: MosaicoClient, scratch_sequence: Setup, case: Case
):
    batches = arrow_batches(case, client.max_batch_size_bytes)
    measure(
        lambda sequence_name: write_batches(client, sequence_name, case, batches),
        rows=case.rows,
        setup=scratch_sequence,
    )
