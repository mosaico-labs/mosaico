import pytest

from mosaicolabs import MosaicoClient
from mosaicolabs.ml import DataFrameExtractor

from ._data import Case, cases, ensure_sequence
from ._measure import Measure

pytestmark = pytest.mark.benchmark(group="ml")


@pytest.mark.parametrize("case", cases(kinds=("imu",), sizes=("100k",), topics=(4,)))
def test_dataframe_extractor(measure: Measure, client: MosaicoClient, case: Case):
    ensure_sequence(client, case)
    rows = measure(lambda: _extract(client, case), rows=case.rows)
    assert rows == case.rows


def _extract(client: MosaicoClient, case: Case) -> int:
    sequence_handler = client.sequence_handler(case.sequence_name)
    assert sequence_handler is not None
    extractor = DataFrameExtractor(sequence_handler)
    rows = sum(len(frame) for frame in extractor.to_pandas_chunks())
    sequence_handler.close()
    return rows
