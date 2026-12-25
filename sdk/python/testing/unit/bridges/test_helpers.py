import pytest

from mosaicolabs.bridges.helpers import _filter_from_list

COLUMNS = [f"observation.joint_{i}" for i in range(20)] + ["action"]


@pytest.mark.parametrize(
    "patterns, expected",
    [
        (["*"], COLUMNS),
        (["action", "observation.*"], COLUMNS),
        (["!action"], COLUMNS[:-1]),
        (["observation.*", "!observation.joint_0"], COLUMNS[1:-1]),
    ],
)
def test_filter_keeps_the_input_order(patterns, expected):
    assert _filter_from_list(COLUMNS, patterns) == expected
