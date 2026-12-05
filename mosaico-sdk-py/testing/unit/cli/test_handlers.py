import io

import pytest

from mosaicolabs_cli.utils.handlers import Handler, _parse_tsv, read_handlers


def _stdin(monkeypatch, text: str) -> None:
    monkeypatch.setattr("sys.stdin", io.StringIO(text))


def test_arguments_are_triplets():
    assert read_handlers(["seq,1,2", "seq/imu,,"]) == [
        Handler("seq", 1, 2),
        Handler("seq/imu", None, None),
    ]


def test_stdin_tsv_with_header(monkeypatch):
    _stdin(
        monkeypatch,
        "locator\tsize_bytes\ttimestamp_ns_min\ttimestamp_ns_max\nseq\t2048\t1\t2\n",
    )

    assert read_handlers(None) == [Handler("seq", 1, 2)]


def test_stdin_csv(monkeypatch):
    _stdin(monkeypatch, "seq,1,2\n\n")

    assert read_handlers(None) == [Handler("seq", 1, 2)]


@pytest.mark.parametrize(
    "text",
    [
        "seq,1\n",  # not a triplet
        "seq,one,2\n",  # not a timestamp
        "seq\t1\t2\n",  # tsv without header
        "",  # nothing piped
    ],
)
def test_malformed_input_raises(monkeypatch, text):
    _stdin(monkeypatch, text)

    with pytest.raises(ValueError):
        read_handlers(None)


def test_parse_tsv_rejects_empty_input():
    with pytest.raises(ValueError, match="empty"):
        _parse_tsv([])


def test_mcat_merges_ranges_of_the_same_topic():
    from mosaicolabs_cli.commands.topic import _merge_ranges

    merged = _merge_ranges(
        [
            Handler("seq/imu", 5, 10),
            Handler("seq/imu", 1, 7),
            Handler("seq/gps", 1, 2),
            Handler("seq/gps", None, 3),
        ]
    )

    assert merged == {"seq/imu": (1, 10), "seq/gps": (None, 3)}
