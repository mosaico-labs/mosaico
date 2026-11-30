import io

import pytest

from mosaicolabs_cli.utils.handlers import Handler, read_handlers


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
