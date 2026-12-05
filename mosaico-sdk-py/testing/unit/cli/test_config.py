import io
import re

from rich.console import Console

from mosaicolabs_cli.utils.config import (
    _flatten_metadata,
    make_spinner,
    print_message,
    print_warning,
)


class TestFlattenMetadata:
    def test_flat_dict(self):
        data = {"key1": "val1", "key2": "val2"}
        result = _flatten_metadata(data)
        assert "key1=val1" in result
        assert "key2=val2" in result

    def test_nested_dict(self):
        data = {"outer": {"inner": "deep"}}
        result = _flatten_metadata(data)
        assert "outer.inner=deep" in result

    def test_deeply_nested(self):
        data = {"a": {"b": {"c": "x"}}}
        result = _flatten_metadata(data)
        assert "a.b.c=x" in result

    def test_empty_dict(self):
        assert _flatten_metadata({}) == []

    def test_mixed_types(self):
        data = {"count": 42, "flag": True, "name": "test"}
        result = _flatten_metadata(data)
        assert "count=42" in result
        assert "flag=True" in result
        assert "name=test" in result


def test_print_message_is_plain_text_on_stderr(capsys):
    print_message("Profile '[dev]' does not exist")

    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err == "Profile '[dev]' does not exist\n"


def test_print_warning_is_written_on_stderr(capsys):
    print_warning("The certificate [ca.pem] is ignored.")

    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err == "The certificate [ca.pem] is ignored.\n"


def test_spinner_shows_the_label_and_the_elapsed_time():
    stream = io.StringIO()

    Console(file=stream, width=80).print(make_spinner("Querying sequences").renderable)

    assert re.search(r"Querying sequences \d+\.\ds", stream.getvalue())
