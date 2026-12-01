import io
import json

from mosaicolabs_cli.utils.output import (
    Field,
    OutputFormat,
    format_bytes,
    format_ns,
    render,
)

FIELDS = [
    Field("locator", "str", "Sequence name."),
    Field("size_bytes", "int", "Total size.", unit="bytes", human=format_bytes),
    Field("topics", "list", "Topic names."),
    Field("user_metadata", "object", "User metadata."),
    Field("archived", "bool", "Whether it is archived."),
]

RECORD = {
    "locator": "run\t01\nb\\c",
    "size_bytes": 2048,
    "topics": ["/imu", "/gps"],
    "user_metadata": {"b": 1, "a": "x"},
    "archived": None,
    "not_declared": "ignored",
}


def _render(output: OutputFormat, **kwargs) -> str:
    stream = io.StringIO()
    render([RECORD], FIELDS, output, stream=stream, **kwargs)
    return stream.getvalue()


def test_tsv_escapes_values_and_prints_header():
    lines = _render(OutputFormat.TSV).splitlines()

    assert lines == [
        "locator\tsize_bytes\ttopics\tuser_metadata\tarchived",
        'run\\t01\\nb\\\\c\t2048\t/imu,/gps\t{"a":"x","b":1}\t',
    ]


def test_tsv_without_header():
    lines = _render(OutputFormat.TSV, header=False).splitlines()

    assert len(lines) == 1
    assert lines[0].startswith("run\\t01")


def test_json_is_a_list_of_declared_fields():
    records = json.loads(_render(OutputFormat.JSON))

    assert records == [
        {
            "locator": "run\t01\nb\\c",
            "size_bytes": 2048,
            "topics": ["/imu", "/gps"],
            "user_metadata": {"b": 1, "a": "x"},
            "archived": None,
        }
    ]


def test_table_formats_values_and_does_not_truncate():
    locator = "sequence_with_a_very_long_name_" * 5
    stream = io.StringIO()

    # The size column comes first, so the folded locator stays contiguous
    # once whitespace is removed.
    render(
        [{"locator": locator, "size_bytes": 2048}],
        [FIELDS[1], FIELDS[0]],
        OutputFormat.TABLE,
        stream=stream,
    )

    output = "".join(stream.getvalue().split())
    assert f"2.0KiB{locator}" in output


def test_style_colors_the_table_only(monkeypatch):
    monkeypatch.setenv("FORCE_COLOR", "1")
    status = Field("status", "str", "Status.", style=lambda value: "green")
    green = "\x1b[32m"

    table, tsv = io.StringIO(), io.StringIO()
    render([{"status": "ok"}], [status], OutputFormat.TABLE, stream=table)
    render([{"status": "ok"}], [status], OutputFormat.TSV, stream=tsv)

    assert f"{green}ok" in table.getvalue()
    assert tsv.getvalue() == "status\nok\n"


def test_empty_table_prints_nothing():
    stream = io.StringIO()

    render([], FIELDS, OutputFormat.TABLE, stream=stream)

    assert stream.getvalue() == ""


def test_format_bytes():
    assert format_bytes(512) == "512 B"
    assert format_bytes(1536) == "1.5 KiB"
    assert format_bytes(5 * 1024**3) == "5.0 GiB"


def test_format_ns():
    assert format_ns(1_700_000_000_123_456_789) == "2023-11-14T22:13:20.123Z"
