"""Output formatting shared by the CLI commands.

Declare the fields of a command as a list of `Field`, then print its records
with `render`.
"""

import csv
import datetime
import json
import sys
from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, TextIO

import typer
from rich.console import Console
from rich.table import Table
from rich.text import Text
from typing_extensions import Annotated

from mosaicolabs_cli.utils.help import heading

Record = Dict[str, Any]
"""A record printed by a command, keyed by field name."""

_BYTE_UNITS = ("KiB", "MiB", "GiB", "TiB", "PiB")
_NS_PER_SECOND = 1_000_000_000
_NS_PER_MILLISECOND = 1_000_000


class OutputFormat(str, Enum):
    """Output formats of the CLI commands."""

    TABLE = "table"
    """Human-readable table, for the terminal."""

    TSV = "tsv"
    """Tab-separated raw values, with a header row."""

    JSON = "json"
    """A single JSON array of records."""

    JSONL = "jsonl"
    """One JSON record per line."""

    CSV = "csv"
    """Comma-separated raw values, without a header row."""


OutputOption = Annotated[
    Optional[OutputFormat],
    typer.Option(
        "--output",
        "-o",
        help="Output format. Defaults to table on a terminal and csv otherwise.",
    ),
]
"""The `-o/--output` option shared by the commands that print records."""

NoHeaderOption = Annotated[
    bool,
    typer.Option("--no-header", help="Omit the header row of table and tsv output."),
]
"""The `--no-header` option shared by the commands that print records."""

LongOption = Annotated[
    bool,
    typer.Option(
        "--long", "-l", help="Print every field. csv output always has the short ones."
    ),
]
"""The `-l/--long` option of the listing commands."""


@dataclass(frozen=True)
class Field:
    """One field of a command's output.

    Attributes:
        name (str): Table column, TSV header and JSON key.
        type (str): Type of the value: `int`, `str`, `bool`, `list` or `object`.
        description (str): One-line description, shown in the command help.
        unit (Optional[str]): Unit of the value, such as `ns` or `bytes`.
        human (Optional[Callable[[Any], str]]): Formats the value for the
            table only: with `format_bytes`, `2048` is shown as `2.0 KiB`.
            Without it, the table shows the raw value (`2048`), as the other
            formats always do.
        style (Optional[Callable[[Any], Optional[str]]]): Gives the color of
            the value in the table, as a rich style such as `green`, or `None`
            to leave it uncolored. The other formats are never colored, and
            neither is a table written to a pipe or with `NO_COLOR` set.
    """

    name: str
    type: str
    description: str
    unit: Optional[str] = None
    human: Optional[Callable[[Any], str]] = None
    style: Optional[Callable[[Any], Optional[str]]] = None


def resolve_output(output: Optional[OutputFormat]) -> OutputFormat:
    """Return the format to use when the user did not choose one.

    Args:
        output (Optional[OutputFormat]): The format chosen by the user, if any.

    Returns:
        OutputFormat: `output` if given, otherwise `TABLE` when stdout is a
            terminal and `CSV` when it is redirected.
    """
    if output is not None:
        return output
    return OutputFormat.TABLE if sys.stdout.isatty() else OutputFormat.CSV


def render(
    records: Iterable[Record],
    fields: Sequence[Field],
    output: OutputFormat,
    *,
    header: bool = True,
    title: Optional[str] = None,
    stream: Optional[TextIO] = None,
) -> None:
    """Print records in the given format.

    Only the declared fields are printed, in the declared order. With no
    records, a table prints nothing, TSV only its header and JSON `[]`.

    Args:
        records (Iterable[Record]): The records to print. JSON Lines are written
            and flushed one record at a time.
        fields (Sequence[Field]): The fields to print.
        output (OutputFormat): The output format.
        header (bool): Whether to print the header row of tables and TSV.
        title (Optional[str]): Title of the table. Ignored by other formats.
        stream (Optional[TextIO]): Where to write. Defaults to stdout.

    Raises:
        KeyError: If a record lacks one of the fields.
    """
    _WRITERS[output](records, fields, stream or sys.stdout, header, title)


def fields_help(fields: Sequence[Field], note: Optional[str] = None) -> str:
    """Describe the fields as the FIELDS section of a command's help page.

    Pass the result as the `epilog` of the command.

    Args:
        fields (Sequence[Field]): The fields printed by the command.
        note (Optional[str]): A sentence printed after the fields, such as
            which fields are printed by default.

    Returns:
        str: The section, with the name, type, unit and description of each
            field.
    """
    kinds = [f"{f.type}, {f.unit}" if f.unit else f.type for f in fields]
    name_width = max(len(f.name) for f in fields)
    kind_width = max(len(kind) for kind in kinds)
    lines = [heading("FIELDS").rstrip("\n")]
    for field, kind in zip(fields, kinds):
        lines.append(
            f"  {field.name:<{name_width}}   {kind:<{kind_width}}   {field.description}"
        )
    if note:
        lines += ["", f"  {note}"]
    return "\n".join(lines)


def format_bytes(size: int) -> str:
    """Format a size in bytes with binary units, such as `12.3 MiB`.

    Args:
        size (int): The size in bytes.

    Returns:
        str: The human-readable size.
    """
    if size < 1024:
        return f"{size} B"
    value = float(size)
    for unit in _BYTE_UNITS:
        value /= 1024
        if value < 1024 or unit == _BYTE_UNITS[-1]:
            break
    return f"{value:.1f} {unit}"


def format_ns(timestamp_ns: int) -> str:
    """Format a UTC timestamp in nanoseconds as ISO 8601, to the millisecond.

    Args:
        timestamp_ns (int): Nanoseconds since the Unix epoch.

    Returns:
        str: The timestamp, such as `2026-11-30T10:02:11.123Z`.
    """
    seconds, remainder = divmod(timestamp_ns, _NS_PER_SECOND)
    moment = datetime.datetime.fromtimestamp(seconds, tz=datetime.timezone.utc)
    milliseconds = remainder // _NS_PER_MILLISECOND
    return f"{moment:%Y-%m-%dT%H:%M:%S}.{milliseconds:03d}Z"


def _project(record: Record, fields: Sequence[Field]) -> Record:
    """Keep only the given fields of a record, in their order."""
    return {field.name: record[field.name] for field in fields}


def _plain(value: Any) -> str:
    """Convert a raw value to text, without escaping."""
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, dict):
        return json.dumps(value, sort_keys=True, separators=(",", ":"))
    if isinstance(value, (list, tuple)):
        return ",".join(_plain(item) for item in value)
    return str(value)


def _tsv_escape(text: str) -> str:
    """Escape backslashes, tabs and line breaks, so a value stays in one TSV cell."""
    return (
        text.replace("\\", "\\\\")
        .replace("\t", "\\t")
        .replace("\n", "\\n")
        .replace("\r", "\\r")
    )


def _write_table(
    records: Iterable[Record],
    fields: Sequence[Field],
    stream: TextIO,
    header: bool,
    title: Optional[str],
) -> None:
    table = Table(
        title=title,
        title_style="bold magenta",
        header_style="bold cyan",
        show_header=header,
        box=None,
        padding=(0, 2),
    )
    for field in fields:
        # Fold instead of cropping: identifiers must never be truncated.
        table.add_column(field.name, overflow="fold")
    for record in records:
        cells: List[Text] = []
        for field in fields:
            value = record[field.name]
            if value is not None and field.human is not None:
                text = field.human(value)
            else:
                text = _plain(value)
            style = field.style(value) if field.style is not None else None
            cells.append(Text(text, style=style or ""))
        table.add_row(*cells)
    # An empty table is noise: the command reports the empty result on stderr.
    if table.row_count:
        Console(file=stream).print(table)


def _write_tsv(
    records: Iterable[Record],
    fields: Sequence[Field],
    stream: TextIO,
    header: bool,
    title: Optional[str],
) -> None:
    if header:
        stream.write("\t".join(field.name for field in fields) + "\n")
    for record in records:
        values = (_tsv_escape(_plain(record[field.name])) for field in fields)
        stream.write("\t".join(values) + "\n")


def _write_json(
    records: Iterable[Record],
    fields: Sequence[Field],
    stream: TextIO,
    header: bool,
    title: Optional[str],
) -> None:
    json.dump([_project(record, fields) for record in records], stream)
    stream.write("\n")


def _write_jsonl(
    records: Iterable[Record],
    fields: Sequence[Field],
    stream: TextIO,
    header: bool,
    title: Optional[str],
) -> None:
    for record in records:
        stream.write(json.dumps(_project(record, fields)) + "\n")
        stream.flush()


def _write_csv(
    records: Iterable[Record],
    fields: Sequence[Field],
    stream: TextIO,
    header: bool,
    title: Optional[str],
) -> None:
    writer = csv.writer(stream, lineterminator="\n")
    for record in records:
        writer.writerow(_plain(record[field.name]) for field in fields)


_WRITERS: Dict[
    OutputFormat,
    Callable[[Iterable[Record], Sequence[Field], TextIO, bool, Optional[str]], None],
] = {
    OutputFormat.TABLE: _write_table,
    OutputFormat.TSV: _write_tsv,
    OutputFormat.JSON: _write_json,
    OutputFormat.JSONL: _write_jsonl,
    OutputFormat.CSV: _write_csv,
}
