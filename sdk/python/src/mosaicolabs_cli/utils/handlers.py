"""Reading the handlers that `stat` and `mcat` take as input."""

import sys
from dataclasses import dataclass
from typing import List, Optional

_TSV_COLUMNS = ("locator", "timestamp_ns_min", "timestamp_ns_max")


@dataclass(frozen=True)
class Handler:
    """A sequence or topic, with the time range of its messages.

    Attributes:
        locator (str): Sequence name, or topic path as `<sequence>/<topic>`.
        timestamp_ns_min (Optional[int]): Timestamp of the first message, in ns.
        timestamp_ns_max (Optional[int]): Timestamp of the last message, in ns.
    """

    locator: str
    timestamp_ns_min: Optional[int]
    timestamp_ns_max: Optional[int]

    @classmethod
    def from_tsv_row(cls, row: str, header: List[str]) -> "Handler":
        """Parse one TSV row, given the column names of the header row.

        Args:
            row (str): The row, with one value per column of the header.
            header (List[str]): The column names. They must include locator,
                timestamp_ns_min and timestamp_ns_max, in any order. Other
                columns are ignored.

        Returns:
            Handler: The parsed handler.

        Raises:
            ValueError: If the header lacks one of the required columns, the
                row has a different number of columns, or a timestamp is not
                an integer.
        """
        _check_tsv_header(header)
        values = row.split("\t")
        if len(values) != len(header):
            raise ValueError(
                f"Invalid TSV row '{row}': expected {len(header)} columns."
            )
        locator, ts_min, ts_max = (header.index(column) for column in _TSV_COLUMNS)
        return cls(
            locator=values[locator],
            timestamp_ns_min=_parse_timestamp(values[ts_min], row),
            timestamp_ns_max=_parse_timestamp(values[ts_max], row),
        )


def read_handlers(args: Optional[List[str]]) -> List[Handler]:
    """Read handlers from the arguments, or from stdin when there are none.

    Arguments are `name,tsmin,tsmax` triplets. Stdin holds either one triplet
    per line, as printed by `ls -o csv`, or TSV with a header row, as printed
    by `ls -o tsv`.

    Args:
        args (Optional[List[str]]): The handlers given as arguments.

    Returns:
        List[Handler]: The handlers, in input order.

    Raises:
        ValueError: If there are no handlers or one of them is malformed.
    """
    if args:
        return [_parse_triplet(arg) for arg in args]

    if sys.stdin.isatty():
        raise ValueError(
            "No handlers provided. Pass them as arguments or pipe them via stdin."
        )
    lines = [line.rstrip("\r\n") for line in sys.stdin if line.strip()]
    if not lines:
        raise ValueError("No handlers received.")

    if "\t" in lines[0]:
        return _parse_tsv(lines)
    return [_parse_triplet(line) for line in lines]


def _parse_timestamp(value: str, source: str) -> Optional[int]:
    value = value.strip()
    if not value:
        return None
    try:
        return int(value)
    except ValueError:
        raise ValueError(f"Invalid timestamp '{value}' in '{source}'.") from None


def _parse_triplet(line: str) -> Handler:
    parts = line.split(",")
    if len(parts) != 3:
        raise ValueError(f"Invalid handler '{line}'. Expected 'name,tsmin,tsmax'.")
    return Handler(
        locator=parts[0].strip(),
        timestamp_ns_min=_parse_timestamp(parts[1], line),
        timestamp_ns_max=_parse_timestamp(parts[2], line),
    )


def _parse_tsv(lines: List[str]) -> List[Handler]:
    if not lines:
        raise ValueError("TSV input is empty: expected a header row.")
    header = lines[0].split("\t")
    _check_tsv_header(header)
    return [Handler.from_tsv_row(line, header) for line in lines[1:]]


def _check_tsv_header(header: List[str]) -> None:
    missing = [column for column in _TSV_COLUMNS if column not in header]
    if missing:
        raise ValueError(
            f"TSV input needs a header row with the columns {', '.join(_TSV_COLUMNS)}; "
            f"missing: {', '.join(missing)}."
        )
