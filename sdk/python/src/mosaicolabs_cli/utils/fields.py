"""Fields shared by the sequence and topic commands."""

from typing import Any, Dict

from mosaicolabs_cli.utils.config import _flatten_metadata
from mosaicolabs_cli.utils.output import Field, format_ago, format_bytes, format_ns


def _flatten_for_table(metadata: Dict[str, Any]) -> str:
    return ", ".join(_flatten_metadata(metadata))


def _gray(value: Any) -> str:
    return "color(242)"


TIMESTAMP_NS_MIN = Field(
    "timestamp_ns_min",
    "int",
    "Timestamp of the first message.",
    unit="ns",
    human=format_ns,
    style=_gray,
)

TIMESTAMP_NS_MAX = Field(
    "timestamp_ns_max",
    "int",
    "Timestamp of the last message.",
    unit="ns",
    human=format_ns,
    style=_gray,
)

SIZE_BYTES = Field(
    "size_bytes",
    "int",
    "Size of the stored data.",
    unit="bytes",
    human=format_bytes,
)

CREATED_NS = Field(
    "created_ns", "int", "Creation time.", unit="ns", human=format_ago, style=_gray
)

USER_METADATA = Field(
    "user_metadata",
    "object",
    "User metadata.",
    human=_flatten_for_table,
    truncate=True,
)
