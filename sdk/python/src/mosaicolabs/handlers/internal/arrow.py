"""
Arrow Import of the Batches Read.

Internal helpers of the streamers: they import the batches decoded by the Rust
core into `pyarrow` through the Arrow C data interface, time the imports to
detect a contended GIL, close the stream when a batch cannot be imported, and
copy the string and list columns of a table so that a DataFrame does not keep
the imported batches in memory.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from typing import Optional, Tuple, TypeVar

import pyarrow as pa

from mosaicolabs import _core

B = TypeVar("B")
R = TypeVar("R")


_CONTENDED_NS = 1_000_000


def _is_string(t: pa.DataType) -> bool:
    return (
        pa.types.is_string(t)
        or pa.types.is_large_string(t)
        or pa.types.is_string_view(t)
    )


def _pins(t: pa.DataType) -> bool:
    return (
        _is_string(t)
        or pa.types.is_list(t)
        or pa.types.is_large_list(t)
        or pa.types.is_fixed_size_list(t)
        or pa.types.is_list_view(t)
        or pa.types.is_large_list_view(t)
    )


def detached(table: pa.Table) -> pa.Table:
    for i, field in enumerate(table.schema):
        column = table.column(i)
        if _pins(field.type) and column.num_chunks:
            copy = pa.chunked_array(
                [pa.concat_arrays([chunk]) for chunk in column.chunks], field.type
            )
            table = table.set_column(i, field, copy)
    return table


def _import(raw: _core.RawBatch, schema: pa.Schema) -> pa.RecordBatch:
    return pa.RecordBatch._import_from_c(raw.array_address(), schema)  # pyright: ignore


def _timed_import(
    raw: _core.RawBatch, schema: pa.Schema
) -> Tuple[pa.RecordBatch, bool]:
    started = time.perf_counter_ns()
    batch = _import(raw, schema)
    return batch, time.perf_counter_ns() - started >= _CONTENDED_NS


def _fetch(
    fetch: Callable[[int], Optional[R]],
    seq: int,
    build: Callable[[R], B],
    close: Callable[[], None],
) -> Optional[B]:
    raw = fetch(seq)
    if raw is None:
        return None
    try:
        return build(raw)
    except KeyboardInterrupt:
        raise
    except BaseException:
        close()
        raise
