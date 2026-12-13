"""
DataFrame Extraction.

This module provides the `DataFrameExtractor`, which reads several topics of a
sequence into pandas DataFrames, one per time window, for training ML models or
for data analysis.
"""

from __future__ import annotations

import math
from collections.abc import Generator, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc

from mosaicolabs.errors import InvalidArgumentError
from mosaicolabs.handlers.internal.arrow import detached
from mosaicolabs.handlers.topic_reader import TopicBatchStreamer
from mosaicolabs.logging_config import get_logger
from mosaicolabs.models.core.internal.helpers import _optional_int64
from mosaicolabs.models.core.serializable import Serializable

if TYPE_CHECKING:
    from mosaicolabs.handlers.sequence_handler import SequenceHandler
    from mosaicolabs.handlers.topic_handler import TopicHandler

logger = get_logger(__name__)


class DataFrameExtractor:
    """
    Extracts the data of a sequence into tabular pandas DataFrames.

    It reads several topics of a sequence and unifies them into flattened,
    sparse DataFrames aligned by timestamp, one per time window.

    Key Features:
    - **Memory Efficiency**: Uses a windowed approach to process multi-gigabyte
      sequences in chunks without overloading RAM. The topics are read as plain
      Arrow batches, and string and list columns are copied, so a DataFrame does
      not keep the batches it came from in memory.
    - **Flattening**: Automatically flattens nested structures into
      dot-notation columns named `<topic>.<ontology tag>.<field>` (e.g.,
      `/front/imu.IMU.acceleration.x`), with one shared timestamp column.
    - **Sparse Alignment**: Merges multiple topics with different frequencies into
      a single timeline: each row holds the fields of one topic, with `NaN` in the
      columns of the others.
    """

    def __init__(
        self,
        sequence_handler: SequenceHandler,
        timestamp_column_name: Optional[str] = None,
    ) -> None:
        """
        Initializes the DataFrameExtractor.

        Nothing is read until
        [`to_pandas_chunks()`][mosaicolabs.ml.DataFrameExtractor.to_pandas_chunks]
        is iterated.

        Args:
            sequence_handler (SequenceHandler): The handler of the sequence to
                read.
            timestamp_column_name (Optional[str]): The name of the timestamp
                column. Defaults to `None`, in which case "timestamp_ns" is used.
        """
        self._sequence_handler = sequence_handler
        self._timestamp_column_name = timestamp_column_name or "timestamp_ns"

    def to_pandas_chunks(
        self,
        topics: Optional[Sequence[str]] = None,
        window_sec: float = 5.0,
        timestamp_ns_start: Optional[int] = None,
        timestamp_ns_end: Optional[int] = None,
    ) -> Generator[pd.DataFrame, None, None]:
        """
        Generator that yields time-windowed pandas DataFrames from the sequence.

        The topics are read side by side, sharing one read window. Batches that
        cross a window boundary carry the remainder over to the next window. The
        rows of a DataFrame are sorted by timestamp; rows with the same timestamp
        follow the order of the topics in the sequence, by name, then their order
        in the topic.

        Each topic is asked for again when the extraction starts: a topic
        finalized after the handler was opened is read, and one still being
        written is left out. When no selected topic has data, or the range ends
        before the sequence or starts after it, nothing is yielded.

        Important:
            This function must be iterated (e.g. called in a for loop): the
            arguments are checked, and the errors below raised, at the first
            iteration. The generator is **single pass**; closing it, or
            dropping it, closes the streams of its topics.

        Warning:
            A `window_sec` that covers the whole requested range disables
            windowing: the extractor loads the entire range into memory at once,
            and logs a warning. This is only recommended for small sequences or
            systems with high RAM capacity.

        Args:
            topics (Optional[Sequence[str]]): The names of the topics to extract.
                A name given twice is read once. `None` or an empty list extracts
                every topic of the sequence.
            window_sec (float): Duration of each DataFrame chunk in seconds: a
                finite number of at least 1e-9.
            timestamp_ns_start (Optional[int]): Global inclusive start time for
                extraction (t >= start), in nanoseconds.
            timestamp_ns_end (Optional[int]): Global exclusive end time for
                extraction (t < end), in nanoseconds. If `None` or beyond the
                sequence `timestamp_ns_max`, the extraction includes the last
                message of the sequence.

        Yields:
            pd.DataFrame: A sparse, flattened DataFrame containing data from all
                selected topics and their fields within the current time window.

        Raises:
            InvalidArgumentError: If the sequence has no data, `topics` is a
                single string, `window_sec` is not a finite number of at least
                1e-9, a bound is not an int64, or `timestamp_ns_start` is not
                before `timestamp_ns_end`.
            TopicNotFoundError: If a topic is not in the sequence.
            StreamClosedError: If the client is closed, or the sequence handler
                is closed during the extraction.
            ConnectError: If the connection to the server is lost.
            ServerError: If the server fails a read.

        Example:
            ```python
            # Obtain a dataframe with DataFrameExtractor
            from mosaicolabs import MosaicoClient
            from mosaicolabs.ml import DataFrameExtractor

            with MosaicoClient.connect("localhost", 6726) as client:
                sequence_handler = client.sequence_handler("example_sequence")
                for df in DataFrameExtractor(sequence_handler).to_pandas_chunks(
                    topics=["/front/imu", "/front/camera/image_raw"]
                ):
                    # Do something with the dataframe.
                    print(df["timestamp_ns"].min(), len(df))
            ```
        """
        seq = self._sequence_handler
        first, last = seq.timestamp_ns_min, seq.timestamp_ns_max
        if first is None or last is None:
            raise InvalidArgumentError(
                f"Unable to extract dataframe from the input sequence {seq.name}. "
                "The sequence might contain no data or could not derive 'min' and 'max' timestamps from topics"
            )
        window_ns = _window_ns(window_sec)
        start = _optional_int64("timestamp_ns_start", timestamp_ns_start)
        end = _optional_int64("timestamp_ns_end", timestamp_ns_end)
        if start is not None and end is not None and start >= end:
            raise InvalidArgumentError(
                f"invalid time range [{start}, {end}): timestamp_ns_start must be before timestamp_ns_end"
            )
        if start is not None:
            start = max(start, first)
        if end is not None and end > last:
            end = None
        handlers = self._handlers(topics)
        if (
            not handlers
            or (start is not None and start > last)
            or (end is not None and end <= first)
        ):
            return
        streams = seq._core.get_batch_streamers([h._core for h in handlers], start, end)
        try:
            schemas = [pa.schema(s.schema) for s in streams]  # pyright: ignore[reportArgumentType]
            streamers = {
                h.name: TopicBatchStreamer(s, h._batch_schemas(schema)[0])
                for h, s, schema in zip(handlers, streams, schemas, strict=True)
                if len(schema) > 0
            }
            if not streamers:
                return
            tags = {h.name: h.ontology_tag for h in handlers}
            global_start = start if start is not None else first
            global_end = end if end is not None else last
            yield from self._windows(
                streamers, tags, window_sec, window_ns, global_start, global_end
            )
        finally:
            for stream in streams:
                stream.close()

    def _handlers(
        self, topics: Optional[Sequence[str]]
    ) -> List[TopicHandler[Serializable]]:
        if isinstance(topics, str):
            raise InvalidArgumentError(
                f"topics must be a list of names, not {topics!r}"
            )
        seq = self._sequence_handler
        order = {name: i for i, name in enumerate(seq.topics)}
        handlers: Dict[str, TopicHandler[Serializable]] = {}
        for topic in topics or seq.topics:
            handler = seq.topic_handler(topic, ontology_type=Serializable)
            handlers.setdefault(handler.name, handler)
        return sorted(handlers.values(), key=lambda h: order.get(h.name, len(order)))

    def _windows(
        self,
        streamers: Dict[str, TopicBatchStreamer],
        tags: Dict[str, str],
        window_sec: float,
        window_ns: int,
        global_start: int,
        global_end: int,
    ) -> Generator[pd.DataFrame, None, None]:
        ts = self._timestamp_column_name
        full_load = window_ns >= global_end - global_start
        if full_load:
            logger.warning(
                "Window size (%ss) is larger than sequence duration (%ss). "
                "The entire sequence will be loaded into RAM. Ensure sufficient memory is available.",
                window_sec,
                (global_end - global_start) / 1e9,
            )
        carry: Dict[str, List[_Piece]] = {name: [] for name in streamers}
        window_start = global_start
        while True:
            window_end = window_start + window_ns
            last_window = full_load or window_end >= global_end
            parts: List[pd.DataFrame] = []
            for name, streamer in streamers.items():
                pieces = carry[name]
                carry[name] = []
                top = max((piece.high for piece in pieces), default=None)
                while last_window or top is None or top < window_end:
                    batch = next(streamer, None)
                    if batch is None:
                        break
                    if batch.num_rows == 0:
                        continue
                    piece = _piece(batch, ts)
                    pieces.append(piece)
                    top = piece.high if top is None else max(top, piece.high)
                if not pieces:
                    continue
                if last_window:
                    inside = [piece.batch for piece in pieces]
                else:
                    inside, carry[name] = _split(pieces, ts, window_start, window_end)
                parts.append(self._frame(inside, streamer.schema, name, tags[name]))
            if parts:
                yield pd.concat(parts, axis=0, ignore_index=True).sort_values(
                    ts, kind="stable"
                )
            if last_window:
                break
            window_start = window_end

    def _frame(
        self,
        batches: List[pa.RecordBatch],
        schema: pa.Schema,
        topic_name: str,
        ontology_tag: Optional[str],
    ) -> pd.DataFrame:
        table = pa.Table.from_batches(batches, schema=schema)
        while any(pa.types.is_struct(f.type) for f in table.schema):
            table = table.flatten()
        df = detached(table).to_pandas()
        ts = self._timestamp_column_name
        df.columns = [
            c
            if c == ts
            else (
                f"{topic_name}.{ontology_tag}.{c}"
                if ontology_tag
                else f"{topic_name}.{c}"
            )
            for c in df.columns
        ]
        return df


@dataclass(frozen=True)
class _Piece:
    batch: pa.RecordBatch
    low: int
    high: int
    ordered: Optional[bool] = None


def _piece(batch: pa.RecordBatch, ts: str, ordered: Optional[bool] = None) -> _Piece:
    low, high = pc.min_max(batch.column(ts)).values()
    return _Piece(batch, low.as_py(), high.as_py(), ordered)


def _split(
    pieces: List[_Piece], ts: str, start: int, end: int
) -> Tuple[List[pa.RecordBatch], List[_Piece]]:
    inside: List[pa.RecordBatch] = []
    outside: List[_Piece] = []
    for piece in pieces:
        batch = piece.batch
        if piece.low >= start and piece.high < end:
            inside.append(batch)
            continue
        if piece.high < start or piece.low >= end:
            outside.append(piece)
            continue
        stamps = _sorted_stamps(piece, ts)
        if stamps is None:
            column = batch.column(ts)
            mask = pc.fill_null(
                pc.and_(pc.greater_equal(column, start), pc.less(column, end)), False
            )
            inside.append(batch.filter(mask))
            rest = batch.filter(pc.invert(mask))
            if rest.num_rows:
                outside.append(_piece(rest, ts, False))
            continue
        first = int(stamps.searchsorted(start, "left"))
        last = int(stamps.searchsorted(end, "left"))
        inside.append(batch.slice(first, last - first))
        if first:
            outside.append(
                _Piece(batch.slice(0, first), piece.low, int(stamps[first - 1]), True)
            )
        if last < batch.num_rows:
            outside.append(
                _Piece(batch.slice(last), int(stamps[last]), piece.high, True)
            )
    return inside, outside


def _sorted_stamps(piece: _Piece, ts: str) -> Optional[np.ndarray]:
    column = piece.batch.column(ts)
    if piece.ordered is False or column.null_count or column.type != pa.int64():
        return None
    stamps = column.to_numpy(zero_copy_only=True)
    if piece.ordered is None and not bool((stamps[1:] >= stamps[:-1]).all()):
        return None
    return stamps


def _window_ns(window_sec: float) -> int:
    nanoseconds = window_sec * 1e9 if math.isfinite(window_sec) else math.nan
    if not nanoseconds >= 1:
        raise InvalidArgumentError(
            f"window_sec must be a finite number of at least 1e-9 seconds, got {window_sec!r}"
        )
    return int(min(nanoseconds, 2.0**63))
