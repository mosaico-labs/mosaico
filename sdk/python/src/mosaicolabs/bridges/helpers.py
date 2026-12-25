import fnmatch
import json
import sys
from pathlib import Path
from typing import (
    Any,
    Dict,
    List,
    Optional,
    Sequence,
    Tuple,
)

import pyarrow as pa
import pyarrow.ipc as pa_ipc

from mosaicolabs import (
    InvalidArgumentError,
    NotFoundError,
    PermissionDeniedError,
    SequenceHandler,
    ServerError,
    TopicBatchStreamer,
    TopicHandler,
)
from mosaicolabs.logging_config import get_logger

# Set the hierarchical logger
logger = get_logger(__name__)

_UNREADABLE_METADATA_ERRORS = (
    InvalidArgumentError,
    NotFoundError,
    PermissionDeniedError,
    ServerError,
)
"""Raised when the server cannot give the user metadata of one sequence or topic. The other
errors, such as a lost connection or a closed client, stop the whole extraction."""


def _dotted_name_to_topic_name(name: str) -> str:
    """Turns a dot-separated name into a Mosaico topic name: dots become slashes, with a
    leading `/` (e.g. `front_car.imu` -> `/front_car/imu`)."""

    prefix = "" if name.startswith("/") else "/"
    return prefix + name.replace(".", "/")


def _json_object(data: Any, arg_name: str) -> dict:
    if not isinstance(data, dict):
        logger.error(f"{arg_name} must be a JSON object, not {type(data).__name__}")
        sys.exit(1)
    return data


def _parse_json_arg(arg_input: Optional[str], arg_name: str = "Metadata") -> dict:
    """
    Parses a CLI argument that may be a raw JSON string or a path to a JSON file.

    Supports two formats:
    1. A raw JSON string: '{"driver": "John"}'
    2. A path to a JSON file: './configs/meta.json'

    Args:
        arg_input (Optional[str]): The raw CLI argument value.
        arg_name (str): Human-readable name of the argument, used in log/error messages.

    Returns:
        dict: The parsed JSON object, or empty dict if `arg_input` is falsy.

    Raises:
        SystemExit: If `arg_input` is neither valid JSON nor a readable JSON file, or if
            the JSON is not an object.
    """
    if not arg_input:
        return {}

    # Attempt JSON Parse
    try:
        data = _json_object(json.loads(arg_input), arg_name)
        logger.info(f"{arg_name} parsed successfully from JSON string.")
        return data
    except json.JSONDecodeError:
        pass  # Not a valid JSON string, proceed to check file

    # Attempt File Read
    file_path = Path(arg_input)
    try:
        is_file = file_path.is_file()
    except OSError:  # e.g. a malformed JSON string longer than a file name can be
        is_file = False
    if is_file:
        try:
            with open(file_path, "r", encoding="utf-8") as f:
                data = _json_object(json.load(f), arg_name)
            logger.info(f"{arg_name} loaded successfully from file: '{file_path}'")
            return data
        except json.JSONDecodeError as e:
            logger.error(
                f"File found at '{file_path}' but contained invalid JSON: '{e}'"
            )
            sys.exit(1)
        except Exception as e:
            logger.error(f"Error reading {arg_name.lower()} file '{file_path}': '{e}'")
            sys.exit(1)

    # Failure
    logger.error(
        f"{arg_name} argument is neither a valid JSON string nor a valid file path: '{arg_input}'"
    )
    sys.exit(1)


def _clip_timestamp(
    start_ns: Optional[int],
    end_ns: Optional[int],
    min_ns: Optional[int],
    max_ns: Optional[int],
) -> tuple[Optional[int], Optional[int]]:

    if start_ns is not None and min_ns is not None and start_ns < min_ns:
        logger.warning(
            f"Provided start_timestamp_ns is lower than sequence timestamp_ns_min: {start_ns} < {min_ns}. Clipping start_timestamp_ns to sequence timestamp_ns_min"
        )
        start_ns = max(start_ns, min_ns)

    if end_ns is not None and max_ns is not None and end_ns > max_ns:
        logger.warning(
            f"Provided end_timestamp_ns is higher than sequence timestamp_ns_max: {end_ns} > {max_ns}. Clipping end_timestamp_ns to sequence timestamp_ns_max"
        )
        end_ns = None

    return start_ns, end_ns


def _batch_streamers(
    seq_handler: SequenceHandler,
    topics: Sequence[TopicHandler],
    start_timestamp_ns: Optional[int] = None,
    end_timestamp_ns: Optional[int] = None,
) -> Dict[str, TopicBatchStreamer]:
    """
    Opens the Arrow batch streams of some topics of a sequence together, so that they can
    be read side by side, each at its own pace.

    They are opened as the SDK opens the topics of a multi-topic read: a topic read more
    slowly than the others does not hold them back.

    Args:
        seq_handler (SequenceHandler): The sequence of the topics.
        topics (Sequence[TopicHandler]): The topics to read, opened from `seq_handler`.
        start_timestamp_ns (Optional[int]): Inclusive lower bound of the time window
            (nanoseconds), `None` for the start of the topics.
        end_timestamp_ns (Optional[int]): Exclusive upper bound of the time window
            (nanoseconds), `None` for the end of the topics.

    Returns:
        Dict[str, TopicBatchStreamer]: The stream of each topic, by topic name, in the
            order of `topics`. Each batch holds `timestamp_ns` and the fields of the
            ontology, as stored in Mosaico.
    """
    streams = seq_handler._core.get_batch_streamers(
        [topic.name for topic in topics], start_timestamp_ns, end_timestamp_ns
    )
    try:
        return {
            topic.name: TopicBatchStreamer(
                stream,
                topic._batch_schemas(pa.schema(stream.schema))[0],
            )
            for topic, stream in zip(topics, streams, strict=True)
        }
    except BaseException:
        for stream in streams:
            stream.close()
        raise


def _filter_from_list(
    input_list: List[str], glob_stype_patterns: Optional[List[str]]
) -> List[str]:
    """
    This method filters `input_list` according to the patterns defined in
    `glob_stype_patterns`, using ORDER-DEPENDENT (gitignore-like) semantics.
    Pattern semantics:
        - Patterns use standard shell-style wildcards (via `fnmatch`):
            * "*" matches any sequence of characters
            * "?" matches any single character
        - Patterns NOT starting with "!" are treated as inclusion patterns.
        - Patterns starting with "!" are treated as exclusion patterns.

    Patterns are evaluated sequentially, and each pattern modifies the current
    selection of items. Evaluation rules:
        - Patterns are processed in the order they appear.
        - Each non-"!" pattern adds matching items to the result set.
        - Each "!" pattern removes matching items from the result set.
        - Later patterns override earlier ones.
        - If no inclusion pattern is present, the initial set is ALL available items,
          which are then filtered by subsequent exclusion patterns.

    Args:
        input_list (list[str]):
            List of topic names.
        glob_stype_patterns (Optional[List[str]]):
            Optional list of topic names or patterns to filter results.
            Only items matching any of the provided values will be returned.

    Examples:
        ["/gps/*", "!/gps/leica/time_reference"]
            → include all /gps/* topics except the Leica time_reference topic

        ["!/gps/*", "/gps/leica/time_reference"]
            → exclude all /gps/* topics, then re-include the specific topic

        ["foo*"]
            → include only topics starting with "foo"

        ["!foo*"]
            → include all topics except those starting with "foo"

        []
            → include all available topics

    Warnings:
        - A warning is logged if a pattern matches no topics.
    """

    if not glob_stype_patterns:
        return input_list

    # # If there is at least one include pattern, we start empty.
    # # Otherwise we start from all topics (implicit include-all).
    has_include = any(not p.startswith("!") for p in glob_stype_patterns)

    if has_include:
        resolved_items = set()
    else:
        resolved_items = set(input_list)

    for pattern in glob_stype_patterns:
        exclude_me = pattern.startswith("!")
        raw_pattern = pattern[1:] if exclude_me else pattern

        matches = fnmatch.filter(input_list, raw_pattern)

        if not matches:
            logger.warning(f"Topic pattern '{pattern}' matched nothing in this bag.")
            continue

        match_set = set(matches)

        if exclude_me:
            resolved_items -= match_set
        else:
            resolved_items |= match_set

    return list(resolved_items)


def _max_rows_within(batch: pa.RecordBatch, max_size: int) -> int:
    """
    Returns the largest number of leading rows of `batch` within `max_size` bytes, measured as
    `TopicWriter.push_batch` does (Arrow IPC size). `batch` itself must exceed `max_size`.

    The size never decreases when rows are added, so the number is found by bisection: `lo`
    rows are known to fit and `hi` rows are known not to, and the range between them is halved
    until they are adjacent. Returns 0 if not even the first row fits.
    """
    lo, hi = 0, batch.num_rows
    while hi - lo > 1:
        mid = (lo + hi) // 2
        if pa_ipc.get_record_batch_size(batch.slice(0, mid)) <= max_size:
            lo = mid
        else:
            hi = mid
    return lo


def _fit_batch(
    batch: pa.RecordBatch, max_size: int
) -> Tuple[List[pa.RecordBatch], pa.RecordBatch]:
    """
    Cuts `batch` into batches as large as possible within `max_size` bytes (see
    `MosaicoClient.max_batch_size_bytes`).

    Returns:
        Tuple[List[pa.RecordBatch], pa.RecordBatch]: The full batches, and the rows left
            over, which fit within `max_size` and can be sent together with the next rows.
            Both are slices of `batch`: no data is copied.

    Raises:
        ValueError: If a single row exceeds `max_size`.
    """
    full_rbs: List[pa.RecordBatch] = []
    while pa_ipc.get_record_batch_size(batch) > max_size:
        rows = _max_rows_within(batch, max_size)
        if rows == 0:
            row_size = pa_ipc.get_record_batch_size(batch.slice(0, 1))
            raise ValueError(
                f"Single row size {row_size} bytes > {max_size} bytes maximum allowed batch size."
            )

        full_rbs.append(batch.slice(offset=0, length=rows))
        batch = batch.slice(offset=rows)
    return full_rbs, batch
