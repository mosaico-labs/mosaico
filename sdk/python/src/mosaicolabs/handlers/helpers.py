"""
Helper Utilities.

Provides the check of metadata keys used by the bridges, checks of sequence and
topic names used only by the unit tests (the SDK checks names and metadata with
the Rust crate), and the conversion of user metadata between Python dicts and
the JSON text stored on the server.
"""

import json
import string
from pathlib import PurePosixPath
from typing import Any, Dict, Optional

from mosaicolabs import _core
from mosaicolabs.errors import InvalidArgumentError

# Set the supported name chars for sequence, topic and metadata key names
_SUPPORTED_SEQUENCE_NAME_CHARS = set(
    string.ascii_letters  # a-zA-Z
    + string.digits  # 0-9
    + "-_"
)
_SUPPORTED_TOPIC_NAME_CHARS = _SUPPORTED_SEQUENCE_NAME_CHARS | {"/"}
_SUPPORTED_METADATA_KEY_CHARS = _SUPPORTED_SEQUENCE_NAME_CHARS | {" "}

# Set the unsupported string for metadata key names
_UNSUPPORTED_METADATA_KEY_STRING = {"--"}


def _validate_metadata_keys(metadata: Dict[str, Any], _path: str = ""):
    """Recursively checks that every metadata key contains only supported chars"""

    for key, value in metadata.items():
        # Check that key is a string
        if not isinstance(key, str):
            raise ValueError(
                f"Metadata keys must be of string type, got {key!r} of type {type(key)}"
            )

        if not key:
            raise ValueError("Metadata key cannot be empty")

        full_key = f"{_path}.{key}" if _path else key

        # Dedup so a key like "a!!b" doesn't report the same invalid char twice
        unsupported_chars = [
            ch for ch in key if ch not in _SUPPORTED_METADATA_KEY_CHARS
        ]
        if unsupported_chars:
            raise ValueError(
                f"Metadata key '{full_key}' contains invalid characters: {unsupported_chars}"
            )

        unsupported_strings = [
            unsupp_str
            for unsupp_str in _UNSUPPORTED_METADATA_KEY_STRING
            if unsupp_str in key
        ]
        if unsupported_strings:
            raise ValueError(
                f"Metadata key '{full_key}' contains invalid strings: {unsupported_strings}"
            )

        _validate_nested_metadata_value(value, full_key)


def _validate_nested_metadata_value(value: Any, path: str):
    """Descends into dicts and list/tuple containers to reach metadata keys nested arbitrarily deep."""

    if isinstance(value, dict):
        _validate_metadata_keys(value, path)
    elif isinstance(value, (list, tuple)):
        for item in value:
            _validate_nested_metadata_value(item, path)


def _validate_metadata(metadata: Dict[str, Any]):
    if not isinstance(metadata, dict):
        raise ValueError("Metadata must be a dictionary")

    # Commented for now -> Uncomment in case check needs to be done in SDK
    # _validate_metadata_keys(metadata)


def _validate_sequence_name(name: str):
    if not name:
        raise ValueError("Empty sequence name")

    # managed malformed names pathlib cannot handle
    try:
        nbase = PurePosixPath(name)
        if nbase.is_absolute():
            nbase = nbase.relative_to("/")
    except Exception as e:
        raise ValueError(f"Malformed sequence name, err: '{e}'")
    # Assert sequence name format
    nbase = str(nbase)
    # Sequence name contained only a '/'
    if not nbase:
        raise ValueError("Empty sequence name after '/' removal")
    # Check the first char is alphanumeric
    if not nbase[0].isalnum():
        raise ValueError("Sequence name does not begin with a letter or a number.")
    # Check the name does not contain unsupported chars

    unsupported_chars = [ch for ch in nbase if ch not in _SUPPORTED_SEQUENCE_NAME_CHARS]
    if unsupported_chars:
        raise ValueError(
            f"Sequence name contains invalid characters: {unsupported_chars}"
        )


def _validate_topic_name(name: str):
    if not name:
        raise ValueError("Empty topic name")

    # managed malformed names pathlib cannot handle
    try:
        nbase = PurePosixPath(name)
        if nbase.is_absolute():
            nbase = nbase.relative_to("/")
    except Exception as e:
        raise ValueError(f"Malformed topic name, err: '{e}'")
    # Assert topic name format
    nbase = str(nbase)
    # Topic name contained only a '/'
    if not nbase:
        raise ValueError("Empty topic name after '/' removal")
    # Check the first char is alphanumeric
    if not nbase[0].isalnum():
        raise ValueError("Topic name does not begin with a letter or a number.")

    # Check the name does not contain unsupported chars
    unsupported_chars = [ch for ch in nbase if ch not in _SUPPORTED_TOPIC_NAME_CHARS]
    if unsupported_chars:
        raise ValueError(f"Topic name contains invalid characters: {unsupported_chars}")


def _user_metadata(raw: Optional[str]) -> Dict[str, Any]:
    """
    Parses the user metadata stored on the server.

    Args:
        raw (Optional[str]): The stored JSON text, or `None` when there is none.

    Returns:
        Dict[str, Any]: The metadata, or `{}` when there is none.
    """
    if not raw:
        return {}
    value = json.loads(raw)
    return {} if value is None else value


def _metadata_json(metadata: Optional[Dict[str, Any]]) -> Optional[str]:
    """
    Converts user metadata to the JSON text sent to the server, and checks it.

    The keys are checked with the rules of the server, also inside nested
    objects and arrays: every key must be non-empty, must not contain `--`, and
    may use only ASCII letters, digits, spaces, `_` and `-`.

    Args:
        metadata (Optional[Dict[str, Any]]): The metadata, or `None` for none.

    Returns:
        Optional[str]: The JSON text, or `None` when `metadata` is `None`.

    Raises:
        InvalidArgumentError: If `metadata` is not a dict, holds NaN or
            infinity, or holds a key that breaks these rules.
        TypeError: If a value cannot be converted to JSON.
    """
    if metadata is None:
        return None
    if not isinstance(metadata, dict):
        raise InvalidArgumentError(
            f"metadata must be a dict, not {type(metadata).__name__}"
        )
    try:
        text = json.dumps(metadata, allow_nan=False)
    except ValueError as e:
        raise InvalidArgumentError(f"metadata cannot be converted to JSON: {e}") from e
    _core.check_user_metadata(text)
    return text
