"""
Helper Utilities.

Provides utility functions for dict manipulation and other things
"""

import ast
from pathlib import PurePosixPath
from typing import Any, Iterable, Optional


def flatten_dict(
    d: dict[str, Any], parent_key: str = "", sep: str = "."
) -> dict[str, str]:
    """
    Recursively flattens a nested dictionary into a single-level dictionary.

    Args:
        d (dict[str, Any]): The dictionary to flatten.
        parent_key (str): The base key to prepend to new keys (used in recursion).
        sep (str): The separator to use between keys.

    Returns:
        dict[str, str]: A new flattened dictionary.
    """
    items = {}
    for k, v in d.items():
        new_key = parent_key + k

        if isinstance(v, dict):
            # Recursively call the function for nested dictionaries
            items.update(flatten_dict(v, new_key + sep, sep=sep))
        else:
            # Add non-dict values to the result
            items[new_key] = str(v)

    return items


def unflatten_dict(d: dict[str, Any], sep: str = ".") -> dict[str, Any]:
    """
    Converts a flattened dictionary back into a nested dictionary structure,
    decoding Python-style literals (None, True, False, numbers, lists, dicts) along the way.

    Args:
        d (dict[str, Any]): The flattened dictionary (e.g., {'a.b': '1', 'a.c': '[1,2]'}).
        sep (str): The separator used to join the keys (default is '.').

    Returns:
        dict[str, Any]: A new, nested dictionary with decoded values.
    """

    def decode_value(value: Any) -> Any:
        # Only attempt decoding if it's a string
        if isinstance(value, str):
            try:
                # Safely evaluate Python literals
                return ast.literal_eval(value)
            except (ValueError, SyntaxError):
                # Fallback: return original string
                return value
        return value

    unflattened_dict = {}

    for compound_key, value in d.items():
        # Decode value
        value = decode_value(value)

        # Split the compound key into individual keys
        keys = compound_key.split(sep)

        # Traverse the nested dict structure
        current_dict = unflattened_dict
        for i, key in enumerate(keys):
            is_last_key = i == len(keys) - 1
            if is_last_key:
                current_dict[key] = value
            else:
                if key not in current_dict:
                    current_dict[key] = {}
                current_dict = current_dict[key]

    return unflattened_dict


def truncate_long_strings(data, max_length=100):
    """
    Recursively traverse nested structures (dict, list, tuple, set)
    and truncate any string values longer than `max_length`.
    """

    # --- Handle strings ---
    if isinstance(data, str):
        # Truncate strings longer than allowed length
        return data if len(data) <= max_length else data[:max_length] + "..."

    # --- Handle dictionaries ---
    if isinstance(data, dict):
        # Recursively process keys and values
        return {
            key: truncate_long_strings(value, max_length) for key, value in data.items()
        }

    # --- Handle lists ---
    if isinstance(data, Iterable):
        # Rebuild using the same container type
        return type(data)(
            truncate_long_strings(data=item, max_length=max_length) for item in data
        )

    # --- Base case: return the value unchanged ---
    return data


def sanitize_topic_name(name: str):
    """
    Normalizes a topic name to the form with a single leading slash.

    Every leading and trailing `/` is removed, then one `/` is prepended: "my/topic",
    "/my/topic" and "//my/topic/" all become "/my/topic". Only these slashes change: the
    slashes inside the name are kept, and the name is not otherwise checked, so an empty
    name, or one made only of slashes, becomes "/".

    Args:
        name (str): The topic name to normalize.

    Returns:
        (str): The topic name with a single leading `/` and no trailing `/`.
    """
    name = name.strip("/")
    if not name.startswith("/"):
        return "/" + name
    return name


def sanitize_sequence_name(name: str):
    """
    Normalizes a sequence name by removing every leading and trailing slash.

    For example, "/seq_1/" becomes "seq_1". Only these slashes change: the slashes inside
    the name are kept, and the name is not otherwise checked, so a name made only of
    slashes becomes an empty string.

    Args:
        name (str): The sequence name to normalize.

    Returns:
        (str): The sequence name without leading or trailing `/`.
    """
    name = name.strip("/")
    if name.startswith("/"):
        return name[1:]
    return name


def pack_topic_resource_name(sequence_name: str, topic_name: str) -> str:
    """
    Constructs the full resource path for a topic.

    Args:
        sequence_name (str): The parent sequence name.
        topic_name (str): The topic name.

    Returns:
        str: A combined path string (e.g., "seq_1/topic_name").
    """
    rbase = PurePosixPath(sequence_name)
    if rbase.is_absolute():
        rbase = rbase.relative_to("/")  # strip leading '/'
    sub = PurePosixPath(topic_name)
    if sub.is_absolute():
        sub = sub.relative_to("/")  # strip leading '/'
    return str(rbase / sub)


def unpack_topic_full_path(topic_path: str) -> Optional[tuple[str, str]]:
    """
    Splits a full resource path back into sequence and topic names.

    Args:
        topic_path (str): The full path (e.g., "seq_1/sensor_A").

    Returns:
        Optional[tuple[str, str]]: A tuple (sequence_name, topic_name), or None if invalid.
    """
    # topic may come as '/sequence_name/the/topic/name' or as 'sequence_name/the/topic/name'
    tick_parts = topic_path.strip("/").split("/")
    if not tick_parts or len(tick_parts) < 2:
        return None
    sname = tick_parts[0]
    tname = sanitize_topic_name("/".join(tick_parts[1:]))
    return sname, tname
