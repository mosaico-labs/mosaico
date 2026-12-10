import operator
from dataclasses import is_dataclass
from typing import Any, Optional

from pydantic import BaseModel

from mosaicolabs.errors import InvalidArgumentError


def _fix_empty_dicts(obj):
    """
    Recursively replaces dictionaries where all values are None
    with a single None value.

    Notes:
        Fixes a schema issue with Parquet v2 deserialization:
        Fields defined as `Vector3d = None` may be incorrectly
        deserialized as `Vector3d(x=None, y=None, z=None)`.
        This function cleans up that structure back to `None`.
    """
    if isinstance(obj, dict):
        # Recursively fix all values in the dictionary
        fixed = {k: _fix_empty_dicts(v) for k, v in obj.items()}

        # If all values in the fixed dict are None, return None
        if all(v is None for v in fixed.values()):
            return None
        # Otherwise, return the fixed dictionary
        return fixed
    # If not a dict, return the object unchanged
    return obj


def _encode_to_dict(obj: Any, exclude_none: bool = False) -> Any:
    """
    Recursively converts a Pydantic model, dataclass, or nested structures (lists, tuples)
    into a standard Python dictionary representation.

    Args:
        obj (Any): The input object to encode. Can be a Pydantic model, dataclass, list, tuple, or primitive.
        exclude_none (bool): If True, omit fields with None values from the resulting dictionary.

    Returns:
        Any: A dictionary (for models/dataclasses), a list/tuple (for iterables),
             or the original primitive value if not a supported structure.
    """

    # Handle explicit None values
    if obj is None:
        return None

    # --- Handle Pydantic model instances ---
    # Pydantic models provide a built-in method `.model_dump()` which converts the model
    # (and all nested models) into a plain Python dictionary recursively.
    if isinstance(obj, BaseModel):
        return obj.model_dump(exclude_none=exclude_none)

    # --- Handle dataclass instances ---
    # Convert dataclasses into dictionaries, recursively encoding their attributes.
    # We skip private fields (those starting with '_') and optionally skip None values.
    if is_dataclass(obj) and not isinstance(obj, type):
        return {
            key: _encode_to_dict(value, exclude_none=exclude_none)
            for key, value in obj.__dict__.items()
            if not key.startswith("_") and (value is not None or not exclude_none)
        }

    # --- Handle iterable types (lists and tuples) ---
    # Recursively apply encoding to each element in the collection.
    if isinstance(obj, (list, tuple)):
        # Preserve the original container type (list or tuple)
        return type(obj)(
            _encode_to_dict(item, exclude_none=exclude_none) for item in obj
        )

    # --- Handle dict types ---
    if isinstance(obj, dict):
        # convert all the value of obj to dict in case of nested structure or Pydantic model
        return {
            key: _encode_to_dict(value, exclude_none=exclude_none)
            for key, value in obj.items()
            if (value is not None or not exclude_none)
        }

    # --- Base case: primitive or non-special object ---
    # Return primitive types (int, str, float, datetime, etc.) as-is.
    return obj


_INT64_MIN = -(2**63)


_INT64_MAX = 2**63 - 1


def _is_int64(value: Any) -> bool:
    try:
        return _INT64_MIN <= operator.index(value) <= _INT64_MAX
    except TypeError:
        return False


def _int64_arg(label: str, value: Any) -> int:
    if not _is_int64(value):
        raise InvalidArgumentError(f"'{label}' must be an int64, got {value!r}")
    return operator.index(value)


def _optional_int64(label: str, value: Any) -> Optional[int]:
    if value is None:
        return None
    if not _is_int64(value):
        raise InvalidArgumentError(f"'{label}' must be an int64 or None, got {value!r}")
    return operator.index(value)
