"""
Message Envelope Module.

This module defines the `Message` class, which acts as the transport envelope
for all ontology data. It wraps the specific ontology payload (`data`) with
middleware-level metadata (like recording timestamp_ns).
"""

from __future__ import annotations

import operator
import warnings
from collections import defaultdict
from functools import lru_cache
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    FrozenSet,
    Generic,
    Optional,
    Type,
    TypeVar,
    Union,
    overload,
)

import pandas as pd
import pyarrow as pa
from typing_extensions import deprecated

from ...errors import InvalidArgumentError
from ...logging_config import get_logger
from .internal.helpers import _INT64_MAX, _INT64_MIN, _is_int64
from .serializable import Serializable

if TYPE_CHECKING:
    from ...handlers.internal.schema import OntologySpec

logger = get_logger(__name__)

_ENVELOPE_CHECKED: Dict[Type[Serializable], pa.StructType] = {}
_UNCHECKED = object()

T = TypeVar("T", bound=Serializable)
S = TypeVar("S", bound=Serializable)


def _make_schema(*args: pa.StructType) -> pa.Schema:
    return pa.schema([field for struct in args for field in struct])


class Message(Generic[T]):
    """
    The universal transport envelope for Mosaico data.

    The `Message` class wraps a polymorphic [`Serializable`][mosaicolabs.models.core.Serializable]
    payload with its ingestion timestamp (record time).

    A message built by hand holds the ontology object itself. A message read from a
    streamer holds a read-only view of its row in `data`: the view has the fields of
    the ontology class, and [`get_data()`][mosaicolabs.models.core.Message.get_data]
    builds the ontology object.

    Two messages are equal when their `timestamp_ns` and their objects
    (`get_data()`) are equal. Messages cannot be hashed.

    Attributes:
        timestamp_ns: Ingestion timestamp in nanoseconds (record time).
            This represents the time at which the message was received and persisted by
            the recording system (e.g., rosbag, parquet writer, logging pipeline, or database).
        data: The ontology data payload: the object (e.g., an IMU or GPS instance) for a
            message built by hand, a view of the row for a message read from a streamer.

    ### Querying with the **`.Q` Proxy** {: #queryability }
    When constructing a [`QueryOntologyCatalog`][mosaicolabs.query.builders.QueryOntologyCatalog],
    the `Message` attributes are fully queryable.

    | Field Access Path | Queryable Type | Supported Operators |
    | :--- | :--- | :--- |
    | `<Model>.Q.timestamp_ns` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |

    Note: Universal Compatibility
        The `<Model>` placeholder represents any Mosaico ontology class (e.g., `IMU`, `GPS`, `Floating64`)
        or any custom user-defined class that is a subclass of [`Serializable`][mosaicolabs.models.core.Serializable].

    Example:
        ```python
        from mosaicolabs import IMU, Message, MosaicoClient, QueryOntologyCatalog, Vector3d

        # Build a message by hand, to push it with a TopicWriter
        msg = Message(
            timestamp_ns=1770282868000000000,
            data=IMU(
                acceleration=Vector3d(x=0.0, y=0.0, z=9.81),
                angular_velocity=Vector3d(x=0.0, y=0.0, z=0.0),
            ),
        )

        with MosaicoClient.connect("localhost", 6726) as client:
            # Filter IMU data by a specific acquisition second
            qresponse = client.query(
                QueryOntologyCatalog(IMU.Q.timestamp_ns.lt(1770282868))
            )

            # Results are automatically grouped by Sequence for easier data management
            for item in qresponse:
                print(f"Sequence: {item.sequence.name}")
                print(f"Topics: {[topic.name for topic in item.topics]}")
        ```
    """

    __slots__ = ("_spec", "data", "timestamp_ns")

    __msco_pyarrow_struct__ = pa.struct(
        [
            pa.field(
                "timestamp_ns",
                pa.int64(),
                nullable=False,
                metadata={
                    "description": "Ingestion timestamp in nanoseconds (record time)."
                },
            ),
        ]
    )

    timestamp_ns: int
    """
    Ingestion timestamp in nanoseconds (record time).

    This represents the time at which this message was received and
    persisted by the recording system (e.g., rosbag, parquet writer,
    logging pipeline, or database).

    This timestamp reflects infrastructure timing and may include:

    - transport delay
    - middleware delay
    - serialization/deserialization delay
    - scheduling delay

    It does NOT represent when the sensor measurement occurred.

    Typical usage:

    - latency measurement
    - debugging transport or pipeline delays
    - ordering messages by arrival time

    ### Querying with the **`.Q` Proxy**
    The timestamp_ns field is queryable using the `.Q` proxy.

    | Field Access Path | Queryable Type | Supported Operators |
    | :--- | :--- | :--- |
    | `<Model>.Q.timestamp_ns` | `Numeric` | `.eq()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.in_()`, `.between()`, `.outside()` |

    The `<Model>` placeholder represents any Mosaico ontology class (e.g., `IMU`, `GPS`, `Floating64`)
    or any custom user-defined class that is a subclass of [`Serializable`][mosaicolabs.models.core.Serializable]

    Example:
        ```python
        from mosaicolabs import MosaicoClient, IMU, QueryOntologyCatalog

        with MosaicoClient.connect("localhost", 6726) as client:
            # Filter IMU data by a specific recording second
            qresponse = client.query(
                QueryOntologyCatalog(IMU.Q.timestamp_ns.lt(1770282868))
            )

            # Results are automatically grouped by Sequence for easier data management
            for item in qresponse:
                print(f"Sequence: {item.sequence.name}")
                print(f"Topics: {[topic.name for topic in item.topics]}")
        ```
    """

    data: Any
    """
    The ontology data payload.

    For a message built by hand, the ontology object (e.g., an IMU or GPS instance).
    For a message read from a streamer, a read-only view of the row, with the fields
    of the ontology class: use [`get_data()`][mosaicolabs.models.core.Message.get_data]
    to get the object.
    """

    def __init__(
        self,
        timestamp_ns: int,
        data: Any,
        *,
        _spec: Optional[OntologySpec] = None,
    ) -> None:
        """
        Builds a message from an ontology object.

        Args:
            timestamp_ns (int): Ingestion timestamp in nanoseconds (record time).
            data (Any): The ontology object, an instance of a
                [`Serializable`][mosaicolabs.models.core.Serializable] subclass.
            _spec (Optional[OntologySpec]): Internal: leave it unset. The SDK sets
                it on the messages it reads from a topic, whose `data` is a view of
                the row; such messages skip the checks listed under Raises.

        Raises:
            InvalidArgumentError: If `data` is not an ontology object, or if
                `timestamp_ns` is not an int64.
            ValueError: If a field of the ontology has the name of an envelope
                field (`timestamp_ns`).
        """
        if _spec is None:
            checked = _ENVELOPE_CHECKED.get(type(data), _UNCHECKED)
            if checked is _UNCHECKED and not isinstance(data, Serializable):
                raise InvalidArgumentError(
                    f"message data must be an ontology object, not {type(data).__name__}"
                )
            if (
                type(timestamp_ns) is not int
                or not _INT64_MIN <= timestamp_ns <= _INT64_MAX
            ):
                if not _is_int64(timestamp_ns):
                    raise InvalidArgumentError(
                        f"'timestamp_ns' must be an int64, got {timestamp_ns!r}"
                    )
                timestamp_ns = operator.index(timestamp_ns)
            data_struct = data.__msco_pyarrow_struct__
            if checked is not data_struct:
                Message._check_envelope_collision(data_struct)
                if issubclass(type(data), Serializable):
                    _ENVELOPE_CHECKED[type(data)] = data_struct
        self.timestamp_ns = timestamp_ns
        self.data = data
        self._spec = _spec

    def __repr__(self) -> str:
        """
        Shows the timestamp and the data of the message.

        Returns:
            str: The representation of the message.
        """
        return f"Message(timestamp_ns={self.timestamp_ns}, data={self.data!r})"

    def __eq__(self, other: object) -> bool:
        """
        Compares two messages: equal `timestamp_ns` and equal objects.

        A message read from a streamer builds its object with `get_data()` to
        compare it.

        Args:
            other (object): The object to compare with.

        Returns:
            bool: True if the messages are equal.

        Raises:
            SchemaError: If the row of a message read from a streamer cannot be
                built into an object of its ontology class.
            ValidationError: If a value of such a row is rejected by the
                validators of the ontology class.
        """
        if not isinstance(other, Message):
            return NotImplemented
        return (
            self.timestamp_ns == other.timestamp_ns
            and self.get_data() == other.get_data()
        )

    @overload
    def get_data(self) -> T: ...

    @overload
    @deprecated(
        "Message.get_data(target_type) is deprecated and will be removed in a future release; "
        "use get_data() instead, and isinstance() to check its type",
        category=FutureWarning,
    )
    def get_data(self, target_type: Type[S]) -> Optional[S]: ...

    def get_data(
        self, target_type: Optional[Type[Serializable]] = None
    ) -> Optional[Serializable]:
        """
        Returns the ontology object of the message.

        For a message built by hand it is the object given; for a message read from a
        streamer it is built from the row, as a new object at each call.

        Args:
            target_type (Optional[Type[Serializable]]): Deprecated: passing it
                emits a `FutureWarning`. The expected `Serializable` subclass:
                `None` is returned if the ontology class of the message is neither
                `target_type` nor a subclass of it. Use `get_data()` and
                `isinstance()` instead.

        Returns:
            Optional[Serializable]: The ontology object, or `None` if `target_type`
                is given and does not match.

        Raises:
            SchemaError: If the row cannot be built into an object of the ontology
                class: a required field is null, or an enum field holds an unknown
                value.
            ValidationError: If a value of the row is rejected by the validators
                of the ontology class.

        Example:
            ```python
            from mosaicolabs import Image, MosaicoClient

            with MosaicoClient.connect("localhost", 6726) as client:
                topic = client.topic_handler("example_sequence", "/front/camera/image_raw")
                for message in topic.get_data_streamer():
                    image = message.get_data()
                    if isinstance(image, Image):
                        print(f"Timestamp: {message.timestamp_ns}")
                        print(f"Image size: {image.height}x{image.width}")
            ```
        """
        if target_type is not None:
            warnings.warn(
                "Message.get_data(target_type) is deprecated and will be removed in a future release; "
                "use get_data() instead, and isinstance() to check its type",
                FutureWarning,
                stacklevel=2,
            )
            if not issubclass(self.ontology_type(), target_type):
                return None
        if self._spec is None:
            return self.data
        return self._spec.build(self.data)

    def ontology_type(self) -> Type[Serializable]:
        """
        Returns the class of the ontology object of the message, without building
        it.

        For a message read from a streamer, it is the class the topic is read
        with.

        Returns:
            Type[Serializable]: The ontology class.
        """
        if self._spec is None:
            return type(self.data)
        return self._spec.ontology

    def ontology_tag(self) -> str:
        """
        Returns the ontology tag of the message data.

        Returns:
            str: The ontology tag of the data (e.g., "IMU"), as the
                [`ontology_tag()`][mosaicolabs.models.core.Serializable.ontology_tag]
                of its ontology class returns it. It is not always the class name:
                a subclass inherits the tag of its parent, and a class can set its
                own tag.
        """
        if self._spec is None:
            return getattr(self.data, "__ontology_tag__")
        return self._spec.tag

    def _encode(self) -> Dict[str, Any]:
        encoded = self.get_data()._encode()
        encoded["timestamp_ns"] = self.timestamp_ns
        return encoded

    @classmethod
    def _decode(
        cls,
        tag_or_type: Union[str, Type[Serializable]],
        **msg_data_kwargs: Any,
    ) -> Message:
        data_class = (
            Serializable._get_class_type(tag_or_type)
            if isinstance(tag_or_type, str)
            else tag_or_type
        )
        if data_class is None:
            raise ValueError(
                f"No ontology registered with tag '{tag_or_type}'. "
                f"Available tags: {Serializable._list_registered()}. "
            )
        if not msg_data_kwargs:
            raise ValueError(
                f"Unable to obtain valid fields from kwargs: {msg_data_kwargs}"
            )
        envelope = cls._message_model_fields()
        message_kwargs = {
            key: val for key, val in msg_data_kwargs.items() if key in envelope
        }
        if not message_kwargs:
            raise ValueError("Input kwargs missing required Message fields.")
        data_kwargs = {
            key: val for key, val in msg_data_kwargs.items() if key not in envelope
        }
        return cls(data=data_class._decode(**data_kwargs), **message_kwargs)

    @classmethod
    def _message_model_fields(cls) -> FrozenSet[str]:
        return frozenset(cls.__msco_pyarrow_struct__.names)

    @classmethod
    @lru_cache(maxsize=None)
    def _check_envelope_collision(cls, data_schema: pa.StructType) -> None:
        colliding_fields = set(cls.__msco_pyarrow_struct__.names) & set(
            data_schema.names
        )
        if colliding_fields:
            raise ValueError(
                f"Fields name collision detected between schema names '{data_schema.names}' "
                f"and Message envelope. Colliding fields: {colliding_fields}."
            )

    @classmethod
    def _extract_data_schema(cls, schema: pa.Schema) -> pa.StructType:
        envelope = cls._message_model_fields()
        return pa.struct(field for field in schema if field.name not in envelope)

    @classmethod
    @lru_cache(maxsize=None)
    def _get_schema(
        cls,
        cls_or_schema: Union[Type[Serializable], pa.StructType],
    ) -> pa.Schema:
        data_schema = (
            cls_or_schema
            if isinstance(cls_or_schema, pa.StructType)
            else cls_or_schema.__msco_pyarrow_struct__
        )
        cls._check_envelope_collision(data_schema)
        return _make_schema(cls.__msco_pyarrow_struct__, data_schema)

    @staticmethod
    def _process_value(value: Any) -> Any:
        import numpy as np

        if isinstance(value, (list, tuple, np.ndarray)):
            return [None if pd.isna(v) else v for v in value]
        try:
            return None if pd.isna(value) else value
        except Exception:
            return value

    @staticmethod
    def from_dataframe_row(
        row: pd.Series, topic_name: str, timestamp_column_name: str = "timestamp_ns"
    ) -> Optional[Message]:
        """
        Reconstructs a `Message` object from a flattened DataFrame row.

        In the Mosaico Data Platform, DataFrames represent topics using a nested naming
        convention: `{topic}.{tag}.{field}`. This method performs
        **Smart Reconstruction** by:

        1. **Topic Validation**: Verifying if any columns associated with the `topic_name`
           exist in the row.
        2. **Tag Inference**: Inspecting the column headers to automatically determine
           the original ontology tag (e.g., `"IMU"`).
        3. **Data Extraction**: Stripping prefixes and re-nesting the flat columns
           into their original dictionary structures.
        4. **Type Casting**: Re-instantiating the specific [`Serializable`][mosaicolabs.models.core.Serializable]
           subclass and wrapping it in a `Message` envelope.

        Note: Pending deprecation
            Each call emits a `PendingDeprecationWarning`: the method is not
            officially supported, and a future release may deprecate it.

        Args:
            row (pd.Series): A single row from a Pandas DataFrame, representing a point in time
                across one or more topics.
            topic_name (str): The name of the specific topic to extract from the row.
            timestamp_column_name (str): The name of the column containing the timestamp.

        Returns:
            Optional[Message]: A reconstructed `Message` instance containing the typed ontology data,
                or `None` if the topic is not present or the data is incomplete.

        Raises:
            ValueError: If the ontology tag for the topic could not be inferred from the row's columns.

        Example:
            ```python
            # Obtain a dataframe with DataFrameExtractor
            from mosaicolabs import Image, Message, MosaicoClient
            from mosaicolabs.ml import DataFrameExtractor

            with MosaicoClient.connect("localhost", 6726) as client:
                sequence_handler = client.sequence_handler("example_sequence")
                for df in DataFrameExtractor(sequence_handler).to_pandas_chunks(
                    topics=["/front/imu", "/front/camera/image_raw"]
                ):
                    # e.g. reconstruct the image message from a dataframe row
                    image_msg = Message.from_dataframe_row(
                        row=df.iloc[0], topic_name="/front/camera/image_raw"
                    )
                    if image_msg is not None:
                        image = image_msg.get_data()
                        if isinstance(image, Image):
                            image.to_pillow().show()
            ```
        """
        warnings.warn(
            "This classmethod is still not supported and can be deprecated.",
            category=PendingDeprecationWarning,
            stacklevel=2,
        )
        topic_prefix = f"{topic_name}."
        if not any(str(col).startswith(topic_prefix) for col in row.index):
            return None

        tag = None
        for col in row.index:
            col_str = str(col)
            if col_str.startswith(topic_prefix) and col_str != timestamp_column_name:
                parts = col_str.split(".")
                if len(parts) >= 3:
                    tag = parts[1]
                    break

        if tag is None:
            raise ValueError(
                f"Ontology tag for topic '{topic_name}' could not be inferred."
            )

        prefix = f"{topic_name}.{tag}."
        relevant_data = {
            str(col)[len(prefix) :]: val
            for col, val in row.items()
            if str(col).startswith(prefix)
        }
        if not relevant_data:
            return None

        timestamp = row.get(timestamp_column_name)
        if timestamp is None or pd.isna(timestamp):
            return None

        nested_data: Dict[str, Any] = {timestamp_column_name: int(timestamp)}
        for key, value in relevant_data.items():
            processed_value = Message._process_value(value)
            parts = key.split(".")
            d = nested_data
            for part in parts[:-1]:
                d = d.setdefault(part, {})
            d[parts[-1]] = processed_value

        try:
            return Message._decode(tag_or_type=tag, **nested_data)
        except Exception as e:
            logger.error(f"Failed to reconstruct Message for topic {topic_name}: {e}")
            return None

    def _to_pa_record_batch(self) -> pa.RecordBatch:
        result = defaultdict(list)
        for k, v in self._encode().items():
            result[k].append(v)
        return pa.RecordBatch.from_pydict(
            dict(result),
            schema=self._get_schema(self.ontology_type()),
        )

    @classmethod
    def _from_pa_record_batch(cls, rb: pa.RecordBatch, tag: str) -> Message:
        if len(rb) != 1:
            raise ValueError(
                f"_from_pa_record_batch expects a single-row RecordBatch, got {len(rb)} rows."
            )
        if not tag:
            raise ValueError("Tag must be a valid value.")
        flat = {
            col: rb.column(col)[0].as_py(maps_as_pydicts="strict")
            for col in rb.column_names
        }
        return cls._decode(tag_or_type=tag, **flat)
