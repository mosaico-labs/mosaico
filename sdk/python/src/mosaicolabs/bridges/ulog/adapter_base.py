"""
Adapter contract and reserved metadata of the ULog bridge.
"""

from abc import abstractmethod
from typing import Any, ClassVar, Dict, Type, TypeVar

import pyarrow as pa

from mosaicolabs.models.core import Message, Serializable

from ..base_schema_metadata import BaseSchemaMetadata
from ..bridge_adapter_base import BridgeAdapterBase


class ULogSchemaMetadata(BaseSchemaMetadata):
    """
    Mosaico's reserved ``_ulog_`` topic-metadata namespace.

    It keeps what is needed to write the topic back as ULog: the format name, its
    instance, the original `F` definition (padding included) and the definitions of the
    nested formats. Bridge-internal fields (e.g. `source_file`, dropped-row counts) are
    added via `update`.
    """

    KEY: ClassVar[str] = "_ulog_"

    REQUIRED_KEYS: ClassVar[Dict[str, Type]] = {
        "message_name": str,  # ULog format name, e.g. "sensor_accel"
        "multi_id": int,  # instance of the format (0, 1, ...)
        "format_def": str,  # original `F` definition, padding included
        "nested_formats": dict,  # {format name: definition} of the nested formats
    }


class ULogSequenceMetadata(BaseSchemaMetadata):
    """
    Mosaico's reserved ``_ulog_`` sequence-metadata namespace.

    It holds the file-level content of the `.ulg` file (see
    `ULogLoader.sequence_metadata`): the start time of the header, the info and
    info-multiple records with their types, the initial and default parameters, the
    ingestion stats and, when the log carries a GPS time, the offset between its
    boot-relative timestamps and UTC.
    """

    KEY: ClassVar[str] = "_ulog_"


OntologyT = TypeVar("OntologyT", bound=Serializable)


class ULogAdapterBase(BridgeAdapterBase[OntologyT, dict]):
    """
    Abstract base class for converting ULog topics to Mosaico ontology types.

    ULog is columnar, so an adapter translates many rows at once: `translate_batch`
    receives a `RecordBatch` with the `timestamp_ns` column plus the raw ULog schema of
    the topic, and returns a `RecordBatch` with the Mosaico topic schema of
    `__mosaico_ontology_type__`. `to_native_batch` is the way back, for the extraction.
    """

    __mosaico_ontology_type__: Type[OntologyT]

    @classmethod
    @abstractmethod
    def translate_batch(cls, batch: pa.RecordBatch, **kwargs: Any) -> pa.RecordBatch:
        """Translates a batch of rows of the topic into the ontology schema."""

    @classmethod
    @abstractmethod
    def to_native_batch(cls, batch: pa.RecordBatch, **kwargs: Any) -> pa.RecordBatch:
        """Converts a batch of rows of the ontology back into the raw ULog schema."""

    # Required by BridgeAdapterBase: ULog rows are translated in batches
    @classmethod
    def translate(cls, msg, **kwargs) -> Message:
        """
        Translates a native message instance into a Mosaico Message.

        Not supported by ULog adapters, which translate the rows of a topic in batches with
        [`translate_batch`][mosaicolabs.bridges.ulog.adapter_base.ULogAdapterBase.translate_batch]:
        this method always raises.

        Args:
            msg (Any): Not used.
            **kwargs (Any): Not used.

        Raises:
            NotImplementedError: Always.
        """
        raise NotImplementedError(
            f"{cls.__name__}: ULog rows are translated with `translate_batch`."
        )

    # Required by BridgeAdapterBase: ULog rows are converted back in batches
    @classmethod
    def to_native(cls, mosaico_data, **kwargs) -> dict:
        """
        Converts a Mosaico message or ontology object into the adapter's native message
        type.

        Not supported by ULog adapters, which convert the rows of a topic back in batches
        with
        [`to_native_batch`][mosaicolabs.bridges.ulog.adapter_base.ULogAdapterBase.to_native_batch]:
        this method always raises.

        Args:
            mosaico_data (Any): Not used.
            **kwargs (Any): Not used.

        Raises:
            NotImplementedError: Always.
        """
        raise NotImplementedError(
            f"{cls.__name__}: ULog rows are converted back with `to_native_batch`."
        )

    @classmethod
    def ontology_data_type(cls) -> Type[OntologyT]:
        """Returns the Ontology class type associated with this adapter."""
        return cls.__mosaico_ontology_type__
