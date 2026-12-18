from typing import Any, ClassVar, Dict

from google.protobuf.descriptor import Descriptor
from google.protobuf.descriptor_pb2 import FileDescriptorSet
from google.protobuf.descriptor_pool import DescriptorPool
from google.protobuf.json_format import (
    _Printer,  # pyright: ignore[reportAttributeAccessIssue]
)
from google.protobuf.message import Message as ProtobufMsg
from mcap.decoder import DecoderFactory
from mcap.records import Schema
from mcap_protobuf.decoder import DecoderFactory as ProtobufDecoderFactory

from ..decoder_base import MCAPMsgDecoderBase
from ..registry import register_decoder
from .rules_matcher import ProtobufRulesMatcher


# NOTE: temporary solution. `MscoPrinter` subclasses protobuf's private `_Printer`
# (the class behind `MessageToDict`) only to change how it prints `google.protobuf.Any` and the
# wrapper types. A home-made `MessageToDict` will be implemented to replace it.
class MscoPrinter(_Printer):
    """`MessageToDict` printer that keeps `google.protobuf.Any` and the wrapper types (such as
    `google.protobuf.DoubleValue`) in the shape their protobuf schema declares:

    - `Any` keeps its own raw fields instead of being unpacked: `value` stays the packed
      message's original wire bytes, so the packed type (usually not even part of the channel's
      schema) never needs resolving.
    - A wrapper type is printed as `{"value": ...}` instead of its bare scalar."""

    def _AnyMessageToJsonObject(self, message):
        return {"type_url": message.type_url, "value": message.value}

    def _WrapperMessageToJsonObject(self, message):
        """Prints a wrapper type as `{"value": ...}`, wherever it appears, including as the
        channel's own message type, which no field rule of `ProtobufRulesMatcher` can reach.
        """
        field = message.DESCRIPTOR.fields_by_name["value"]
        return {"value": self._FieldToJsonObject(field, message.value)}


@register_decoder
class MCAPProtobufMsgDecoder(MCAPMsgDecoderBase[ProtobufMsg]):
    """Decodes the messages of the MCAP channels whose message encoding is `protobuf` into
    plain dicts.

    It is registered in the
    [`DecoderRegistry`][mosaicolabs.bridges.mcap.decoders.DecoderRegistry] for the
    `protobuf` encoding. Use one instance per channel:
    [`register_schema`][mosaicolabs.bridges.mcap.decoders.MCAPProtobufMsgDecoder.register_schema]
    loads the `FileDescriptorSet` embedded in the channel's schema into the instance's own
    descriptor pool, so that no generated Python class is needed, and replaces the
    postprocessing rules of the instance with those of the schema's fields, found by
    [`ProtobufRulesMatcher`][mosaicolabs.bridges.mcap.decoders.protobuf.rules_matcher.ProtobufRulesMatcher].

    Each message is converted through protobuf's JSON mapping, then fixed by those rules.
    The field names are kept as written in the schema, enum values are given as integers,
    and the fields without presence (repeated fields, maps, and proto3 scalars not marked
    `optional`) are included even when they hold their default value.
    `google.protobuf.Any` fields are kept as their `type_url` and the raw bytes of their
    `value`, without unpacking the packed message. The wrapper types, such as
    `google.protobuf.DoubleValue`, are kept as `{"value": ...}`.
    """

    SUPPORTED_CHANNEL_ENCODING: ClassVar[str] = "protobuf"

    def __init__(self) -> None:
        super().__init__()
        self._descriptor_pool: DescriptorPool = DescriptorPool()
        self._printer: MscoPrinter = MscoPrinter(
            preserving_proto_field_name=True,
            use_integers_for_enums=True,
            always_print_fields_with_no_presence=True,
            unquote_int64_if_possible=True,
        )

    @staticmethod
    def decoder_factory() -> DecoderFactory:
        """The `mcap.decoder.DecoderFactory` to register on the shared reader.

        Returns:
            DecoderFactory: A new protobuf decoder factory from `mcap_protobuf.decoder`,
                which turns the bytes of a message whose channel and schema are both
                `protobuf` into a protobuf message, built from the `FileDescriptorSet` of
                the schema.
        """
        return ProtobufDecoderFactory()

    def _get_schema_descriptor(self, schema_name: str, schema_def: bytes) -> Descriptor:
        """Extracts the schema descriptor from local descriptor pool if exists. Conversely, it
        first register the new schema and then return the descriptor"""
        try:
            descr = self._descriptor_pool.FindMessageTypeByName(schema_name)
        except KeyError:
            for file_proto in FileDescriptorSet.FromString(schema_def).file:
                self._descriptor_pool.Add(file_proto)
            descr = self._descriptor_pool.FindMessageTypeByName(schema_name)

        return descr

    def register_schema(self, schema: Schema) -> None:
        """Registers `schema`'s protobuf `FileDescriptorSet` into the pool so messages of this
        type can be decoded during iteration, then computes the per-field postprocessors this
        schema needs for PyArrow compliance. Skips schemas already registered in the pool."""
        descr = self._get_schema_descriptor(schema.name, schema.data)

        self._field_rule_mapper = ProtobufRulesMatcher.from_descriptor(descr)

    def _to_dict(self, msg_data: Any) -> Dict[str, Any]:

        # Check decoded message data type is supported
        if not isinstance(msg_data, ProtobufMsg):
            raise RuntimeError(
                f"{MCAPProtobufMsgDecoder.__name__} cannot decode messages that are not {ProtobufMsg.__name__}.\
                                 Provided message is of type {type(msg_data).__name__}"
            )

        # NOTE: This conversion is controlled for uint64 and int64 staying between [-2^53, +2^53].
        # whatever is outside this range is not guaranteed to be converted to a Python int but will
        # rather turn into a `string`, breaking the system.
        out = self._printer._MessageToJsonObject(msg_data)

        return out
