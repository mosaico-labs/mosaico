import json
from typing import Any, ClassVar, Dict, Optional

from mcap.decoder import DecoderFactory
from mcap.records import Schema

from ..decoder_base import MCAPMsgDecoderBase
from ..registry import register_decoder


class JsonDecoderFactory(DecoderFactory):
    """Decodes `json`-message-encoded MCAP records.

    Keys purely off `message_encoding`, matching `channel.message_encoding` (NOT
    `schema.encoding`, which is `"jsonschema"` for this same channel kind). Passes the raw
    bytes through unchanged; `MCAPJsonschemaMsgDecoder._to_dict` does the actual `json.loads`.
    """

    def decoder_for(self, message_encoding: str, schema: Optional[Schema]):
        """If the message encoding can be decoded by this decoder factory, returns a
        callable to decode message bytes.

        Only the `json` message encoding is handled, whatever the schema. The callable
        returns the message bytes unchanged:
        [`MCAPJsonschemaMsgDecoder`][mosaicolabs.bridges.mcap.decoders.MCAPJsonschemaMsgDecoder]
        parses the JSON afterwards.

        Args:
            message_encoding (str): The message encoding of the channel.
            schema (Optional[Schema]): The schema of the channel. Not used.

        Returns:
            (Optional[Callable[[bytes], bytes]]): A callable that returns the message
                bytes as they are if `message_encoding` is `"json"`, otherwise `None`.
        """
        if message_encoding != "json":
            return None
        return lambda data: data


@register_decoder
class MCAPJsonschemaMsgDecoder(MCAPMsgDecoderBase[Dict]):
    """Decodes the messages of the MCAP channels whose message encoding is `json` into
    plain dicts.

    It is registered in the
    [`DecoderRegistry`][mosaicolabs.bridges.mcap.decoders.DecoderRegistry] for the `json`
    encoding. Its decoder factory passes the message bytes through unchanged, and each
    message is then parsed with `json.loads`. No field is post-processed: the values keep
    the types they have in the JSON document.
    """

    SUPPORTED_CHANNEL_ENCODING: ClassVar[str] = "json"

    @staticmethod
    def decoder_factory() -> DecoderFactory:
        """The `mcap.decoder.DecoderFactory` to register on the shared reader.

        Returns:
            DecoderFactory: A new
                [`JsonDecoderFactory`][mosaicolabs.bridges.mcap.decoders.jsonschema.jsonschema_decoder.JsonDecoderFactory],
                which passes the bytes of the `json` messages through unchanged.
        """
        return JsonDecoderFactory()

    # def register_schema(self, schema: Schema) -> None:
    #     """Computes the per-field postprocessors this schema needs for PyArrow compliance."""

    def _to_dict(self, msg_data: Any) -> Dict[str, Any]:

        # Check decoded message data type is supported
        if not isinstance(msg_data, bytes):
            raise RuntimeError(
                f"{MCAPJsonschemaMsgDecoder.__name__} cannot decode messages that are not {bytes.__name__}.\
                                 Provided message is of type {type(msg_data).__name__}"
            )

        return json.loads(msg_data)
