"""
Helpers for tests that write to a topic through a mocked Flight stream.
"""

from unittest.mock import MagicMock

from mosaicolabs.enum import TopicLevelErrorPolicy
from mosaicolabs.handlers.config import TopicWriterConfig
from mosaicolabs.handlers.internal.topic_write_state import _TopicWriteState
from mosaicolabs.handlers.topic_writer import TopicWriter
from mosaicolabs.models.core import Message
from mosaicolabs.models.data import String

SMALL_TEXT = "a"
OVERSIZED_TEXT = "b" * 2048


def string_message(timestamp_ns: int, text: str) -> Message:
    return Message(timestamp_ns=timestamp_ns, data=String(data=text))


def string_topic_writer(
    stream: MagicMock, on_error: TopicLevelErrorPolicy
) -> TopicWriter:
    """A `String` topic writer whose size limit rejects `OVERSIZED_TEXT`."""
    return TopicWriter(
        topic_name="/topic",
        sequence_name="sequence",
        connection=MagicMock(),
        state=_TopicWriteState(
            topic_name="/topic",
            data_schema=String.__msco_pyarrow_struct__,
            writer=stream,
            max_batch_size_bytes=1024,
        ),
        config=TopicWriterConfig(on_error=on_error),
    )


def sent_timestamps(stream: MagicMock) -> list:
    """The `timestamp_ns` of every record sent on the wire, in order."""
    return [
        ts
        for call in stream.write.call_args_list
        for ts in call.args[0].column("timestamp_ns").to_pylist()
    ]
