import threading
import time
from collections.abc import Callable, Iterable, Iterator
from typing import Any, Dict, List, Optional, Set, Tuple

import pyarrow as pa
import pyarrow.flight as fl

from mosaicolabs import CompressedImage, ImageFormat, Message

from .proto import flight_pb2, requests_pb2, responses_pb2, time_pb2

Reply = Callable[[bytes], Iterable[bytes]]

LOOKUPS = ("sequence_info", "sequence_metadata", "topic_info", "topic_metadata")

ROWS = pa.schema([pa.field("timestamp_ns", pa.int64(), nullable=False)])


def info_body(max_message_size: int = 64 << 20) -> bytes:
    return responses_pb2.ServerInfo(
        version="0.9.0-fake",
        semver=responses_pb2.SemVerItem(major=0, minor=9, patch=0, pre="fake"),
        config=responses_pb2.ServerConfig(
            grpc_max_decode_message_size=max_message_size,
            grpc_max_encode_message_size=64 << 20,
            grpc_target_encode_message_size=4 << 20,
        ),
    ).SerializeToString()


def query_body(items: List[Tuple[str, List[Tuple[str, str]]]]) -> bytes:
    return responses_pb2.Query(
        items=[
            responses_pb2.QueryItem(
                sequence=sequence,
                topics=[
                    responses_pb2.QueryItemTopic(locator=locator, ontology_tag=tag)
                    for locator, tag in topics
                ],
            )
            for sequence, topics in items
        ]
    ).SerializeToString()


def cluster_body(id: int, start: Optional[int], end: Optional[int]) -> bytes:
    ts = time_pb2.TimestampRange()
    if start is not None:
        ts.start_ns = start
    if end is not None:
        ts.end_ns = end
    return responses_pb2.TopicFilterClusterize(id=id, ts=ts).SerializeToString()


def decode_query(body: bytes) -> Any:
    return requests_pb2.Query.FromString(body).filter


def decode_clusterize(body: bytes) -> Any:
    return requests_pb2.TopicClusterizeParams.FromString(body)


def decode_intersect(body: bytes) -> Any:
    return requests_pb2.TopicFilterIntersect.FromString(body)


class FakeServer(fl.FlightServerBase):
    def __init__(
        self,
        tls: Optional[fl.CertKeyPair] = None,
        max_message_size: int = 64 << 20,
    ) -> None:
        if tls is None:
            super().__init__("grpc://127.0.0.1:0")
        else:
            super().__init__("grpc+tls://127.0.0.1:0", tls_certificates=[tls])
        self.max_message_size = max_message_size
        self.uploads: List[pa.RecordBatch] = []
        self.calls: List[Tuple[str, bytes]] = []
        self.replies: Dict[str, Reply] = {}
        self.writing: Set[str] = set()
        self.missing: Set[str] = set()
        self.sequences: Dict[str, Dict[str, bytes]] = {}
        self.lock = threading.Lock()

    def reply(self, action: str, reply: Reply) -> None:
        with self.lock:
            self.replies[action] = reply

    def bodies(self, action: str) -> List[bytes]:
        with self.lock:
            return [body for name, body in self.calls if name == action]

    def do_put(
        self,
        context: Any,
        descriptor: fl.FlightDescriptor,
        reader: fl.MetadataRecordBatchReader,
        writer: fl.FlightMetadataWriter,
    ) -> None:
        while True:
            try:
                chunk = reader.read_chunk()
            except StopIteration:
                return
            if chunk.data is not None:
                with self.lock:
                    self.uploads.append(chunk.data)

    def get_flight_info(
        self, context: Any, descriptor: fl.FlightDescriptor
    ) -> fl.FlightInfo:
        locator = flight_pb2.GetFlightInfoCmd.FromString(descriptor.command).locator
        metadata = flight_pb2.TopicEndpointAppMetadata(
            locator=locator, time_window=flight_pb2.TopicTimeWindow(row_count=1)
        )
        endpoint = fl.FlightEndpoint(
            locator, [], app_metadata=metadata.SerializeToString()
        )
        return fl.FlightInfo(ROWS, descriptor, [endpoint])

    def do_get(self, context: Any, ticket: fl.Ticket) -> fl.FlightDataStream:
        return fl.GeneratorStream(ROWS, stalled(context))

    def uploaded_timestamps(self) -> List[int]:
        with self.lock:
            return [
                timestamp
                for batch in self.uploads
                for timestamp in batch.column("timestamp_ns").to_pylist()
            ]

    def do_action(self, context: Any, action: fl.Action) -> Iterator[bytes]:
        name = action.type
        body = action.body.to_pybytes()
        if name == "info":
            return iter([info_body(self.max_message_size)])
        with self.lock:
            self.calls.append((name, body))
            reply = self.replies.get(name)
        if reply is None and name in LOOKUPS:
            return iter([self.lookup(name, body)])
        if reply is None:
            raise fl.FlightServerError(f"no reply for '{name}'")
        return iter(list(reply(body)))

    def lookup(self, action: str, body: bytes) -> bytes:
        locators = requests_pb2.ResourceLocators.FromString(body).locators
        with self.lock:
            sequences = {name: dict(topics) for name, topics in self.sequences.items()}
            writing = set(self.writing)
            missing = set(self.missing)
        stored = {
            f"{sequence}{topic}": metadata
            for sequence, topics in sequences.items()
            for topic, metadata in topics.items()
        }
        if action == "sequence_info":
            return responses_pb2.SequenceInfoList(
                items=[
                    responses_pb2.SequenceInfoItem(
                        locator=locator,
                        info=responses_pb2.SequenceInfo(
                            created_at_ns=1,
                            sessions=[
                                responses_pb2.SessionInfo(
                                    locator=f"{locator}:1",
                                    created_at_ns=1,
                                    completed_at_ns=2,
                                    topics=[
                                        f"{locator}{topic}"
                                        for topic in sequences[locator]
                                    ],
                                )
                            ],
                        ),
                    )
                    if locator in sequences
                    else responses_pb2.SequenceInfoItem(
                        locator=locator, error=not_found(locator)
                    )
                    for locator in locators
                ]
            ).SerializeToString()
        if action == "topic_info":
            items = []
            for locator in locators:
                if locator in missing:
                    items.append(
                        responses_pb2.TopicInfoItem(
                            locator=locator, error=not_found(locator)
                        )
                    )
                    continue
                info = responses_pb2.TopicInfo(
                    created_at_ns=1,
                    ontology_tag="IMU",
                    data_info=responses_pb2.TopicDataInfo(row_count=1, chunk_count=1),
                )
                if locator not in writing:
                    info.completed_at_ns = 2
                items.append(responses_pb2.TopicInfoItem(locator=locator, info=info))
            return responses_pb2.TopicInfoList(items=items).SerializeToString()
        if action == "sequence_metadata":
            missing = {locator for locator in locators if locator not in sequences}
        return responses_pb2.UserMetadataList(
            items=[
                responses_pb2.UserMetadataItem(
                    locator=locator, error=not_found(locator)
                )
                if locator in missing
                else responses_pb2.UserMetadataItem(
                    locator=locator,
                    user_metadata=stored.get(locator, b""),
                )
                for locator in locators
            ]
        ).SerializeToString()


def not_found(locator: str) -> Any:
    return responses_pb2.BatchItemError(
        code=responses_pb2.BatchItemError.CODE_NOT_FOUND,
        message=f"{locator} not found",
    )


def stalled(context: Any) -> Iterator[pa.RecordBatch]:
    deadline = time.monotonic() + 10
    while not context.is_cancelled() and time.monotonic() < deadline:
        time.sleep(0.01)
    yield from ()


def hang(seconds: float, then: Iterable[bytes] = ()) -> Reply:
    def reply(body: bytes) -> Iterable[bytes]:
        time.sleep(seconds)
        return list(then)

    return reply


def fixed(*chunks: bytes) -> Reply:
    return lambda body: list(chunks)


def writing_server(max_message_size: int = 64 << 20) -> FakeServer:
    server = FakeServer(max_message_size=max_message_size)
    server.reply("sequence_create", fixed())
    server.reply(
        "session_create",
        fixed(
            responses_pb2.SessionCreate(locator="seq:1", uuid="u").SerializeToString()
        ),
    )
    server.reply(
        "topic_create",
        fixed(responses_pb2.ResourceUuid(uuid="t").SerializeToString()),
    )
    server.reply("topic_notification_create", fixed())
    server.reply("session_finalize", fixed())
    return server


def image_message(timestamp_ns: int, size: int) -> Message:
    return Message(
        timestamp_ns=timestamp_ns,
        data=CompressedImage(data=b"\0" * size, format=ImageFormat.JPEG),
    )


def failing(error: Exception) -> Reply:
    def reply(body: bytes) -> Iterable[bytes]:
        raise error

    return reply
