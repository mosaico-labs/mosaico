from mosaicolabs.proto.v1 import core_pb2 as _core_pb2
from mosaicolabs.proto.v1 import time_pb2 as _time_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from typing import ClassVar as _ClassVar, Iterable as _Iterable, Mapping as _Mapping, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class BatchItemError(_message.Message):
    __slots__ = ["code", "message"]
    class Code(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = []
    CODE_FIELD_NUMBER: _ClassVar[int]
    CODE_INVALID_ARGUMENT: BatchItemError.Code
    CODE_NOT_FOUND: BatchItemError.Code
    CODE_UNAUTHORIZED: BatchItemError.Code
    CODE_UNSPECIFIED: BatchItemError.Code
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    code: BatchItemError.Code
    message: str
    def __init__(self, code: _Optional[_Union[BatchItemError.Code, str]] = ..., message: _Optional[str] = ...) -> None: ...

class NotificationItem(_message.Message):
    __slots__ = ["created_datetime", "msg", "name", "notification_type"]
    CREATED_DATETIME_FIELD_NUMBER: _ClassVar[int]
    MSG_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    NOTIFICATION_TYPE_FIELD_NUMBER: _ClassVar[int]
    created_datetime: str
    msg: str
    name: str
    notification_type: str
    def __init__(self, name: _Optional[str] = ..., notification_type: _Optional[str] = ..., msg: _Optional[str] = ..., created_datetime: _Optional[str] = ...) -> None: ...

class NotificationList(_message.Message):
    __slots__ = ["notifications"]
    NOTIFICATIONS_FIELD_NUMBER: _ClassVar[int]
    notifications: _containers.RepeatedCompositeFieldContainer[NotificationItem]
    def __init__(self, notifications: _Optional[_Iterable[_Union[NotificationItem, _Mapping]]] = ...) -> None: ...

class Query(_message.Message):
    __slots__ = ["items"]
    ITEMS_FIELD_NUMBER: _ClassVar[int]
    items: _containers.RepeatedCompositeFieldContainer[QueryItem]
    def __init__(self, items: _Optional[_Iterable[_Union[QueryItem, _Mapping]]] = ...) -> None: ...

class QueryItem(_message.Message):
    __slots__ = ["sequence", "topics"]
    SEQUENCE_FIELD_NUMBER: _ClassVar[int]
    TOPICS_FIELD_NUMBER: _ClassVar[int]
    sequence: str
    topics: _containers.RepeatedCompositeFieldContainer[QueryItemTopic]
    def __init__(self, sequence: _Optional[str] = ..., topics: _Optional[_Iterable[_Union[QueryItemTopic, _Mapping]]] = ...) -> None: ...

class QueryItemTopic(_message.Message):
    __slots__ = ["locator", "ontology_tag"]
    LOCATOR_FIELD_NUMBER: _ClassVar[int]
    ONTOLOGY_TAG_FIELD_NUMBER: _ClassVar[int]
    locator: str
    ontology_tag: str
    def __init__(self, locator: _Optional[str] = ..., ontology_tag: _Optional[str] = ...) -> None: ...

class ResourceUuid(_message.Message):
    __slots__ = ["uuid"]
    UUID_FIELD_NUMBER: _ClassVar[int]
    uuid: str
    def __init__(self, uuid: _Optional[str] = ...) -> None: ...

class SemVerItem(_message.Message):
    __slots__ = ["major", "minor", "patch", "pre"]
    MAJOR_FIELD_NUMBER: _ClassVar[int]
    MINOR_FIELD_NUMBER: _ClassVar[int]
    PATCH_FIELD_NUMBER: _ClassVar[int]
    PRE_FIELD_NUMBER: _ClassVar[int]
    major: int
    minor: int
    patch: int
    pre: str
    def __init__(self, major: _Optional[int] = ..., minor: _Optional[int] = ..., patch: _Optional[int] = ..., pre: _Optional[str] = ...) -> None: ...

class SequenceInfo(_message.Message):
    __slots__ = ["created_at_ns", "sessions"]
    CREATED_AT_NS_FIELD_NUMBER: _ClassVar[int]
    SESSIONS_FIELD_NUMBER: _ClassVar[int]
    created_at_ns: int
    sessions: _containers.RepeatedCompositeFieldContainer[SessionInfo]
    def __init__(self, created_at_ns: _Optional[int] = ..., sessions: _Optional[_Iterable[_Union[SessionInfo, _Mapping]]] = ...) -> None: ...

class SequenceInfoItem(_message.Message):
    __slots__ = ["error", "info", "locator"]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    INFO_FIELD_NUMBER: _ClassVar[int]
    LOCATOR_FIELD_NUMBER: _ClassVar[int]
    error: BatchItemError
    info: SequenceInfo
    locator: str
    def __init__(self, locator: _Optional[str] = ..., info: _Optional[_Union[SequenceInfo, _Mapping]] = ..., error: _Optional[_Union[BatchItemError, _Mapping]] = ...) -> None: ...

class SequenceInfoList(_message.Message):
    __slots__ = ["items"]
    ITEMS_FIELD_NUMBER: _ClassVar[int]
    items: _containers.RepeatedCompositeFieldContainer[SequenceInfoItem]
    def __init__(self, items: _Optional[_Iterable[_Union[SequenceInfoItem, _Mapping]]] = ...) -> None: ...

class ServerConfig(_message.Message):
    __slots__ = ["grpc_max_decode_message_size", "grpc_max_encode_message_size", "grpc_target_encode_message_size"]
    GRPC_MAX_DECODE_MESSAGE_SIZE_FIELD_NUMBER: _ClassVar[int]
    GRPC_MAX_ENCODE_MESSAGE_SIZE_FIELD_NUMBER: _ClassVar[int]
    GRPC_TARGET_ENCODE_MESSAGE_SIZE_FIELD_NUMBER: _ClassVar[int]
    grpc_max_decode_message_size: int
    grpc_max_encode_message_size: int
    grpc_target_encode_message_size: int
    def __init__(self, grpc_max_decode_message_size: _Optional[int] = ..., grpc_max_encode_message_size: _Optional[int] = ..., grpc_target_encode_message_size: _Optional[int] = ...) -> None: ...

class ServerInfo(_message.Message):
    __slots__ = ["config", "semver", "version"]
    CONFIG_FIELD_NUMBER: _ClassVar[int]
    SEMVER_FIELD_NUMBER: _ClassVar[int]
    VERSION_FIELD_NUMBER: _ClassVar[int]
    config: ServerConfig
    semver: SemVerItem
    version: str
    def __init__(self, version: _Optional[str] = ..., semver: _Optional[_Union[SemVerItem, _Mapping]] = ..., config: _Optional[_Union[ServerConfig, _Mapping]] = ...) -> None: ...

class SessionCreate(_message.Message):
    __slots__ = ["locator", "uuid"]
    LOCATOR_FIELD_NUMBER: _ClassVar[int]
    UUID_FIELD_NUMBER: _ClassVar[int]
    locator: str
    uuid: str
    def __init__(self, uuid: _Optional[str] = ..., locator: _Optional[str] = ...) -> None: ...

class SessionFinalize(_message.Message):
    __slots__ = ["discarded"]
    DISCARDED_FIELD_NUMBER: _ClassVar[int]
    discarded: bool
    def __init__(self, discarded: bool = ...) -> None: ...

class SessionInfo(_message.Message):
    __slots__ = ["completed_at_ns", "created_at_ns", "locator", "topics"]
    COMPLETED_AT_NS_FIELD_NUMBER: _ClassVar[int]
    CREATED_AT_NS_FIELD_NUMBER: _ClassVar[int]
    LOCATOR_FIELD_NUMBER: _ClassVar[int]
    TOPICS_FIELD_NUMBER: _ClassVar[int]
    completed_at_ns: int
    created_at_ns: int
    locator: str
    topics: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, locator: _Optional[str] = ..., created_at_ns: _Optional[int] = ..., completed_at_ns: _Optional[int] = ..., topics: _Optional[_Iterable[str]] = ...) -> None: ...

class TopicDataInfo(_message.Message):
    __slots__ = ["chunk_count", "interval", "row_count", "size_bytes"]
    CHUNK_COUNT_FIELD_NUMBER: _ClassVar[int]
    INTERVAL_FIELD_NUMBER: _ClassVar[int]
    ROW_COUNT_FIELD_NUMBER: _ClassVar[int]
    SIZE_BYTES_FIELD_NUMBER: _ClassVar[int]
    chunk_count: int
    interval: _time_pb2.TimestampRange
    row_count: int
    size_bytes: int
    def __init__(self, interval: _Optional[_Union[_time_pb2.TimestampRange, _Mapping]] = ..., row_count: _Optional[int] = ..., size_bytes: _Optional[int] = ..., chunk_count: _Optional[int] = ...) -> None: ...

class TopicFilterClusterize(_message.Message):
    __slots__ = ["id", "ts"]
    ID_FIELD_NUMBER: _ClassVar[int]
    TS_FIELD_NUMBER: _ClassVar[int]
    id: int
    ts: _time_pb2.TimestampRange
    def __init__(self, ts: _Optional[_Union[_time_pb2.TimestampRange, _Mapping]] = ..., id: _Optional[int] = ...) -> None: ...

class TopicInfo(_message.Message):
    __slots__ = ["completed_at_ns", "created_at_ns", "data_info", "ontology_tag", "serialization_format", "session_locator"]
    COMPLETED_AT_NS_FIELD_NUMBER: _ClassVar[int]
    CREATED_AT_NS_FIELD_NUMBER: _ClassVar[int]
    DATA_INFO_FIELD_NUMBER: _ClassVar[int]
    ONTOLOGY_TAG_FIELD_NUMBER: _ClassVar[int]
    SERIALIZATION_FORMAT_FIELD_NUMBER: _ClassVar[int]
    SESSION_LOCATOR_FIELD_NUMBER: _ClassVar[int]
    completed_at_ns: int
    created_at_ns: int
    data_info: TopicDataInfo
    ontology_tag: str
    serialization_format: _core_pb2.Format
    session_locator: str
    def __init__(self, created_at_ns: _Optional[int] = ..., completed_at_ns: _Optional[int] = ..., session_locator: _Optional[str] = ..., ontology_tag: _Optional[str] = ..., serialization_format: _Optional[_Union[_core_pb2.Format, str]] = ..., data_info: _Optional[_Union[TopicDataInfo, _Mapping]] = ...) -> None: ...

class TopicInfoItem(_message.Message):
    __slots__ = ["error", "info", "locator"]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    INFO_FIELD_NUMBER: _ClassVar[int]
    LOCATOR_FIELD_NUMBER: _ClassVar[int]
    error: BatchItemError
    info: TopicInfo
    locator: str
    def __init__(self, locator: _Optional[str] = ..., info: _Optional[_Union[TopicInfo, _Mapping]] = ..., error: _Optional[_Union[BatchItemError, _Mapping]] = ...) -> None: ...

class TopicInfoList(_message.Message):
    __slots__ = ["items"]
    ITEMS_FIELD_NUMBER: _ClassVar[int]
    items: _containers.RepeatedCompositeFieldContainer[TopicInfoItem]
    def __init__(self, items: _Optional[_Iterable[_Union[TopicInfoItem, _Mapping]]] = ...) -> None: ...

class UserMetadataItem(_message.Message):
    __slots__ = ["error", "locator", "user_metadata"]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    LOCATOR_FIELD_NUMBER: _ClassVar[int]
    USER_METADATA_FIELD_NUMBER: _ClassVar[int]
    error: BatchItemError
    locator: str
    user_metadata: bytes
    def __init__(self, locator: _Optional[str] = ..., user_metadata: _Optional[bytes] = ..., error: _Optional[_Union[BatchItemError, _Mapping]] = ...) -> None: ...

class UserMetadataList(_message.Message):
    __slots__ = ["items"]
    ITEMS_FIELD_NUMBER: _ClassVar[int]
    items: _containers.RepeatedCompositeFieldContainer[UserMetadataItem]
    def __init__(self, items: _Optional[_Iterable[_Union[UserMetadataItem, _Mapping]]] = ...) -> None: ...
