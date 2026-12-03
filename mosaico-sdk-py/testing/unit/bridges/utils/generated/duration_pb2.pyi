from google.protobuf import duration_pb2 as _duration_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from typing import ClassVar as _ClassVar, Iterable as _Iterable, Mapping as _Mapping, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class Entity(_message.Message):
    __slots__ = ["lifetime"]
    LIFETIME_FIELD_NUMBER: _ClassVar[int]
    lifetime: _duration_pb2.Duration
    def __init__(self, lifetime: _Optional[_Union[_duration_pb2.Duration, _Mapping]] = ...) -> None: ...

class Scene(_message.Message):
    __slots__ = ["burst", "entities", "label", "lifetime"]
    BURST_FIELD_NUMBER: _ClassVar[int]
    ENTITIES_FIELD_NUMBER: _ClassVar[int]
    LABEL_FIELD_NUMBER: _ClassVar[int]
    LIFETIME_FIELD_NUMBER: _ClassVar[int]
    burst: _duration_pb2.Duration
    entities: _containers.RepeatedCompositeFieldContainer[Entity]
    label: str
    lifetime: _duration_pb2.Duration
    def __init__(self, lifetime: _Optional[_Union[_duration_pb2.Duration, _Mapping]] = ..., entities: _Optional[_Iterable[_Union[Entity, _Mapping]]] = ..., burst: _Optional[_Union[_duration_pb2.Duration, _Mapping]] = ..., label: _Optional[str] = ...) -> None: ...
