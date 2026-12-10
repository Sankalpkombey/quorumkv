from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class Status(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    STATUS_UNSPECIFIED: _ClassVar[Status]
    OK: _ClassVar[Status]
    NOT_FOUND: _ClassVar[Status]
    NOT_LEADER: _ClassVar[Status]
    WRONG_GROUP: _ClassVar[Status]
    CAS_FAILED: _ClassVar[Status]
STATUS_UNSPECIFIED: Status
OK: Status
NOT_FOUND: Status
NOT_LEADER: Status
WRONG_GROUP: Status
CAS_FAILED: Status

class WriteHeader(_message.Message):
    __slots__ = ("client_id", "seq")
    CLIENT_ID_FIELD_NUMBER: _ClassVar[int]
    SEQ_FIELD_NUMBER: _ClassVar[int]
    client_id: str
    seq: int
    def __init__(self, client_id: _Optional[str] = ..., seq: _Optional[int] = ...) -> None: ...

class PutRequest(_message.Message):
    __slots__ = ("header", "key", "value")
    HEADER_FIELD_NUMBER: _ClassVar[int]
    KEY_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    header: WriteHeader
    key: str
    value: str
    def __init__(self, header: _Optional[_Union[WriteHeader, _Mapping]] = ..., key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...

class PutResponse(_message.Message):
    __slots__ = ("status", "leader_hint")
    STATUS_FIELD_NUMBER: _ClassVar[int]
    LEADER_HINT_FIELD_NUMBER: _ClassVar[int]
    status: Status
    leader_hint: str
    def __init__(self, status: _Optional[_Union[Status, str]] = ..., leader_hint: _Optional[str] = ...) -> None: ...

class GetRequest(_message.Message):
    __slots__ = ("key",)
    KEY_FIELD_NUMBER: _ClassVar[int]
    key: str
    def __init__(self, key: _Optional[str] = ...) -> None: ...

class GetResponse(_message.Message):
    __slots__ = ("status", "value", "leader_hint")
    STATUS_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    LEADER_HINT_FIELD_NUMBER: _ClassVar[int]
    status: Status
    value: str
    leader_hint: str
    def __init__(self, status: _Optional[_Union[Status, str]] = ..., value: _Optional[str] = ..., leader_hint: _Optional[str] = ...) -> None: ...

class DeleteRequest(_message.Message):
    __slots__ = ("header", "key")
    HEADER_FIELD_NUMBER: _ClassVar[int]
    KEY_FIELD_NUMBER: _ClassVar[int]
    header: WriteHeader
    key: str
    def __init__(self, header: _Optional[_Union[WriteHeader, _Mapping]] = ..., key: _Optional[str] = ...) -> None: ...

class DeleteResponse(_message.Message):
    __slots__ = ("status", "leader_hint")
    STATUS_FIELD_NUMBER: _ClassVar[int]
    LEADER_HINT_FIELD_NUMBER: _ClassVar[int]
    status: Status
    leader_hint: str
    def __init__(self, status: _Optional[_Union[Status, str]] = ..., leader_hint: _Optional[str] = ...) -> None: ...

class CompareAndSetRequest(_message.Message):
    __slots__ = ("header", "key", "expected", "expect_absent", "new_value")
    HEADER_FIELD_NUMBER: _ClassVar[int]
    KEY_FIELD_NUMBER: _ClassVar[int]
    EXPECTED_FIELD_NUMBER: _ClassVar[int]
    EXPECT_ABSENT_FIELD_NUMBER: _ClassVar[int]
    NEW_VALUE_FIELD_NUMBER: _ClassVar[int]
    header: WriteHeader
    key: str
    expected: str
    expect_absent: bool
    new_value: str
    def __init__(self, header: _Optional[_Union[WriteHeader, _Mapping]] = ..., key: _Optional[str] = ..., expected: _Optional[str] = ..., expect_absent: _Optional[bool] = ..., new_value: _Optional[str] = ...) -> None: ...

class CompareAndSetResponse(_message.Message):
    __slots__ = ("status", "leader_hint")
    STATUS_FIELD_NUMBER: _ClassVar[int]
    LEADER_HINT_FIELD_NUMBER: _ClassVar[int]
    status: Status
    leader_hint: str
    def __init__(self, status: _Optional[_Union[Status, str]] = ..., leader_hint: _Optional[str] = ...) -> None: ...
