from typing import Any, Callable, Dict, List

import pyarrow as pa
import pyarrow.flight as fl
import pytest

from mosaicolabs.comm.resource_info import (
    MAX_BATCH_LOCATORS,
    _sequence_info,
    _sequence_user_metadata,
    _topic_infos,
)
from mosaicolabs.platform.info import ResourceItemError, TopicInfo
from mosaicolabs.proto.v1 import core_pb2, requests_pb2, responses_pb2

NOT_FOUND = responses_pb2.ItemError.CODE_NOT_FOUND


class _FakeClient:
    """
    Answers `do_action` with the message `respond` builds from the requested locators,
    and records the locators of every request.
    """

    def __init__(self, respond: Callable[[List[str]], bytes]):
        self._respond = respond
        self.requests: List[List[str]] = []

    def do_action(self, action: fl.Action) -> List[fl.Result]:
        locators = list(
            requests_pb2.ResourceLocators.FromString(action.body.to_pybytes()).locators
        )
        self.requests.append(locators)
        return [fl.Result(pa.py_buffer(self._respond(locators)))]


def _topic_info(ontology_tag: str = "imu") -> responses_pb2.TopicInfo:
    return responses_pb2.TopicInfo(
        ontology_tag=ontology_tag,
        serialization_format=core_pb2.Format.FORMAT_DEFAULT,
        data_info=responses_pb2.TopicDataInfo(),
    )


def _topic_info_list(locators: List[str]) -> bytes:
    return responses_pb2.TopicInfoList(
        items=[
            responses_pb2.TopicInfoItem(locator=locator, info=_topic_info())
            for locator in locators
        ]
    ).SerializeToString()


def test_batch_items_keep_request_order_and_errors():
    def respond(_: List[str]) -> bytes:
        return responses_pb2.TopicInfoList(
            items=[
                responses_pb2.TopicInfoItem(locator="s/a", info=_topic_info()),
                responses_pb2.TopicInfoItem(
                    locator="s/b",
                    error=responses_pb2.ItemError(code=NOT_FOUND, message="missing"),
                ),
            ]
        ).SerializeToString()

    items = _topic_infos(_FakeClient(respond), ["s/a", "s/b"])

    assert [locator for locator, _ in items] == ["s/a", "s/b"]
    assert isinstance(items[0][1], TopicInfo)
    error = items[1][1]
    assert isinstance(error, ResourceItemError)
    assert error.not_found
    assert error.message == "missing"


def test_undecodable_item_does_not_fail_the_batch():
    def respond(_: List[str]) -> bytes:
        return responses_pb2.TopicInfoList(
            items=[
                responses_pb2.TopicInfoItem(locator="s/a", info=_topic_info()),
                # Unspecified serialization format: the item can't be decoded.
                responses_pb2.TopicInfoItem(
                    locator="s/b",
                    info=responses_pb2.TopicInfo(
                        data_info=responses_pb2.TopicDataInfo()
                    ),
                ),
            ]
        ).SerializeToString()

    items = dict(_topic_infos(_FakeClient(respond), ["s/a", "s/b"]))

    assert isinstance(items["s/a"], TopicInfo)
    assert isinstance(items["s/b"], ResourceItemError)
    assert not items["s/b"].not_found


def test_batch_is_split_and_deduplicated():
    client = _FakeClient(_topic_info_list)
    locators = [f"s/t{i}" for i in range(MAX_BATCH_LOCATORS + 1)]

    items = _topic_infos(client, locators + locators[:10])

    assert [len(request) for request in client.requests] == [MAX_BATCH_LOCATORS, 1]
    assert [locator for locator, _ in items] == locators


def test_no_topics_sends_no_request():
    client = _FakeClient(_topic_info_list)

    assert _topic_infos(client, []) == []
    assert client.requests == []


def test_single_read_raises_item_error():
    def respond(locators: List[str]) -> bytes:
        return responses_pb2.SequenceInfoList(
            items=[
                responses_pb2.SequenceInfoItem(
                    locator=locators[0],
                    error=responses_pb2.ItemError(code=NOT_FOUND, message="missing"),
                )
            ]
        ).SerializeToString()

    with pytest.raises(ResourceItemError) as e:
        _sequence_info(_FakeClient(respond), "s")

    assert e.value.locator == "s"
    assert e.value.not_found


@pytest.mark.parametrize(
    "raw, expected",
    [(b'{"driver": "Ada"}', {"driver": "Ada"}), (b"", {})],
)
def test_user_metadata(raw: bytes, expected: Dict[str, Any]):
    def respond(locators: List[str]) -> bytes:
        return responses_pb2.UserMetadataList(
            items=[
                responses_pb2.UserMetadataItem(locator=locators[0], user_metadata=raw)
            ]
        ).SerializeToString()

    assert _sequence_user_metadata(_FakeClient(respond), "s") == expected


def test_malformed_user_metadata_is_an_item_error():
    def respond(locators: List[str]) -> bytes:
        return responses_pb2.UserMetadataList(
            items=[
                responses_pb2.UserMetadataItem(
                    locator=locators[0], user_metadata=b"{not json"
                )
            ]
        ).SerializeToString()

    with pytest.raises(ResourceItemError):
        _sequence_user_metadata(_FakeClient(respond), "s")
