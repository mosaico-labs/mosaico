"""
Reads the descriptions and user metadata of sequences and topics.

Wraps the batch actions `sequence_info`, `topic_info`, `sequence_metadata` and
`topic_metadata`. A batch answers one item per requested locator: an item that has no
result is a `ResourceItemError`, raised for single-resource reads and returned for batch
reads, so the caller decides how to report it.
"""

from typing import Any, Dict, List, Tuple, Type, TypeVar, Union

import pyarrow.flight as fl

from ..enum import FlightAction
from ..platform.info import ResourceItemError, SequenceInfo, TopicInfo
from ..proto.v1 import requests_pb2
from .do_action import (
    _do_action,
    _DoActionSequenceInfoList,
    _DoActionTopicInfoList,
    _DoActionUserMetadataList,
)

MAX_BATCH_LOCATORS = 1000
"""The most locators the server accepts in one batch action."""

T = TypeVar("T")


def _batch(
    client: fl.FlightClient,
    action: FlightAction,
    expected_type: Type[Any],
    locators: List[str],
) -> List[Tuple[str, Any]]:
    """
    Runs a batch action over `locators`, split into requests of at most
    `MAX_BATCH_LOCATORS`, and returns one item per distinct locator.

    Raises:
        Exception: If a request fails as a whole, or its response doesn't hold exactly one
            item per requested locator.
    """
    unique_locators = list(dict.fromkeys(locators))
    items: List[Tuple[str, Any]] = []
    for start in range(0, len(unique_locators), MAX_BATCH_LOCATORS):
        requested = unique_locators[start : start + MAX_BATCH_LOCATORS]
        response = _do_action(
            client=client,
            action=action,
            request=requests_pb2.ResourceLocators(locators=requested),
            expected_type=expected_type,
        )
        if response is None:
            raise RuntimeError(f"Action '{action.value}' returned no response")
        returned = [locator for locator, _ in response.items]
        if len(returned) != len(requested):
            raise RuntimeError(
                f"Action '{action.value}' returned an invalid response: the number of "
                f"items ({len(returned)}) differs from the number of requested "
                f"locators ({len(requested)})"
            )
        returned_set = set(returned)
        for locator in requested:
            if locator not in returned_set:
                raise RuntimeError(
                    f"Action '{action.value}' returned an invalid response: "
                    f"'{locator}' is missing"
                )
        items.extend(response.items)
    return items


def _single(items: List[Tuple[str, Union[T, ResourceItemError]]]) -> T:
    """Returns the result of a one-item batch, raising its `ResourceItemError` if any."""
    [(_, value)] = items
    if isinstance(value, ResourceItemError):
        raise value
    return value


def _sequence_info(client: fl.FlightClient, sequence_name: str) -> SequenceInfo:
    """
    Reads the description of a sequence.

    Raises:
        ResourceItemError: If the server has no result for the sequence, e.g. it does not exist.
    """
    return _single(
        _batch(
            client,
            FlightAction.SEQUENCE_INFO,
            _DoActionSequenceInfoList,
            [sequence_name],
        )
    )


def _sequence_user_metadata(
    client: fl.FlightClient, sequence_name: str
) -> Dict[str, Any]:
    """
    Reads the user metadata of a sequence, empty when none was set.

    Raises:
        ResourceItemError: If the server has no result for the sequence, e.g. it does not exist.
    """
    return _single(
        _batch(
            client,
            FlightAction.SEQUENCE_METADATA,
            _DoActionUserMetadataList,
            [sequence_name],
        )
    )


def _topic_info(client: fl.FlightClient, topic_locator: str) -> TopicInfo:
    """
    Reads the description of a topic, given its full locator ('`sequence`/`topic`').

    Raises:
        ResourceItemError: If the server has no result for the topic, e.g. it does not exist.
    """
    return _single(
        _batch(client, FlightAction.TOPIC_INFO, _DoActionTopicInfoList, [topic_locator])
    )


def _topics_info(
    client: fl.FlightClient, topic_locators: List[str]
) -> List[Tuple[str, Union[TopicInfo, ResourceItemError]]]:
    """
    Reads the descriptions of several topics, given their full locators. Duplicates are
    read once.

    Returns:
        List[Tuple[str, Union[TopicInfo, ResourceItemError]]]: One item per distinct
            locator, with its description or the reason it has none.
    """
    if not topic_locators:
        return []
    return _batch(
        client, FlightAction.TOPIC_INFO, _DoActionTopicInfoList, topic_locators
    )


def _topic_user_metadata(client: fl.FlightClient, topic_locator: str) -> Dict[str, Any]:
    """
    Reads the user metadata of a topic, empty when none was set.

    Raises:
        ResourceItemError: If the server has no result for the topic, e.g. it does not exist.
    """
    return _single(
        _batch(
            client,
            FlightAction.TOPIC_METADATA,
            _DoActionUserMetadataList,
            [topic_locator],
        )
    )
