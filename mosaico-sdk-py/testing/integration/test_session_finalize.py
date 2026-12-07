import logging

import pytest

from mosaicolabs.comm import MosaicoClient
from mosaicolabs.enum import SequenceStatus, SessionStatus
from mosaicolabs.models.core import Message
from mosaicolabs.models.data import Vector3d
from mosaicolabs.models.sensors import IMU


def _discard_warnings(caplog: pytest.LogCaptureFixture):
    """Messages of the warnings logged when the server discards a session"""
    return [
        record.message
        for record in caplog.records
        if record.levelno == logging.WARNING
        and "the server discarded it instead of finalizing it" in record.message
    ]


def test_sequence_create_without_topics_is_discarded(
    mosaico_client: MosaicoClient, caplog: pytest.LogCaptureFixture
):
    """A writer closed without topics raises nothing: the server discards its empty
    session and the writer warns that the sequence is left empty"""
    sequence_name = "test_sequence_create_without_topics_is_discarded"
    with caplog.at_level(logging.WARNING, logger="mosaicolabs"):
        with mosaico_client.sequence_create(sequence_name, {}) as writer:
            pass
    assert writer.status == SequenceStatus.Discarded

    warnings = _discard_warnings(caplog)
    assert len(warnings) == 1
    assert f"The sequence '{sequence_name}' is left empty." in warnings[0]

    shandler = mosaico_client.sequence_handler(sequence_name)
    assert shandler is not None
    assert shandler.sessions == []

    # With no sessions left, the sequence can be deleted without emptying it first
    mosaico_client.sequence_delete(sequence_name, only_if_empty=True)


def test_sequence_update_without_topics_is_discarded(
    mosaico_client: MosaicoClient, caplog: pytest.LogCaptureFixture
):
    """An update closed without topics succeeds, warns that its session was discarded
    and leaves the sequence unchanged"""
    sequence_name = "test_sequence_update_without_topics_is_discarded"
    with mosaico_client.sequence_create(sequence_name, {}) as writer:
        topic_writer = writer.topic_create("/imu", {}, IMU)
        assert topic_writer is not None
        topic_writer.push(
            Message(
                timestamp_ns=0,
                data=IMU(
                    acceleration=Vector3d(x=0, y=0, z=0),
                    angular_velocity=Vector3d(x=0, y=0, z=0),
                ),
            )
        )

    # Exiting the block raises nothing
    with caplog.at_level(logging.WARNING, logger="mosaicolabs"):
        with mosaico_client.sequence_update(sequence_name) as updater:
            pass
    assert updater.session_status == SessionStatus.Discarded

    warnings = _discard_warnings(caplog)
    assert len(warnings) == 1
    assert "is left empty" not in warnings[0]

    shandler = mosaico_client.sequence_handler(sequence_name)
    assert shandler is not None
    assert shandler.reload() is True
    assert len(shandler.sessions) == 1
    assert shandler.topics == ["/imu"]

    mosaico_client.sequence_delete(sequence_name)
