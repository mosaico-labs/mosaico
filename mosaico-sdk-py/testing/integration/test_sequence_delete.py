import pytest
from pyarrow import ArrowInvalid

from mosaicolabs.comm import MosaicoClient
from mosaicolabs.handlers import SequenceUpdater, SequenceWriter
from mosaicolabs.models.core import Message
from mosaicolabs.models.data import Vector3d
from mosaicolabs.models.sensors import IMU


def _write_topic(writer: SequenceWriter | SequenceUpdater, topic_name: str):
    """Creates a topic in the writer's session and pushes one message to it"""
    topic_writer = writer.topic_create(topic_name, {}, IMU)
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


def test_sequence_delete_not_recursive_fails_with_finalized_session(
    mosaico_client: MosaicoClient,
):
    """With `recursive=False`, a sequence with a finalized session is not deleted and
    keeps its data"""
    sequence_name = "test_sequence_delete_not_recursive_fails_with_finalized_session"
    with mosaico_client.sequence_create(sequence_name, {}) as writer:
        _write_topic(writer, "/imu")

    with pytest.raises(ArrowInvalid, match="is not empty"):
        mosaico_client.sequence_delete(sequence_name, recursive=False)

    shandler = mosaico_client.sequence_handler(sequence_name)
    assert shandler is not None
    assert shandler.topics == ["/imu"]

    # Deleting the last topic removes its session, then the sequence can be deleted
    mosaico_client.topic_delete(sequence_name, "/imu")
    mosaico_client.sequence_delete(sequence_name, recursive=False)
    assert not mosaico_client.sequence_exists(sequence_name)


def test_sequence_delete_not_recursive_fails_with_open_session(
    mosaico_client: MosaicoClient,
):
    """With `recursive=False`, an open session blocks the delete, even if it has no
    topics"""
    sequence_name = "test_sequence_delete_not_recursive_fails_with_open_session"
    with mosaico_client.sequence_create(sequence_name, {}) as writer:
        _write_topic(writer, "/imu")
    mosaico_client.topic_delete(sequence_name, "/imu")

    # Leave an update session open, as an abandoned upload would
    mosaico_client.sequence_update(sequence_name).__enter__()

    with pytest.raises(ArrowInvalid, match="is not empty"):
        mosaico_client.sequence_delete(sequence_name, recursive=False)
    assert mosaico_client.sequence_exists(sequence_name)

    # Cleanup: only the recursive delete can abort the open session
    mosaico_client.sequence_delete(sequence_name)


def test_sequence_delete_recursive(mosaico_client: MosaicoClient):
    """By default, the open sessions are aborted and the topics of the finalized ones are
    deleted before deleting the sequence"""
    sequence_name = "test_sequence_delete_recursive"
    with mosaico_client.sequence_create(sequence_name, {}) as writer:
        _write_topic(writer, "/imu")
    with mosaico_client.sequence_update(sequence_name) as updater:
        _write_topic(updater, "/gps")

    # Two updates left open, as abandoned uploads would: one with a topic, one without
    updater = mosaico_client.sequence_update(sequence_name)
    updater.__enter__()
    assert updater.topic_create("/camera", {}, IMU) is not None
    mosaico_client.sequence_update(sequence_name).__enter__()

    mosaico_client.sequence_delete(sequence_name)
    assert not mosaico_client.sequence_exists(sequence_name)
