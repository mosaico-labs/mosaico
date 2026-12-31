import pytest
from rosbags.highlevel import AnyReader
from rosbags.typesys import Stores

from mosaicolabs import Message, Vector3d
from mosaicolabs.bridges.ros.adapters import Vector3Adapter
from mosaicolabs.bridges.ros.sequence_extractor import (
    ROSExtractorConfig,
    ROSSequenceExtractor,
)
from mosaicolabs.bridges.ui import ProgressManager

SEQUENCE_NAME = "sequence"
TOPIC = "/vector"

ROS_DISTROS = [distro for distro in Stores if distro is not Stores.EMPTY]
ROS2_DISTROS = [distro for distro in ROS_DISTROS if distro is not Stores.ROS1_NOETIC]
ROS2_DISTROS_BEFORE_JAZZY = [
    Stores.ROS2_DASHING,
    Stores.ROS2_ELOQUENT,
    Stores.ROS2_FOXY,
    Stores.ROS2_GALACTIC,
    Stores.ROS2_HUMBLE,
    Stores.ROS2_IRON,
]


class _Loader:
    """One accepted topic of a single `Vector3d` message."""

    topics = [TOPIC]
    resolved_topics = [TOPIC]
    rejected_topics = []

    def msg_count(self, topic=None):
        return 1

    def resolve_adapter(self, topic):
        return Vector3Adapter

    def resolve_native_msg_type(self, topic):
        return "geometry_msgs/msg/Vector3"


def _extractor(tmp_path, ros_distro) -> ROSSequenceExtractor:
    return ROSSequenceExtractor(
        ROSExtractorConfig(
            saving_path=tmp_path, sequence_name=SEQUENCE_NAME, ros_distro=ros_distro
        )
    )


@pytest.mark.parametrize("ros_distro", ROS_DISTROS)
def test_process_message_writes_the_message(tmp_path, ros_distro):
    extractor = _extractor(tmp_path, ros_distro)
    loader = _Loader()
    ui = ProgressManager(loader)
    ui.setup()
    bag_path = tmp_path / SEQUENCE_NAME
    message = Message(timestamp_ns=5, data=Vector3d(x=1.0, y=2.0, z=3.0))

    with extractor._open_writer(bag_path) as writer:
        extractor._process_message(writer, loader, TOPIC, message, ui)

    assert not extractor.ignored_topics
    if ros_distro is Stores.ROS1_NOETIC:
        bag_path = bag_path / f"{SEQUENCE_NAME}.bag"
    with AnyReader([bag_path]) as reader:
        [(connection, timestamp_ns, rawdata)] = reader.messages()
        vector = reader.deserialize(rawdata, connection.msgtype)
    assert connection.topic == TOPIC
    assert timestamp_ns == 5
    assert (vector.x, vector.y, vector.z) == (1.0, 2.0, 3.0)


@pytest.mark.parametrize("ros_distro", ROS2_DISTROS)
def test_open_writer_rosbag2_version(tmp_path, ros_distro):
    writer = _extractor(tmp_path, ros_distro)._open_writer(tmp_path / SEQUENCE_NAME)

    assert writer.version == (8 if ros_distro in ROS2_DISTROS_BEFORE_JAZZY else 9)
