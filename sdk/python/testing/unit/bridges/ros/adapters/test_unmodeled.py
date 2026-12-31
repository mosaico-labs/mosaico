import numpy as np
import pytest
from rosbags.typesys import get_types_from_msg
from rosbags.typesys.stores import Stores, get_typestore

from mosaicolabs.bridges.protocols.mcap.converters import RosMsgSchemaConverter
from mosaicolabs.bridges.ros.adapters import UnmodeledAdapter
from mosaicolabs.bridges.ros.helpers import _to_dict
from mosaicolabs.models.core.helpers import resolve_ontology_class

CHAR_ARRAYS_MSGTYPE = "test_msgs/msg/CharArrays"
CHAR_ARRAYS_MSGDEF = "char[4] key\nchar[] text\n"


@pytest.mark.parametrize("store", [Stores.ROS1_NOETIC, Stores.LATEST])
@pytest.mark.parametrize("text", [[104, 105], []])
def test_to_ros_char_arrays(store, text):
    typestore = get_typestore(store)
    typestore.register(get_types_from_msg(CHAR_ARRAYS_MSGDEF, CHAR_ARRAYS_MSGTYPE))
    ontology = resolve_ontology_class(
        ontology_tag="test_unmodeled__char_arrays",
        schema=RosMsgSchemaConverter.convert_rosmsg(
            CHAR_ARRAYS_MSGDEF, CHAR_ARRAYS_MSGTYPE
        ),
    )
    adapter = UnmodeledAdapter.get_or_create(ontology, CHAR_ARRAYS_MSGTYPE)
    key = [118, 101, 108, 255]

    ros_msg = adapter.to_ros(ontology(raw_data={"key": key, "text": text}), typestore)

    assert ros_msg.key.dtype == np.uint8
    assert ros_msg.text.dtype == np.uint8

    if store is Stores.ROS1_NOETIC:
        written = typestore.serialize_ros1(ros_msg, CHAR_ARRAYS_MSGTYPE)
        read_back = typestore.deserialize_ros1(written, CHAR_ARRAYS_MSGTYPE)
    else:
        written = typestore.serialize_cdr(ros_msg, CHAR_ARRAYS_MSGTYPE)
        read_back = typestore.deserialize_cdr(written, CHAR_ARRAYS_MSGTYPE)

    assert _to_dict(read_back)[0] == {"key": key, "text": text}
