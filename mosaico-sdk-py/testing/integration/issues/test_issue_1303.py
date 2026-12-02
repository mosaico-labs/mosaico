"""
Regression test for issue #1303:
`neq` on data fields misses topics whose chunk range contains the value.
"""

import pytest

from mosaicolabs import (
    IMU,
    Message,
    MosaicoClient,
    SessionLevelErrorPolicy,
    Vector3d,
)
from mosaicolabs.query import QueryOntologyCatalog

SEQUENCE_NAME = "test_issue_1303"
TOPIC_NAME = "/imu"


def test_neq_on_chunk_range_containing_value(mosaico_client: MosaicoClient):
    """`neq(1.0)` must find a topic whose only chunk holds 0, 1 and 2"""
    zero = Vector3d(x=0.0, y=0.0, z=0.0)

    with mosaico_client.sequence_create(
        SEQUENCE_NAME, metadata={}, on_error=SessionLevelErrorPolicy.Delete
    ) as writer:
        tw = writer.topic_create(TOPIC_NAME, metadata={}, ontology_type=IMU)
        assert tw is not None

        for i, x in enumerate([0.0, 1.0, 2.0]):
            tw.push(
                message=Message(
                    timestamp_ns=1_000_000_000 + i * 1_000_000,
                    data=IMU(
                        acceleration=Vector3d(x=x, y=0.0, z=0.0),
                        angular_velocity=zero,
                    ),
                )
            )

    try:
        resp = mosaico_client.query(QueryOntologyCatalog(IMU.Q.acceleration.x.neq(1.0)))
        found = [
            (item.sequence.name, topic.name)
            for item in resp or []
            for topic in item.topics
        ]
        # Other IMU topics may be in the database, so only check that ours is there
        assert (SEQUENCE_NAME, TOPIC_NAME) in found
    finally:
        mosaico_client.sequence_delete(SEQUENCE_NAME)


@pytest.mark.parametrize(
    "scenario, values, should_match",
    [
        ("A", [1.0, 2.0, 4.0], True),
        ("B", [3.0, 4.0, 5.0], True),
        ("C", [3.0, 3.0, 5.0], True),
        ("D", [3.0, 3.0, 3.0], False),
        ("E", [1.0, 3.0, 3.0], True),
        ("F", [4.0, 5.0, 6.0], True),
    ],
    ids=["A", "B", "C", "D", "E", "F"],
)
def test_neq_matches_any_different_sample(
    mosaico_client: MosaicoClient, scenario, values, should_match
):
    """`neq(3.0)` must find a topic when at least one sample differs from 3"""
    sequence_name = f"{SEQUENCE_NAME}_{scenario}"
    zero = Vector3d(x=0.0, y=0.0, z=0.0)

    with mosaico_client.sequence_create(
        sequence_name, metadata={}, on_error=SessionLevelErrorPolicy.Delete
    ) as writer:
        tw = writer.topic_create(TOPIC_NAME, metadata={}, ontology_type=IMU)
        assert tw is not None

        for i, x in enumerate(values):
            tw.push(
                message=Message(
                    timestamp_ns=1_000_000_000 + i * 1_000_000,
                    data=IMU(
                        acceleration=Vector3d(x=x, y=0.0, z=0.0),
                        angular_velocity=zero,
                    ),
                )
            )

    try:
        resp = mosaico_client.query(QueryOntologyCatalog(IMU.Q.acceleration.x.neq(3.0)))
        found = [
            (item.sequence.name, topic.name)
            for item in resp or []
            for topic in item.topics
        ]
        # Other IMU topics may be in the database, so only check whether ours is there
        assert ((sequence_name, TOPIC_NAME) in found) == should_match
    finally:
        mosaico_client.sequence_delete(sequence_name)
