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
START_NS = 1_000_000_000
STEP_NS = 1_000_000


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
                    timestamp_ns=START_NS + i * STEP_NS,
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

        # clustering_dt_ns below the 1 ms step: each matching sample is its own cluster
        clusters = [
            cluster
            for item in resp or []
            if item.sequence.name == SEQUENCE_NAME
            for topic in item.topics
            if topic.name == TOPIC_NAME
            for cluster in topic.clusterize(clustering_dt_ns=1)
        ]
        expected = [START_NS, START_NS + 2 * STEP_NS]
        assert [c.timerange.start for c in clusters] == expected
        assert [c.timerange.end for c in clusters] == expected
    finally:
        mosaico_client.sequence_delete(SEQUENCE_NAME, recursive=True)


@pytest.mark.parametrize(
    "scenario, values, should_match, matching_samples",
    [
        ("A", [1.0, 2.0, 4.0], True, [0, 1, 2]),
        ("B", [3.0, 4.0, 5.0], True, [1, 2]),
        ("C", [3.0, 3.0, 5.0], True, [2]),
        ("D", [3.0, 3.0, 3.0], False, []),
        ("E", [1.0, 3.0, 3.0], True, [0]),
        ("F", [4.0, 5.0, 6.0], True, [0, 1, 2]),
    ],
    ids=["A", "B", "C", "D", "E", "F"],
)
def test_neq_matches_any_different_sample(
    mosaico_client: MosaicoClient, scenario, values, should_match, matching_samples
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
                    timestamp_ns=START_NS + i * STEP_NS,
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

        # clustering_dt_ns below the 1 ms step: each matching sample is its own cluster
        clusters = [
            cluster
            for item in resp or []
            if item.sequence.name == sequence_name
            for topic in item.topics
            if topic.name == TOPIC_NAME
            for cluster in topic.clusterize(clustering_dt_ns=1)
        ]
        expected = [START_NS + i * STEP_NS for i in matching_samples]
        assert [c.timerange.start for c in clusters] == expected
        assert [c.timerange.end for c in clusters] == expected
    finally:
        mosaico_client.sequence_delete(sequence_name, recursive=True)
