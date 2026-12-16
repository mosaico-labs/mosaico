import pyarrow.flight as fl
import pytest

from mosaicolabs.enum import SerializationFormat
from mosaicolabs.platform.info import (
    TopicEndpoint,
    TopicEndpointError,
    TopicInfo,
)
from mosaicolabs.proto.v1 import core_pb2, flight_pb2, responses_pb2, time_pb2


def _endpoint(app_metadata: flight_pb2.TopicEndpointAppMetadata) -> fl.FlightEndpoint:
    return fl.FlightEndpoint(
        b"ticket", [], app_metadata=app_metadata.SerializeToString()
    )


def test_topic_endpoint_with_data():
    endpoint = TopicEndpoint._from_flight_endpoint(
        _endpoint(
            flight_pb2.TopicEndpointAppMetadata(
                locator="drive_042/sensors/imu",
                time_window=flight_pb2.TopicTimeWindow(
                    interval=time_pb2.TimestampRange(start_ns=10, end_ns=20),
                    row_count=3,
                ),
                ontology_tag="imu",
                serialization_format=core_pb2.Format.FORMAT_RAGGED,
            )
        )
    )

    assert endpoint.sequence_name == "drive_042"
    assert endpoint.topic_name == "/sensors/imu"
    assert endpoint.ticket.ticket == b"ticket"
    assert endpoint.ontology_tag == "imu"
    assert endpoint.serialization_format == SerializationFormat.Ragged
    assert endpoint.row_count == 3
    assert endpoint.timestamp_ns_min == 10
    assert endpoint.timestamp_ns_max == 20
    assert endpoint.has_data


def test_topic_endpoint_without_data():
    endpoint = TopicEndpoint._from_flight_endpoint(
        _endpoint(
            flight_pb2.TopicEndpointAppMetadata(
                locator="drive_042/imu",
                time_window=flight_pb2.TopicTimeWindow(row_count=0),
                ontology_tag="imu",
                serialization_format=core_pb2.Format.FORMAT_DEFAULT,
            )
        )
    )

    assert endpoint.row_count == 0
    assert endpoint.timestamp_ns_min is None
    assert endpoint.timestamp_ns_max is None
    assert not endpoint.has_data


def test_topic_endpoint_without_time_window():
    with pytest.raises(TopicEndpointError):
        TopicEndpoint._from_flight_endpoint(
            _endpoint(flight_pb2.TopicEndpointAppMetadata(locator="drive_042/imu"))
        )


def test_topic_endpoint_without_serialization_format():
    with pytest.raises(TopicEndpointError):
        TopicEndpoint._from_flight_endpoint(
            _endpoint(
                flight_pb2.TopicEndpointAppMetadata(
                    locator="drive_042/imu",
                    time_window=flight_pb2.TopicTimeWindow(row_count=0),
                    ontology_tag="imu",
                )
            )
        )


def test_topic_endpoint_with_invalid_locator():
    with pytest.raises(TopicEndpointError):
        TopicEndpoint._from_flight_endpoint(
            _endpoint(
                flight_pb2.TopicEndpointAppMetadata(
                    locator="drive_042",
                    time_window=flight_pb2.TopicTimeWindow(row_count=0),
                )
            )
        )


def test_topic_info():
    info = TopicInfo._from_proto(
        responses_pb2.TopicInfo(
            created_at_ns=1_000,
            session_locator="drive_042:session",
            ontology_tag="imu",
            serialization_format=core_pb2.Format.FORMAT_DEFAULT,
            data_info=responses_pb2.TopicDataInfo(
                interval=time_pb2.TimestampRange(start_ns=10, end_ns=20),
                row_count=3,
                size_bytes=512,
                chunk_count=1,
            ),
        )
    )

    assert info.created_timestamp == 1_000
    # The topic is still being uploaded.
    assert info.completed_timestamp is None
    assert info.session_locator == "drive_042:session"
    assert info.ontology_tag == "imu"
    assert info.serialization_format == SerializationFormat.Default
    assert info.timestamp_ns_min == 10
    assert info.timestamp_ns_max == 20
    assert info.row_count == 3
    assert info.size_bytes == 512
    assert info.chunk_count == 1


def test_topic_info_without_data_info():
    with pytest.raises(ValueError):
        TopicInfo._from_proto(
            responses_pb2.TopicInfo(
                created_at_ns=1_000,
                serialization_format=core_pb2.Format.FORMAT_DEFAULT,
            )
        )
