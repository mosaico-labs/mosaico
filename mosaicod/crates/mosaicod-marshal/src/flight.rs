use mosaicod_core::types;
use mosaicod_proto::v1::flight as proto_flight;
use prost::Message;

use super::Error;

// ////////////////////////////////////////////////////////////////////////////
// GET FLIGHT INFO CMD
// ////////////////////////////////////////////////////////////////////////////

/// Convert a raw flight command into a [`types::flight::GetFlightInfoCmd`].
pub fn get_flight_info_cmd(v: &[u8]) -> Result<types::flight::GetFlightInfoCmd, super::Error> {
    let cmd = proto_flight::GetFlightInfoCmd::decode(v)
        .map_err(|e| super::Error::DeserializationError(e.to_string()))?;

    let ts_range = cmd
        .timestamp_range
        .map(super::timestamp_range_from_proto)
        .filter(|r| !r.is_unbounded());

    Ok(types::flight::GetFlightInfoCmd {
        locator: cmd.locator,
        timestamp_range: ts_range,
    })
}

// ////////////////////////////////////////////////////////////////////////////
// GET SCHEMA CMD
// ////////////////////////////////////////////////////////////////////////////

/// Convert a raw flight command into a [`types::flight::GetSchemaCmd`].
pub fn get_schema_cmd(v: &[u8]) -> Result<types::flight::GetSchemaCmd, super::Error> {
    let cmd = proto_flight::GetSchemaCmd::decode(v)
        .map_err(|e| super::Error::DeserializationError(e.to_string()))?;

    Ok(types::flight::GetSchemaCmd {
        locator: cmd.locator,
    })
}

// ////////////////////////////////////////////////////////////////////////////
// DO PUT
// ////////////////////////////////////////////////////////////////////////////

pub fn do_put_cmd(v: &[u8]) -> Result<types::flight::DoPutCmd, super::Error> {
    let cmd = proto_flight::DoPutCmd::decode(v)
        .map_err(|e| super::Error::DeserializationError(e.to_string()))?;

    Ok(types::flight::DoPutCmd {
        locator: cmd.locator,
        key: cmd.topic_uuid,
    })
}

// ////////////////////////////////////////////////////////////////////////////
// LIST FLIGHTS
// ////////////////////////////////////////////////////////////////////////////

/// Convert a raw `Criteria.expression` into a [`types::flight::ListFlightsCmd`].
pub fn list_flights_cmd(v: &[u8]) -> Result<types::flight::ListFlightsCmd, Error> {
    use proto_flight::list_flights_cmd::Start;

    let cmd = proto_flight::ListFlightsCmd::decode(v)
        .map_err(|e| Error::DeserializationError(e.to_string()))?;

    let start = match cmd.start {
        Some(Start::OrderBy(order)) => types::ListStart::First(sequence_order_from_proto(order)?),
        Some(Start::Cursor(cursor)) => types::ListStart::After(sequence_cursor_from_proto(cursor)?),
        None => {
            return Err(Error::DeserializationError(
                "either order_by or cursor must be set".to_owned(),
            ));
        }
    };

    Ok(types::flight::ListFlightsCmd {
        start,
        limit: types::ListLimit::from(cmd.limit),
    })
}

fn sequence_order_from_proto(value: i32) -> Result<types::SequenceOrder, Error> {
    match proto_flight::SequenceOrder::try_from(value) {
        Ok(proto_flight::SequenceOrder::CreatedAt) => Ok(types::SequenceOrder::CreatedAt),
        Ok(proto_flight::SequenceOrder::Name) => Ok(types::SequenceOrder::Name),
        Ok(proto_flight::SequenceOrder::Unspecified) | Err(_) => Err(Error::DeserializationError(
            format!("invalid order_by value `{value}`"),
        )),
    }
}

fn sequence_cursor_to_proto(value: &types::SequenceCursor) -> proto_flight::SequenceCursor {
    use proto_flight::sequence_cursor::Key;

    let key = match value {
        types::SequenceCursor::CreatedAt {
            created_at,
            sequence_id,
        } => Key::CreatedAt(proto_flight::SequenceCursorCreatedAt {
            created_at_ns: created_at.as_i64(),
            sequence_id: *sequence_id,
        }),
        types::SequenceCursor::Name(locator) => Key::Name(locator.to_string()),
    };

    proto_flight::SequenceCursor { key: Some(key) }
}

fn sequence_cursor_from_proto(
    value: proto_flight::SequenceCursor,
) -> Result<types::SequenceCursor, Error> {
    use proto_flight::sequence_cursor::Key;

    match value.key {
        Some(Key::CreatedAt(key)) => Ok(types::SequenceCursor::CreatedAt {
            created_at: key.created_at_ns.into(),
            sequence_id: key.sequence_id,
        }),
        Some(Key::Name(name)) => Ok(types::SequenceCursor::Name(name.parse().map_err(|_| {
            Error::DeserializationError(format!("invalid sequence name `{name}` in cursor"))
        })?)),
        None => Err(Error::DeserializationError(
            "cursor has no key set".to_owned(),
        )),
    }
}

/// Encodes the `FlightInfo.app_metadata` of a sequence in a `list_flights` listing.
pub fn sequence_list_item_app_metadata_to_bytes(cursor: &types::SequenceCursor) -> Vec<u8> {
    proto_flight::SequenceListItemAppMetadata {
        cursor: Some(sequence_cursor_to_proto(cursor)),
    }
    .encode_to_vec()
}

// ////////////////////////////////////////////////////////////////////////////
// TOPIC ENDPOINT APP METADATA
// ////////////////////////////////////////////////////////////////////////////

/// Encodes the `FlightEndpoint.app_metadata` of a topic: its locator, how its data is encoded,
/// and the statistics of its data within the requested time window.
pub fn topic_endpoint_app_metadata_to_bytes(read_info: &types::TopicReadInfo) -> Vec<u8> {
    let time_window = &read_info.time_window;
    proto_flight::TopicEndpointAppMetadata {
        locator: read_info.locator.to_string(),
        time_window: Some(proto_flight::TopicTimeWindow {
            interval: if time_window.timestamp_range.is_unbounded() {
                None
            } else {
                Some(super::timestamp_range_to_proto(time_window.timestamp_range))
            },
            row_count: time_window.row_count,
        }),
        ontology_tag: read_info.ontology_tag.clone(),
        serialization_format: super::format_to_i32(read_info.serialization_format),
    }
    .encode_to_vec()
}

/// Decodes the `FlightEndpoint.app_metadata` of a topic.
pub fn topic_endpoint_app_metadata_from_bytes(value: &[u8]) -> Result<types::TopicReadInfo, Error> {
    let value = proto_flight::TopicEndpointAppMetadata::decode(value)
        .map_err(|e| Error::DeserializationError(e.to_string()))?;

    let locator = value
        .locator
        .parse()
        .map_err(|_| Error::DeserializationError(value.locator))?;
    let time_window = value
        .time_window
        .ok_or_else(|| Error::DeserializationError("missing time_window".to_owned()))?;

    Ok(types::TopicReadInfo {
        locator,
        ontology_tag: value.ontology_tag,
        serialization_format: super::try_format_from_i32(value.serialization_format)?,
        time_window: types::TopicTimeWindowInfo {
            timestamp_range: time_window
                .interval
                .map(super::timestamp_range_from_proto)
                .unwrap_or(types::TimestampRange::unbounded()),
            row_count: time_window.row_count,
        },
    })
}

// ////////////////////////////////////////////////////////////////////////////
// TICKET TOPIC
// ////////////////////////////////////////////////////////////////////////////

pub fn ticket_topic_to_bytes(tt: types::flight::TicketTopic) -> Vec<u8> {
    proto_flight::TicketTopic {
        locator: tt.locator.to_string(),
        timestamp_range: tt.timestamp_range.map(super::timestamp_range_to_proto),
    }
    .encode_to_vec()
}

pub fn ticket_topic_from_bytes(v: &[u8]) -> Result<types::flight::TicketTopic, super::Error> {
    let cmd = proto_flight::TicketTopic::decode(v)
        .map_err(|e| super::Error::DeserializationError(e.to_string()))?;

    let timestamp_range = cmd
        .timestamp_range
        .map(super::timestamp_range_from_proto)
        .filter(|r| !r.is_unbounded());

    Ok(types::flight::TicketTopic {
        locator: cmd
            .locator
            .parse::<types::TopicLocator>()
            .map_err(|_| Error::DeserializationError(cmd.locator))?,
        timestamp_range,
    })
}

// ////////////////////////////////////////////////////////////////////////////
// TESTS
// ////////////////////////////////////////////////////////////////////////////
#[cfg(test)]
mod tests {
    use mosaicod_proto::v1::time as proto_time;
    use prost::Message;

    /// Check that decoding a [`super::proto_flight::GetFlightInfoCmd`] into
    /// [`types::flight::GetFlightInfoCmd`] is correct from a fully bounded info message.
    #[test]
    fn get_flight_info_cmd_to_types_full() {
        let cmd = super::proto_flight::GetFlightInfoCmd {
            locator: "test_sequence/topic/a".to_owned(),
            timestamp_range: Some(proto_time::TimestampRange {
                start_ns: Some(100000),
                end_ns: Some(110000),
            }),
        };

        let dest = super::get_flight_info_cmd(&cmd.encode_to_vec()).unwrap();

        assert_eq!(dest.locator, "test_sequence/topic/a");
        assert_eq!(
            dest.timestamp_range.as_ref().unwrap().start.as_i64(),
            100000
        );
        assert_eq!(dest.timestamp_range.as_ref().unwrap().end.as_i64(), 110000);
    }

    /// Check that decoding is correct from a lower bounded info message.
    #[test]
    fn get_flight_info_cmd_to_types_lb() {
        let cmd = super::proto_flight::GetFlightInfoCmd {
            locator: "test_sequence/topic/a".to_owned(),
            timestamp_range: Some(proto_time::TimestampRange {
                start_ns: Some(100000),
                end_ns: None,
            }),
        };

        let dest = super::get_flight_info_cmd(&cmd.encode_to_vec()).unwrap();

        assert_eq!(dest.locator, "test_sequence/topic/a");
        assert_eq!(
            dest.timestamp_range.as_ref().unwrap().start.as_i64(),
            100000
        );
        assert!(dest.timestamp_range.as_ref().unwrap().end.is_unbounded());
    }

    /// Check that decoding is correct from an upper bounded info message.
    #[test]
    fn get_flight_info_cmd_to_types_ub() {
        let cmd = super::proto_flight::GetFlightInfoCmd {
            locator: "test_sequence/topic/a".to_owned(),
            timestamp_range: Some(proto_time::TimestampRange {
                start_ns: None,
                end_ns: Some(110000),
            }),
        };

        let dest = super::get_flight_info_cmd(&cmd.encode_to_vec()).unwrap();

        assert_eq!(dest.locator, "test_sequence/topic/a");
        assert!(dest.timestamp_range.as_ref().unwrap().start.is_unbounded());
        assert_eq!(dest.timestamp_range.as_ref().unwrap().end.as_i64(), 110000);
    }

    /// Check that decoding is correct from a message without timestamp.
    #[test]
    fn get_flight_info_cmd_to_types_no_bounds() {
        let cmd = super::proto_flight::GetFlightInfoCmd {
            locator: "test_sequence/topic".to_owned(),
            timestamp_range: None,
        };

        let dest = super::get_flight_info_cmd(&cmd.encode_to_vec()).unwrap();

        assert_eq!(dest.locator, "test_sequence/topic");
        assert!(dest.timestamp_range.is_none());
    }

    /// An explicit `TimestampRange` message whose bounds are both absent must behave the same
    /// as omitting `timestamp_range` entirely.
    #[test]
    fn get_flight_info_cmd_to_types_present_but_both_unbounded() {
        let cmd = super::proto_flight::GetFlightInfoCmd {
            locator: "test_sequence/topic".to_owned(),
            timestamp_range: Some(proto_time::TimestampRange {
                start_ns: None,
                end_ns: None,
            }),
        };

        let dest = super::get_flight_info_cmd(&cmd.encode_to_vec()).unwrap();

        assert!(dest.timestamp_range.is_none());
    }

    /// Check that decoding a [`super::proto_flight::GetSchemaCmd`] is correct.
    #[test]
    fn get_schema_cmd_to_types() {
        let cmd = super::proto_flight::GetSchemaCmd {
            locator: "test_sequence/topic/a".to_owned(),
        };

        let dest = super::get_schema_cmd(&cmd.encode_to_vec()).unwrap();

        assert_eq!(dest.locator, "test_sequence/topic/a");
    }

    fn read_info(time_window: super::types::TopicTimeWindowInfo) -> super::types::TopicReadInfo {
        super::types::TopicReadInfo {
            locator: "test_sequence/topic/a".parse().unwrap(),
            ontology_tag: "imu".to_owned(),
            serialization_format: super::types::Format::Ragged,
            time_window,
        }
    }

    /// The app metadata of a topic endpoint decodes to the read info it was encoded from.
    #[test]
    fn topic_endpoint_app_metadata_round_trip() {
        let read_info = read_info(super::types::TopicTimeWindowInfo {
            timestamp_range: super::types::TimestampRange::between(10.into(), 20.into()),
            row_count: 3,
        });

        let bytes = super::topic_endpoint_app_metadata_to_bytes(&read_info);
        let decoded = super::topic_endpoint_app_metadata_from_bytes(&bytes).unwrap();

        assert_eq!(decoded.locator.to_string(), "test_sequence/topic/a");
        assert_eq!(decoded.ontology_tag, "imu");
        assert_eq!(decoded.serialization_format, super::types::Format::Ragged);
        assert_eq!(decoded.time_window.row_count, 3);
        assert_eq!(decoded.time_window.timestamp_range.start.as_i64(), 10);
        assert_eq!(decoded.time_window.timestamp_range.end.as_i64(), 20);
    }

    /// A window with no data is sent without an interval, and decodes to an unbounded range.
    #[test]
    fn topic_endpoint_app_metadata_round_trip_without_data() {
        let read_info = read_info(super::types::TopicTimeWindowInfo {
            timestamp_range: super::types::TimestampRange::unbounded(),
            row_count: 0,
        });

        let bytes = super::topic_endpoint_app_metadata_to_bytes(&read_info);
        let encoded =
            super::proto_flight::TopicEndpointAppMetadata::decode(bytes.as_slice()).unwrap();
        assert!(encoded.time_window.unwrap().interval.is_none());

        let decoded = super::topic_endpoint_app_metadata_from_bytes(&bytes).unwrap();
        assert_eq!(decoded.time_window.row_count, 0);
        assert!(decoded.time_window.timestamp_range.is_unbounded());
    }

    /// App metadata without a serialization format is rejected.
    #[test]
    fn topic_endpoint_app_metadata_without_format_fails() {
        let encoded = super::proto_flight::TopicEndpointAppMetadata {
            locator: "test_sequence/topic/a".to_owned(),
            time_window: Some(super::proto_flight::TopicTimeWindow {
                interval: None,
                row_count: 0,
            }),
            ontology_tag: "imu".to_owned(),
            serialization_format: 0,
        }
        .encode_to_vec();

        assert!(super::topic_endpoint_app_metadata_from_bytes(&encoded).is_err());
    }
}
