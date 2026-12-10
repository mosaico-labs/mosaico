use arrow_flight::{
    FlightDescriptor, FlightEndpoint, FlightInfo, Ticket, flight_descriptor::DescriptorType,
};
use mosaicod_core::{self as core, types};
use mosaicod_facade as facade;
use mosaicod_facade::Context;
use mosaicod_grpc_common as grpc_common;
use mosaicod_marshal as marshal;
use mosaicod_marshal::flight;
use tracing::{info, trace};

/// Returns the [`FlightInfo`] for the requested resource (Sequence or Topic).
pub async fn get_flight_info(
    ctx: &facade::Context,
    desc: FlightDescriptor,
) -> grpc_common::Result<FlightInfo> {
    match desc.r#type() {
        DescriptorType::Cmd => {
            let cmd = marshal::flight::get_flight_info_cmd(&desc.cmd)?;
            do_get_flight_info(ctx, desc, cmd).await
        }
        _ => Err(core::Error::unsupported_descriptor())?,
    }
}

/// Internal implementation for [`get_flight_info`].
///
/// It accepts a command already parsed into [`types::flight::GetFlightInfoCmd`].
async fn do_get_flight_info(
    ctx: &facade::Context,
    desc: FlightDescriptor,
    cmd: types::flight::GetFlightInfoCmd,
) -> grpc_common::Result<FlightInfo> {
    let resource_name = &cmd.locator;

    info!("requesting info for resource {}", resource_name);

    if let Some(ts_range) = &cmd.timestamp_range
        && ts_range.is_empty()
    {
        Err(core::Error::bad_timestamp_range(*ts_range))?;
    }

    return if let Ok(sequence_locator) = resource_name.parse::<types::SequenceLocator>() {
        sequence_flight_info(ctx, desc, sequence_locator, cmd.timestamp_range).await
    } else if let Ok(topic_locator) = resource_name.parse::<types::TopicLocator>() {
        topic_flight_info(ctx, desc, topic_locator, cmd.timestamp_range).await
    } else if let Ok(session_locator) = resource_name.parse::<types::SessionLocator>() {
        Err(core::Error::unsupported_locator(
            session_locator.to_string(),
        ))?
    } else {
        Err(core::Error::bad_locator(resource_name.clone()))?
    };
}

/// Creates the flight info of the given sequence: one endpoint per topic.
async fn sequence_flight_info(
    ctx: &facade::Context,
    desc: FlightDescriptor,
    sequence_locator: types::SequenceLocator,
    timestamp_range: Option<types::TimestampRange>,
) -> grpc_common::Result<FlightInfo> {
    let topics =
        facade::sequence::topics_time_window_info(ctx, &sequence_locator, timestamp_range).await?;

    trace!("{} generating endpoints", sequence_locator);

    let mut flight_info = FlightInfo::new().with_descriptor(desc);
    for (topic_locator, time_window) in topics {
        flight_info =
            flight_info.with_endpoint(topic_endpoint(topic_locator, time_window, timestamp_range));
    }

    trace!("{} done", sequence_locator);
    Ok(flight_info)
}

/// Creates the flight info of the given topic: a single endpoint.
async fn topic_flight_info(
    ctx: &Context,
    desc: FlightDescriptor,
    topic_locator: types::TopicLocator,
    timestamp_range: Option<types::TimestampRange>,
) -> grpc_common::Result<FlightInfo> {
    let time_window = facade::topic::time_window_info(ctx, &topic_locator, timestamp_range).await?;

    let flight_info = FlightInfo::new()
        .with_descriptor(desc)
        .with_endpoint(topic_endpoint(
            topic_locator.clone(),
            time_window,
            timestamp_range,
        ));

    trace!("{} done", topic_locator);
    Ok(flight_info)
}

/// Builds the [`FlightEndpoint`] of a topic: the ticket to read its data within
/// `timestamp_range`, and the statistics of that data as app metadata.
fn topic_endpoint(
    topic_locator: types::TopicLocator,
    time_window: types::TopicTimeWindowInfo,
    timestamp_range: Option<types::TimestampRange>,
) -> FlightEndpoint {
    let app_metadata = flight::topic_endpoint_app_metadata_to_bytes(&topic_locator, time_window);

    let ticket = types::flight::TicketTopic {
        locator: topic_locator.clone(),
        timestamp_range,
    };

    let endpoint = FlightEndpoint::new()
        .with_ticket(Ticket {
            ticket: flight::ticket_topic_to_bytes(ticket).into(),
        })
        .with_app_metadata(app_metadata);

    trace!("{} generating endpoint {:?}", topic_locator, endpoint);

    endpoint
}
