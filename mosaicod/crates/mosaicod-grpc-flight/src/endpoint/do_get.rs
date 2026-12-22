use arrow::ipc::CompressionType;
use arrow::ipc::writer::IpcWriteOptions;
use arrow_flight::{
    Ticket,
    encode::{FlightDataEncoder, FlightDataEncoderBuilder, GRPC_TARGET_MAX_FLIGHT_SIZE_BYTES},
    error::FlightError,
};
use futures::TryStreamExt;
use mosaicod_config::default;
use mosaicod_core::{self as core};
use mosaicod_facade as facade;
use mosaicod_grpc_common::{self as grpc_common, telemetry};
use mosaicod_marshal as marshal;
use tracing::{debug, info, trace};

pub async fn do_get(
    ctx: &facade::Context,
    ticket: Ticket,
) -> grpc_common::Result<FlightDataEncoder> {
    let ticket = marshal::flight::ticket_topic_from_bytes(&ticket.ticket)?;

    info!("requesting data for ticket `{}`", ticket.locator);

    let doget_params = facade::topic::streaming_read_prepare(ctx, &ticket.locator).await?;

    trace!("{:?}", doget_params.properties);

    // A topic without data has no data files to read
    let Some(optimal_batch_size) = doget_params.optimal_batch_size else {
        return Ok(FlightDataEncoderBuilder::new()
            .with_schema(mosaicod_ext::arrow::empty_schema_ref())
            .build(futures::stream::empty()));
    };

    let mut query_result = ctx
        .timeseries_querier
        .read(
            &doget_params.data_folder_path,
            doget_params.properties.serialization_format,
            Some(optimal_batch_size),
        )
        .await?;

    if let Some(ts_range) = ticket.timestamp_range {
        debug!("requesting timestamp range {}", ts_range);
        query_result = query_result.filter_by_timestamp_range(ts_range)?;
    }

    let schema = query_result.schema();
    trace!("{:?}", schema);

    // Get data stream from query result
    let stream = query_result.stream().await?;

    // Usage telemetry counters, reported by the caller when the stream ends
    let stats = telemetry::stream_stats();

    // Convert the data stream to a flight stream casting the returned error
    let stream = stream
        .inspect_ok(move |batch| {
            if let Some(stats) = &stats {
                stats.add_batch(batch.num_rows(), batch.get_array_memory_size());
            }
            debug!(
                target = "streaming batch",
                cols = batch.columns().len(),
                rows = batch.num_rows(),
                batch_physical_size_MB = batch.get_array_memory_size() / 1_000_000,
            );
        })
        .map_err(|e| FlightError::ExternalError(Box::new(e)));

    // We enable by default LZ4_FRAME compression for all streams.
    // As `.try_with_compression()` states the function throws an error at runtime
    // if the ipc_compression feature is not enabled. So we should never see this terror.
    let ipc_options = IpcWriteOptions::default()
        .try_with_compression(Some(CompressionType::LZ4_FRAME))
        .map_err(|_| {
            core::Error::internal(Some("arrow ipc lz4 compression not available".to_owned()))
        })?;

    // Set max flight message size to half of our gRPC limit.
    //
    // If our value is below the default we keep the default.
    let max_flight_data_size = usize::max(
        GRPC_TARGET_MAX_FLIGHT_SIZE_BYTES,
        default::params().grpc_target_encode_message_size.value,
    );

    debug!(
        target = "streaming topic",
        cols = schema.fields().len(),
        optimal_batch_size,
        max_flight_data_size_MB = max_flight_data_size / 1_000_000,
    );

    Ok(FlightDataEncoderBuilder::new()
        .with_schema(schema)
        .with_options(ipc_options)
        .with_max_flight_data_size(max_flight_data_size)
        .build(stream))
}
