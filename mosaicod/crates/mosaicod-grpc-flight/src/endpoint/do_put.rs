use std::sync::Arc;
use std::time::Instant;

use arrow::datatypes::SchemaRef;
use arrow_flight::decode::{DecodedFlightData, DecodedPayload, FlightDataDecoder};
use arrow_flight::flight_descriptor::DescriptorType;
use futures::TryStreamExt;
use mosaicod_core as core;
use mosaicod_core::types;
use mosaicod_facade as facade;
use mosaicod_grpc_common::{self as grpc_common, telemetry};
use mosaicod_hook as hook;
use mosaicod_marshal as marshal;
use mosaicod_rw as rw;
use tracing::{debug, info};

pub struct DoPutContext {
    pub inner: facade::Context,
    pub concurrent_writes_semaphore: Arc<tokio::sync::Semaphore>,
    pub dispatcher: hook::Dispatcher,
}

impl std::ops::Deref for DoPutContext {
    type Target = facade::Context;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

pub async fn do_put(ctx: DoPutContext, decoder: &mut FlightDataDecoder) -> grpc_common::Result<()> {
    let (cmd, schema) = extract_command_and_schema_from_header_message(decoder).await?;
    do_put_topic_data(ctx, decoder, schema, cmd).await
}

async fn extract_command_and_schema_from_header_message(
    decoder: &mut FlightDataDecoder,
) -> grpc_common::Result<(types::flight::DoPutCmd, SchemaRef)> {
    if let Some(data) = decoder
        .try_next()
        .await
        .map_err(core::Error::stream_error)?
    {
        let cmd = extract_command_from_flight_data(&data)?;
        let schema = extract_schema_from_flight_data(&data)?;
        return Ok((cmd, schema));
    }
    Err(core::Error::missing_header())?
}

fn extract_schema_from_flight_data(data: &DecodedFlightData) -> grpc_common::Result<SchemaRef> {
    if let DecodedPayload::Schema(schema) = &data.payload {
        return Ok(schema.clone());
    }
    Err(core::Error::missing_schema())?
}

/// Extract descriptor tag from flight decoded data.
fn extract_command_from_flight_data(
    data: &DecodedFlightData,
) -> grpc_common::Result<types::flight::DoPutCmd> {
    let desc = data
        .inner
        .flight_descriptor
        .as_ref()
        .ok_or_else(core::Error::missing_descriptor)?;

    // Check if the descriptor if supported
    if desc.r#type() == DescriptorType::Path {
        Err(core::Error::unsupported_descriptor())?
    }

    let decoded = marshal::flight::do_put_cmd(&desc.cmd)?;

    Ok(decoded)
}

async fn do_put_topic_data(
    ctx: DoPutContext,
    decoder: &mut FlightDataDecoder,
    schema: SchemaRef,
    cmd: types::flight::DoPutCmd,
) -> grpc_common::Result<()> {
    let locator = cmd.locator;
    let uuid_str = &cmd.key;

    info!(
        target = "uploading topic",
        locator = locator,
        uuid = uuid_str,
    );

    mosaicod_ext::arrow::check_schema(&schema)?;

    let topic_locator = locator.parse::<types::TopicLocator>()?;

    // Perform the match between received uuid string and topic uuid
    let topic_uuid: types::Uuid = uuid_str
        .parse()
        .map_err(|_| core::Error::bad_uuid(uuid_str.clone()))?;

    let mut writer = facade::topic::writer(ctx.clone(), topic_locator, &topic_uuid, schema).await?;

    let started = Instant::now();
    let stats = telemetry::StreamStats::default();
    let ontology_tag = writer.ontology_tag().to_owned();

    // Consume all batches
    debug!("ready to receive batches");
    while let Some(data) = decoder
        .try_next()
        .await
        .map_err(core::Error::stream_error)?
    {
        match data.payload {
            DecodedPayload::RecordBatch(batch) => {
                stats.add_batch(batch.num_rows(), data.inner.data_body.len());
                debug!(
                    target = "received batch",
                    cols = batch.columns().len(),
                    rows = batch.num_rows(),
                    msg_body_size = data.inner.data_body.len() / 1_000_000,
                    batch_physical_size = batch.get_array_memory_size() / 1_000_000,
                );

                // Since do_put with empty record batches is allowed,
                // in this way we avoid writing empty batches with empty stats.
                if batch.num_rows() == 0 {
                    continue;
                }

                // Trying to acquire a semaphore to limit the total amount of concurrent writes
                // run by this instance. This is done in order to bound memory consumption and
                // to limit CPU-bound operations.
                //
                // Since the `.write()` will encode-and-serialize in a single operation it is safe
                // to acquire the semaphore without causing deadlocks.
                let permit = ctx
                    .concurrent_writes_semaphore
                    .acquire()
                    .await
                    .map_err(|_| grpc_common::Error::semaphore_closed())?;
                let serialized_chunk = writer.write(batch).await?;
                drop(permit);

                on_chunk_created(
                    &ctx,
                    &topic_uuid,
                    writer.ontology_tag(),
                    serialized_chunk.path,
                    serialized_chunk.ontology_stats,
                    serialized_chunk.metadata,
                )
                .await?;
            }
            DecodedPayload::Schema(_) => Err(core::Error::unsupported_stream_message())?,
            DecodedPayload::None => Err(core::Error::unsupported_stream_message())?,
        }
    }

    let time = Instant::now();
    let topic_props = writer.finalize().await?;
    debug!(
        target = "topic finalization",
        finalize_ms = time.elapsed().as_millis()
    );

    let mut fields = stats.to_json();
    fields["locator"] = serde_json::json!(locator);
    fields["ontology_tag"] = serde_json::json!(ontology_tag);
    fields["finalize_ms"] = serde_json::json!(time.elapsed().as_secs_f64() * 1e3);
    fields["duration_ms"] = serde_json::json!(started.elapsed().as_secs_f64() * 1e3);
    telemetry::emit("do_put", fields);

    ctx.dispatcher
        .emit(types::HookEvent::TopicUploaded(topic_props));
    Ok(())
}

async fn on_chunk_created(
    ctx: &DoPutContext,
    topic_uuid: &types::Uuid,
    ontology_tag: &str,
    target_path: impl AsRef<std::path::Path>,
    cstats: types::OntologyModelStats,
    chunk_metadata: rw::ChunkMetadata,
) -> grpc_common::Result<()> {
    let mut tx = ctx.db.transaction().await?;

    facade::update_chunk_stats(
        &mut tx,
        topic_uuid,
        &target_path,
        chunk_metadata,
        ontology_tag,
        cstats,
    )
    .await?;

    tx.commit().await?;

    Ok(())
}
