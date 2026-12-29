use std::collections::HashMap;
use std::path;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use mosaicod_config::default;
use mosaicod_core::error::PublicError;
use mosaicod_core::{self as core, error::PublicResult as Result, types};
use mosaicod_db as db;
use mosaicod_marshal as marshal;
use mosaicod_query as query;
use mosaicod_rw::{self as rw, ToProperties};
use mosaicod_store as store;
use tracing::{info, trace, warn};

use super::{Context, Error};

/// Define topic metadata type containing JSON user metadata.
pub type TopicUserMetadata = marshal::JsonMetadataBlob;

pub struct TopicStreamingReadParams {
    pub properties: types::TopicProperties,
    /// `None` if the topic has no data.
    pub optimal_batch_size: Option<usize>,
    pub data_folder_path: path::PathBuf,
}

pub(super) mod internal {
    use mosaicod_core::types::TopicTimeWindowInfo;

    use super::*;

    /// Creates the [`types::TopicProperties`] of the given `topic_record`.
    pub async fn properties(
        exe: &mut impl db::AsExec,
        topic_record: &db::TopicRecord,
    ) -> Result<types::TopicProperties> {
        let session_locator = db::session_find_by_id(exe, topic_record.session_id)
            .await?
            .locator();

        Ok(types::TopicProperties {
            locator: topic_record.locator(),
            session_locator,
            created_at: topic_record.creation_timestamp(),
            completed_at: topic_record.completion_timestamp(),
            ontology_tag: topic_record.ontology_tag.clone(),
            serialization_format: topic_record
                .serialization_format()
                .ok_or_else(|| Error::MissingDbData("serialization_format".to_owned()))?,
        })
    }

    /// Private method to tell the topic status (just created, uploading data, finalized).
    ///
    /// Note: please use this function instead of [`status`] if you need to call it internally
    /// (from another function in this module that already has an active transaction).
    pub async fn status(topic_record: &db::TopicRecord) -> Result<Status> {
        if topic_record.path_in_store().is_none() {
            debug_assert!(topic_record.completion_timestamp().is_none());
            return Ok(Status::Empty);
        } else if topic_record.completion_timestamp().is_none() {
            return Ok(Status::Uploading);
        }

        debug_assert!(
            topic_record.path_in_store().is_some() && topic_record.completion_timestamp().is_some()
        );
        Ok(Status::Finalized)
    }

    /// Computes the statistics of the topic data within `time_window`, reading the data.
    async fn compute_time_window_info(
        ts_engine: &query::TimeseriesEngineRef,
        path_in_store: &types::TopicPathInStore,
        format: types::Format,
        time_window: types::TimestampRange,
    ) -> Result<types::TopicTimeWindowInfo> {
        let path = path_in_store.data_folder_path();

        let mut query_result = ts_engine.read_folder(&path, format, None).await?;

        query_result = query_result.filter_by_timestamp_range(time_window)?;

        // Timestamp_range can be None only if there is no data uploaded for the topic yet.
        // In that case the entire app metadata is left empty.
        let (row_count, timestamp_range) = query_result.clone().count_and_timestamp_range().await?;

        Ok(TopicTimeWindowInfo {
            row_count: row_count as u64,
            timestamp_range,
        })
    }

    /// Returns the info of all the data of the topic, given the statistics of its chunks.
    pub fn data_info(
        topic_record: &db::TopicRecord,
        stats: &types::TopicChunksStats,
    ) -> types::TopicDataInfo {
        // A topic without chunks has no range. The stored range is not read, because topics
        // finalized without data by older versions store `i64::MIN` and `i64::MAX` in it.
        let ts_range = if stats.chunks_count == 0 {
            None
        } else {
            // Return no range instead of throwing an error regarding missing data in DB,
            // because a read could be performed when some chunk has already been stored, but the
            // topic is not finalized yet.
            topic_record.timestamp_range()
        };

        types::TopicDataInfo {
            total_chunks: stats.chunks_count,
            total_bytes: stats.total_size_bytes,
            timestamp_range: ts_range,
            total_row_count: stats.total_row_count,
        }
    }

    /// Returns the [`types::TopicReadInfo`] for the given `topic_record`.
    ///
    /// The returned statistics are scoped to `time_window`, or to the entire topic if `time_window` is `None`.
    pub async fn read_info(
        ts_engine: &query::TimeseriesEngineRef,
        topic_record: &db::TopicRecord,
        stats: &types::TopicChunksStats,
        time_window: Option<types::TimestampRange>,
    ) -> Result<types::TopicReadInfo> {
        let format = topic_record
            .serialization_format()
            .ok_or_else(|| Error::MissingDbData("serialization_format".to_owned()))?;

        let time_window = match (time_window, topic_record.path_in_store()) {
            (None, _) => {
                let data_info = data_info(topic_record, stats);
                TopicTimeWindowInfo {
                    timestamp_range: data_info.timestamp_range,
                    row_count: data_info.total_row_count,
                }
            }
            // Querying an empty data folder would fail. A chunk is recorded only after its file
            // is written, so chunks_count > 0 guarantees at least one data file.
            (Some(time_window), Some(path_in_store)) if stats.chunks_count > 0 => {
                compute_time_window_info(ts_engine, &path_in_store, format, time_window).await?
            }
            (Some(_), _) => TopicTimeWindowInfo {
                row_count: 0,
                timestamp_range: None,
            },
        };

        Ok(types::TopicReadInfo {
            locator: topic_record.locator(),
            ontology_tag: topic_record.ontology_tag.clone(),
            serialization_format: format,
            time_window,
        })
    }

    /// Returns the Arrow schema of the topic data, read from its first data chunk.
    ///
    /// Returns an empty schema when the topic has no data, or when the schema cannot be read.
    pub async fn arrow_schema(
        ts_engine: query::TimeseriesEngineRef,
        topic_record: &db::TopicRecord,
    ) -> Result<SchemaRef> {
        let Some(path_in_store) = &topic_record.path_in_store() else {
            return Ok(mosaicod_ext::arrow::empty_schema_ref());
        };

        let format = topic_record
            .serialization_format()
            .ok_or_else(|| Error::MissingDbData("serialization_format".to_owned()))?;

        // Get chunk 0 since this chunk needs to exist always.
        // Here we use a single file and not the directory path since will improve performance.
        // Timeseries engine backend (datafusion) needs to scan only a single file avoiding to
        // read metadata about all files in the directory.
        let path = path_in_store.path_data(0, format.to_properties().as_ref());

        // If there is an error retrieving the schema return an empty
        let Ok(schema) = ts_engine.schema(path, format).await else {
            return Ok(mosaicod_ext::arrow::empty_schema_ref());
        };

        Ok(schema)
    }

    /// Computes the optimal batch size based on topic statistics from the database.
    /// The computed batch size is clamped between 1 and
    /// [`default::Params::max_batch_size`], so topics whose rows are larger
    /// than [`default::Params::grpc_target_encode_message_size`] still stream at least
    /// one row per batch instead of a degenerate batch size of 0.
    ///
    /// Returns `Some(batch_size)` if statistics are available, `None` otherwise
    /// (e.g., for empty topics).
    pub async fn compute_optimal_batch_size(
        exe: &mut impl db::AsExec,
        topic_record: &db::TopicRecord,
    ) -> Result<Option<usize>> {
        let stats = db::topic_get_stats(exe, topic_record.topic_id).await?;

        if stats.total_size_bytes == 0 || stats.total_row_count == 0 {
            return Ok(None);
        }

        let params = default::params();

        // Guard in case of average 0 to avoid panic
        let avg_bytes_per_row = (stats.avg_bytes_per_row as usize).max(1);
        let batch_size = params.grpc_target_encode_message_size.value / avg_bytes_per_row;

        Ok(Some(batch_size.clamp(1, params.max_batch_size.value.get())))
    }
}

#[derive(PartialEq)]
pub enum Status {
    /// The topic has just been created. Still no data has been uploaded.
    Empty,
    /// The topic is uploading data.
    Uploading,
    /// The topic has been completely uploaded and finalized.
    Finalized,
}

/// Creates a new database entry for this topic.
///
/// If a record with the same name already exists, an error is returned.
///
/// Additional checks about the scope of the topic are performed. If the topic locator is
/// not a child of the related sequence locator, an unauthorized error is returned.
///
/// Returns the UUID of the newly created topic.
pub async fn try_create(
    context: &Context,
    locator: &types::TopicLocator,
    session_uuid: &types::Uuid,
    ontology_tag: &str,
    serialization_format: types::Format,
    user_metadata: Option<TopicUserMetadata>,
) -> Result<types::Uuid> {
    let mut tx = context.db.transaction().await?;

    let session_record = db::session_lock_for_topic_create(&mut tx, session_uuid)
        .await
        .map_err(|e| match e {
            db::Error::NotFound => {
                core::Error::not_found(format!("session with UUID {}", session_uuid))
            }
            _ => e.error(),
        })?;

    if session_record.completion_timestamp().is_some() {
        Err(core::Error::session_already_finalized(
            session_record.locator().to_string(),
        ))?;
    }

    if locator.sequence != session_record.locator().sequence {
        Err(core::Error::unauthorized(
            "provided topic locator and session do not share the same sequence".to_string(),
        ))?;
    }

    let record = db::topic_create(
        &mut tx,
        locator,
        session_uuid.clone(),
        ontology_tag,
        &serialization_format.to_string(),
        None,
        user_metadata.map(Into::into),
    )
    .await
    .map_err(|e| match e {
        db::Error::NotFound => core::Error::not_found(locator.sequence.to_string()),
        db::Error::ForeignKeyViolation => core::Error::not_found(format!(
            "sequence {} or session with UUID {}",
            locator.sequence, session_uuid
        )),
        db::Error::AlreadyExists => core::Error::already_exists(locator.to_string()),
        _ => e.error(),
    })?;

    tx.commit().await?;

    Ok(record.uuid())
}

/// Retrieves the [`types::TopicReadInfo`] for the topic identified by `locator`.
///
/// Data statistics are scoped to `time_window`, or to the entire topic if `None`.
pub async fn read_info(
    context: &Context,
    locator: &types::TopicLocator,
    time_window: Option<types::TimestampRange>,
) -> Result<types::TopicReadInfo> {
    let mut cx = context.db.connection();
    let topic_record = db::topic_find_by_locator(&mut cx, locator)
        .await
        .map_err(|e| match e {
            db::Error::NotFound => core::Error::not_found(locator.to_string()),
            _ => e.error(),
        })?;
    let stats = db::topic_get_stats(&mut cx, topic_record.topic_id).await?;
    internal::read_info(
        &context.timeseries_querier,
        &topic_record,
        &stats,
        time_window,
    )
    .await
}

/// Retrieves the [`types::TopicInfo`] of the given topics.
///
/// Returns one item per locator, in the same order: `None` if the topic does not exist.
pub async fn info_batch(
    context: &Context,
    locators: &[types::TopicLocator],
) -> Result<Vec<Option<types::TopicInfo>>> {
    let mut cx = context.db.connection();
    let records = records_by_locator(&mut cx, locators).await?;

    let topic_ids: Vec<i32> = records.values().map(|record| record.topic_id).collect();
    let mut stats = db::topics_get_stats(&mut cx, &topic_ids).await?;

    let mut res = Vec::with_capacity(locators.len());
    for locator in locators {
        res.push(match records.get(&locator.to_string()) {
            Some(record) => Some(types::TopicInfo {
                properties: internal::properties(&mut cx, record).await?,
                data_info: internal::data_info(record, stats.entry(record.topic_id).or_default()),
            }),
            None => None,
        });
    }
    Ok(res)
}

/// Retrieves the user metadata of the given topics.
///
/// Returns one item per locator, in the same order: `None` if the topic does not exist,
/// `Some(None)` if it has no user metadata.
pub async fn user_metadata_batch(
    context: &Context,
    locators: &[types::TopicLocator],
) -> Result<Vec<Option<Option<marshal::JsonMetadataBlob>>>> {
    let mut cx = context.db.connection();
    let records = records_by_locator(&mut cx, locators).await?;

    Ok(locators
        .iter()
        .map(|locator| {
            records
                .get(&locator.to_string())
                .map(db::TopicRecord::user_metadata)
        })
        .collect())
}

/// Finds the topics with the given locators, keyed by locator name.
async fn records_by_locator(
    exe: &mut impl db::AsExec,
    locators: &[types::TopicLocator],
) -> Result<HashMap<String, db::TopicRecord>> {
    Ok(db::topic_find_by_locators(exe, locators)
        .await?
        .into_iter()
        .map(|record| (record.locator().to_string(), record))
        .collect())
}

/// Returns the arrow schema of the topic identified by `locator`.
pub async fn schema(context: &Context, locator: &types::TopicLocator) -> Result<SchemaRef> {
    let mut cx = context.db.connection();
    let topic_record = db::topic_find_by_locator(&mut cx, locator)
        .await
        .map_err(|e| match e {
            db::Error::NotFound => core::Error::not_found(locator.to_string()),
            _ => e.error(),
        })?;
    internal::arrow_schema(context.timeseries_querier.clone(), &topic_record).await
}

/// Serializes and writes topic metadata to the object store.
///
/// # Errors
///
/// Returns an error if serialization or writing fails.
async fn metadata_write_to_store(
    context: &Context,
    path: &path::Path,
    props: types::TopicProperties,
    user_metadata: Option<TopicUserMetadata>,
) -> Result<()> {
    trace!("writing topic metadata `{}` to store", path.display());

    let json_topic_metadata = marshal::JsonTopicMetadata::new(props, user_metadata);
    let bytes: Vec<u8> = json_topic_metadata.try_into()?;

    context.store.write_bytes(path, bytes).await?;

    Ok(())
}

/// Returns a writer used to write chunked record batches using a specified serialization
/// format `format`.
pub async fn writer(
    context: Context,
    locator: types::TopicLocator,
    topic_uuid: &types::Uuid,
    schema: SchemaRef,
) -> Result<HandleWriter> {
    let mut cx = context.db.connection();

    let topic_record = db::topic_find_by_locator(&mut cx, &locator)
        .await
        .map_err(|e| match e {
            db::Error::NotFound => core::Error::not_found(locator.to_string()),
            _ => e.error(),
        })?;

    // Precondition: check if provided topic UUID matches the one corresponding to the provided locator.
    if *topic_uuid != topic_record.uuid() {
        Err(core::Error::unauthorized(
            "received uuid does not match topic uuid.".to_string(),
        ))?
    }

    // Precondition: check if topic has already been finalized or if someone else is already uploading data.
    let topic_status = internal::status(&topic_record).await?;
    match topic_status {
        Status::Empty => (),
        Status::Uploading => Err(core::Error::topic_upload_in_progress(locator.to_string()))?,
        Status::Finalized => Err(core::Error::topic_already_finalized(locator.to_string()))?,
    }

    let props = internal::properties(&mut cx, &topic_record).await?;

    // Set up the callback that will be used to create the database record for the data catalog
    // and prepare variables that will be moved in the closure
    let ontology_tag = props.ontology_tag.clone();
    let format = props.serialization_format;

    // Create random folder for the Store.
    let path_in_store = types::TopicPathInStore::new();

    // 1. Save path_in_store on DB.
    //
    // Note1: Updating it only if NULL is mainly intended as a barrier, preventing other writers
    // to start while one is already uploading data.
    //
    // Note2: we want to prevent the newly created folder in the store from being marked as TO_DELETE by the cleanup routine.
    // That's why we update the DB record as first thing.
    let topic_updated = db::topic_update_path_in_store_if_null(
        &mut cx,
        topic_record.topic_id,
        path_in_store.clone(),
    )
    .await?;

    // If the path_in_store update fails, it can be that the topic has been deleted by a concurrent request,
    // or another do_put has already started. In this case refresh the topic record and check its status.
    if !topic_updated {
        let topic_record =
            db::topic_find_by_locator(&mut cx, &locator)
                .await
                .map_err(|e| match e {
                    db::Error::NotFound => core::Error::not_found(locator.to_string()),
                    _ => e.error(),
                })?;
        let topic_status = internal::status(&topic_record).await?;
        match topic_status {
            Status::Empty => Err(core::Error::internal(Some(format!(
                "can't set path_in_store for topic {}.\
            This may be due to a concurrent do_put that fails during initialization",
                locator
            ))))?,
            Status::Uploading => Err(core::Error::topic_upload_in_progress(locator.to_string()))?,
            Status::Finalized => Err(core::Error::topic_already_finalized(locator.to_string()))?,
        }
    }

    // 2. Save metadata to Store.
    let res = metadata_write_to_store(
        &context,
        path_in_store.path_metadata().as_path(),
        props,
        topic_record.user_metadata(),
    )
    .await;

    // Rollback: remove path_in_store from the topic db entry.
    if let Err(e) = res {
        trace!(
            "Rollback: remove path_in_store from topic {}",
            topic_record.locator()
        );
        let deleted = db::topic_delete_path_in_store(&mut cx, topic_record.topic_id).await?;
        if !deleted {
            Err(core::Error::not_found(topic_record.locator().to_string()))?;
        }
        return Err(e);
    }

    // 3. Create ChunkWriter.
    let data_folder = path_in_store.data_folder_path();
    let writer = rw::ChunkWriter::new(
        context.store.clone(),
        format,
        schema.clone(),
        move |chunk_number| {
            data_folder.join(types::TopicPathInStore::data_file(
                chunk_number,
                format.to_properties().as_ref(),
            ))
        },
    );

    Ok(HandleWriter {
        topic_id: topic_record.topic_id,
        topic_uuid: topic_record.uuid(),
        topic_locator: locator,
        ontology_tag,
        writer,
        timestamp_range: None,
        context,
    })
}

/// Permanently deletes a topic and all its data, be caution
///
/// A [`types::DataLossToken`] is required since this call will lead to data losses.
pub async fn delete(
    context: &Context,
    locator: &types::TopicLocator,
    allowed_data_loss: types::DataLossToken,
) -> Result<()> {
    warn!("(data loss) deleting topic '{}'", locator);
    let mut tx = context.db.transaction().await?;

    let topic_record = db::topic_find_by_locator(&mut tx, locator)
        .await
        .map_err(|e| match e {
            db::Error::NotFound => core::Error::not_found(locator.to_string()),
            _ => e.error(),
        })?;
    let session_record = db::session_lock_for_topic_delete(&mut tx, topic_record.session_id)
        .await
        .map_err(|e| match e {
            db::Error::NotFound => {
                core::Error::not_found(format!("session with id {}", topic_record.session_id))
            }
            _ => e.error(),
        })?;

    db::topic_delete(&mut tx, locator, allowed_data_loss).await?;

    // A finalized session can no longer receive topics: once its last topic is gone it holds
    // nothing, so it is removed too. An open session is kept, since topics can still be added.
    if db::session_delete_if_finalized_and_empty(&mut tx, session_record.session_id).await? {
        info!(
            "deleted session '{}' together with its last topic",
            session_record.locator()
        );
    }

    tx.commit().await?;

    Ok(())
}

/// Add a notification to the sequence.
pub async fn notify(
    context: &Context,
    locator: &types::TopicLocator,
    ntype: types::NotificationType,
    msg: &str,
) -> Result<types::Notification<types::TopicLocator>> {
    let mut cx = context.db.connection();

    let notification_record = db::topic_notification_create(&mut cx, locator, ntype, msg)
        .await
        .map_err(|e| match e {
            db::Error::NotFound | db::Error::ForeignKeyViolation => {
                core::Error::not_found(locator.to_string())
            }
            _ => core::Error::internal(None),
        })?;

    Ok(notification_record.into_notification(locator.clone()))
}

/// Returns a list of all notifications for the topic.
///
/// # Errors
///
/// Returns a not found error if the topic doesn't exist, and an error if the lookup fails.
pub async fn notification_list(
    context: &Context,
    locator: &types::TopicLocator,
) -> Result<Vec<types::Notification<types::TopicLocator>>> {
    let mut cx = context.db.connection();
    ensure_exists(&mut cx, locator).await?;
    let notifications = db::topic_notifications_find_by_locator(&mut cx, locator).await?;
    Ok(notifications
        .into_iter()
        .map(|e| e.into_notification(locator.clone()))
        .collect())
}

/// Deletes all the notifications associated with the topic.
///
/// # Errors
///
/// Returns a not found error if the topic doesn't exist, and an error if the deletion fails.
pub async fn notification_purge(context: &Context, locator: &types::TopicLocator) -> Result<()> {
    let mut cx = context.db.connection();
    ensure_exists(&mut cx, locator).await?;
    db::topic_notifications_purge(&mut cx, locator).await?;
    Ok(())
}

/// Checks that the topic exists.
///
/// # Errors
///
/// Returns a not found error naming the topic if it doesn't exist, and an error if the lookup
/// fails.
async fn ensure_exists(cx: &mut impl db::AsExec, locator: &types::TopicLocator) -> Result<()> {
    db::topic_find_by_locator(cx, locator)
        .await
        .map_err(|e| match e {
            db::Error::NotFound => core::Error::not_found(locator.to_string()),
            _ => e.error(),
        })?;
    Ok(())
}

pub async fn streaming_read_prepare(
    context: &Context,
    locator: &types::TopicLocator,
) -> Result<TopicStreamingReadParams> {
    let mut cx = context.db.connection();

    let topic_record = db::topic_find_by_locator(&mut cx, locator)
        .await
        .map_err(|e| match e {
            db::Error::NotFound => core::Error::not_found(locator.to_string()),
            _ => e.error(),
        })?;

    // If topic is empty (no data has been loaded yet), do_get must fail.
    let topic_status = internal::status(&topic_record).await?;

    if topic_status == Status::Empty {
        Err(core::Error::missing_doput(locator.to_string()))?
    }

    // Here path_in_store should be already set and available,
    // otherwise the check on the topic status should have failed.
    // That's why an internal error is returned.
    let path_in_store = topic_record
        .path_in_store()
        .ok_or(core::error::Error::internal(Some(format!(
            "Path in store not set for topic {}",
            locator
        ))))?;

    Ok(TopicStreamingReadParams {
        properties: internal::properties(&mut cx, &topic_record).await?,
        optimal_batch_size: internal::compute_optimal_batch_size(&mut cx, &topic_record).await?,
        data_folder_path: path_in_store.data_folder_path(),
    })
}

/// A guard ensuring exclusive write access to the topic.
///
/// While this struct exists, the underlying topic is mutably borrowed, preventing
/// any other operations (such as locking or concurrent reads) until [`HandleWriter::finalize`] is called.
pub struct HandleWriter {
    topic_id: i32,

    /// UUID looked up again when recording a chunk to detect a deleted topic.
    topic_uuid: types::Uuid,

    topic_locator: types::TopicLocator,

    ontology_tag: String,

    /// The underlying writer handling the actual data operations.
    writer: rw::ChunkWriter<Arc<store::Store>>,

    /// Timestamp range covered by the chunks written so far, `None` if no chunk has been written.
    ///
    /// A topic is written by a single [`HandleWriter`], so this is the range of the whole topic
    /// when [`HandleWriter::finalize`] is called.
    timestamp_range: Option<types::TimestampRange>,

    /// Context used to record each chunk and to finalize the topic at the end of the write process.
    context: Context,
}

impl HandleWriter {
    /// Writes a [`RecordBatch`](arrow::array::RecordBatch) to the topic and returns the
    /// serialized chunk.
    ///
    /// The timestamp bounds of the chunk are added to the topic timestamp range, which is
    /// stored when the topic is finalized. The returned chunk must then be passed to
    /// [`HandleWriter::record_chunk`], otherwise it is missing from the database.
    pub async fn write(&mut self, batch: arrow::array::RecordBatch) -> Result<rw::SerializedChunk> {
        let chunk = self.writer.write(batch).await?;

        let first = types::Timestamp::from(chunk.metadata.first_sample_timestamp_ns);
        let last = types::Timestamp::from(chunk.metadata.last_sample_timestamp_ns);
        let range = self.timestamp_range;
        let start = range
            .and_then(|r| r.start)
            .map_or(first, |start| start.min(first));
        let end = range.and_then(|r| r.end).map_or(last, |end| end.max(last));
        self.timestamp_range = Some(types::TimestampRange::between(start, end));

        Ok(chunk)
    }

    /// Records a chunk returned by this writer's [`HandleWriter::write`] method in the database.
    ///
    /// Each chunk is recorded in its own transaction, so a chunk is either recorded with all its
    /// column statistics or not at all.
    ///
    /// # Errors
    ///
    /// Returns an error if the transaction cannot be opened, if the topic no longer exists, if the
    /// database rejects the chunk or its statistics, or if the transaction cannot be committed.
    pub async fn record_chunk(&mut self, chunk: rw::SerializedChunk) -> Result<()> {
        let mut tx = self.context.db.transaction().await?;

        crate::update_chunk_stats(
            &mut tx,
            &self.topic_uuid,
            &chunk.path,
            chunk.metadata,
            &self.ontology_tag,
            chunk.ontology_stats,
        )
        .await?;

        tx.commit().await?;

        Ok(())
    }

    /// Finalize the write procedure of the topic. The topic is locked and additional data are
    /// consolidated (e.g. metadata, timestamp bounds).
    ///
    /// Returns the properties of the finalized topic.
    pub async fn finalize(self) -> Result<types::TopicProperties> {
        // 1. Update topic record in database.
        let mut tx = self.context.db.transaction().await?;

        let topic_record =
            db::topic_find_by_id(&mut tx, self.topic_id)
                .await
                .map_err(|e| match e {
                    db::Error::NotFound => core::Error::not_found(self.topic_locator.to_string()),
                    _ => core::Error::internal(Some(format!("an error occurred during topic finalization while trying to access topic record {}", self.topic_locator))),
                })?;

        let topic_locator = topic_record.locator();

        // The range is taken from the bounds of the chunks written by this writer.
        // `ts_range` is unbounded only if no chunk has been written (only empty batches have
        // been sent), and its bounds are then stored as `NULL`.
        let ts_range = self
            .timestamp_range
            .unwrap_or_else(types::TimestampRange::unbounded);

        db::topic_update_index_timestamp_range(&mut tx, &topic_locator, ts_range).await?;

        // Check if topic has already been uploaded and finalized.
        if let Status::Finalized = internal::status(&topic_record).await? {
            Err(core::Error::topic_already_finalized(
                topic_locator.to_string(),
            ))?;
        }

        // Update completion timestamp
        let completed_at = types::Timestamp::now();
        db::topic_update_completion_tstamp(&mut tx, self.topic_id, completed_at.as_i64()).await?;

        tx.commit().await?;

        // 2. Update metadata in Store.
        let mut cx = self.context.db.connection();
        let mut topic_props = internal::properties(&mut cx, &topic_record).await?;
        topic_props.completed_at = Some(completed_at);

        let path_in_store = topic_record
            .path_in_store()
            .ok_or(Error::MissingDbData(format!(
                "No path in store set for topic {}",
                topic_locator
            )))?;

        metadata_write_to_store(
            &self.context,
            path_in_store.path_metadata().as_path(),
            topic_props.clone(),
            topic_record.user_metadata(),
        )
        .await?;

        Ok(topic_props)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use mosaicod_core::{self as core, types::NotificationType};
    use mosaicod_query as query;

    use super::*;
    use crate::{sequence, session};

    const RACE_TIMEOUT: Duration = Duration::from_secs(15);

    fn test_context(pool: db::testing::Pool) -> Context {
        let database = db::testing::Database::new(pool);
        let store = store::testing::Store::new_random_on_tmp().unwrap();
        let ts_gw = Arc::new(query::TimeseriesEngine::try_new((*store).clone(), 0).unwrap());

        Context::new((*store).clone(), (*database).clone(), ts_gw)
    }

    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn topic_create_and_delete(pool: db::testing::Pool) {
        let context = test_context(pool);

        let seq_locator = "test_sequence".parse::<types::SequenceLocator>().unwrap();

        sequence::try_create(&context, &seq_locator, None)
            .await
            .expect("Error creating sequence");

        let seq_record = db::sequence_find_by_locator(&mut context.db.connection(), &seq_locator)
            .await
            .unwrap();

        // Check sequence locator
        assert_eq!(*seq_record.locator(), *seq_locator);

        let (_, session_uuid) = session::try_create(&context, seq_record.locator().clone())
            .await
            .unwrap();

        let topic_locator = "test_sequence/test_topic"
            .parse::<types::TopicLocator>()
            .unwrap();

        let topic_uuid = try_create(
            &context,
            &topic_locator,
            &session_uuid,
            "dummy",
            types::Format::Default,
            None,
        )
        .await
        .expect("Unable to create topic");

        assert!(topic_uuid.is_valid());

        let topic_record = db::topic_find_by_locator(&mut context.db.connection(), &topic_locator)
            .await
            .unwrap();

        // Check topic locator.
        assert_eq!(topic_record.topic_id, 1);
        assert_eq!(topic_record.locator(), topic_locator);

        // Check path in store
        assert!(topic_record.path_in_store().is_none());

        // Check topic deletion.
        delete(&context, &topic_record.locator(), types::allow_data_loss())
            .await
            .unwrap();

        assert!(
            db::topic_find_by_locator(
                &mut context.db.connection(),
                &"test_sequence/test_topic".parse().unwrap()
            )
            .await
            .is_err()
        );
    }

    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn topic_notify_for_non_existent_topic(pool: db::testing::Pool) {
        let context = test_context(pool);

        let topic_locator = "test_sequence/ghost_topic"
            .parse::<types::TopicLocator>()
            .unwrap();

        let res = notify(
            &context,
            &topic_locator,
            NotificationType::Error,
            "test notification message",
        )
        .await
        .unwrap_err()
        .error();

        assert!(matches!(res.kind(), core::ErrorKind::NotFound(_)));
    }

    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn topic_notify_and_notify_purge(pool: db::testing::Pool) {
        let context = test_context(pool);

        let seq_locator = "test_sequence".parse::<types::SequenceLocator>().unwrap();

        sequence::try_create(&context, &seq_locator, None)
            .await
            .expect("Unable to create sequence");

        // Check if sequence was created
        let mut cx = context.db.connection();

        let sequence = db::sequence_find_by_locator(&mut cx, &seq_locator)
            .await
            .expect("Unable to find the created sequence");

        // Check sequence locator
        assert_eq!(*seq_locator, *sequence.locator());

        let (_, session_uuid) = session::try_create(&context, seq_locator.clone())
            .await
            .expect("Unable to create session");
        assert!(session_uuid.is_valid());

        // Create 2 topics and add notifications to the second one because it has an ID different from the sequence's one.

        let topic_locator: types::TopicLocator = "test_sequence/test_topic".parse().unwrap();

        try_create(
            &context,
            &topic_locator,
            &session_uuid,
            "dummy",
            types::Format::Default,
            None,
        )
        .await
        .expect("Unable to create topic");

        let topic_locator2: types::TopicLocator = "test_sequence/test_topic2".parse().unwrap();

        try_create(
            &context,
            &topic_locator2,
            &session_uuid,
            "dummy",
            types::Format::Default,
            None,
        )
        .await
        .expect("Unable to create topic");

        notify(
            &context,
            &topic_locator2,
            NotificationType::Error,
            "test notification message",
        )
        .await
        .expect("Error creating notification message");

        notify(
            &context,
            &topic_locator2,
            NotificationType::Error,
            "test notification message 2",
        )
        .await
        .expect("Error creating notification message");

        let topic = db::topic_find_by_locator(&mut cx, &topic_locator2)
            .await
            .expect("Unable to find the created topic");

        // Check if notifications were created on database.
        let notifications = db::topic_notifications_find_by_locator(&mut cx, &topic_locator2)
            .await
            .unwrap();

        assert_eq!(notifications.len(), 2);

        let first_notification = notifications.first().unwrap();
        assert_eq!(
            first_notification.msg.as_ref().unwrap(),
            "test notification message"
        );
        assert!(first_notification.uuid().is_valid());
        assert_eq!(first_notification.topic_id, topic.topic_id);

        let second_notification = notifications.last().unwrap();
        assert_eq!(
            second_notification.msg.as_ref().unwrap(),
            "test notification message 2"
        );
        assert!(second_notification.uuid().is_valid());
        assert_eq!(second_notification.topic_id, topic.topic_id);

        notification_purge(&context, &topic_locator2)
            .await
            .expect("Unable to purge notifications");

        // Check there are no more notifications on database.
        assert!(
            db::topic_notifications_find_by_locator(&mut cx, &topic_locator2)
                .await
                .unwrap()
                .is_empty()
        );
    }

    /// A topic whose upload has started (path_in_store set) but has no chunks yet must report an
    /// empty time window instead of failing, both for topic and sequence ranged info requests.
    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn topic_info_ranged_without_chunks(pool: db::testing::Pool) {
        let context = test_context(pool);

        let seq_locator = "test_sequence".parse::<types::SequenceLocator>().unwrap();
        sequence::try_create(&context, &seq_locator, None)
            .await
            .unwrap();
        let (_, session_uuid) = session::try_create(&context, seq_locator.clone())
            .await
            .unwrap();

        let topic_locator = "test_sequence/test_topic"
            .parse::<types::TopicLocator>()
            .unwrap();
        try_create(
            &context,
            &topic_locator,
            &session_uuid,
            "dummy",
            types::Format::Default,
            None,
        )
        .await
        .unwrap();

        // Simulate the start of a do_put: path_in_store is set, no chunk is written yet.
        let topic_record = db::topic_find_by_locator(&mut context.db.connection(), &topic_locator)
            .await
            .unwrap();
        assert!(
            db::topic_update_path_in_store_if_null(
                &mut context.db.connection(),
                topic_record.topic_id,
                types::TopicPathInStore::new(),
            )
            .await
            .unwrap()
        );

        let window = types::TimestampRange::between(0.into(), 1_000.into());

        let info = super::read_info(&context, &topic_locator, Some(window))
            .await
            .expect("ranged topic info must not fail without chunks");
        assert_eq!(info.time_window.row_count, 0);

        let topics = sequence::topics_read_info(&context, &seq_locator, Some(window), |_| true)
            .await
            .expect("ranged sequence info must not fail without chunks");
        assert_eq!(topics.len(), 1);
        assert_eq!(topics[0].time_window.row_count, 0);
    }

    /// Like [`test_context`], but also returns the temporary store, which must be kept alive
    /// by the test, so the test can manipulate the data files on disk.
    fn test_context_with_store(pool: db::testing::Pool) -> (Context, store::testing::Store) {
        // Chunk encoding reads the daemon parameters.
        mosaicod_config::testing::load();

        let database = db::testing::Database::new(pool);
        let store = store::testing::Store::new_random_on_tmp().unwrap();
        let ts_gw = Arc::new(query::TimeseriesEngine::try_new((*store).clone(), 0).unwrap());

        (
            Context::new((*store).clone(), (*database).clone(), ts_gw),
            store,
        )
    }

    fn test_schema() -> SchemaRef {
        Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new(
                core::constants::ARROW_SCHEMA_COLUMN_NAME_INDEX_TIMESTAMP,
                arrow::datatypes::DataType::Int64,
                false,
            ),
            arrow::datatypes::Field::new("value", arrow::datatypes::DataType::Float64, false),
        ]))
    }

    fn test_batch(timestamps: &[i64]) -> arrow::array::RecordBatch {
        let values: Vec<f64> = timestamps.iter().map(|t| *t as f64).collect();
        arrow::array::RecordBatch::try_new(
            test_schema(),
            vec![
                Arc::new(arrow::array::Int64Array::from(timestamps.to_vec())),
                Arc::new(arrow::array::Float64Array::from(values)),
            ],
        )
        .unwrap()
    }

    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn concurrent_topic_creations_share_the_session_lock(pool: db::testing::Pool) {
        let context = test_context(pool);
        let (id, _) = create_session_with_topics(&context, &[], false).await;
        let session = db::session_find_by_id(&mut context.db.connection(), id)
            .await
            .unwrap();
        let uuid = session.uuid();
        let mut tx = context.db.transaction().await.unwrap();
        let locked = db::session_lock_for_topic_create(&mut tx, &uuid)
            .await
            .unwrap();
        assert_eq!(locked, session);

        let locator = "test_sequence/topic".parse().unwrap();
        let create = try_create(
            &context,
            &locator,
            &uuid,
            "dummy",
            types::Format::Default,
            None,
        );
        tokio::time::timeout(RACE_TIMEOUT, create)
            .await
            .expect("creating one topic must not block another")
            .unwrap();
    }

    mod postgres {
        //! Tests that depend on PostgreSQL-specific constraints or lock contention.

        use super::*;

        const LOCK_POLL_INTERVAL: Duration = Duration::from_millis(10);

        #[sqlx::test(migrator = "db::testing::MIGRATOR")]
        #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
        async fn record_chunk_rolls_back_when_column_stats_are_rejected(pool: db::testing::Pool) {
            let (context, _store) = test_context_with_store(pool);
            let (locator, mut writer) = create_topic_writer(&context).await;
            let valid_path = write_chunk(&mut writer, &[10, 20]).await;

            let mut cx = context.db.connection();
            let topic = db::topic_find_by_locator(&mut cx, &locator).await.unwrap();
            let before = db::topic_get_stats(&mut cx, topic.topic_id).await.unwrap();
            assert_eq!(before.chunks_count, 1);
            assert_eq!(before.total_row_count, 2);

            let mut chunk = writer.write(test_batch(&[30, 40, 50])).await.unwrap();
            assert!(matches!(
                chunk.ontology_stats.cols.get("value"),
                Some(types::Stats::Numeric(_))
            ));
            chunk.ontology_stats.cols.insert(
                "invalid_text".into(),
                types::Stats::Textual(types::TextualStats {
                    null_count: -1,
                    ..types::TextualStats::default()
                }),
            );

            let err = writer.record_chunk(chunk).await.unwrap_err();
            assert!(matches!(err.error().kind(), core::ErrorKind::Internal(_)));
            assert!(
                format!("{err:?}").contains("column_chunk_textual_null_count_non_negative"),
                "{err:?}"
            );

            let after = db::topic_get_stats(&mut cx, topic.topic_id).await.unwrap();
            assert_eq!(after.chunks_count, before.chunks_count);
            assert_eq!(after.total_row_count, before.total_row_count);
            assert_eq!(after.total_size_bytes, before.total_size_bytes);
            assert_eq!(after.avg_bytes_per_row, before.avg_bytes_per_row);

            let filter = query::OntologyPredicateGroup::new(vec![
                (
                    query::OntologyField::try_new("dummy.value".into()).unwrap(),
                    query::Op::Geq(query::Value::Float(0.0)),
                    None,
                )
                    .into(),
            ]);
            let chunks = db::chunks_from_filters(&mut cx, filter, None)
                .await
                .unwrap();
            assert_eq!(chunks.len(), 1);
            assert_eq!(chunks[0].data_file(), valid_path.as_path());

            write_chunk(&mut writer, &[60, 70]).await;
            let stats = db::topic_get_stats(&mut cx, topic.topic_id).await.unwrap();
            assert_eq!(stats.chunks_count, 2);
            assert_eq!(stats.total_row_count, 4);
        }

        /// The caller must bound the wait because a missing lock leaves no waiter to observe.
        async fn wait_for_waiter(tx: &mut db::Tx<'_>, blocker: i32) -> i32 {
            loop {
                let waiter = db::testing::postgres::waiting_pid(tx, blocker)
                    .await
                    .unwrap();
                if let Some(pid) = waiter {
                    return pid;
                }
                tokio::time::sleep(LOCK_POLL_INTERVAL).await;
            }
        }

        /// Pauses the first operation until PostgreSQL confirms that the second is waiting for it.
        /// Both operations access the topic table after locking the session.
        async fn race_on_session<A, B>(
            database: &db::Database,
            first: impl Future<Output = Result<A>>,
            second: impl Future<Output = Result<B>>,
        ) -> (Result<A>, Result<B>) {
            let mut timeout_message = "first operation did not reach the topic table";
            tokio::time::timeout(RACE_TIMEOUT, async {
                let mut gate = database.transaction().await.unwrap();
                let pid = db::testing::postgres::lock_topic_table(&mut gate)
                    .await
                    .unwrap();
                tokio::pin!(first, second);
                let first_pid = tokio::select! {
                    result = &mut first => panic!(
                        "first operation ended before reaching the topic table: {outcome:?}",
                        outcome = result.map(|_| ())
                    ),
                    pid = wait_for_waiter(&mut gate, pid) => pid,
                };
                timeout_message = "second operation did not block on the session lock";
                tokio::select! {
                    result = &mut second => panic!(
                        "second operation did not wait for the session: {outcome:?}",
                        outcome = result.map(|_| ())
                    ),
                    _ = wait_for_waiter(&mut gate, first_pid) => (),
                }
                timeout_message = "session race did not finish after observing the session lock";
                gate.rollback().await.unwrap();
                futures::join!(first, second)
            })
            .await
            .expect(timeout_message)
        }

        #[sqlx::test(migrator = "db::testing::MIGRATOR")]
        #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
        async fn topic_creation_and_session_finalize_serialize(pool: db::testing::Pool) {
            let (context, _store) = test_context_with_store(pool);
            let sequence = "test_sequence".parse().unwrap();
            sequence::try_create(&context, &sequence, None)
                .await
                .unwrap();
            let (_, uuid) = session::try_create(&context, sequence).await.unwrap();
            let locator = "test_sequence/first".parse().unwrap();
            let (created, finalized) = Box::pin(race_on_session(
                &context.db,
                try_create(
                    &context,
                    &locator,
                    &uuid,
                    "dummy",
                    types::Format::Default,
                    None,
                ),
                session::finalize(&context, &uuid),
            ))
            .await;
            let topic = created.unwrap();
            let err = finalized
                .err()
                .expect("the new topic needs an upload")
                .error();
            assert!(matches!(err.kind(), core::ErrorKind::MissingDoPut(_)));

            let writer = writer(context.clone(), locator, &topic, test_schema())
                .await
                .unwrap();
            let err = tokio::time::timeout(RACE_TIMEOUT, session::finalize(&context, &uuid))
                .await
                .expect("session finalization blocked on an active upload")
                .err()
                .expect("upload still in progress")
                .error();
            assert!(matches!(
                err.kind(),
                core::ErrorKind::TopicUploadInProgress(_)
            ));
            writer.finalize().await.unwrap();

            let late = "test_sequence/late".parse().unwrap();
            let (finalized, created) = Box::pin(race_on_session(
                &context.db,
                session::finalize(&context, &uuid),
                try_create(
                    &context,
                    &late,
                    &uuid,
                    "dummy",
                    types::Format::Default,
                    None,
                ),
            ))
            .await;
            assert!(matches!(
                finalized.unwrap(),
                session::FinalizeOutcome::Finalized(_)
            ));
            let err = created.unwrap_err().error();
            assert!(matches!(
                err.kind(),
                core::ErrorKind::SessionAlreadyFinalized(_)
            ));
        }
    }

    /// Creates sequence, session and topic, and returns a writer for the topic.
    async fn create_topic_writer(context: &Context) -> (types::TopicLocator, HandleWriter) {
        let seq_locator = "test_sequence".parse::<types::SequenceLocator>().unwrap();
        sequence::try_create(context, &seq_locator, None)
            .await
            .unwrap();
        let (_, session_uuid) = session::try_create(context, seq_locator).await.unwrap();

        let topic_locator = "test_sequence/test_topic"
            .parse::<types::TopicLocator>()
            .unwrap();
        let topic_uuid = try_create(
            context,
            &topic_locator,
            &session_uuid,
            "dummy",
            types::Format::Default,
            None,
        )
        .await
        .unwrap();

        let writer = writer(
            context.clone(),
            topic_locator.clone(),
            &topic_uuid,
            test_schema(),
        )
        .await
        .unwrap();

        (topic_locator, writer)
    }

    /// Writes a chunk to the store and records it in the database, as `do_put` does.
    /// Returns the path of the chunk file in the store.
    async fn write_chunk(writer: &mut HandleWriter, timestamps: &[i64]) -> path::PathBuf {
        let chunk = writer.write(test_batch(timestamps)).await.unwrap();
        let path = chunk.path.clone();
        writer.record_chunk(chunk).await.unwrap();
        path
    }

    /// Finalizes the topic, checks that it is completed and returns its stored timestamp range.
    async fn finalize_and_get_range(
        context: &Context,
        locator: &types::TopicLocator,
        writer: HandleWriter,
    ) -> Option<types::TimestampRange> {
        writer.finalize().await.unwrap();

        let record = db::topic_find_by_locator(&mut context.db.connection(), locator)
            .await
            .unwrap();
        assert!(record.completion_timestamp().is_some());
        record.timestamp_range()
    }

    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn topic_finalize_stores_range_of_written_data(pool: db::testing::Pool) {
        let (context, _store) = test_context_with_store(pool);
        let (locator, mut writer) = create_topic_writer(&context).await;
        // Samples are not sorted within a chunk: the range is min..max, not first..last row.
        write_chunk(&mut writer, &[20, 10, 30]).await;
        write_chunk(&mut writer, &[50, 40]).await;

        let range = finalize_and_get_range(&context, &locator, writer).await;
        assert_eq!(
            range,
            Some(types::TimestampRange::between(10.into(), 50.into()))
        );
    }

    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn topic_finalize_without_chunks_stores_no_range(pool: db::testing::Pool) {
        let (context, _store) = test_context_with_store(pool);
        let (locator, writer) = create_topic_writer(&context).await;

        // Only empty batches sent: no chunk is written nor recorded.
        let range = finalize_and_get_range(&context, &locator, writer).await;
        assert_eq!(range, None);
    }

    /// Regression test for #1103: the store listing missed the newest chunk file, and the
    /// range computed from the store covered only the older chunks.
    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn topic_finalize_range_covers_chunk_missing_in_store(pool: db::testing::Pool) {
        let (context, store) = test_context_with_store(pool);
        let (locator, mut writer) = create_topic_writer(&context).await;
        write_chunk(&mut writer, &[10, 20, 30]).await;
        let newest = write_chunk(&mut writer, &[40, 50]).await;

        // The newest chunk is recorded in the database but its file is not visible in the store.
        std::fs::remove_file(store.root.join(&newest)).unwrap();

        let range = finalize_and_get_range(&context, &locator, writer).await;
        assert_eq!(
            range,
            Some(types::TimestampRange::between(10.into(), 50.into()))
        );
    }

    /// Aborting the session while a topic is being uploaded deletes the topic: the writer
    /// fails when it finalizes.
    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn topic_finalize_fails_after_session_abort(pool: db::testing::Pool) {
        let (context, _store) = test_context_with_store(pool);
        let (locator, mut writer) = create_topic_writer(&context).await;
        write_chunk(&mut writer, &[10, 20, 30]).await;

        let session_id = db::topic_find_by_locator(&mut context.db.connection(), &locator)
            .await
            .unwrap()
            .session_id;
        let session_uuid = db::session_find_by_id(&mut context.db.connection(), session_id)
            .await
            .unwrap()
            .uuid();
        session::abort(
            &context,
            &types::SessionAbortTarget::Uuid(session_uuid),
            types::allow_data_loss(),
        )
        .await
        .unwrap();

        let err = writer
            .finalize()
            .await
            .expect_err("Finalizing a topic of an aborted session must fail")
            .error();
        assert!(
            matches!(err.kind(), core::ErrorKind::NotFound(_)),
            "{err:?}"
        );
    }

    /// Finalization does not read the store: a topic whose data files can not be read is
    /// finalized with the range of its recorded chunks, not with an unbounded range.
    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn topic_finalize_does_not_read_store(pool: db::testing::Pool) {
        let (context, store) = test_context_with_store(pool);
        let (locator, mut writer) = create_topic_writer(&context).await;
        let missing = write_chunk(&mut writer, &[10, 20, 30]).await;
        let unreadable = write_chunk(&mut writer, &[40, 50]).await;

        std::fs::remove_file(store.root.join(&missing)).unwrap();
        std::fs::write(store.root.join(&unreadable), b"not a parquet file").unwrap();

        let range = finalize_and_get_range(&context, &locator, writer).await;
        assert_eq!(
            range,
            Some(types::TimestampRange::between(10.into(), 50.into()))
        );
    }

    /// Creates `test_sequence` with a session holding one topic for each name in `topics`.
    /// If `finalized` is true, the session is marked as finalized directly in the database.
    /// Returns the session id and the topic locators.
    async fn create_session_with_topics(
        context: &Context,
        topics: &[&str],
        finalized: bool,
    ) -> (i32, Vec<types::TopicLocator>) {
        let seq_locator = "test_sequence".parse::<types::SequenceLocator>().unwrap();
        sequence::try_create(context, &seq_locator, None)
            .await
            .unwrap();
        let (session_locator, session_uuid) =
            session::try_create(context, seq_locator).await.unwrap();

        let mut locators = Vec::new();
        for topic in topics {
            let locator = format!("test_sequence/{topic}")
                .parse::<types::TopicLocator>()
                .unwrap();
            try_create(
                context,
                &locator,
                &session_uuid,
                "dummy",
                types::Format::Default,
                None,
            )
            .await
            .unwrap();
            locators.push(locator);
        }

        let mut cx = context.db.connection();
        let session_id = db::session_find_by_locator(&mut cx, &session_locator)
            .await
            .unwrap()
            .session_id;
        if finalized {
            db::session_finalize(&mut cx, session_id, types::Timestamp::now().as_i64())
                .await
                .unwrap();
        }

        (session_id, locators)
    }

    async fn session_exists(context: &Context, session_id: i32) -> bool {
        match db::session_find_by_id(&mut context.db.connection(), session_id).await {
            Ok(_) => true,
            Err(db::Error::NotFound) => false,
            Err(e) => panic!("unexpected error: {e:?}"),
        }
    }

    /// Deleting the last topic of a finalized session removes the session too.
    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn topic_delete_last_topic_removes_finalized_session(pool: db::testing::Pool) {
        let context = test_context(pool);
        let (session_id, topics) = create_session_with_topics(&context, &["a", "b"], true).await;

        delete(&context, &topics[0], types::allow_data_loss())
            .await
            .unwrap();
        assert!(session_exists(&context, session_id).await);

        delete(&context, &topics[1], types::allow_data_loss())
            .await
            .unwrap();
        assert!(!session_exists(&context, session_id).await);
    }

    /// Deleting the last topic of an open session keeps the session: topics can still be added.
    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn topic_delete_last_topic_keeps_open_session(pool: db::testing::Pool) {
        let context = test_context(pool);
        let (session_id, topics) = create_session_with_topics(&context, &["a"], false).await;

        delete(&context, &topics[0], types::allow_data_loss())
            .await
            .unwrap();
        assert!(session_exists(&context, session_id).await);
    }

    /// Two concurrent deletes of the last two topics of a finalized session leave no session.
    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn topic_delete_concurrent_last_topics_remove_finalized_session(pool: db::testing::Pool) {
        let context = test_context(pool);
        let (session_id, topics) = create_session_with_topics(&context, &["a", "b"], true).await;

        let (first, second) = futures::join!(
            delete(&context, &topics[0], types::allow_data_loss()),
            delete(&context, &topics[1], types::allow_data_loss()),
        );
        first.unwrap();
        second.unwrap();

        assert!(!session_exists(&context, session_id).await);
    }

    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn sequence_read_info_matches_topic_read_info(pool: db::testing::Pool) {
        let (context, _store) = test_context_with_store(pool);
        let (_, topics) =
            create_session_with_topics(&context, &["finalized", "no_chunks", "hidden"], false)
                .await;
        let finalized = &topics[0];
        let uuid = db::topic_find_by_locator(&mut context.db.connection(), finalized)
            .await
            .unwrap()
            .uuid();
        let mut writer = writer(context.clone(), finalized.clone(), &uuid, test_schema())
            .await
            .unwrap();
        write_chunk(&mut writer, &[10, 20, 30]).await;
        write_chunk(&mut writer, &[40, 50]).await;
        writer.finalize().await.unwrap();

        let sequence = "test_sequence".parse::<types::SequenceLocator>().unwrap();
        let hidden = &topics[2];
        let window = types::TimestampRange::between(15.into(), 45.into());

        for (time_window, expected_rows) in [(None, 5), (Some(window), 3)] {
            let infos = sequence::topics_read_info(&context, &sequence, time_window, |locator| {
                locator != hidden
            })
            .await
            .unwrap();

            assert_eq!(infos.len(), 2);
            for info in &infos {
                assert_ne!(&info.locator, hidden);
                let single = super::read_info(&context, &info.locator, time_window)
                    .await
                    .unwrap();
                assert_eq!(format!("{info:?}"), format!("{single:?}"));
            }
            let rows: u64 = infos.iter().map(|info| info.time_window.row_count).sum();
            assert_eq!(rows, expected_rows);
        }
    }
}
