//! This module provides the high-level API for managing a persistent **Sequence**
//! entity within the application.

use std::collections::HashMap;
use std::path;

use mosaicod_core::{self as core, error::PublicError, error::PublicResult as Result, types};
use mosaicod_db as db;
use mosaicod_marshal as marshal;
use tracing::trace;

use super::{Context, session, topic};

/// Define sequence metadata type containing json user metadata.
pub type SequenceUserMetadata = marshal::JsonMetadataBlob;

pub(super) mod internal {
    use super::*;

    pub async fn metadata_write_to_store(
        context: &Context,
        path: &path::Path,
        metadata: SequenceUserMetadata,
    ) -> Result<()> {
        trace!("converting sequence metadata to bytes");
        let json_mdata = marshal::JsonSequenceMetadata {
            user_metadata: metadata,
        };
        let bytes: Vec<u8> = json_mdata.try_into()?;

        trace!("writing sequence metadata `{}` to store", path.display());

        context.store.write_bytes(&path, bytes).await?;

        Ok(())
    }

    /// Creates the [`types::SequenceInfo`] of the given sequence.
    pub async fn info(
        exe: &mut impl db::AsExec,
        sequence_record: &db::SequenceRecord,
    ) -> Result<types::SequenceInfo> {
        let sessions = db::sequence_find_all_sessions(exe, sequence_record.sequence_id).await?;

        let mut info = types::SequenceInfo {
            locator: sequence_record.locator(),
            created_at: sequence_record.creation_timestamp(),
            sessions: vec![],
        };

        for session_record in sessions {
            info.sessions
                .push(session::internal::metadata(exe, &session_record).await?);
        }

        Ok(info)
    }
}

/// Creates a new database entry for this sequence.
///
/// Once created the sequence is empty (it has only immutable user-defined metadata associated, if any).
/// Topics can be added later via uploading sessions.
///
/// If a record with the same locator already exists, the operation fails and
/// the database transaction is rolled back, restoring the previous state.
///
/// Returns the UUID of the newly created sequence.
pub async fn try_create(
    context: &Context,
    locator: &types::SequenceLocator,
    metadata: Option<SequenceUserMetadata>,
) -> Result<types::Uuid> {
    // Create a random name for the folder on Object Store.
    let path_in_store = types::SequencePathInStore::new();

    // 1. Create sequence in database.
    // Note: we want to prevent the newly created folder in the store from being marked as TO_DELETE by the cleanup routine.
    // That's why we create the DB record as first thing.
    let mut cx = context.db.connection();
    let record = db::sequence_create(
        &mut cx,
        locator,
        &path_in_store,
        metadata.clone().map(Into::into),
    )
    .await
    .map_err(|e| match e {
        db::Error::AlreadyExists => core::Error::already_exists(locator.to_string()),
        _ => e.error(),
    })?;

    // 2. If metadata are present, save them to Store too.
    if let Some(mdata) = metadata {
        let res = internal::metadata_write_to_store(
            context,
            path_in_store.path_metadata().as_path(),
            mdata,
        )
        .await;

        // Rollback: remove the newly created sequence from the database.
        if let Err(e) = res {
            let mut cx = context.db.connection();
            let delete_res =
                db::sequence_delete_by_id(&mut cx, record.sequence_id, types::allow_data_loss())
                    .await;

            // If the sequence is not in the DB it means that somebody else did the job for us,
            // then there is no need to throw this specific error.
            if !matches!(delete_res, Err(db::Error::NotFound)) {
                delete_res?
            }

            return Err(e);
        }
    }

    Ok(record.uuid())
}

/// Returns the page of sequences requested by `cmd`, each with the cursor
/// pointing just past it.
pub async fn page(
    context: &Context,
    cmd: &types::flight::ListFlightsCmd,
) -> Result<Vec<types::SequenceListEntry>> {
    let mut cx = context.db.connection();
    Ok(db::sequence_find_page(&mut cx, &cmd.start, cmd.limit).await?)
}

/// Add a notification to the sequence.
pub async fn notify(
    context: &Context,
    locator: &types::SequenceLocator,
    ntype: types::NotificationType,
    msg: &str,
) -> Result<types::Notification<types::SequenceLocator>> {
    if msg.contains('\0') {
        Err(core::Error::bad_request(
            "notification message cannot contain a NUL character".to_owned(),
        ))?;
    }

    // Note: no need to check the sequence existence for it is already done internally
    // by the DB constraints checks on the foreign key.
    let mut cx = context.db.connection();
    let notification = db::sequence_notification_create(&mut cx, locator, ntype, msg)
        .await
        .map_err(|e| match &e {
            db::Error::NotFound | db::Error::ForeignKeyViolation => {
                core::Error::not_found(locator.to_string())
            }
            _ => e.error(),
        })?;

    Ok(notification.into_notification(locator.clone()))
}

/// Returns a list of all notifications for the sequence.
///
/// # Errors
///
/// Returns a not found error if the sequence doesn't exist, and an error if the lookup fails.
pub async fn notification_list(
    context: &Context,
    locator: types::SequenceLocator,
) -> Result<Vec<types::Notification<types::SequenceLocator>>> {
    let mut cx = context.db.connection();

    ensure_exists(&mut cx, &locator).await?;
    let notifications = db::sequence_notifications_find_by_locator(&mut cx, &locator).await?;

    Ok(notifications
        .into_iter()
        .map(|n| n.into_notification(locator.clone()))
        .collect())
}

/// Deletes all the notifications associated with the sequence.
///
/// # Errors
///
/// Returns a not found error if the sequence doesn't exist, and an error if the deletion fails.
pub async fn notification_purge(context: &Context, locator: &types::SequenceLocator) -> Result<()> {
    let mut cx = context.db.connection();
    ensure_exists(&mut cx, locator).await?;
    db::sequence_notifications_purge(&mut cx, locator).await?;
    Ok(())
}

/// Checks that the sequence exists.
///
/// # Errors
///
/// Returns a not found error naming the sequence if it doesn't exist, and an error if the lookup
/// fails.
async fn ensure_exists(cx: &mut impl db::AsExec, locator: &types::SequenceLocator) -> Result<()> {
    db::sequence_find_by_locator(cx, locator)
        .await
        .map_err(|e| match e {
            db::Error::NotFound => core::Error::not_found(locator.to_string()),
            _ => e.error(),
        })?;
    Ok(())
}

/// Returns the information required to read the topics in the given sequence for which
/// `include` returns `true`.
/// Data statistics are computed over `time_window`, or over the entire topic if no window is provided.
pub async fn topics_read_info(
    context: &Context,
    locator: &types::SequenceLocator,
    time_window: Option<types::TimestampRange>,
    include: impl Fn(&types::TopicLocator) -> bool,
) -> Result<Vec<types::TopicReadInfo>> {
    let mut cx = context.db.connection();

    let sequence_record = db::sequence_find_by_locator(&mut cx, locator)
        .await
        .map_err(|e| match e {
            db::Error::NotFound => core::Error::not_found(locator.to_string()),
            _ => e.error(),
        })?;

    let topics: Vec<_> = db::sequence_find_all_topics(&mut cx, sequence_record.sequence_id)
        .await?
        .into_iter()
        .filter(|topic_record| include(&topic_record.locator()))
        .collect();

    let topic_ids: Vec<i32> = topics
        .iter()
        .map(|topic_record| topic_record.topic_id)
        .collect();
    let mut stats = db::topics_get_stats(&mut cx, &topic_ids).await?;

    let mut res = Vec::with_capacity(topics.len());
    for topic_record in &topics {
        let topic_stats = stats.remove(&topic_record.topic_id).unwrap_or_default();
        res.push(
            topic::internal::read_info(
                &context.timeseries_querier,
                topic_record,
                &topic_stats,
                time_window,
            )
            .await?,
        );
    }

    Ok(res)
}

/// Retrieves the [`types::SequenceInfo`] of the given sequences.
///
/// Returns one item per locator, in the same order: `None` if the sequence does not exist.
pub async fn info_batch(
    context: &Context,
    locators: &[types::SequenceLocator],
) -> Result<Vec<Option<types::SequenceInfo>>> {
    let mut cx = context.db.connection();
    let records = records_by_locator(&mut cx, locators).await?;

    let mut res = Vec::with_capacity(locators.len());
    for locator in locators {
        res.push(match records.get(&locator.to_string()) {
            Some(record) => Some(internal::info(&mut cx, record).await?),
            None => None,
        });
    }
    Ok(res)
}

/// Retrieves the user metadata of the given sequences.
///
/// Returns one item per locator, in the same order: `None` if the sequence does not exist,
/// `Some(None)` if it has no user metadata.
pub async fn user_metadata_batch(
    context: &Context,
    locators: &[types::SequenceLocator],
) -> Result<Vec<Option<Option<SequenceUserMetadata>>>> {
    let mut cx = context.db.connection();
    let records = records_by_locator(&mut cx, locators).await?;

    Ok(locators
        .iter()
        .map(|locator| {
            records
                .get(&locator.to_string())
                .map(db::SequenceRecord::user_metadata)
        })
        .collect())
}

/// Finds the sequences with the given locators, keyed by locator name.
async fn records_by_locator(
    exe: &mut impl db::AsExec,
    locators: &[types::SequenceLocator],
) -> Result<HashMap<String, db::SequenceRecord>> {
    Ok(db::sequence_find_by_locators(exe, locators)
        .await?
        .into_iter()
        .map(|record| (record.locator().to_string(), record))
        .collect())
}

/// Deletes a sequence and its notifications from the database.
///
/// The sequence must have no sessions, open or finalized: it fails with
/// [`core::ErrorKind::SequenceNotEmpty`] otherwise, and with [`core::ErrorKind::NotFound`] if the
/// sequence does not exist.
///
/// The [`types::DataLossToken`] is required since this function will lead to data loss.
pub async fn delete(
    context: &Context,
    locator: &types::SequenceLocator,
    allow_data_loss: types::DataLossToken,
) -> Result<()> {
    let mut cx = context.db.connection();

    // The database refuses to delete a sequence that still has sessions, also when one is
    // created concurrently, so no lock or separate check is needed.
    db::sequence_delete_by_locator(&mut cx, locator, allow_data_loss)
        .await
        .map_err(|e| match e {
            db::Error::NotFound => core::Error::not_found(locator.to_string()),
            db::Error::ForeignKeyViolation => core::Error::sequence_not_empty(locator.to_string()),
            _ => e.error(),
        })?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use mosaicod_core::types::NotificationType;
    use mosaicod_query as query;
    use mosaicod_store as store;
    use types::MetadataBlob;

    use super::*;

    fn test_context(pool: sqlx::Pool<db::DatabaseType>) -> Context {
        let database = db::testing::Database::new(pool);
        let store = store::testing::Store::new_random_on_tmp().unwrap();
        let ts_gw = Arc::new(query::TimeseriesEngine::try_new((*store).clone(), 0).unwrap());

        Context::new((*store).clone(), (*database).clone(), ts_gw)
    }

    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_sequence_create_and_delete(
        pool: sqlx::Pool<db::DatabaseType>,
    ) -> sqlx::Result<()> {
        let context = test_context(pool);

        let mdata = r#"{
            "driver" : "john",
            "weather": "sunny"
        }"#;
        dbg!(&mdata);
        let mdata = marshal::JsonMetadataBlob::try_from_str(mdata).unwrap();

        let seq_locator = "test_sequence".parse().unwrap();

        let seq_uuid = try_create(&context, &seq_locator, Some(mdata))
            .await
            .expect("Error creating sequence");

        assert!(seq_uuid.is_valid());

        // Check database user metadata
        let seq_record = db::sequence_find_by_locator(&mut context.db.connection(), &seq_locator)
            .await
            .unwrap();

        let user_mdata: serde_json::Value = seq_record
            .user_metadata()
            .expect("Unable to find user metadata in database record")
            .into();

        assert_eq!(user_mdata["driver"].as_str().unwrap(), "john");
        assert_eq!(user_mdata["weather"].as_str().unwrap(), "sunny");

        // Check sequence locator
        assert_eq!(seq_record.locator(), seq_locator);

        // Check path in store
        assert!(
            context
                .store
                .exists(seq_record.path_in_store().path_metadata())
                .await
                .unwrap()
        );

        let info = internal::info(&mut context.db.connection(), &seq_record)
            .await
            .unwrap();
        assert!(info.created_at.as_i64() > 0);
        assert!(info.sessions.is_empty());
        assert_eq!(info.locator, seq_locator);

        // Root path in store must be a valid ULID (excluded the sq_ prefix)
        assert!(
            seq_record.path_in_store().root().to_str().unwrap()[3..]
                .parse::<ulid::Ulid>()
                .is_ok()
        );

        delete(&context, &seq_locator, types::allow_data_loss())
            .await
            .expect("Unable to delete the sequence");

        Ok(())
    }

    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn sequence_notify_and_notification_purge(pool: sqlx::Pool<db::DatabaseType>) {
        let context = test_context(pool);

        let seq_locator = "test_sequence".parse::<types::SequenceLocator>().unwrap();

        try_create(&context, &seq_locator, None)
            .await
            .expect("Error creating sequence");

        let seq_record = db::sequence_find_by_locator(&mut context.db.connection(), &seq_locator)
            .await
            .unwrap();

        notify(
            &context,
            &seq_locator,
            NotificationType::Error,
            "test notification message",
        )
        .await
        .expect("Error creating notification");

        notify(
            &context,
            &seq_locator,
            NotificationType::Error,
            "test notification message 2",
        )
        .await
        .expect("Error creating notification");

        // Check if notifications were created on database.
        let mut cx = context.db.connection();
        let notifications = db::sequence_notifications_find_by_locator(&mut cx, &seq_locator)
            .await
            .unwrap();

        assert_eq!(notifications.len(), 2);

        let first_notification = notifications.first().unwrap();
        assert_eq!(
            first_notification.msg.as_ref().unwrap(),
            "test notification message"
        );
        assert!(first_notification.uuid().is_valid());
        assert_eq!(first_notification.sequence_id, seq_record.sequence_id);

        let second_notification = notifications.last().unwrap();
        assert_eq!(
            second_notification.msg.as_ref().unwrap(),
            "test notification message 2"
        );
        assert!(second_notification.uuid().is_valid());
        assert_eq!(second_notification.sequence_id, seq_record.sequence_id);

        notification_purge(&context, &seq_locator)
            .await
            .expect("Unable to purge notifications");

        // Check there are no more notifications on database.
        assert!(
            db::sequence_notifications_find_by_locator(&mut cx, &seq_locator)
                .await
                .unwrap()
                .is_empty()
        );
    }

    fn assert_kind(err: core::Error, expected: fn(&core::ErrorKind) -> bool) {
        assert!(expected(err.kind()), "{err:?}");
    }

    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn sequence_delete_not_found(pool: sqlx::Pool<db::DatabaseType>) {
        let context = test_context(pool);
        let seq_locator = "ghost_sequence".parse().unwrap();

        let err = delete(&context, &seq_locator, types::allow_data_loss())
            .await
            .unwrap_err()
            .error();
        assert_kind(err, |k| matches!(k, core::ErrorKind::NotFound(_)));
    }

    /// An open session blocks the delete even without topics: deleting the sequence must not
    /// remove an upload in progress.
    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn sequence_delete_fails_with_open_session(pool: sqlx::Pool<db::DatabaseType>) {
        let context = test_context(pool);
        let seq_locator: types::SequenceLocator = "test_sequence".parse().unwrap();
        try_create(&context, &seq_locator, None).await.unwrap();
        let (_, session_uuid) = session::try_create(&context, seq_locator.clone())
            .await
            .unwrap();

        let err = delete(&context, &seq_locator, types::allow_data_loss())
            .await
            .unwrap_err()
            .error();
        assert_kind(err, |k| matches!(k, core::ErrorKind::SequenceNotEmpty(_)));

        session::abort(
            &context,
            &types::SessionAbortTarget::Uuid(session_uuid),
            types::allow_data_loss(),
        )
        .await
        .unwrap();

        delete(&context, &seq_locator, types::allow_data_loss())
            .await
            .unwrap();
    }

    /// A finalized session blocks the delete until its topics are deleted, which removes it too.
    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn sequence_delete_fails_with_finalized_session(pool: sqlx::Pool<db::DatabaseType>) {
        let context = test_context(pool);
        let seq_locator: types::SequenceLocator = "test_sequence".parse().unwrap();
        try_create(&context, &seq_locator, None).await.unwrap();
        let (session_locator, session_uuid) = session::try_create(&context, seq_locator.clone())
            .await
            .unwrap();

        let topic_locator: types::TopicLocator = "test_sequence/topic".parse().unwrap();
        topic::try_create(
            &context,
            &topic_locator,
            &session_uuid,
            "dummy",
            types::Format::Default,
            None,
        )
        .await
        .unwrap();

        let mut cx = context.db.connection();
        let session_id = db::session_find_by_locator(&mut cx, &session_locator)
            .await
            .unwrap()
            .session_id;
        db::session_finalize(&mut cx, session_id, types::Timestamp::now().as_i64())
            .await
            .unwrap();

        let err = delete(&context, &seq_locator, types::allow_data_loss())
            .await
            .unwrap_err()
            .error();
        assert_kind(err, |k| matches!(k, core::ErrorKind::SequenceNotEmpty(_)));

        topic::delete(&context, &topic_locator, types::allow_data_loss())
            .await
            .unwrap();

        delete(&context, &seq_locator, types::allow_data_loss())
            .await
            .unwrap();
    }

    /// The notifications of a sequence do not block its delete and are removed with it.
    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn sequence_delete_removes_notifications(pool: sqlx::Pool<db::DatabaseType>) {
        let context = test_context(pool.clone());
        let seq_locator: types::SequenceLocator = "test_sequence".parse().unwrap();
        try_create(&context, &seq_locator, None).await.unwrap();
        notify(&context, &seq_locator, NotificationType::Error, "message")
            .await
            .unwrap();

        delete(&context, &seq_locator, types::allow_data_loss())
            .await
            .unwrap();

        let notifications: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM sequence_notification_t")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(notifications, 0);
    }

    /// A session created concurrently with the delete either blocks it, or fails because the
    /// sequence is gone: the delete never succeeds while leaving a session behind.
    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn sequence_delete_concurrent_session_create(pool: sqlx::Pool<db::DatabaseType>) {
        let context = test_context(pool);
        let seq_locator: types::SequenceLocator = "test_sequence".parse().unwrap();
        try_create(&context, &seq_locator, None).await.unwrap();

        let (deleted, created) = futures::join!(
            delete(&context, &seq_locator, types::allow_data_loss()),
            session::try_create(&context, seq_locator.clone()),
        );

        match (deleted, created) {
            (Ok(()), Err(err)) => {
                assert_kind(err.error(), |k| matches!(k, core::ErrorKind::NotFound(_)))
            }
            (Err(err), Ok(_)) => assert_kind(err.error(), |k| {
                matches!(k, core::ErrorKind::SequenceNotEmpty(_))
            }),
            (deleted, created) => panic!("unexpected outcome: {deleted:?}, {created:?}"),
        }
    }
}
