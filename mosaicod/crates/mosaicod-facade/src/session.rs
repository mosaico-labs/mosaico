//! A Session represents a new update session for adding topics to a target
//! sequence. It serves as a container for these new topic uploads,
//! ensuring that topics from previous sessions within the same sequence are not modified.
//! This provides a mechanism for versioning or snapshotting data.
//!
//! Multiple sessions can occur in parallel for the same sequence. Once a session is
//! finalized, no topic can be added to it and its topics can no longer be modified, but they
//! can still be deleted: deleting the last one removes the session too.

use mosaicod_core::error::PublicError;
use mosaicod_core::{self as core, error::PublicResult as Result, types};
use mosaicod_db as db;

use crate::{Context, topic};

pub(super) mod internal {
    use super::*;

    pub async fn metadata(
        exe: &mut impl db::AsExec,
        session_record: &db::SessionRecord,
    ) -> Result<types::SessionMetadata> {
        let topics = db::session_find_all_topics(exe, session_record.session_id)
            .await?
            .iter()
            .map(|tr| tr.locator())
            .collect();

        Ok(types::SessionMetadata {
            locator: session_record.locator(),
            created_at: session_record.creation_timestamp(),
            completed_at: session_record.completion_timestamp(),
            topics,
        })
    }
}

/// Creates a new session in the database for the given sequence.
///
/// Returns the locator and the UUID of the newly created session.
pub async fn try_create(
    context: &Context,
    sequence_locator: types::SequenceLocator,
) -> Result<(types::SessionLocator, types::Uuid)> {
    let session_locator = types::SessionLocator::new(sequence_locator.clone());
    let mut cx = context.db.connection();
    let session = db::session_create(&mut cx, &session_locator)
        .await
        .map_err(|e| match &e {
            db::Error::NotFound | db::Error::ForeignKeyViolation => {
                core::Error::not_found(sequence_locator.to_string())
            }
            _ => e.error(),
        })?;
    Ok((session_locator, session.uuid()))
}

/// Outcome of [`finalize`].
pub enum FinalizeOutcome {
    /// The session has been finalized: holds its metadata.
    Finalized(types::SessionMetadata),
    /// The session had no topics, so it has been deleted instead of being finalized.
    Discarded,
}

/// Finalizes the session, making it and all its associated data immutable.
///
/// Once a session is finalized, no more topics can be added to it. A session with no topics
/// holds nothing to keep, so it is deleted instead and [`FinalizeOutcome::Discarded`] is
/// returned.
pub async fn finalize(context: &Context, uuid: &types::Uuid) -> Result<FinalizeOutcome> {
    let mut tx = context.db.transaction().await?;

    // Getting this record with an exclusive lock prevents other concurrent session finalize on the
    // same session (if any) from making a mess.
    let session_record = db::session_find_by_uuid(&mut tx, uuid, db::RowLocking::Exclusive)
        .await
        .map_err(|e| match e {
            db::Error::NotFound => core::Error::not_found(format!("session with UUID {}", uuid)),
            _ => e.error(),
        })?;

    let session_locator = session_record.locator();

    // Return an error if session has already been finalized.
    if session_record.completion_timestamp().is_some() {
        Err(core::Error::session_already_finalized(
            session_locator.to_string(),
        ))?;
    }

    let topics = db::session_find_all_topics(&mut tx, session_record.session_id).await?;

    // A session without topics holds no data: delete it instead of finalizing it.
    if topics.is_empty() {
        db::session_abort_by_uuid(&mut tx, uuid, types::allow_data_loss()).await?;
        tx.commit().await?;
        return Ok(FinalizeOutcome::Discarded);
    }

    // If not all topics are finalized, return the locator of the first one still open.
    let mut topic_not_finalized = None;

    for topic_record in &topics {
        let status = topic::internal::status(topic_record).await?;
        if status != topic::Status::Finalized {
            topic_not_finalized = Some((topic_record.locator(), status));
            break;
        }
    }

    if let Some(topic_not_finalized) = topic_not_finalized {
        match topic_not_finalized {
            (locator, topic::Status::Empty) => {
                Err(core::Error::missing_doput(locator.to_string()))?
            }
            (locator, topic::Status::Uploading) => {
                Err(core::Error::topic_upload_in_progress(locator.to_string()))?
            }
            (_, topic::Status::Finalized) => (),
        }
    }

    let completed_at = types::Timestamp::now();
    db::session_finalize(&mut tx, session_record.session_id, completed_at.as_i64()).await?;

    tx.commit().await?;

    Ok(FinalizeOutcome::Finalized(types::SessionMetadata {
        locator: session_locator,
        topics: topics.iter().map(|t| t.locator()).collect(),
        created_at: session_record.creation_timestamp(),
        completed_at: Some(completed_at),
    }))
}

/// Returns the locator of the sequence of the session with the given UUID.
///
/// Returns a not found error if there is no such session.
pub async fn sequence_of(context: &Context, uuid: &types::Uuid) -> Result<types::SequenceLocator> {
    let mut cx = context.db.connection();
    match db::session_find_by_uuid(&mut cx, uuid, db::RowLocking::None).await {
        Ok(record) => Ok(record.locator().sequence),
        Err(db::Error::NotFound) => {
            Err(core::Error::not_found(format!("session with UUID {uuid}")).into())
        }
        Err(e) => Err(e.error().into()),
    }
}

/// Returns the locator of the sequence of the session to abort.
///
/// Returns a not found error if there is no such session.
pub async fn abort_target_sequence(
    context: &Context,
    session: &types::SessionAbortTarget,
) -> Result<types::SequenceLocator> {
    match session {
        types::SessionAbortTarget::Locator(locator) => Ok(locator.sequence.clone()),
        types::SessionAbortTarget::Uuid(uuid) => sequence_of(context, uuid).await,
    }
}

/// Aborts an open session, deleting it together with all its topics.
///
/// Topics still being uploaded are deleted too: their writers fail when they finalize.
///
/// Returns a not-found error if the session does not exist, and a
/// session-already-finalized error if the session has been finalized: the data of a
/// finalized session can only be removed by deleting its topics.
pub async fn abort(
    context: &Context,
    session: &types::SessionAbortTarget,
    allow_data_loss: types::DataLossToken,
) -> Result<()> {
    let mut cx = context.db.connection();

    // Checking whether the session is already finalized or not directly in the query prevents
    // a possible race with a concurrent finalize.
    let outcome = match session {
        types::SessionAbortTarget::Uuid(uuid) => {
            match db::session_abort_by_uuid(&mut cx, uuid, allow_data_loss).await {
                Err(db::Error::NotFound) => {
                    db::session_find_by_uuid(&mut cx, uuid, db::RowLocking::None)
                        .await
                        .map(Some)
                }
                aborted => aborted.map(|()| None),
            }
        }
        types::SessionAbortTarget::Locator(locator) => {
            match db::session_abort_by_locator(&mut cx, locator, allow_data_loss).await {
                Err(db::Error::NotFound) => db::session_find_by_locator(&mut cx, locator)
                    .await
                    .map(Some),
                aborted => aborted.map(|()| None),
            }
        }
    };

    match outcome {
        Ok(None) => Ok(()),
        Ok(Some(record)) => {
            Err(core::Error::session_already_finalized(record.locator().to_string()).into())
        }
        Err(db::Error::NotFound) => Err(core::Error::not_found(session.to_string()).into()),
        Err(e) => Err(e.error().into()),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use mosaicod_query as query;
    use mosaicod_store as store;

    use super::*;
    use crate::sequence;

    fn test_context(pool: sqlx::Pool<db::DatabaseType>) -> Context {
        let database = db::testing::Database::new(pool);
        let store = store::testing::Store::new_random_on_tmp().unwrap();
        let ts_gw = Arc::new(query::TimeseriesEngine::try_new((*store).clone(), 0).unwrap());

        Context::new((*store).clone(), (*database).clone(), ts_gw)
    }

    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_session_create_and_abort(pool: sqlx::Pool<db::DatabaseType>) -> sqlx::Result<()> {
        let context = test_context(pool);

        let seq_locator = "test_sequence".parse::<types::SequenceLocator>().unwrap();

        sequence::try_create(&context, &seq_locator, None)
            .await
            .expect("Error creating sequence");

        let seq_record = db::sequence_find_by_locator(&mut context.db.connection(), &seq_locator)
            .await
            .unwrap();

        let (session_locator, session_uuid) = try_create(&context, seq_record.locator().clone())
            .await
            .expect("Error creating session");

        assert_eq!(*session_locator.sequence, *seq_record.locator());

        let session_record =
            db::session_find_by_locator(&mut context.db.connection(), &session_locator)
                .await
                .unwrap();
        assert_eq!(session_record.session_id, 1);
        assert!(session_record.creation_timestamp().as_i64() > 0);
        assert!(session_record.completion_timestamp().is_none());

        abort(
            &context,
            &types::SessionAbortTarget::Uuid(session_uuid.clone()),
            types::allow_data_loss(),
        )
        .await
        .expect("Unable to abort session");

        db::session_find_by_uuid(
            &mut context.db.connection(),
            &session_uuid,
            db::RowLocking::None,
        )
        .await
        .unwrap_err();

        Ok(())
    }

    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_session_abort_finalized(pool: sqlx::Pool<db::DatabaseType>) -> sqlx::Result<()> {
        let context = test_context(pool);

        let seq_locator = "test_sequence".parse::<types::SequenceLocator>().unwrap();
        sequence::try_create(&context, &seq_locator, None)
            .await
            .expect("Error creating sequence");

        let (_, session_uuid) = try_create(&context, seq_locator)
            .await
            .expect("Error creating session");

        let session_record = db::session_find_by_uuid(
            &mut context.db.connection(),
            &session_uuid,
            db::RowLocking::None,
        )
        .await
        .unwrap();
        db::session_finalize(
            &mut context.db.connection(),
            session_record.session_id,
            types::Timestamp::now().as_i64(),
        )
        .await
        .unwrap();

        // Both ways of identifying the session must refuse to abort it.
        for session in [
            types::SessionAbortTarget::Uuid(session_uuid.clone()),
            types::SessionAbortTarget::Locator(session_record.locator()),
        ] {
            let err = abort(&context, &session, types::allow_data_loss())
                .await
                .expect_err("Aborting a finalized session must fail")
                .error();
            assert!(
                matches!(err.kind(), core::ErrorKind::SessionAlreadyFinalized(_)),
                "{err:?}"
            );
        }

        // The session is still there.
        db::session_find_by_uuid(
            &mut context.db.connection(),
            &session_uuid,
            db::RowLocking::None,
        )
        .await
        .expect("Finalized session must not be deleted");

        Ok(())
    }

    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_session_abort_not_found(pool: sqlx::Pool<db::DatabaseType>) -> sqlx::Result<()> {
        let context = test_context(pool);

        let seq_locator = "test_sequence".parse::<types::SequenceLocator>().unwrap();
        sequence::try_create(&context, &seq_locator, None)
            .await
            .expect("Error creating sequence");

        let (session_locator, session_uuid) = try_create(&context, seq_locator)
            .await
            .expect("Error creating session");

        // Abort by locator, then both ways of identifying the session find nothing.
        let by_locator = types::SessionAbortTarget::Locator(session_locator);
        abort(&context, &by_locator, types::allow_data_loss())
            .await
            .expect("Unable to abort session");

        for session in [by_locator, types::SessionAbortTarget::Uuid(session_uuid)] {
            let err = abort(&context, &session, types::allow_data_loss())
                .await
                .expect_err("Aborting a missing session must fail")
                .error();
            assert!(
                matches!(err.kind(), core::ErrorKind::NotFound(_)),
                "{err:?}"
            );
        }

        Ok(())
    }

    /// Finalizing a session with no topics deletes it instead.
    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_session_finalize_empty_discards(pool: sqlx::Pool<db::DatabaseType>) {
        let context = test_context(pool);
        let seq_locator = "test_sequence".parse::<types::SequenceLocator>().unwrap();
        sequence::try_create(&context, &seq_locator, None)
            .await
            .unwrap();
        let (session_locator, session_uuid) =
            try_create(&context, seq_locator.clone()).await.unwrap();

        let outcome = finalize(&context, &session_uuid).await.unwrap();
        assert!(matches!(outcome, FinalizeOutcome::Discarded));

        let res = db::session_find_by_locator(&mut context.db.connection(), &session_locator).await;
        assert!(matches!(res, Err(db::Error::NotFound)));

        // The sequence has no sessions left, so it can be deleted.
        sequence::delete(&context, &seq_locator, types::allow_data_loss())
            .await
            .unwrap();
    }
}
