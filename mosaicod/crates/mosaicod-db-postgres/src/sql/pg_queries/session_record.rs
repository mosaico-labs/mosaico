use mosaicod_core::types;
use tracing::{trace, warn};

use crate::{
    Error,
    core::{AsExec, Sealed, Tx},
    sql::schema,
};

pub async fn session_create(
    exe: &mut impl AsExec,
    locator: &types::SessionLocator,
) -> Result<schema::SessionRecord, Error> {
    trace!("creating a new session with locator: {}", locator);

    let res = sqlx::query_as!(
        schema::SessionRecord,
        r#"
            INSERT INTO session_t (locator_name, session_uuid, creation_unix_tstamp, sequence_id)
            SELECT $1, $2, $3, seq.sequence_id
            FROM sequence_t AS seq
            WHERE seq.locator_name = $4
            RETURNING *
            "#,
        locator.to_string(),
        uuid::Uuid::from(types::Uuid::new()),
        types::Timestamp::now().as_i64(),
        locator.sequence.to_string()
    )
    .fetch_one(exe.as_exec())
    .await?;

    Ok(res)
}

/// Finds a session by its numeric ID.
///
/// # Errors
///
/// Returns [`Error::NotFound`] if no session has this ID or [`Error::BackendError`]
/// if the query fails.
pub async fn session_find_by_id(
    exe: &mut impl AsExec,
    id: i32,
) -> Result<schema::SessionRecord, Error> {
    trace!("searching session by id `{}`", id);
    Ok(sqlx::query_as!(
        schema::SessionRecord,
        "SELECT * FROM session_t WHERE session_id = $1",
        id
    )
    .fetch_one(exe.as_exec())
    .await?)
}

/// Finds a session by its UUID.
///
/// # Errors
///
/// Returns [`Error::NotFound`] if no session has this UUID or [`Error::BackendError`]
/// if the query fails.
pub async fn session_find_by_uuid(
    exe: &mut impl AsExec,
    uuid: &types::Uuid,
) -> Result<schema::SessionRecord, Error> {
    trace!("searching session by uuid `{}`", uuid);
    Ok(sqlx::query_as!(
        schema::SessionRecord,
        "SELECT * FROM session_t WHERE session_uuid = $1",
        uuid.as_ref()
    )
    .fetch_one(exe.as_exec())
    .await?)
}

/// Locks and returns the session with this UUID for topic creation.
///
/// Other topic creations may acquire the same lock concurrently. Finalizing or
/// aborting the session and deleting topics must wait until `tx` commits or rolls
/// back. The caller must check whether the session was already finalized.
///
/// # Examples
///
/// ```
/// # use mosaicod_db_postgres as db;
/// # async fn example(database: &db::Database, uuid: &mosaicod_core::types::Uuid) -> Result<(), db::Error> {
/// let mut tx = database.transaction().await?;
/// let session = db::session_lock_for_topic_create(&mut tx, uuid).await?;
/// # Ok(())
/// # }
/// ```
///
/// A plain connection would release the lock as soon as the query finishes.
///
/// ```compile_fail,E0308
/// # use mosaicod_db_postgres as db;
/// # async fn example(database: &db::Database, uuid: &mosaicod_core::types::Uuid) -> Result<(), db::Error> {
/// let mut cx = database.connection();
/// let session = db::session_lock_for_topic_create(&mut cx, uuid).await?;
/// # Ok(())
/// # }
/// ```
///
/// # Errors
///
/// Returns [`Error::NotFound`] if the session is missing or [`Error::BackendError`]
/// if the query fails.
pub async fn session_lock_for_topic_create(
    tx: &mut Tx<'_>,
    uuid: &types::Uuid,
) -> Result<schema::SessionRecord, Error> {
    trace!("locking session `{uuid}` for topic creation");
    Ok(sqlx::query_as!(
        schema::SessionRecord,
        "SELECT * FROM session_t WHERE session_uuid = $1 FOR SHARE",
        uuid.as_ref()
    )
    .fetch_one(tx.as_exec())
    .await?)
}

/// Locks and returns the session with this UUID for finalization.
///
/// Waits for pending topic creations and deletions to finish. No topics can
/// be added or removed until `tx` commits or rolls back.
///
/// # Examples
///
/// ```
/// # use mosaicod_db_postgres as db;
/// # async fn example(database: &db::Database, uuid: &mosaicod_core::types::Uuid) -> Result<(), db::Error> {
/// let mut tx = database.transaction().await?;
/// let session = db::session_lock_for_finalize(&mut tx, uuid).await?;
/// # Ok(())
/// # }
/// ```
///
/// A plain connection would release the lock as soon as the query finishes.
///
/// ```compile_fail,E0308
/// # use mosaicod_db_postgres as db;
/// # async fn example(database: &db::Database, uuid: &mosaicod_core::types::Uuid) -> Result<(), db::Error> {
/// let mut cx = database.connection();
/// let session = db::session_lock_for_finalize(&mut cx, uuid).await?;
/// # Ok(())
/// # }
/// ```
///
/// # Errors
///
/// Returns [`Error::NotFound`] if the session is missing or [`Error::BackendError`]
/// if the query fails.
pub async fn session_lock_for_finalize(
    tx: &mut Tx<'_>,
    uuid: &types::Uuid,
) -> Result<schema::SessionRecord, Error> {
    trace!("locking session `{uuid}` for finalization");
    Ok(sqlx::query_as!(
        schema::SessionRecord,
        "SELECT * FROM session_t WHERE session_uuid = $1 FOR UPDATE",
        uuid.as_ref()
    )
    .fetch_one(tx.as_exec())
    .await?)
}

/// Locks and returns the session with this numeric ID for topic deletion.
///
/// Finalization, topic creation and other deletions wait until `tx` commits or
/// rolls back, so the last deletion can remove an empty finalized session.
///
/// # Examples
///
/// ```
/// # use mosaicod_db_postgres as db;
/// # async fn example(database: &db::Database, id: i32) -> Result<(), db::Error> {
/// let mut tx = database.transaction().await?;
/// let session = db::session_lock_for_topic_delete(&mut tx, id).await?;
/// # Ok(())
/// # }
/// ```
///
/// A plain connection would release the lock as soon as the query finishes.
///
/// ```compile_fail,E0308
/// # use mosaicod_db_postgres as db;
/// # async fn example(database: &db::Database, id: i32) -> Result<(), db::Error> {
/// let mut cx = database.connection();
/// let session = db::session_lock_for_topic_delete(&mut cx, id).await?;
/// # Ok(())
/// # }
/// ```
///
/// # Errors
///
/// Returns [`Error::NotFound`] if the session is missing or [`Error::BackendError`]
/// if the query fails.
pub async fn session_lock_for_topic_delete(
    tx: &mut Tx<'_>,
    id: i32,
) -> Result<schema::SessionRecord, Error> {
    trace!("locking session with id `{id}` for topic deletion");
    Ok(sqlx::query_as!(
        schema::SessionRecord,
        "SELECT * FROM session_t WHERE session_id = $1 FOR UPDATE",
        id
    )
    .fetch_one(tx.as_exec())
    .await?)
}

/// Find a sequence given its locator.
pub async fn session_find_by_locator(
    exe: &mut impl AsExec,
    session_locator: &types::SessionLocator,
) -> Result<schema::SessionRecord, Error> {
    trace!("searching session by locator name `{}`", session_locator);
    let res = sqlx::query_as!(
        schema::SessionRecord,
        "SELECT * FROM session_t WHERE locator_name=$1",
        session_locator.to_string()
    )
    .fetch_one(exe.as_exec())
    .await?;

    Ok(res)
}

/// Returns true if the session has already been finalized.
pub async fn session_finalized(exe: &mut impl AsExec, session_id: i32) -> Result<bool, Error> {
    trace!("session (id=`{}`) locked? ", session_id);
    let finalized = sqlx::query_scalar!(
        r#"SELECT (completion_unix_tstamp IS NOT NULL) AS "finalized!" FROM session_t WHERE session_id=$1"#,
        session_id
    )
        .fetch_one(exe.as_exec())
        .await?;
    Ok(finalized)
}

/// Deletes the session with the given UUID, only if it has not been finalized. The session's
/// topics are deleted with it.
///
/// Returns [`Error::NotFound`] if no open session has that UUID: either the session does not
/// exist or it has been finalized.
///
/// This function requires a [`DataLossToken`](types::DataLossToken) because it permanently
/// removes the session and its topics from the database.
pub async fn session_abort_by_uuid(
    exe: &mut impl AsExec,
    uuid: &types::Uuid,
    _: types::DataLossToken,
) -> Result<(), Error> {
    warn!("(data loss) aborting session with uuid `{}`", uuid);

    let result = sqlx::query!(
        "DELETE FROM session_t WHERE session_uuid=$1 AND completion_unix_tstamp IS NULL",
        uuid.as_ref()
    )
    .execute(exe.as_exec())
    .await?;

    if result.rows_affected() == 0 {
        return Err(Error::NotFound);
    }

    Ok(())
}

/// Deletes the session with the given locator, only if it has not been finalized. The
/// session's topics are deleted with it.
///
/// Returns [`Error::NotFound`] if no open session has that locator: either the session does
/// not exist or it has been finalized.
///
/// This function requires a [`DataLossToken`](types::DataLossToken) because it permanently
/// removes the session and its topics from the database.
pub async fn session_abort_by_locator(
    exe: &mut impl AsExec,
    locator: &types::SessionLocator,
    _: types::DataLossToken,
) -> Result<(), Error> {
    warn!("(data loss) aborting session `{}`", locator);

    let result = sqlx::query!(
        "DELETE FROM session_t WHERE locator_name=$1 AND completion_unix_tstamp IS NULL",
        locator.to_string()
    )
    .execute(exe.as_exec())
    .await?;

    if result.rows_affected() == 0 {
        return Err(Error::NotFound);
    }

    Ok(())
}

/// Deletes the session with the given id, only if it has been finalized and has no topics left.
///
/// Returns `true` if the session was deleted, `false` if it is still open, still has topics or
/// does not exist.
///
/// Call [`session_lock_for_topic_delete`] in the same transaction before deleting the topic.
/// Otherwise, concurrent deletions may each see the other topic and leave an empty session behind.
pub async fn session_delete_if_finalized_and_empty(
    exe: &mut impl AsExec,
    session_id: i32,
) -> Result<bool, Error> {
    trace!(
        "deleting session (id=`{}`) if finalized and empty",
        session_id
    );

    let result = sqlx::query!(
        r#"
            DELETE FROM session_t
            WHERE session_id = $1
              AND completion_unix_tstamp IS NOT NULL
              AND NOT EXISTS (SELECT 1 FROM topic_t WHERE session_id = $1)
        "#,
        session_id
    )
    .execute(exe.as_exec())
    .await?;

    Ok(result.rows_affected() != 0)
}

/// Find all topic associated with a session.
pub async fn session_find_all_topics(
    exe: &mut impl AsExec,
    id: i32,
) -> Result<Vec<schema::TopicRecord>, Error> {
    trace!("searching topics for session with id `{}`", id);
    Ok(sqlx::query_as!(
        schema::TopicRecord,
        r#"SELECT * FROM topic_t WHERE session_id = $1"#,
        id,
    )
    .fetch_all(exe.as_exec())
    .await?)
}

/// Tries to update completion_unix_tstamp column for the given session.
///
/// Returns False if the value was already set, otherwise True.
pub async fn session_finalize(
    exe: &mut impl AsExec,
    session_id: i32,
    completion_ts: i64,
) -> Result<bool, Error> {
    trace!("finalizing session '{}' at '{}'", completion_ts, session_id);
    let res = sqlx::query!(
        r#"
            UPDATE session_t
            SET completion_unix_tstamp = $1
            WHERE session_id = $2
            "#,
        completion_ts,
        session_id,
    )
    .execute(exe.as_exec())
    .await?;

    Ok(res.rows_affected() != 0)
}

#[cfg(test)]
mod tests {
    use sqlx::Pool;

    use super::*;
    use crate::{
        UNREGISTERED,
        core::{DatabaseType, testing},
        sequence_create, topic_create, topic_delete,
    };

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_session_create(pool: Pool<DatabaseType>) {
        let database = testing::Database::new(pool);

        let mut cx = database.connection();

        let seq_record = sequence_create(
            &mut cx,
            &"my_sequence".parse().unwrap(),
            &"/my/path/in/store".to_owned().into(),
            None,
        )
        .await
        .unwrap();

        let session_locator = types::SessionLocator::new(seq_record.locator());

        let session_record = session_create(&mut cx, &session_locator).await.unwrap();

        assert_ne!(session_record.session_id, UNREGISTERED);
        assert_eq!(session_record.sequence_id, seq_record.sequence_id);
        assert_eq!(session_record.locator(), session_locator);
        assert_eq!(session_record.completion_unix_tstamp, None);
        assert!(session_record.creation_unix_tstamp <= types::Timestamp::now().as_i64());
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_session_create_with_non_existent_sequence(pool: Pool<DatabaseType>) {
        let database = testing::Database::new(pool);

        let mut cx = database.connection();

        let seq_locator = "ghost_sequence".parse::<types::SequenceLocator>().unwrap();

        let session_locator = types::SessionLocator::new(seq_locator);

        let err = session_create(&mut cx, &session_locator).await.unwrap_err();

        assert!(matches!(err, Error::NotFound));
    }

    /// Creates a session of `sequence` with one topic for each name in `topics`, and finalizes
    /// it if `finalized` is true.
    async fn create_session(
        exe: &mut impl AsExec,
        sequence: &types::SequenceLocator,
        topics: &[&str],
        finalized: bool,
    ) -> schema::SessionRecord {
        let session = session_create(exe, &types::SessionLocator::new(sequence.clone()))
            .await
            .unwrap();

        for topic in topics {
            topic_create(
                exe,
                &format!("{sequence}/{topic}").parse().unwrap(),
                session.uuid(),
                "",
                "",
                None,
                None,
            )
            .await
            .unwrap();
        }

        if finalized {
            session_finalize(exe, session.session_id, types::Timestamp::now().as_i64())
                .await
                .unwrap();
        }

        session
    }

    async fn create_sequence(exe: &mut impl AsExec) -> types::SequenceLocator {
        let locator: types::SequenceLocator = "my_sequence".parse().unwrap();
        sequence_create(exe, &locator, &"/my/path/in/store".to_owned().into(), None)
            .await
            .unwrap();
        locator
    }

    async fn session_exists(exe: &mut impl AsExec, session_id: i32) -> bool {
        match session_find_by_id(exe, session_id).await {
            Ok(_) => true,
            Err(Error::NotFound) => false,
            Err(e) => panic!("unexpected error: {e:?}"),
        }
    }

    #[sqlx::test(migrator = "testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_session_lock_for_topic_delete_holds_until_commit(pool: testing::Pool) {
        let database = testing::Database::new(pool);
        let mut cx = database.connection();
        let sequence = create_sequence(&mut cx).await;
        let session = create_session(&mut cx, &sequence, &[], false).await;
        let mut tx = database.transaction().await.unwrap();

        let locked = session_lock_for_topic_delete(&mut tx, session.session_id)
            .await
            .unwrap();
        assert_eq!(locked.session_id, session.session_id);

        let available = || {
            sqlx::query_scalar::<_, i32>(
                "SELECT session_id FROM session_t WHERE session_id = $1 FOR KEY SHARE SKIP LOCKED",
            )
            .bind(session.session_id)
        };
        let unlocked = available().fetch_optional(cx.as_exec()).await.unwrap();
        assert_eq!(unlocked, None);

        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            let by_id = session_find_by_id(&mut cx, session.session_id)
                .await
                .unwrap();
            assert_eq!(by_id, session);
            let by_uuid = session_find_by_uuid(&mut cx, &session.uuid())
                .await
                .unwrap();
            assert_eq!(by_uuid, session);
        })
        .await
        .expect("ordinary session reads should not wait for the deletion lock");

        tx.commit().await.unwrap();
        assert_eq!(
            available().fetch_one(cx.as_exec()).await.unwrap(),
            session.session_id
        );
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_session_delete_if_finalized_and_empty(pool: Pool<DatabaseType>) {
        let database = testing::Database::new(pool);
        let mut cx = database.connection();

        let sequence = create_sequence(&mut cx).await;
        let finalized_empty = create_session(&mut cx, &sequence, &["a"], true).await;
        topic_delete(
            &mut cx,
            &format!("{sequence}/a").parse().unwrap(),
            types::allow_data_loss(),
        )
        .await
        .unwrap();
        let finalized_with_topics = create_session(&mut cx, &sequence, &["b"], true).await;
        let open_empty = create_session(&mut cx, &sequence, &[], false).await;

        assert!(
            session_delete_if_finalized_and_empty(&mut cx, finalized_empty.session_id)
                .await
                .unwrap()
        );
        assert!(!session_exists(&mut cx, finalized_empty.session_id).await);

        for kept in [&finalized_with_topics, &open_empty] {
            assert!(
                !session_delete_if_finalized_and_empty(&mut cx, kept.session_id)
                    .await
                    .unwrap()
            );
            assert!(session_exists(&mut cx, kept.session_id).await);
        }
    }
}
