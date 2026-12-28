use tracing::trace;

use crate::{
    Error,
    core::{AsExec, Sealed, Tx},
    sql::schema,
};

/// Acquires a transaction-level advisory lock to prevent race conditions. The caller must run
/// this on a connection held open for the duration of a single transaction: if run through a
/// bare pooled connection, each statement below is auto-committed separately, and the lock is
/// useless.
pub async fn acquire_transaction_lock(exe: &mut Tx<'_>, lock_id: i64) -> Result<(), Error> {
    sqlx::query!(r#"SELECT pg_advisory_xact_lock($1)"#, lock_id)
        .execute(exe.as_exec())
        .await?;

    Ok(())
}

/// Creates a new cleanup log entry, leaving end timestamp column empty.
///
/// `instance_id` identifies the instance (see `instance_registry_t`) performing this run, if
/// it registered itself.
pub async fn cleanup_log_create(
    exe: &mut impl AsExec,
    start_unix_tstamp_secs: i64,
    instance_id: Option<i32>,
) -> Result<schema::CleanupLogRecord, Error> {
    trace!(
        "creating a new cleanup log record starting at {}, instance {:?}",
        start_unix_tstamp_secs, instance_id
    );

    let res = sqlx::query_as!(
        schema::CleanupLogRecord,
        r#"
            INSERT INTO cleanup_log_t (start_unix_tstamp_secs, marked_folders, deleted_folders, failed_folders, instance_id)
            VALUES ($1, '[]'::jsonb, '[]'::jsonb, '[]'::jsonb, $2)
            RETURNING *
            "#,
        start_unix_tstamp_secs,
        instance_id,
    )
        .fetch_one(exe.as_exec())
        .await?;

    Ok(res)
}

/// Retrieves cleanup log history.
///
/// `limit` sets the number of rows to retrieve.
///
/// Returns an empty vector if no cleanup operation has been started yet.
/// First item in the vector is the most recent log.
pub async fn cleanup_log_history(
    exe: &mut impl AsExec,
    limit: u16,
) -> Result<Vec<schema::CleanupLogRecord>, Error> {
    trace!(
        "retrieving cleanup log history, limited to {} records",
        limit
    );

    let res = sqlx::query_as!(
        schema::CleanupLogRecord,
        r#"SELECT * FROM cleanup_log_t ORDER BY start_unix_tstamp_secs DESC LIMIT $1"#,
        limit as i64
    )
    .fetch_all(exe.as_exec())
    .await?;

    Ok(res)
}

/// Retrieves the most recent cleanup log (even if it's still running).
///
/// Returns None if no cleanup operation has been started yet.
pub async fn cleanup_log_latest(
    exe: &mut impl AsExec,
) -> Result<Option<schema::CleanupLogRecord>, Error> {
    Ok(cleanup_log_history(exe, 1).await?.into_iter().next())
}

/// Closes the given cleanup log entry, setting its end timestamp.
///
/// Returns False if the log was already closed, True otherwise.
pub async fn cleanup_log_close(
    exe: &mut impl AsExec,
    cleanup_id: i32,
    end_unix_tstamp_secs: i64,
    marked_folders: &Vec<String>,
    unmarked_folders: &Vec<String>,
    deleted_folders: &Vec<String>,
    failed_folders: &Vec<(String, String)>,
) -> Result<bool, Error> {
    trace!(
        "closing cleanup log {}. End timestamp: `{}`",
        cleanup_id, end_unix_tstamp_secs
    );
    let res = sqlx::query!(
        "UPDATE cleanup_log_t
         SET end_unix_tstamp_secs = $1, marked_folders = $2, unmarked_folders = $3, deleted_folders = $4, failed_folders = $5
         WHERE cleanup_id = $6 AND end_unix_tstamp_secs IS NULL",
        end_unix_tstamp_secs,
        serde_json::to_value(marked_folders)?,
        serde_json::to_value(unmarked_folders)?,
        serde_json::to_value(deleted_folders)?,
        serde_json::to_value(failed_folders)?,
        cleanup_id,
    )
        .execute(exe.as_exec())
        .await?;

    Ok(res.rows_affected() != 0)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use sqlx::Pool;
    use tokio::time::{sleep, timeout};

    use super::*;
    use crate::{
        core::{DatabaseType, testing},
        sql::pg_queries::test_helpers::WAIT_TIMEOUT,
    };

    const LOCK_ID: i64 = 1;
    const POLL_INTERVAL: Duration = Duration::from_millis(10);

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_cleanup_log_create(pool: Pool<DatabaseType>) -> sqlx::Result<()> {
        let start_ts = jiff::Timestamp::now().as_second();
        let database = testing::Database::new(pool);
        let rrecord = cleanup_log_create(&mut database.connection(), start_ts, None)
            .await
            .unwrap();

        assert_eq!(start_ts, rrecord.start_unix_tstamp_secs);
        assert!(rrecord.end_unix_tstamp_secs.is_none());
        assert!(rrecord.marked_folders().is_empty());
        assert!(rrecord.unmarked_folders().is_empty());
        assert!(rrecord.deleted_folders().is_empty());
        assert!(rrecord.failed_folders().is_empty());
        assert!(rrecord.instance_id.is_none());

        Ok(())
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_cleanup_log_create_with_instance(pool: Pool<DatabaseType>) {
        let database = testing::Database::new(pool);
        let mut cx = database.connection();

        let now = jiff::Timestamp::now().as_second();
        let instance = crate::sql::pg_queries::instance_registry_create(
            &mut cx,
            mosaicod_core::types::InstanceKind::Cleanup,
            "host-a",
            123,
            now,
            true,
        )
        .await
        .unwrap();

        let record = cleanup_log_create(&mut cx, now, Some(instance.instance_id))
            .await
            .unwrap();

        assert_eq!(record.instance_id, Some(instance.instance_id));
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_cleanup_log_latest(pool: Pool<DatabaseType>) {
        let database = testing::Database::new(pool);

        let mut cx = database.connection();

        // Check with no logs.
        assert!(cleanup_log_latest(&mut cx).await.unwrap().is_none());

        // Check with one log.
        let start_ts = jiff::Timestamp::now().as_second();
        cleanup_log_create(&mut cx, start_ts, None).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;

        let latest_log = cleanup_log_latest(&mut cx).await.unwrap().unwrap();
        assert_eq!(latest_log.cleanup_id, 1);
        assert!(latest_log.end_unix_tstamp_secs.is_none());

        // Check with more than one log.
        for _ in 0..8 {
            cleanup_log_create(&mut cx, jiff::Timestamp::now().as_second(), None)
                .await
                .unwrap();
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        }

        let start_ts = jiff::Timestamp::now().as_second();
        cleanup_log_create(&mut cx, start_ts, None).await.unwrap();

        let latest_log = cleanup_log_latest(&mut cx).await.unwrap().unwrap();
        assert_eq!(latest_log.cleanup_id, 10);
        assert_eq!(latest_log.start_unix_tstamp_secs, start_ts);
        assert!(latest_log.end_unix_tstamp_secs.is_none());

        // Check with end timestamp set.

        tokio::time::sleep(std::time::Duration::from_secs(1)).await;

        let record = cleanup_log_create(&mut cx, jiff::Timestamp::now().as_second(), None)
            .await
            .unwrap();
        assert_eq!(record.cleanup_id, 11);

        let end_unix_ts = jiff::Timestamp::now().as_second();
        assert!(
            cleanup_log_close(
                &mut cx,
                record.cleanup_id,
                end_unix_ts,
                &vec![],
                &vec![],
                &vec![],
                &vec![]
            )
            .await
            .unwrap()
        );

        let latest_log = cleanup_log_latest(&mut cx).await.unwrap().unwrap();
        assert_eq!(latest_log.cleanup_id, 11);
        assert_eq!(
            latest_log.start_unix_tstamp_secs,
            record.start_unix_tstamp_secs
        );
        assert_eq!(latest_log.end_unix_tstamp_secs.unwrap(), end_unix_ts);
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_cleanup_log_close(pool: Pool<DatabaseType>) {
        let database = testing::Database::new(pool);

        let mut cx = database.connection();

        let start_unix_ts = jiff::Timestamp::now().as_second();

        let record = cleanup_log_create(&mut cx, start_unix_ts, None)
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        let end_unix_ts = jiff::Timestamp::now().as_second();
        assert!(
            cleanup_log_close(
                &mut cx,
                record.cleanup_id,
                end_unix_ts,
                &vec![],
                &vec![],
                &vec![],
                &vec![]
            )
            .await
            .unwrap()
        );

        let latest_log = cleanup_log_latest(&mut cx).await.unwrap().unwrap();
        assert_eq!(latest_log.cleanup_id, 1);
        assert_eq!(latest_log.start_unix_tstamp_secs, start_unix_ts);
        assert_eq!(latest_log.end_unix_tstamp_secs.unwrap(), end_unix_ts);
    }

    #[sqlx::test(migrator = "testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_concurrent_cleanups_wait_for_commit(pool: testing::Pool) {
        let db = testing::Database::new(pool);
        let mut first = db.transaction().await.unwrap();
        let mut second = db.transaction().await.unwrap();
        acquire_transaction_lock(&mut first, LOCK_ID).await.unwrap();
        let log = cleanup_log_create(&mut first, 1, None).await.unwrap();
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(second.as_exec())
            .await
            .unwrap();

        timeout(WAIT_TIMEOUT, async {
            futures::join!(
                async {
                    while !is_blocking(&mut first, pid).await {
                        sleep(POLL_INTERVAL).await;
                    }
                    first.commit().await.unwrap();
                },
                async {
                    acquire_transaction_lock(&mut second, LOCK_ID)
                        .await
                        .unwrap();
                    let latest = cleanup_log_latest(&mut second)
                        .await
                        .unwrap()
                        .expect("the second cleanup ran before the first committed");
                    assert_eq!(latest.cleanup_id, log.cleanup_id);
                }
            );
        })
        .await
        .expect("cleanup transactions did not complete before the timeout");
    }

    async fn is_blocking(tx: &mut Tx<'_>, pid: i32) -> bool {
        sqlx::query_scalar("SELECT pg_backend_pid() = ANY(pg_blocking_pids($1))")
            .bind(pid)
            .fetch_one(tx.as_exec())
            .await
            .unwrap()
    }
}
