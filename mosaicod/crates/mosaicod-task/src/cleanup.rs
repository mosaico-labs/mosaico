//! This module provides the cleanup routine in charge of deleting obsolete files
//! (not associated with any entry in the database) from the object storage.

use std::time::Duration;

use mosaicod_core::{error::PublicResult as Result, types};
use mosaicod_db as db;
use mosaicod_instance_registry::InstanceHeartbeat;
use mosaicod_os::local_hostname;
use mosaicod_store as store;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

const TO_DELETE_MARKER_FILE_NAME: &str = "TO_DELETE";
const DEFAULT_TIME_INTERVAL: Duration = Duration::from_secs(86400);
const DEFAULT_RETENTION_DURATION: Duration = Duration::from_secs(86400);

/// Statistics resulting from a performed cleaning operation.
#[derive(Debug, Default)]
pub struct CleanupStats {
    executed: bool,
    marked_folders: Vec<String>,
    deleted_folders: Vec<String>,
    unmarked_folders: Vec<String>,
    // First string is the folder, second is the error.
    failed_folders: Vec<(String, String)>,
}

/// Describes the possible actions performed on a folder in the store.
enum ActionPerformed {
    None,
    Marked,
    Deleted,
    Unmarked,
}

/// This is the entry point to create, configure and run a cleanup routine.
pub struct Cleanup {
    db: db::Database,
    store: store::StoreRef,
    time_interval: Duration,
    retention_duration: Duration,
    // The instance registry id this routine registered itself under, once `run()` has started.
    // `None` if `try_cleanup()` is invoked directly, without going through `run()` (e.g. tests).
    instance_id: Option<i32>,
}

impl Cleanup {
    /// Creates a new cleanup routine with default `time_interval` and `retention_duration`.
    pub fn new(db: db::Database, store: store::StoreRef) -> Self {
        Self {
            db,
            store,
            time_interval: DEFAULT_TIME_INTERVAL,
            retention_duration: DEFAULT_RETENTION_DURATION,
            instance_id: None,
        }
    }

    pub fn with_time_interval(mut self, time_interval: Duration) -> Self {
        self.time_interval = time_interval;
        self
    }

    pub fn with_retention_duration(mut self, retention_duration: Duration) -> Self {
        self.retention_duration = retention_duration;
        self
    }

    /// Starts the cleanup routine.
    ///
    /// Before entering its loop, this registers the process in the instance registry (see
    /// `mosaicod ps`) and starts a background heartbeat task tied to `shutdown_notifier`.
    /// Registration failure is treated as fatal, consistent with how other DB-dependency
    /// failures are handled at startup.
    ///
    /// When `time_interval` is `0` a single cleanup is performed and the routine returns
    /// (one-shot mode). Otherwise it loops, performing a cleanup every `time_interval` until
    /// `shutdown_notifier` is cancelled.
    ///
    /// Once the loop exits, the instance deregisters itself rather than leaving its row to be
    /// reaped later as stale, so `mosaicod ps` reflects the exit immediately.
    pub async fn run(mut self, shutdown_notifier: CancellationToken) -> Result<()> {
        info!("Launching cleanup routine");

        let instance = db::instance_registry_create(
            &mut self.db.connection(),
            types::InstanceKind::Cleanup,
            &local_hostname(),
            std::process::id() as i32,
            jiff::Timestamp::now().as_second(),
            self.time_interval.is_zero(),
        )
        .await?;

        self.instance_id = Some(instance.instance_id);

        // A dedicated child token lets us stop the heartbeat task once this routine's own loop
        // exits (e.g. one-shot mode) without having to cancel `shutdown_notifier` itself, which
        // the caller may still be relying on for other purposes.
        let heartbeat_shutdown = shutdown_notifier.child_token();
        let heartbeat_handle = tokio::spawn(
            InstanceHeartbeat::new(self.db.clone(), instance.instance_id)
                .run(heartbeat_shutdown.clone()),
        );

        loop {
            let cleanup_res = self.try_cleanup(&shutdown_notifier).await;

            match cleanup_res {
                Ok(stats) => {
                    if stats.executed {
                        info!(
                            "Cleanup completed. {} items marked as ready to be deleted. {} items deleted. {} items unmarked. {} items failed",
                            stats.marked_folders.len(),
                            stats.deleted_folders.len(),
                            stats.unmarked_folders.len(),
                            stats.failed_folders.len()
                        );
                    } else {
                        info!("Cleanup not executed.");
                    }
                }
                Err(e) => {
                    // Don't exit the cleanup routine if something went wrong. Just log the error.
                    error!("Cleanup failed. {}", e);
                }
            }

            // perform a single cleanup and terminate.
            if self.time_interval.is_zero() {
                info!("Exiting cleanup routine. One-shot cleanup completed.");
                break;
            }

            tokio::select! {
                _ = tokio::time::sleep(self.time_interval) => {
                }
                _ = shutdown_notifier.cancelled() => {
                    info!("Exiting cleanup background routine. Shutdown received.");
                    break; // Exit the loop immediately
                }
            }
        }

        heartbeat_shutdown.cancel();
        let _ = heartbeat_handle.await;

        if let Err(e) =
            db::instance_registry_delete(&mut self.db.connection(), instance.instance_id).await
        {
            warn!(
                "failed to deregister instance {}: {}",
                instance.instance_id, e
            );
        }

        Ok(())
    }

    /// Launches the cleanup of the store.
    ///
    /// Returns how many folders have been marked TO_DELETE and how many folder have actually been deleted.
    ///
    /// If `shutdown_notifier` is canceled while folders are being processed, the loop stops
    /// early and the folders processed so far are logged as usual.
    pub async fn try_cleanup(
        &mut self,
        shutdown_notifier: &CancellationToken,
    ) -> Result<CleanupStats> {
        let mut stats = CleanupStats::default();

        let start_time = jiff::Timestamp::now();

        // The advisory lock and the guarded insert must run on the same connection within the
        // same transaction, otherwise the lock is released before the insert is guarded by it,
        // defeating its purpose when multiple servers race to start a cleanup at the same time.
        let mut tx = self.db.transaction().await?;

        db::acquire_transaction_lock(&mut tx, 777777).await?;

        let latest_cleanup_log = db::cleanup_log_latest(&mut tx).await?;

        if latest_cleanup_log
            .is_some_and(|cleanup| start_time < cleanup.start_datetime() + self.time_interval)
        {
            return Ok(stats);
        }

        let cleanup_log =
            db::cleanup_log_create(&mut tx, start_time.as_second(), self.instance_id).await?;

        tx.commit().await?;

        let root_subfolders = self.store.list_subfolders("").await?;

        for folder in root_subfolders {
            if shutdown_notifier.is_cancelled() {
                info!("Shutdown received. Interrupting cleanup pass early.");
                break;
            }

            match self.analyze_folder(&folder, start_time).await {
                Ok(action_performed) => match action_performed {
                    ActionPerformed::Deleted => {
                        stats.deleted_folders.push(folder);
                    }
                    ActionPerformed::Marked => {
                        stats.marked_folders.push(folder);
                    }
                    ActionPerformed::Unmarked => {
                        stats.unmarked_folders.push(folder);
                    }
                    ActionPerformed::None => {
                        // Do nothing.
                    }
                },
                Err(e) => {
                    stats.failed_folders.push((folder, e.to_string()));
                }
            }
        }

        db::cleanup_log_close(
            &mut self.db.connection(),
            cleanup_log.cleanup_id,
            jiff::Timestamp::now().as_second(),
            &stats.marked_folders,
            &stats.unmarked_folders,
            &stats.deleted_folders,
            &stats.failed_folders,
        )
        .await?;

        stats.executed = true;

        Ok(stats)
    }

    async fn analyze_folder(
        &mut self,
        folder: &str,
        now: jiff::Timestamp,
    ) -> Result<ActionPerformed> {
        // Store paths always use '/' as the separator.
        let to_delete_marker_file_path =
            std::path::PathBuf::from(format!("{folder}/{TO_DELETE_MARKER_FILE_NAME}"));

        let file_meta = self.store.meta(&to_delete_marker_file_path).await?;

        if let Some(meta) = file_meta {
            // The first pass can mark a folder before its record is loaded.
            // Drop the marker if a record is there now: keeping it would
            // delete the folder as soon as the record goes away, without a
            // fresh retention period.
            if self.find_db_reference(folder).await? {
                self.store.delete(&to_delete_marker_file_path).await?;
                return Ok(ActionPerformed::Unmarked);
            }

            // Marker exists. Check if it's expired.
            if meta.last_modified + self.retention_duration <= now {
                self.store.delete_recursive(folder).await?;
                return Ok(ActionPerformed::Deleted);
            }
        } else if !self.find_db_reference(folder).await? {
            // If retention duration is equal to 0, delete the directory right away.
            // Otherwise, mark the directory as TO_DELETE.
            return if self.retention_duration.is_zero() {
                self.store.delete_recursive(folder).await?;
                Ok(ActionPerformed::Deleted)
            } else {
                self.store
                    .write_bytes(to_delete_marker_file_path, vec![])
                    .await?;
                Ok(ActionPerformed::Marked)
            };
        }

        Ok(ActionPerformed::None)
    }

    async fn find_db_reference(&self, path_in_store: &str) -> Result<bool> {
        let mut cx = self.db.connection();
        if path_in_store.starts_with(types::SEQUENCE_FOLDER_PREFIX) {
            return Ok(db::sequence_find_path_in_store(&mut cx, path_in_store).await?);
        } else if path_in_store.starts_with(types::TOPIC_FOLDER_PREFIX) {
            return Ok(db::topic_find_path_in_store(&mut cx, path_in_store).await?
                || db::topic_optimization_find_path_in_store(&mut cx, path_in_store).await?);
        } else {
            warn!(
                "Found unexpected file in store: {}. Was it added manually?",
                path_in_store
            );
        }

        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use mosaicod_core::types;
    use mosaicod_store as store;
    use rand::seq::IteratorRandom;

    use super::*;

    /// Number of completed cleanup passes `test_run` waits for.
    const EXPECTED_PASSES: usize = 4;
    /// Longest time `test_run` waits for the expected passes.
    const WAIT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);
    /// Time between two checks of the cleanup history in `test_run`.
    const POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(100);

    /// Sets the modification time of the file at `path` to `unix_seconds`.
    fn set_mtime(path: &std::path::Path, unix_seconds: i64) {
        let mtime = std::time::UNIX_EPOCH
            + std::time::Duration::from_secs(unix_seconds.try_into().unwrap());
        std::fs::File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(mtime)
            .unwrap();
    }

    struct TestContext {
        db: db::testing::Database,
        store: store::testing::Store,
    }

    /// Populates the store with the given number of sequences [`num_seqs`] and topics [`num_topics`].
    ///
    /// [`retention_duration`] value must be the same passed to [`cleanup`]
    ///
    /// Returns two vectors as output, both containing a tuple with:
    /// 1. the path in store generated within the function (sequence or topic)
    /// 2. the record on DB (randomly chosen when to create it)
    /// 3. the TO_DELETE file creation unix timestamp (whether to create or not this file for a
    ///    sequence is randomly chosen within this test function. For the Topics this file is created
    ///    if it has been created also for the parent sequence).
    async fn populate_random_store(
        context: &TestContext,
        num_seqs: u16,
        num_topics: u16,
        retention_duration: Duration,
    ) -> (
        Vec<(
            types::SequencePathInStore,
            Option<db::SequenceRecord>,
            Option<i64>,
        )>,
        Vec<(
            types::TopicPathInStore,
            Option<db::TopicRecord>,
            Option<i64>,
        )>,
    ) {
        let sample = r#"Some example text"#;
        let buffer = sample.as_bytes();

        let mut seqs_info = Vec::with_capacity(num_seqs as usize);
        let mut topics_info = Vec::with_capacity(num_topics as usize);

        let mut tx = context.db.transaction().await.unwrap();

        // For each sequence:
        // 1. Create a fake metadata.json in the store
        // 1. Randomly decide whether to create the corresponding sequence record on DB or not.
        // 2. If no DB record is created, randomly decide whether to create the TO_DELETE file
        //    with a random last modified timestamp that can goes back until retention_duration*2
        let mut seq_id = 1;
        for _ in 0..num_seqs {
            let pis = types::SequencePathInStore::new();

            context
                .store
                .write_bytes(pis.path_metadata(), buffer)
                .await
                .unwrap();

            if rand::random() {
                let seq_record = db::sequence_create(
                    &mut tx,
                    &format!("seq_{seq_id}").parse().unwrap(),
                    &pis,
                    None,
                )
                .await
                .unwrap();
                seq_id += 1;
                seqs_info.push((pis, Some(seq_record), None));
            } else if rand::random() {
                let to_delete_marker_file_path = context
                    .store
                    .root
                    .join(pis.root())
                    .join(TO_DELETE_MARKER_FILE_NAME);

                std::fs::File::create(&to_delete_marker_file_path).unwrap();

                let now = jiff::Timestamp::now().as_second();
                let rnd_time =
                    rand::random_range(now - retention_duration.as_secs().cast_signed() * 2..=now);
                set_mtime(&to_delete_marker_file_path, rnd_time);

                seqs_info.push((pis, None, Some(rnd_time)));
            } else {
                seqs_info.push((pis, None, None));
            }
        }

        let seqs_with_db_ref = seqs_info.iter().filter(|s| s.1.is_some()).count() as u16;

        // For each topic:
        // 1. Create a fake metadata.json in the store
        // 2. Randomly decide whether to create the corresponding topic record on DB or not,
        //    associating it to a random sequence for which the DB record was created at the previous step.
        // 3. If no DB record is created, randomly decide whether to create the TO_DELETE file
        //    with the same last modified timestamp as the parent sequence.
        for i in 0..num_topics {
            let pis = types::TopicPathInStore::new();

            context
                .store
                .write_bytes(pis.path_metadata(), buffer)
                .await
                .unwrap();

            if seqs_with_db_ref == num_seqs || (seqs_with_db_ref > 0 && rand::random()) {
                let parent_seq_id = seqs_info
                    .iter()
                    .filter_map(|x| x.1.as_ref())
                    .choose(&mut rand::rng())
                    .unwrap()
                    .sequence_id;
                let parent_seq_locator: types::SequenceLocator =
                    format!("seq_{parent_seq_id}").parse().unwrap();

                let session_record = db::session_create(
                    &mut tx,
                    &types::SessionLocator::new(parent_seq_locator.clone()),
                )
                .await
                .unwrap();

                let topic_record = db::topic_create(
                    &mut tx,
                    &format!("{parent_seq_locator}/{i}").parse().unwrap(),
                    session_record.uuid(),
                    "",
                    "",
                    Some(pis.clone()),
                    None,
                )
                .await
                .unwrap();

                topics_info.push((pis, Some(topic_record), None));
            } else {
                let parent_seq = seqs_info
                    .iter()
                    .filter(|x| x.1.is_none())
                    .choose(&mut rand::rng())
                    .unwrap();

                if let Some(seq_to_delete_created_at) = parent_seq.2 {
                    let to_delete_marker_file_path = context
                        .store
                        .root
                        .join(pis.root())
                        .join(TO_DELETE_MARKER_FILE_NAME);

                    std::fs::File::create(&to_delete_marker_file_path).unwrap();

                    set_mtime(&to_delete_marker_file_path, seq_to_delete_created_at);

                    topics_info.push((pis, None, parent_seq.2));
                } else {
                    topics_info.push((pis, None, None));
                }
            }
        }

        tx.commit().await.unwrap();

        (seqs_info, topics_info)
    }

    fn test_context(pool: sqlx::Pool<db::DatabaseType>) -> TestContext {
        let db = db::testing::Database::new(pool);
        let store = store::testing::Store::new_random_on_tmp().unwrap();

        TestContext { store, db }
    }

    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_try_cleanup(pool: sqlx::Pool<db::DatabaseType>) {
        let context = test_context(pool);

        let num_seqs = rand::random_range(1..=20);
        let num_topics = rand::random_range(1..=50);

        let retention_duration = Duration::from_hours(24 * rand::random_range(0..=1));

        let stats = populate_random_store(&context, num_seqs, num_topics, retention_duration).await;

        let mut cleanup = Cleanup::new((*context.db).clone(), (*context.store).clone());
        cleanup = cleanup.with_retention_duration(retention_duration);

        let cleanup_stats = cleanup
            .try_cleanup(&CancellationToken::new())
            .await
            .unwrap();

        assert!(cleanup_stats.executed);

        let mut cx = context.db.connection();
        let latest_cleanup = db::cleanup_log_latest(&mut cx).await.unwrap().unwrap();
        assert!(
            latest_cleanup.start_datetime().as_second() > 0
                && latest_cleanup.start_datetime().as_second()
                    <= jiff::Timestamp::now().as_second()
        );
        assert!(
            latest_cleanup.end_datetime().unwrap().as_second() > 0
                && latest_cleanup.end_datetime().unwrap().as_second()
                    <= jiff::Timestamp::now().as_second()
        );

        // The time the pass compared the markers against. The markers have whole-second
        // modification times, so comparing them with the recorded start (in whole seconds)
        // gives the same result as the cleanup.
        let start_ts = latest_cleanup.start_datetime().as_second();

        let test_marked_seqs = stats
            .0
            .iter()
            .filter(|x| x.1.is_none() && x.2.is_none() && retention_duration.as_secs() > 0)
            .count();
        let test_marked_topics = stats
            .1
            .iter()
            .filter(|x| x.1.is_none() && x.2.is_none() && retention_duration.as_secs() > 0)
            .count();

        assert_eq!(
            cleanup_stats.marked_folders.len(),
            test_marked_seqs + test_marked_topics
        );

        let test_deleted_seqs = stats
            .0
            .iter()
            .filter(|x| {
                x.1.is_none()
                    && (retention_duration.as_secs() == 0
                        || x.2.is_some_and(|t| {
                            start_ts >= t + retention_duration.as_secs().cast_signed()
                        }))
            })
            .count();
        let test_deleted_topics = stats
            .1
            .iter()
            .filter(|x| {
                x.1.is_none()
                    && (retention_duration.as_secs() == 0
                        || x.2.is_some_and(|t| {
                            start_ts >= t + retention_duration.as_secs().cast_signed()
                        }))
            })
            .count();

        assert_eq!(
            cleanup_stats.deleted_folders.len(),
            test_deleted_seqs + test_deleted_topics
        );

        for seq in stats.0 {
            if seq.1.is_some() {
                // Folder does not need to be deleted.
                assert!(context.store.exists(seq.0.path_metadata()).await.unwrap());
                assert!(
                    !context
                        .store
                        .exists(seq.0.root().join(TO_DELETE_MARKER_FILE_NAME))
                        .await
                        .unwrap()
                );
            } else if retention_duration.as_secs() > 0
                && seq
                    .2
                    .is_none_or(|t| start_ts < t + retention_duration.as_secs().cast_signed())
            {
                // Folder near to deletion.
                assert!(
                    context
                        .store
                        .exists(seq.0.root().join(TO_DELETE_MARKER_FILE_NAME))
                        .await
                        .unwrap()
                );
                assert!(context.store.exists(seq.0.path_metadata()).await.unwrap());
            } else {
                // Folder must have been deleted.
                assert!(!context.store.exists(seq.0.path_metadata()).await.unwrap());
            }
        }

        for topic in stats.1 {
            if topic.1.is_some() {
                // Folder does not need to be deleted.
                assert!(context.store.exists(topic.0.path_metadata()).await.unwrap());
                assert!(
                    !context
                        .store
                        .exists(topic.0.root().join(TO_DELETE_MARKER_FILE_NAME))
                        .await
                        .unwrap()
                );
            } else if retention_duration.as_secs() > 0
                && topic
                    .2
                    .is_none_or(|t| start_ts < t + retention_duration.as_secs().cast_signed())
            {
                // Folder near to deletion.
                assert!(
                    context
                        .store
                        .exists(topic.0.root().join(TO_DELETE_MARKER_FILE_NAME))
                        .await
                        .unwrap()
                );
                assert!(context.store.exists(topic.0.path_metadata()).await.unwrap());
            } else {
                // Folder must have been deleted.
                assert!(!context.store.exists(topic.0.path_metadata()).await.unwrap());
            }
        }
    }

    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_run(pool: sqlx::Pool<db::DatabaseType>) {
        let context = test_context(pool);

        let num_seqs = rand::random_range(1..=20);
        let num_topics = rand::random_range(0..=50);

        let time_interval = Duration::from_secs(3);
        let retention_duration = Duration::from_secs(1);

        let test_stats =
            populate_random_store(&context, num_seqs, num_topics, retention_duration).await;

        let notifier = CancellationToken::new();

        let notifier_clone = notifier.clone();

        let db_clone = (*context.db).clone();
        let store_clone = (*context.store).clone();

        let handle_cleanup_task = tokio::spawn(async move {
            let cleanup = Cleanup::new(db_clone, store_clone)
                .with_time_interval(time_interval)
                .with_retention_duration(retention_duration);

            cleanup.run(notifier_clone).await
        });

        // Wait for the expected number of completed passes, instead of a fixed time that a slow
        // machine may not fit them in. The routine normally is in its sleep when the cancellation
        // arrives; if one more pass has started it finds nothing to do, which the checks below
        // allow.
        let mut cx = context.db.connection();
        tokio::time::timeout(WAIT_TIMEOUT, async {
            loop {
                let history = db::cleanup_log_history(&mut cx, 10).await.unwrap();
                let completed_passes = history
                    .iter()
                    .filter(|x| x.end_datetime().is_some())
                    .count();
                if completed_passes >= EXPECTED_PASSES {
                    break;
                }
                assert!(
                    !handle_cleanup_task.is_finished(),
                    "the cleanup routine ended after {completed_passes} completed passes, \
                     expected {EXPECTED_PASSES}"
                );
                tokio::time::sleep(POLL_INTERVAL).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!("{EXPECTED_PASSES} cleanup passes did not complete within {WAIT_TIMEOUT:?}")
        });

        notifier.cancel();

        handle_cleanup_task.await.unwrap().unwrap();

        // In chronological order: the query returns the most recent pass first.
        let mut cleanup_history = db::cleanup_log_history(&mut cx, 10).await.unwrap();
        cleanup_history.reverse();
        assert!(
            cleanup_history.len() >= EXPECTED_PASSES,
            "found {} cleanup passes, expected at least {EXPECTED_PASSES}",
            cleanup_history.len()
        );

        // Two consecutive passes start at least `time_interval` apart, which also means they
        // are in increasing order.
        for (prev, next) in cleanup_history.iter().zip(cleanup_history.iter().skip(1)) {
            let gap = next.start_datetime().as_second() - prev.start_datetime().as_second();
            assert!(
                gap >= time_interval.as_secs().cast_signed(),
                "two consecutive passes started {gap} seconds apart, expected at least {}",
                time_interval.as_secs()
            );
        }

        let first_cleanup_log = &cleanup_history[0];
        let second_cleanup_log = &cleanup_history[1];

        // The pre-populated markers are compared with the recorded pass starts, as in
        // `test_try_cleanup`. The markers written by the first pass are not compared by time:
        // the second pass starts at least `time_interval` later, which is longer than
        // `retention_duration`, so it deletes all of them.
        let first_start_ts = first_cleanup_log.start_datetime().as_second();
        let second_start_ts = second_cleanup_log.start_datetime().as_second();

        let test_marked_seqs_1st_cleanup = test_stats
            .0
            .iter()
            .filter(|x| x.1.is_none() && x.2.is_none() && retention_duration.as_secs() > 0)
            .count();
        let test_marked_topics_1st_cleanup = test_stats
            .1
            .iter()
            .filter(|x| x.1.is_none() && x.2.is_none() && retention_duration.as_secs() > 0)
            .count();

        assert_eq!(
            first_cleanup_log.marked_folders().len(),
            test_marked_seqs_1st_cleanup + test_marked_topics_1st_cleanup
        );

        let test_deleted_seqs_1st_cleanup = test_stats
            .0
            .iter()
            .filter(|x| {
                x.1.is_none()
                    && (retention_duration.as_secs() == 0
                        || x.2.is_some_and(|t| {
                            first_start_ts >= t + retention_duration.as_secs().cast_signed()
                        }))
            })
            .count();
        let test_deleted_topics_1st_cleanup = test_stats
            .1
            .iter()
            .filter(|x| {
                x.1.is_none()
                    && (retention_duration.as_secs() == 0
                        || x.2.is_some_and(|t| {
                            first_start_ts >= t + retention_duration.as_secs().cast_signed()
                        }))
            })
            .count();

        assert_eq!(
            first_cleanup_log.deleted_folders().len(),
            test_deleted_seqs_1st_cleanup + test_deleted_topics_1st_cleanup
        );

        assert!(first_cleanup_log.failed_folders().is_empty());

        // During the second cleanup, all the marked folder at the previous cleanup must have been deleted,
        // plus other folders with a TO_DELETE exceeding the retention duration.
        let test_deleted_seqs_2nd_cleanup = test_stats
            .0
            .iter()
            .filter(|x| {
                x.1.is_none()
                    && (retention_duration.as_secs() == 0
                        || x.2.is_some_and(|t| {
                            // Exclude the elements that should have been deleted during the first cleanup
                            // and keep the ones left with a TO_DELETE exceeding the retention period.
                            first_start_ts < t + retention_duration.as_secs().cast_signed()
                                && second_start_ts >= t + retention_duration.as_secs().cast_signed()
                        }))
            })
            .count();
        let test_deleted_topics_2nd_cleanup = test_stats
            .1
            .iter()
            .filter(|x| {
                x.1.is_none()
                    && (retention_duration.as_secs() == 0
                        || x.2.is_some_and(|t| {
                            // Exclude the elements that should have been deleted during the first cleanup
                            // and keep the ones left with a TO_DELETE exceeding the retention period.
                            first_start_ts < t + retention_duration.as_secs().cast_signed()
                                && second_start_ts >= t + retention_duration.as_secs().cast_signed()
                        }))
            })
            .count();

        assert_eq!(
            second_cleanup_log.deleted_folders().len(),
            first_cleanup_log.marked_folders().len()
                + test_deleted_seqs_2nd_cleanup
                + test_deleted_topics_2nd_cleanup
        );

        assert!(second_cleanup_log.marked_folders().is_empty());
        assert!(second_cleanup_log.failed_folders().is_empty());

        // All subsequent cleanup must not have marked or deleted anything.
        assert!(cleanup_history.iter().skip(2).all(|x| {
            x.failed_folders().is_empty()
                && x.deleted_folders().is_empty()
                && x.marked_folders().is_empty()
                && x.unmarked_folders().is_empty()
        }));
    }

    /// Joins a store folder and a file name with '/'.
    fn store_path(folder: impl AsRef<std::path::Path>, file_name: &str) -> std::path::PathBuf {
        std::path::PathBuf::from(format!("{}/{file_name}", folder.as_ref().to_string_lossy()))
    }

    /// Writes a sequence folder in the store with a `TO_DELETE` marker whose last
    /// modified time is `marker_age_seconds` seconds in the past.
    ///
    /// Returns the sequence path in store and the marker's disk location, which
    /// is needed to touch its last modified time (the store does not offer a way
    /// to set it).
    async fn write_marked_sequence(
        context: &TestContext,
        marker_age_seconds: i64,
    ) -> (types::SequencePathInStore, std::path::PathBuf) {
        let pis = types::SequencePathInStore::new();
        let sample = r#"{"meta": "test"}"#;
        context
            .store
            .write_bytes(store_path(pis.root(), "metadata.json"), sample.as_bytes())
            .await
            .unwrap();

        let marker_path = store_path(pis.root(), TO_DELETE_MARKER_FILE_NAME);
        context
            .store
            .write_bytes(&marker_path, vec![])
            .await
            .unwrap();

        let marker_disk_path = context
            .store
            .root
            .join(pis.root())
            .join(TO_DELETE_MARKER_FILE_NAME);
        set_mtime(
            &marker_disk_path,
            jiff::Timestamp::now().as_second() - marker_age_seconds,
        );

        (pis, marker_disk_path)
    }

    /// A folder marked before its record loaded survives once the record is
    /// there again, even with an expired marker. The marker is dropped.
    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_marked_folder_with_record_again_is_not_deleted(
        pool: sqlx::Pool<db::DatabaseType>,
    ) {
        let context = test_context(pool);

        let retention_duration = Duration::from_secs(3600);
        let (pis, _marker_path) =
            write_marked_sequence(&context, retention_duration.as_secs().cast_signed() + 60).await;

        // The folder is in use again: a sequence record points at it.
        let locator: types::SequenceLocator = "seq_test".parse().unwrap();
        let mut tx = context.db.transaction().await.unwrap();
        db::sequence_create(&mut tx, &locator, &pis, None)
            .await
            .unwrap();
        tx.commit().await.unwrap();

        let mut cleanup = Cleanup::new((*context.db).clone(), (*context.store).clone())
            .with_retention_duration(retention_duration)
            .with_time_interval(Duration::ZERO);

        let stats = cleanup
            .try_cleanup(&CancellationToken::new())
            .await
            .unwrap();

        assert!(stats.marked_folders.is_empty());
        assert!(stats.deleted_folders.is_empty());
        assert_eq!(stats.unmarked_folders.len(), 1);
        assert!(stats.failed_folders.is_empty());
        assert!(
            context
                .store
                .exists(store_path(pis.root(), "metadata.json"))
                .await
                .unwrap()
        );
        assert!(
            !context
                .store
                .exists(store_path(pis.root(), TO_DELETE_MARKER_FILE_NAME))
                .await
                .unwrap()
        );
    }

    /// Once a marked folder's record is removed, it gets a full retention
    /// period again instead of being deleted on the expired marker.
    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_record_removal_restarts_retention(pool: sqlx::Pool<db::DatabaseType>) {
        let context = test_context(pool);

        let retention_duration = Duration::from_secs(3600);
        let (pis, marker_disk_path) =
            write_marked_sequence(&context, retention_duration.as_secs().cast_signed() + 60).await;

        // The folder is in use again: a sequence record points at it.
        let locator: types::SequenceLocator = "seq_test".parse().unwrap();
        let mut tx = context.db.transaction().await.unwrap();
        db::sequence_create(&mut tx, &locator, &pis, None)
            .await
            .unwrap();
        tx.commit().await.unwrap();

        let mut cleanup = Cleanup::new((*context.db).clone(), (*context.store).clone())
            .with_retention_duration(retention_duration)
            .with_time_interval(Duration::ZERO);

        // The stale marker is dropped and the folder is left alone.
        let stats = cleanup
            .try_cleanup(&CancellationToken::new())
            .await
            .unwrap();
        assert!(stats.deleted_folders.is_empty());
        assert_eq!(stats.unmarked_folders.len(), 1);
        assert!(
            context
                .store
                .exists(store_path(pis.root(), "metadata.json"))
                .await
                .unwrap()
        );

        // The record goes away.
        let mut cx = context.db.connection();
        db::sequence_delete_by_locator(&mut cx, &locator, types::allow_data_loss())
            .await
            .unwrap();

        // The folder is marked again with a fresh marker instead of being
        // deleted because the old one had expired.
        let stats = cleanup
            .try_cleanup(&CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(stats.marked_folders.len(), 1);
        assert!(stats.deleted_folders.is_empty());
        assert!(
            context
                .store
                .exists(store_path(pis.root(), "metadata.json"))
                .await
                .unwrap()
        );

        let marker_meta = context
            .store
            .meta(store_path(pis.root(), TO_DELETE_MARKER_FILE_NAME))
            .await
            .unwrap()
            .unwrap();
        assert!(
            marker_meta.last_modified + retention_duration > jiff::Timestamp::now(),
            "the new marker must grant a full retention period, not carry the expired one"
        );

        // Once the fresh marker expires, the folder is deleted as usual.
        set_mtime(
            &marker_disk_path,
            jiff::Timestamp::now().as_second() - retention_duration.as_secs().cast_signed() - 60,
        );

        let stats = cleanup
            .try_cleanup(&CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(stats.deleted_folders.len(), 1);
        assert!(
            !context
                .store
                .exists(store_path(pis.root(), "metadata.json"))
                .await
                .unwrap()
        );
    }

    /// A marked folder with no record is still deleted when its marker expires.
    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_expired_marker_without_record_is_deleted(pool: sqlx::Pool<db::DatabaseType>) {
        let context = test_context(pool);

        let retention_duration = Duration::from_secs(3600);
        let (pis, _marker_path) =
            write_marked_sequence(&context, retention_duration.as_secs().cast_signed() + 60).await;

        let mut cleanup = Cleanup::new((*context.db).clone(), (*context.store).clone())
            .with_retention_duration(retention_duration)
            .with_time_interval(Duration::ZERO);

        let stats = cleanup
            .try_cleanup(&CancellationToken::new())
            .await
            .unwrap();

        assert_eq!(stats.deleted_folders.len(), 1);
        assert!(stats.marked_folders.is_empty());
        assert!(stats.unmarked_folders.is_empty());
        assert!(stats.failed_folders.is_empty());
        assert!(
            !context
                .store
                .exists(store_path(pis.root(), "metadata.json"))
                .await
                .unwrap()
        );
    }
}
