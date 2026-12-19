//! Shared helper for registering a long-running `mosaicod` process (server, cleanup, store
//! optimizer, ...) in the instance registry (see `mosaicod ps`).
//!
//! Callers are expected to register via [`mosaicod_db::instance_registry_create`], spawn
//! [`InstanceHeartbeat::run`] to keep that registration alive, and deregister via
//! [`mosaicod_db::instance_registry_delete`] once done; this crate only provides the piece
//! that would otherwise be duplicated across every process kind.

use std::time::Duration;

use mosaicod_core::types;
use mosaicod_db as db;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tracing::warn;

/// Periodically refreshes an instance's heartbeat in the instance registry, and opportunistically
/// purges long-expired entries.
///
/// This is intentionally its own small loop (rather than folded into a process's own work loop):
/// a process's own schedule may be driven by a `time_interval` as sparse as once a day, while the
/// heartbeat needs a much tighter, fixed cadence to be a useful liveness signal.
///
/// Each heartbeat doubles as a database connectivity check, published through
/// [`InstanceHeartbeat::db_reachable`].
pub struct InstanceHeartbeat {
    db: db::Database,
    instance_id: i32,
    interval: Duration,
    db_reachable: watch::Sender<bool>,
    on_heartbeat: Option<Box<dyn Fn() + Send>>,
}

impl InstanceHeartbeat {
    /// Creates a heartbeat for `instance_id`, sent every
    /// [`INSTANCE_HEARTBEAT_INTERVAL_SECS`](types::INSTANCE_HEARTBEAT_INTERVAL_SECS).
    ///
    /// The database starts out as reachable, since the caller has just registered the instance.
    #[must_use]
    pub fn new(db: db::Database, instance_id: i32) -> Self {
        Self {
            db,
            instance_id,
            interval: Duration::from_secs(types::INSTANCE_HEARTBEAT_INTERVAL_SECS),
            db_reachable: watch::Sender::new(true),
            on_heartbeat: None,
        }
    }

    /// Calls `f` on every heartbeat.
    #[must_use]
    pub fn on_heartbeat(mut self, f: impl Fn() + Send + 'static) -> Self {
        self.on_heartbeat = Some(Box::new(f));
        self
    }

    /// Overrides the interval between heartbeats, so that tests don't wait on the default one.
    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn with_interval(mut self, interval: Duration) -> Self {
        self.interval = interval;
        self
    }

    /// Returns a receiver tracking whether the last heartbeat reached the database. It is only
    /// notified when the value flips, and closed once [`InstanceHeartbeat::run`] returns.
    #[must_use]
    pub fn db_reachable(&self) -> watch::Receiver<bool> {
        self.db_reachable.subscribe()
    }

    /// Sends heartbeats until `shutdown` is canceled.
    pub async fn run(self, shutdown: CancellationToken) {
        loop {
            tokio::select! {
                () = tokio::time::sleep(self.interval) => {}
                () = shutdown.cancelled() => break,
            }

            if let Some(on_heartbeat) = &self.on_heartbeat {
                on_heartbeat();
            }

            let now = jiff::Timestamp::now().as_second();

            let res =
                db::instance_registry_heartbeat(&mut self.db.connection(), self.instance_id, now)
                    .await;

            let reachable = res.is_ok();
            self.db_reachable.send_if_modified(|prev| {
                let flipped = *prev != reachable;
                *prev = reachable;
                flipped
            });

            match res {
                Ok(true) => {}
                Ok(false) => warn!(
                    "instance {} heartbeat found no matching registry entry, it may have been purged as expired",
                    self.instance_id
                ),
                Err(e) => {
                    warn!(
                        "failed to send heartbeat for instance {}: {}",
                        self.instance_id, e
                    );
                    // The purge below would fail the same way.
                    continue;
                }
            }

            let expiry_threshold = now - types::INSTANCE_REGISTRY_EXPIRY_THRESHOLD_SECS;

            if let Err(e) = db::instance_registry_delete_expired(
                &mut self.db.connection(),
                expiry_threshold,
                types::allow_data_loss(),
            )
            .await
            {
                warn!("failed to purge expired instance registry entries: {}", e);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};

    use super::*;

    const HEARTBEAT_INTERVAL: Duration = Duration::from_millis(10);

    /// Registers a server instance and returns its ID.
    async fn register(db: &db::Database) -> i32 {
        db::instance_registry_create(
            &mut db.connection(),
            types::InstanceKind::Server,
            "localhost",
            naphta::U31::new(1).unwrap(),
            jiff::Timestamp::now().as_second(),
            false,
        )
        .await
        .unwrap()
        .instance_id
    }

    /// Sends heartbeats for `instance_id` every [`HEARTBEAT_INTERVAL`] for 200 ms, and returns
    /// how many times the function given to [`InstanceHeartbeat::on_heartbeat`] was called.
    async fn count_calls(db: db::Database, instance_id: i32) -> u32 {
        let calls = Arc::new(AtomicU32::new(0));
        let counter = calls.clone();
        let heartbeat = InstanceHeartbeat::new(db, instance_id)
            .with_interval(HEARTBEAT_INTERVAL)
            .on_heartbeat(move || {
                counter.fetch_add(1, Ordering::Relaxed);
            });

        let shutdown = CancellationToken::new();
        tokio::join!(heartbeat.run(shutdown.clone()), async {
            tokio::time::sleep(Duration::from_millis(200)).await;
            shutdown.cancel();
        });

        calls.load(Ordering::Relaxed)
    }

    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn on_heartbeat_is_called_on_every_heartbeat(pool: sqlx::Pool<db::DatabaseType>) {
        let db = db::testing::Database::new(pool);
        let instance_id = register(&db).await;

        let calls = count_calls((*db).clone(), instance_id).await;

        assert!((2..=20).contains(&calls), "{calls} calls");
    }

    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn on_heartbeat_is_called_while_the_database_is_unreachable(
        pool: sqlx::Pool<db::DatabaseType>,
    ) {
        let db = db::testing::Database::new(pool.clone());
        let instance_id = register(&db).await;
        pool.close().await;

        let calls = count_calls((*db).clone(), instance_id).await;

        assert!((2..=20).contains(&calls), "{calls} calls");
    }
}
