//! The [`Dispatcher`], which queues the events for the delivery worker.

use std::sync::Arc;

use mosaicod_core::types;
use mosaicod_db as db;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::Error;
use crate::delivery::{Policy, build_client, run_worker};

/// Hands events to the worker that delivers them.
///
/// Cloning is cheap, and every clone feeds the same worker.
#[derive(Clone)]
pub struct Dispatcher {
    tx: mpsc::Sender<types::HookEvent>,
}

impl Dispatcher {
    /// Spawns the worker on the current Tokio runtime and returns a dispatcher that feeds it.
    ///
    /// The worker stops when `shutdown` is cancelled or every dispatcher has been dropped,
    /// dropping the events still queued or being delivered.
    ///
    /// # Panics
    ///
    /// Outside a Tokio runtime.
    pub fn spawn(db: db::Database, shutdown: CancellationToken) -> Result<Self, Error> {
        let policy = Policy::default();
        let client = build_client()?;
        let (tx, rx) = mpsc::channel(policy.queue_capacity);
        tokio::spawn(run_worker(rx, db, client, Arc::new(policy), shutdown));
        Ok(Self { tx })
    }

    /// Queues `event` for delivery to every hook.
    ///
    /// Never waits: when the queue is full, the event is dropped and a warning logged.
    pub fn emit(&self, event: types::HookEvent) {
        let name = event.name();

        match self.tx.try_send(event) {
            Ok(()) => (),
            Err(mpsc::error::TrySendError::Full(_)) => {
                warn!("hook queue is full, dropping a `{name}` event");
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                debug!("hook worker has stopped, dropping a `{name}` event");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn session_uploaded() -> types::HookEvent {
        types::HookEvent::SessionUploaded(types::SessionMetadata {
            locator: "drive_042:session".parse().unwrap(),
            topics: vec![],
            created_at: 0.into(),
            completed_at: None,
        })
    }

    #[test]
    fn emit_drops_events_when_the_queue_is_full() {
        let (tx, mut rx) = mpsc::channel(1);
        let dispatcher = Dispatcher { tx };

        dispatcher.emit(session_uploaded());
        dispatcher.emit(session_uploaded());

        assert!(rx.try_recv().is_ok());
        assert!(rx.try_recv().is_err());

        // With the worker gone, events are dropped too.
        drop(rx);
        dispatcher.emit(session_uploaded());
    }
}
