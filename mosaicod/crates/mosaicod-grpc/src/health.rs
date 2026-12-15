//! The standard gRPC health checking protocol (`grpc.health.v1.Health`), served on the same
//! port as the Flight service so that orchestrators can probe it natively (e.g. Kubernetes
//! `grpc:` probes). The auth middleware lets its calls through without an API key. The
//! health port, when set, serves it again in plain text, for the probes that can't speak TLS.

use tokio::{sync::watch, task::JoinHandle};
use tonic_health::{
    ServingStatus,
    pb::health_server::HealthServer,
    server::{HealthReporter, HealthService},
};
use tracing::{info, warn};

/// Health service name for liveness: `SERVING` as long as the server is up.
///
/// It deliberately ignores the database and the store: restarting the process doesn't fix their
/// outages, and failing liveness on them would restart every replica at once.
pub const LIVENESS_SERVICE: &str = "";

/// Health service name for readiness: `NOT_SERVING` while the database is unreachable, as seen
/// by the last instance heartbeat, and from the start of the drain.
pub const READINESS_SERVICE: &str = "mosaicod";

/// Keeps the health statuses up to date while the server runs.
pub(crate) struct Health {
    reporter: HealthReporter,
    service: HealthServer<HealthService>,
    track_readiness: JoinHandle<()>,
}

impl Health {
    /// Registers both health services, with readiness following `db_reachable` and `draining`
    /// from now on: it is `SERVING` while the database is reachable and the drain hasn't
    /// started. Returns the gRPC service serving them.
    pub(crate) async fn start(
        mut db_reachable: watch::Receiver<bool>,
        mut draining: watch::Receiver<bool>,
    ) -> (Self, HealthServer<HealthService>) {
        // The reporter registers `LIVENESS_SERVICE` as `SERVING` on creation.
        let reporter = HealthReporter::new();
        let service = HealthServer::new(HealthService::from_health_reporter(reporter.clone()));

        // Registered before serving, so that probes never find the readiness service missing.
        let ready = *db_reachable.borrow_and_update() && !*draining.borrow_and_update();
        set_readiness(&reporter, ready).await;

        let track_readiness = tokio::spawn({
            let reporter = reporter.clone();
            async move {
                // Both futures stay pending once their channel closes, so that a closed
                // channel never ends the tracking of the other one.
                let follow_db = async {
                    while db_reachable.changed().await.is_ok() {
                        let reachable = *db_reachable.borrow_and_update();
                        if reachable {
                            info!("database reachable again, reporting ready");
                        } else {
                            warn!("database unreachable, reporting not ready");
                        }
                        set_readiness(&reporter, reachable).await;
                    }
                    std::future::pending::<()>().await;
                };
                let drain_started = async {
                    if draining.wait_for(|draining| *draining).await.is_err() {
                        std::future::pending::<()>().await;
                    }
                };

                // The drain never ends, so from its start readiness no longer follows the
                // database.
                tokio::select! {
                    () = follow_db => {}
                    () = drain_started => set_readiness(&reporter, false).await,
                }
            }
        });

        let health = Self {
            reporter,
            service: service.clone(),
            track_readiness,
        };

        (health, service)
    }

    /// Returns another handle to the gRPC service, which shares the same statuses.
    pub(crate) fn service(&self) -> HealthServer<HealthService> {
        self.service.clone()
    }

    /// Reports both services as `NOT_SERVING`, then ends their `Watch` streams, which would
    /// otherwise hold up a graceful shutdown forever.
    pub(crate) async fn shutdown(mut self) {
        self.track_readiness.abort();

        for service in [LIVENESS_SERVICE, READINESS_SERVICE] {
            self.reporter
                .set_service_status(service, ServingStatus::NotServing)
                .await;
            // Drops the status sender, so that streams end after sending `NOT_SERVING`.
            self.reporter.clear_service_status(service).await;
        }
    }
}

impl Drop for Health {
    fn drop(&mut self) {
        self.track_readiness.abort();
    }
}

async fn set_readiness(reporter: &HealthReporter, ready: bool) {
    let status = if ready {
        ServingStatus::Serving
    } else {
        ServingStatus::NotServing
    };
    reporter.set_service_status(READINESS_SERVICE, status).await;
}
