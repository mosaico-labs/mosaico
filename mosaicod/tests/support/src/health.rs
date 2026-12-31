//! Health service fixtures for daemon integration tests.

use std::time::Duration;

use tonic::{Streaming, transport::Channel};
use tonic_health::pb::{
    HealthCheckRequest, HealthCheckResponse, health_check_response::ServingStatus,
    health_client::HealthClient,
};

use crate::common;

/// How long the server gets to reflect a change, e.g. readiness catching up with the database.
/// Generous, since it only takes a couple of heartbeats.
pub const TIMEOUT: Duration = Duration::from_secs(10);

/// Connects to the health service.
///
/// # Panics
///
/// Panics if the connection fails.
pub async fn health_client(port: u16) -> HealthClient<Channel> {
    let url = common::format_endpoint(&common::HOST.to_string(), port, false);
    let channel = Channel::from_shared(url)
        .unwrap()
        .connect()
        .await
        .expect("unable to connect to the health service");
    HealthClient::new(channel)
}

/// Gets the status of a health service.
///
/// # Panics
///
/// Panics if the health request fails.
pub async fn check(client: &mut HealthClient<Channel>, service: &str) -> ServingStatus {
    client
        .check(HealthCheckRequest {
            service: service.to_owned(),
        })
        .await
        .expect("health check failed")
        .into_inner()
        .status()
}

/// Opens a stream of health status updates.
///
/// # Panics
///
/// Panics if the watch request fails.
pub async fn watch(
    client: &mut HealthClient<Channel>,
    service: &str,
) -> Streaming<HealthCheckResponse> {
    client
        .watch(HealthCheckRequest {
            service: service.to_owned(),
        })
        .await
        .expect("health watch failed")
        .into_inner()
}

/// Returns the next status sent on a `Watch` stream, or `None` if the stream ended.
///
/// # Panics
///
/// Panics if the stream fails or no status arrives within the timeout.
pub async fn next_status(stream: &mut Streaming<HealthCheckResponse>) -> Option<ServingStatus> {
    tokio::time::timeout(TIMEOUT, stream.message())
        .await
        .expect("no status received on the watch stream")
        .expect("watch stream failed")
        .map(|res| res.status())
}
