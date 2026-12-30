use mosaicod_db as db;
use mosaicod_grpc::health::{LIVENESS_SERVICE, READINESS_SERVICE};
use tonic_health::pb::health_check_response::ServingStatus;

use crate::helpers::{
    actions, common,
    health::{TIMEOUT, check, health_client, next_status, watch},
};

/// Both health services answer without an API key, even when API keys are enforced, while the
/// Flight service still requires one.
#[db::testing::test]
async fn test_health_without_api_key(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool)
        .enable_api_key()
        .build()
        .await;

    let mut health = health_client(server.port()).await;

    assert_eq!(
        check(&mut health, LIVENESS_SERVICE).await,
        ServingStatus::Serving
    );
    assert_eq!(
        check(&mut health, READINESS_SERVICE).await,
        ServingStatus::Serving
    );

    let mut readiness = watch(&mut health, READINESS_SERVICE).await;
    assert_eq!(
        next_status(&mut readiness).await,
        Some(ServingStatus::Serving)
    );
    drop(readiness);

    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;
    let res = actions::sequence_create(&mut client, "no_api_key_seq", "").await;
    assert_eq!(res.unwrap_err().code(), tonic::Code::Unauthenticated);

    server.shutdown().await;
}

/// Open `Watch` streams don't hold up a graceful shutdown: they're told `NOT_SERVING`, then end.
#[db::testing::test]
async fn test_shutdown_ends_watch_streams(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;

    let mut health = health_client(server.port()).await;
    let mut streams = Vec::new();
    for service in [LIVENESS_SERVICE, READINESS_SERVICE] {
        let mut stream = watch(&mut health, service).await;
        assert_eq!(next_status(&mut stream).await, Some(ServingStatus::Serving));
        streams.push(stream);
    }

    tokio::time::timeout(TIMEOUT, server.shutdown())
        .await
        .expect("server didn't shut down with watch streams open");

    for mut stream in streams {
        assert_eq!(
            next_status(&mut stream).await,
            Some(ServingStatus::NotServing)
        );
        assert_eq!(next_status(&mut stream).await, None);
    }
}
