use std::time::Duration;

use mosaicod_db as db;
use mosaicod_grpc::health::{LIVENESS_SERVICE, READINESS_SERVICE};
use mosaicod_test_support::{
    common,
    health::{check, health_client, next_status, watch},
};
use tonic_health::pb::health_check_response::ServingStatus;

use crate::proxy::TcpProxy;

const HEARTBEAT_INTERVAL: Duration = Duration::from_millis(100);

/// Readiness turns `NOT_SERVING` when the database becomes unreachable and back to `SERVING`
/// once it's reachable again, while liveness stays `SERVING` throughout.
#[db::testing::test]
async fn test_readiness_follows_database(pool: db::testing::Pool) {
    let proxy = TcpProxy::start(db::testing::postgres::endpoint(&pool).unwrap()).await;

    // Fails fast while the proxy is cut.
    let proxied_pool = db::testing::postgres::connect_via(&pool, common::HOST, proxy.port())
        .await
        .expect("unable to connect to the database through the proxy");

    let server = common::ServerBuilder::new(common::HOST, proxied_pool.clone())
        .with_heartbeat(HEARTBEAT_INTERVAL)
        .build()
        .await;

    let mut health = health_client(server.port()).await;
    let mut readiness = watch(&mut health, READINESS_SERVICE).await;
    assert_eq!(
        next_status(&mut readiness).await,
        Some(ServingStatus::Serving)
    );

    proxy.cut();

    assert_eq!(
        next_status(&mut readiness).await,
        Some(ServingStatus::NotServing)
    );
    assert_eq!(
        check(&mut health, LIVENESS_SERVICE).await,
        ServingStatus::Serving
    );

    proxy.restore();

    assert_eq!(
        next_status(&mut readiness).await,
        Some(ServingStatus::Serving)
    );

    drop(readiness);
    server.shutdown().await;
    // Otherwise the test database can't be dropped.
    proxied_pool.close().await;
}
