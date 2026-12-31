use mosaicod_db as db;

use crate::helpers::{actions, common};

// ===========================================================================
// Get server info tests
// ===========================================================================
#[db::testing::test]
async fn test_get_server_info(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;

    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    actions::server_info(&mut client).await.unwrap();

    server.shutdown().await;
}
