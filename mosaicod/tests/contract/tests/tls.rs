use mosaicod_db as db;

use crate::helpers::{actions, common};

#[db::testing::test]
async fn test_tls_with_valid_cert(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool)
        .enable_tls() // enable tls in the server
        .build()
        .await;

    let res = server.is_shutdown().await;
    assert!(!res);

    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .enable_tls() // enable tls also in the client
        .build()
        .await;

    // make a dummy sequence create to see if the connection works
    actions::sequence_create(&mut client, "test_sequence", "")
        .await
        .unwrap();

    server.shutdown().await;
}

#[db::testing::test]
async fn test_tls_server_with_invalid_cert(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool)
        .enable_tls_with(
            concat!(env!("CARGO_MANIFEST_DIR"), "/../data/wrong_cert.pem"),
            concat!(env!("CARGO_MANIFEST_DIR"), "/../data/wrong_key.pem"),
        )
        .build()
        .await;

    let res = server.is_shutdown().await;
    assert!(res);
}

#[db::testing::test]
async fn test_tls_server_with_no_cert(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool)
        .enable_tls_with("", "")
        .build()
        .await;

    let res = server.is_shutdown().await;
    assert!(res);
}

#[db::testing::test]
async fn test_tls_client_with_no_cert(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool)
        .enable_tls()
        .build()
        .await;

    let res = common::ClientBuilder::new(common::HOST, server.port()).enable_tls_with("");

    assert!(res.is_err());
    server.shutdown().await;
}

#[should_panic]
#[db::testing::test]
async fn test_tls_client_with_invalid_cert(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool)
        .enable_tls() // enable tls in the server
        .build()
        .await;

    let res = server.is_shutdown().await;
    assert!(!res);

    let _client = common::ClientBuilder::new(common::HOST, server.port())
        .enable_tls_with(common::TLS_CERT_FILE)
        .unwrap()
        .build()
        .await;

    server.shutdown().await;
}
