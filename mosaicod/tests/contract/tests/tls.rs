use mosaicod_core as core;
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
        .enable_tls_with(common::TLS_INVALID_CERT_FILE, common::TLS_PRIVATE_KEY_FILE)
        .build()
        .await;

    let panic = server.try_shutdown().await.unwrap_err().into_panic();
    let message = panic
        .downcast_ref::<String>()
        .expect("expected the server's panic message");
    assert!(message.contains("CertificateParseError"), "{message}");
}

#[db::testing::test]
async fn test_tls_server_with_no_cert(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool)
        .enable_tls_with("", common::TLS_PRIVATE_KEY_FILE)
        .build()
        .await;

    let panic = server.try_shutdown().await.unwrap_err().into_panic();
    let message = panic
        .downcast_ref::<String>()
        .expect("expected the server's panic message");
    assert!(message.contains("Unable to read certificate"), "{message}");
}

#[test]
fn test_tls_client_builder_with_missing_ca_file() {
    let err = common::ClientBuilder::new(common::HOST, 0)
        .enable_tls_with("")
        .err()
        .expect("a missing CA certificate file must be rejected");
    assert!(
        err.to_string().contains("Unable to read certificate"),
        "{err:?}"
    );
}

#[db::testing::test]
async fn test_tls_client_with_untrusted_cert(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool)
        .enable_tls() // enable tls in the server
        .build()
        .await;

    let res = server.is_shutdown().await;
    assert!(!res);

    let err = common::ClientBuilder::new(common::HOST, server.port())
        .enable_tls_with(common::TLS_CERT_FILE)
        .unwrap()
        .try_build()
        .await
        .err()
        .expect("the leaf certificate must not be trusted as the issuing CA");

    assert!(
        core::error::with_sources(&err).contains("invalid peer certificate: UnknownIssuer"),
        "{err:?}"
    );

    server.shutdown().await;
}
