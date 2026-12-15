use mosaicod_core::types::{self, auth::Permission};
use mosaicod_db as db;
use mosaicod_proto::v1::query as proto_query;
use tests::{self, actions, common};

async fn make_client(key: &types::auth::Token, port: u16) -> common::Client {
    common::ClientBuilder::new(common::HOST, port)
        .enable_tls()
        .with_api_key(key.to_string())
        .build()
        .await
}

/// A read action (query) that is rejected before execution when the key lacks
/// read permission. Returns the resulting status code (if any).
async fn try_read(client: &mut common::Client) -> Option<tonic::Code> {
    actions::query(client, proto_query::Filter::default())
        .await
        .err()
        .map(|e| e.code())
}

/// A read-only key can read but neither write nor delete.
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_api_key_read_only(pool: sqlx::Pool<db::DatabaseType>) {
    let mut server = common::ServerBuilder::new(common::HOST, pool)
        .enable_tls()
        .enable_api_key()
        .build()
        .await;

    let (api_key, token) = server.create_api_key(Permission::Read.into(), None).await;

    assert!(api_key.permission.can_read());
    assert!(!api_key.permission.can_write());
    assert!(!api_key.permission.can_delete());

    let mut client = make_client(&token, server.port()).await;

    // Read is allowed: the request must not be rejected by the permission gate.
    assert_ne!(
        try_read(&mut client).await,
        Some(tonic::Code::PermissionDenied)
    );

    // Write is denied.
    let res = actions::sequence_create(&mut client, "read_only_seq", "").await;
    assert_eq!(res.unwrap_err().code(), tonic::Code::PermissionDenied);

    // Delete is denied.
    let res = actions::sequence_delete(&mut client, "read_only_seq").await;
    assert_eq!(res.unwrap_err().code(), tonic::Code::PermissionDenied);

    server.shutdown().await;
}

/// A write-only key can write but neither read nor delete
/// (no implicit read is inherited any more).
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_api_key_write_only(pool: sqlx::Pool<db::DatabaseType>) {
    let mut server = common::ServerBuilder::new(common::HOST, pool)
        .enable_tls()
        .enable_api_key()
        .build()
        .await;

    let (api_key, token) = server.create_api_key(Permission::Write.into(), None).await;

    assert!(!api_key.permission.can_read());
    assert!(api_key.permission.can_write());
    assert!(!api_key.permission.can_delete());

    let mut client = make_client(&token, server.port()).await;

    // Write is allowed.
    let res = actions::sequence_create(&mut client, "write_only_seq", "").await;
    assert!(res.is_ok());

    // Read is denied.
    assert_eq!(
        try_read(&mut client).await,
        Some(tonic::Code::PermissionDenied)
    );

    // Delete is denied.
    let res = actions::sequence_delete(&mut client, "write_only_seq").await;
    assert_eq!(res.unwrap_err().code(), tonic::Code::PermissionDenied);

    server.shutdown().await;
}

/// A delete-only key can delete but neither read nor write
/// (a delete key can no longer create data).
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_api_key_delete_only(pool: sqlx::Pool<db::DatabaseType>) {
    let mut server = common::ServerBuilder::new(common::HOST, pool)
        .enable_tls()
        .enable_api_key()
        .build()
        .await;

    let (_, writer_token) = server.create_api_key(Permission::Write.into(), None).await;
    let (deleter, deleter_token) = server.create_api_key(Permission::Delete.into(), None).await;

    assert!(!deleter.permission.can_read());
    assert!(!deleter.permission.can_write());
    assert!(deleter.permission.can_delete());

    let port = server.port();
    let mut client_writer = make_client(&writer_token, port).await;
    let mut client_deleter = make_client(&deleter_token, port).await;

    let seq_name = "delete_only_seq";

    // The delete-only key cannot create the sequence.
    let res = actions::sequence_create(&mut client_deleter, seq_name, "").await;
    assert_eq!(res.unwrap_err().code(), tonic::Code::PermissionDenied);

    // A write key sets up the sequence, then the delete key removes it.
    actions::sequence_create(&mut client_writer, seq_name, "")
        .await
        .unwrap();

    let res = actions::sequence_delete(&mut client_deleter, seq_name).await;
    assert!(res.is_ok());

    // Read is denied for the delete-only key.
    assert_eq!(
        try_read(&mut client_deleter).await,
        Some(tonic::Code::PermissionDenied)
    );

    server.shutdown().await;
}

/// Permissions can be combined explicitly. A `write|delete` key can create and
/// delete, and a `read|write|delete` key can do everything.
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_api_key_combined_permissions(pool: sqlx::Pool<db::DatabaseType>) {
    let mut server = common::ServerBuilder::new(common::HOST, pool)
        .enable_tls()
        .enable_api_key()
        .build()
        .await;

    let (write_delete, write_delete_token) = server
        .create_api_key("write|delete".parse().unwrap(), None)
        .await;
    let (full, full_token) = server
        .create_api_key("read|write|delete".parse().unwrap(), None)
        .await;

    assert!(!write_delete.permission.can_read());
    assert!(write_delete.permission.can_write());
    assert!(write_delete.permission.can_delete());

    assert!(full.permission.can_read());
    assert!(full.permission.can_write());
    assert!(full.permission.can_delete());

    let port = server.port();
    let mut client_wd = make_client(&write_delete_token, port).await;
    let mut client_full = make_client(&full_token, port).await;

    // write|delete: can create and delete, cannot read.
    actions::sequence_create(&mut client_wd, "wd_seq", "")
        .await
        .unwrap();
    assert_eq!(
        try_read(&mut client_wd).await,
        Some(tonic::Code::PermissionDenied)
    );
    actions::sequence_delete(&mut client_wd, "wd_seq")
        .await
        .unwrap();

    // read|write|delete: full access.
    actions::sequence_create(&mut client_full, "full_seq", "")
        .await
        .unwrap();
    assert_ne!(
        try_read(&mut client_full).await,
        Some(tonic::Code::PermissionDenied)
    );
    actions::sequence_delete(&mut client_full, "full_seq")
        .await
        .unwrap();

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_api_key_invalid_token(pool: sqlx::Pool<db::DatabaseType>) {
    let server = common::ServerBuilder::new(common::HOST, pool)
        .enable_tls()
        .enable_api_key()
        .build()
        .await;

    let port = server.port();
    let mut client_1 = common::ClientBuilder::new(common::HOST, port)
        .enable_tls()
        .with_api_key("invalid_key".to_string())
        .build()
        .await;

    let mut client_2 = common::ClientBuilder::new(common::HOST, port)
        .enable_tls()
        .with_api_key("".to_string())
        .build()
        .await;

    let mut client_3 = common::ClientBuilder::new(common::HOST, port)
        .enable_tls()
        .with_api_key("xyzw_vrfeceju4lqivysxgaseefa3tsxs0vrl_1b676530".to_string())
        .build()
        .await;

    let mut client_4 = common::ClientBuilder::new(common::HOST, port)
        .enable_tls()
        .with_api_key("msco_vrfeceju4lqivysxgaseefa3tsxs0vrl_00000000".to_string())
        .build()
        .await;

    let mut client_5 = common::ClientBuilder::new(common::HOST, port)
        .enable_tls()
        .with_api_key("msco_vrfeceju4lqivysxgaseefa3tsxs0vrl_1b676530_extra".to_string())
        .build()
        .await;

    let fake_key = types::auth::Token::new().to_string();
    let mut client_6 = common::ClientBuilder::new(common::HOST, port)
        .enable_tls()
        .with_api_key(fake_key)
        .build()
        .await;

    let res = actions::sequence_create(&mut client_1, "test_1", "").await;
    dbg!(&res);
    assert_eq!(res.unwrap_err().code(), tonic::Code::InvalidArgument);

    let res = actions::sequence_create(&mut client_2, "test_2", "").await;
    dbg!(&res);
    assert_eq!(res.unwrap_err().code(), tonic::Code::PermissionDenied);

    let res = actions::sequence_create(&mut client_3, "test_3", "").await;
    dbg!(&res);
    assert_eq!(res.unwrap_err().code(), tonic::Code::InvalidArgument);

    let res = actions::sequence_create(&mut client_4, "test_4", "").await;
    dbg!(&res);
    assert_eq!(res.unwrap_err().code(), tonic::Code::InvalidArgument);

    let res = actions::sequence_create(&mut client_5, "test_5", "").await;
    dbg!(&res);
    assert_eq!(res.unwrap_err().code(), tonic::Code::InvalidArgument);

    let res = actions::sequence_create(&mut client_6, "test_6", "").await;
    dbg!(&res);
    assert_eq!(res.unwrap_err().code(), tonic::Code::PermissionDenied);

    server.shutdown().await;
}

/// The fingerprint identifies a key and the payload authenticates it. A token whose
/// fingerprint matches a stored key but whose payload differs must be rejected.
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_api_key_payload_mismatch(pool: sqlx::Pool<db::DatabaseType>) {
    let server = common::ServerBuilder::new(common::HOST, pool)
        .enable_tls()
        .enable_api_key()
        .build()
        .await;

    let presented = types::auth::Token::new();

    // Store a key with the same fingerprint as `presented` but a different payload.
    // Distinct payloads can share a fingerprint, since it is a 32-bit checksum. The key
    // grants every permission, so any request the server accepted would show up below.
    let other = types::auth::Token::new();
    assert_ne!(other.payload(), presented.payload());
    let mut stored = types::ApiKey::new(
        &other,
        "read|write|delete".parse().unwrap(),
        String::new(),
        None,
    );
    stored.key = types::auth::StoredToken::from_bytes(
        *stored.key.payload_hash(),
        presented.fingerprint().as_bytes().try_into().unwrap(),
    );
    db::api_key_create(&mut server.context().db.connection(), stored)
        .await
        .unwrap();

    // `presented` is well formed, so it gets past parsing and is rejected by the payload
    // comparison: PermissionDenied, not the InvalidArgument a malformed token gets.
    let mut client = make_client(&presented, server.port()).await;

    let mismatch = actions::sequence_create(&mut client, "payload_mismatch_seq", "")
        .await
        .unwrap_err();
    assert_eq!(mismatch.code(), tonic::Code::PermissionDenied);

    let res = actions::sequence_delete(&mut client, "payload_mismatch_seq").await;
    assert_eq!(res.unwrap_err().code(), tonic::Code::PermissionDenied);

    assert_eq!(
        try_read(&mut client).await,
        Some(tonic::Code::PermissionDenied)
    );

    // A token whose fingerprint is not registered gets exactly the same error, so a
    // client cannot tell whether a fingerprint is registered.
    let mut unregistered = make_client(&types::auth::Token::new(), server.port()).await;
    let res = actions::sequence_create(&mut unregistered, "payload_mismatch_seq", "")
        .await
        .unwrap_err();
    assert_eq!(res.code(), mismatch.code());
    assert_eq!(res.message(), mismatch.message());

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_api_key_expiration(pool: sqlx::Pool<db::DatabaseType>) {
    const TTL: std::time::Duration = std::time::Duration::from_secs(1);

    let mut server = common::ServerBuilder::new(common::HOST, pool)
        .enable_tls()
        .enable_api_key()
        .build()
        .await;

    let port = server.port();

    let (_, stable_key_token) = server.create_api_key(Permission::Write.into(), None).await;
    let mut client_stable = make_client(&stable_key_token, port).await;

    let (_, expiring_key_token) = server
        .create_api_key(
            Permission::Write.into(),
            Some(types::Timestamp::now() + TTL),
        )
        .await;
    let mut client_expiring = make_client(&expiring_key_token, port).await;

    let res = actions::sequence_create(&mut client_expiring, "test_before_expiry", "").await;
    assert!(res.is_ok());

    tokio::time::sleep(TTL + std::time::Duration::from_millis(300)).await;

    let res = actions::sequence_create(&mut client_expiring, "test_after_expiry", "").await;
    dbg!(&res);
    assert_eq!(res.unwrap_err().code(), tonic::Code::PermissionDenied);

    // A non-expiring key keeps working.
    let res = actions::sequence_create(&mut client_stable, "test_stable", "").await;
    assert!(res.is_ok());

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_api_key_concurrent_same_sequence(pool: sqlx::Pool<db::DatabaseType>) {
    let mut server = common::ServerBuilder::new(common::HOST, pool)
        .enable_tls()
        .enable_api_key()
        .build()
        .await;

    let (_, api_key_w1_token) = server.create_api_key(Permission::Write.into(), None).await;
    let (_, api_key_w2_token) = server.create_api_key(Permission::Write.into(), None).await;
    let (_, api_key_d1_token) = server.create_api_key(Permission::Delete.into(), None).await;
    let (_, api_key_d2_token) = server.create_api_key(Permission::Delete.into(), None).await;

    let port = server.port();
    let mut client_w1 = make_client(&api_key_w1_token, port).await;
    let mut client_w2 = make_client(&api_key_w2_token, port).await;
    let mut client_d1 = make_client(&api_key_d1_token, port).await;
    let mut client_d2 = make_client(&api_key_d2_token, port).await;

    let seq_name = "test_concurrent_create";
    let (r1, r2) = tokio::join!(
        actions::sequence_create(&mut client_w1, seq_name, ""),
        actions::sequence_create(&mut client_w2, seq_name, ""),
    );
    dbg!(&r1, &r2);

    let oks = [r1.is_ok(), r2.is_ok()].iter().filter(|b| **b).count();
    assert_eq!(oks, 1);

    let err = if r1.is_err() {
        r1.unwrap_err()
    } else {
        r2.unwrap_err()
    };
    assert_eq!(err.code(), tonic::Code::AlreadyExists);

    let (r1, r2) = tokio::join!(
        actions::sequence_delete(&mut client_d1, seq_name),
        actions::sequence_delete(&mut client_d2, seq_name),
    );
    dbg!(&r1, &r2);

    let oks = [r1.is_ok(), r2.is_ok()].iter().filter(|b| **b).count();
    assert_eq!(oks, 1);

    let err = if r1.is_err() {
        r1.unwrap_err()
    } else {
        r2.unwrap_err()
    };
    assert_eq!(err.code(), tonic::Code::NotFound);

    let res = actions::sequence_create(&mut client_w1, seq_name, "").await;
    assert!(res.is_ok());

    server.shutdown().await;
}
