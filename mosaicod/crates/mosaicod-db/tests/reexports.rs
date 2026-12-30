use std::any::TypeId;

use mosaicod_db::{ChunkRecord, ColumnRecord, SPAN_TARGET, UNREGISTERED, schema};

#[test]
fn shared_records_resolve_to_the_same_type() {
    assert_eq!(
        TypeId::of::<ColumnRecord>(),
        TypeId::of::<schema::ColumnRecord>()
    );
    assert_eq!(
        TypeId::of::<ChunkRecord>(),
        TypeId::of::<schema::ChunkRecord>()
    );
    #[cfg(feature = "postgres")]
    {
        use mosaicod_db_postgres as postgres;

        assert_eq!(
            TypeId::of::<ColumnRecord>(),
            TypeId::of::<postgres::ColumnRecord>()
        );
        assert_eq!(
            TypeId::of::<ChunkRecord>(),
            TypeId::of::<postgres::ChunkRecord>()
        );
    }
}

#[test]
fn public_constants_preserve_their_contract() {
    let column = ColumnRecord::new("example".to_owned(), "value".to_owned());
    assert_eq!(column.column_id, UNREGISTERED);
    assert_eq!(SPAN_TARGET, "mosaicod_db::trace");
}

#[cfg(feature = "testing")]
mod harness {
    use mosaicod_db as db;

    const HOOK_URL: &str = "http://test.invalid/harness";

    #[db::testing::test]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn attribute_uses_migrated_database(pool: db::testing::Pool) {
        let fresh_pool = db::testing::fresh_pool(&pool).await.unwrap();
        let database = db::testing::Database::new(pool);
        assert!(
            db::hook_find_all(&mut database.connection())
                .await
                .unwrap()
                .is_empty()
        );

        let mut tx = database.transaction().await.unwrap();
        let hook = db::hook_create(&mut tx, HOOK_URL, 0).await.unwrap();
        tx.commit().await.unwrap();
        let fresh_database = db::testing::Database::new(fresh_pool);
        let hooks = db::hook_find_all(&mut fresh_database.connection())
            .await
            .unwrap();
        assert_eq!(hooks.len(), 1);
        assert_eq!(hooks[0].hook_id, hook.hook_id);
        assert_eq!(hooks[0].url, HOOK_URL);
        fresh_database.pool().close().await;

        let hooks = db::hook_find_all(&mut database.connection()).await.unwrap();
        assert_eq!(hooks.len(), 1);
        assert_eq!(hooks[0].hook_id, hook.hook_id);
        assert_eq!(hooks[0].url, HOOK_URL);
    }

    // Ensure the attribute emits the test function.
    const _: fn() = attribute_uses_migrated_database;
}
