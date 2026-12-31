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
