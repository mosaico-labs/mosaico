pub use mosaicod_db_model::schema;
pub use schema::*;

#[cfg(feature = "postgres")]
pub mod pg_queries;
#[cfg(feature = "postgres")]
pub use pg_queries::*;
