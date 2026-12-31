//! Database operations provided by the selected adapter.
//!
//! ## Feature flags
//!
//! | name | description | default |
//! |------|-------------|---------|
//! | `postgres` | Select the PostgreSQL adapter. | |
//! | `testing` | Enable database test utilities. | |

#[cfg(not(feature = "postgres"))]
compile_error!(
    "select exactly one database backend (pass --features postgres for mosaicod, \
     or --features mosaicod-db/postgres for standalone callers)"
);

#[cfg(feature = "postgres")]
pub use mosaicod_db_postgres::*;

/// Utilities for testing database operations.
#[cfg(all(feature = "postgres", feature = "testing"))]
pub mod testing {
    pub use mosaicod_db_postgres::testing::*;
    pub use mosaicod_db_test_macros::test;
}
