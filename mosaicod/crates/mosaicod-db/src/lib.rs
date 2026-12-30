//! Database operations provided by the PostgreSQL adapter.
//!
//! ## Feature flags
//!
//! | name | description | default |
//! |------|-------------|---------|
//! | `postgres` | Enable PostgreSQL query operations. | |
//! | `testing` | Enable database test utilities. | |

pub use mosaicod_db_postgres::*;

/// Utilities for testing database operations.
#[cfg(feature = "testing")]
pub mod testing {
    pub use mosaicod_db_postgres::testing::*;
    pub use mosaicod_db_test_macros::test;
}
