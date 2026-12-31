//! PostgreSQL database connections, transactions, queries and migrations.
//!
//! ## Feature flags
//!
//! | name | description | default |
//! |------|-------------|---------|
//! | `postgres` | Enable PostgreSQL query operations. | |
//! | `testing` | Enable database test utilities. | |

mod core;
pub use core::{AsExec, Config, Cx, Database, Tx};

mod error;
pub use error::Error;

mod sql;
#[cfg(any(test, feature = "testing"))]
pub use core::testing;

mod trace;

pub use mosaicod_db_model::UNREGISTERED;
pub use sql::*;
pub use trace::SPAN_TARGET;
