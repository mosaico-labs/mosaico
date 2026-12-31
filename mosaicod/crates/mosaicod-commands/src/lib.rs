//! Command implementations for the mosaicod daemon.
//!
//! ## Feature flags
//!
//! | name | description | default |
//! |------|-------------|---------|
//! | `postgres` | Select the PostgreSQL adapter. | |
//! | `usage-reporting` | Enable usage reporting. | |

pub mod command;
pub mod common;
pub mod print;

mod start;
pub use start::{
    CommandLine, Context, Execute, GlobalArgs, LogSettings, init_logger, prepare, start,
};
