//! Logs for mosaicod.
//!
//! This crate defines the logs settings, the level and the format. With the
//! `subscriber` feature, it also provides the logs that receives every `tracing`
//! event emitted by the process.

mod level;
#[cfg(feature = "subscriber")]
mod logger;

pub use level::*;
#[cfg(feature = "subscriber")]
pub use logger::*;

#[cfg(all(test, feature = "subscriber"))]
mod tests;
