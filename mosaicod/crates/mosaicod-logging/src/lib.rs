//! Logging for mosaicod.
//!
//! This crate defines the logging settings, the level and the format. With the
//! `subscriber` feature, it also provides the logger that receives every `tracing`
//! event emitted by the process.

mod level;
#[cfg(feature = "subscriber")]
mod logger;

pub use level::*;
#[cfg(feature = "subscriber")]
pub use logger::*;
