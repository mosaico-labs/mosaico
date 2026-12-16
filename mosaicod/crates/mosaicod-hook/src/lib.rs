//! Delivery of hook events: the HTTP `POST`s mosaicod sends. See `mosaicod hook`.
//!
//! Delivery is best effort. Each server process runs one worker, fed through a bounded queue by
//! every [`Dispatcher`]. Events are dropped when the queue is full, when a hook keeps failing
//! after the last retry, and on shutdown.

mod delivery;
pub use delivery::*;

mod dispatcher;
pub use dispatcher::*;

mod error;
pub use error::*;
