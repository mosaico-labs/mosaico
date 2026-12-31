//! Shared fixtures for daemon integration tests.
//!
//! ## Feature flags
//!
//! | name | description | default |
//! |------|-------------|---------|
//! | `testing` | Enables the integration test fixtures. | |
#![cfg(feature = "testing")]

pub mod common;
pub mod health;
