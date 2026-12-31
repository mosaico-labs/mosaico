//! Database records and their conversions to domain types.

pub mod schema;
pub use schema::*;

/// The identifier of a record that has not been registered in the database.
pub const UNREGISTERED: i32 = -1;
