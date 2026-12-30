//! Integration tests shared by all database backends.
//!
//! Every file in this folder is a module of one test binary, so the tests are linked
//! only once. Filter by module with e.g.
//! `cargo test -p tests --features mosaicod-db/postgres auth::`.

#![allow(unused_crate_dependencies)]

mod auth;
mod authorization;
mod cleanup;
mod concurrent;
mod do_get;
mod do_put;
mod health;
mod helpers;
mod hook;
mod info;
mod list_flights;
mod ontology_query;
mod query;
mod resources;
mod schema;
mod sequence;
mod session;
mod store_optimizer;
mod tls;
mod topic;
mod unsorted_data;
