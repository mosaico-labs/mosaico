//! This module defines the intermediate representation (IR) for a structured query language
//! used to filter Sequences, Topics, and Ontology.
mod filter;
pub use filter::*;

mod aggregator;
pub use aggregator::*;

mod placeholder;
pub use placeholder::*;

mod builder;
pub use builder::*;

mod timeseries;
pub use timeseries::*;

mod error;
pub use error::*;

pub mod regex;
pub use regex::{glob_to_regex, globs_to_regex, parse_glob};
