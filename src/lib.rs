// src/lib.rs
#![forbid(unsafe_code)]
#![deny(clippy::unwrap_used, clippy::expect_used, clippy::todo, clippy::panic)]
#![allow(clippy::uninlined_format_args)]

pub mod db;
pub mod auth;
pub mod indexer;
pub mod search_schema;
pub mod server;
pub mod shared;
pub mod table_structure;
pub mod table_definition;
pub mod tables_data;
pub mod table_script;
pub mod steel;
pub mod table_validation;

// Re-export run_server from the inner server module:
pub use server::run_server;
