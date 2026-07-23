// src/lib.rs
#![forbid(unsafe_code)]
#![deny(clippy::unwrap_used, clippy::expect_used, clippy::todo, clippy::panic)]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]
#![allow(clippy::uninlined_format_args)]

pub mod analytics;
pub mod accounting;
pub mod account_tracking;
pub mod auth;
pub mod db;
pub mod document_data;
pub mod ecb;
pub mod indexer;
pub mod quantity_ledger;
pub mod search_schema;
pub mod server;
pub mod shared;
pub mod steel;
pub mod table_definition;
pub mod table_script;
pub mod table_structure;
pub mod table_validation;
pub mod tables_data;

// Re-export run_server from the inner server module:
pub use server::run_server;
