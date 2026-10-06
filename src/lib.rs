// src/lib.rs
#![forbid(unsafe_code)]
// Send checks on the spawned eshop worker future exceed the default depth.
#![recursion_limit = "256"]
#![deny(clippy::unwrap_used, clippy::expect_used, clippy::todo, clippy::panic)]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]
#![allow(clippy::uninlined_format_args)]

#[cfg_attr(not(feature = "datafusion"), path = "analytics_disabled.rs")]
pub mod analytics;
pub mod app;
pub mod auth;
pub(crate) mod boolean_ledger;
pub(crate) mod capabilities;
pub mod catalog;
pub mod connection_management;
pub mod column_types;
pub mod db;
pub mod database_admin;
pub mod diagnostics;
pub mod documents;
pub mod dump;
pub mod modules;
pub mod currency_conversion;
pub mod error;
pub mod i18n;
pub mod quantity_ledger;
pub mod reporting;
pub mod script_support;
pub mod search;
pub mod steel;
pub mod table_definition;
pub mod table_script;
pub mod table_structure;
pub mod table_validation;
pub mod tables_data;

pub use app::run_server;

pub mod ssh_auth;
