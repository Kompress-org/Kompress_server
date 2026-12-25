// src/lib.rs
#![forbid(unsafe_code)]
#![deny(clippy::unwrap_used, clippy::expect_used, clippy::todo, clippy::panic)]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]
#![allow(clippy::uninlined_format_args)]

#[cfg_attr(not(feature = "datafusion"), path = "analytics_disabled.rs")]
pub mod analytics;
pub mod app;
pub mod auth;
pub(crate) mod capabilities;
pub mod catalog;
pub mod column_types;
pub mod connection_management;
pub mod currency_conversion;
pub mod data_db;
pub mod database_admin;
pub mod db;
pub mod diagnostics;
pub(crate) mod digest;
pub mod documents;
pub mod dump;
pub mod error;
pub mod i18n;
pub mod ledgers;
pub mod modules;
pub mod reporting;
pub mod script_support;
pub mod search;
pub mod steel;
pub mod table_definition;
pub mod table_interaction;
pub mod table_script;
pub mod table_structure;
pub mod table_validation;
pub mod tables_data;
pub mod ui_assistance;

pub use app::run_server;

pub mod ssh_auth;
pub(crate) mod record_mapping;
