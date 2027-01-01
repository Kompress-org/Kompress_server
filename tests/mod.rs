// tests/mod.rs
#![allow(clippy::uninlined_format_args)]

#[macro_use]
extern crate serial_test;

pub mod accounting;
pub mod analytics;
pub mod auth;
pub mod common;
pub mod ecb;
pub mod exchange_rates;
pub mod money_sql_semantics;
pub mod quantity_ledger;
pub mod structured_search;
pub mod table_definition;
pub mod table_interaction;
pub mod table_script;
pub mod table_structure;
pub mod table_validation;
pub mod tables_data;
pub mod ui_assistance;
