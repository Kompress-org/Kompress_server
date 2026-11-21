// src/table_structure/mod.rs

pub mod grpc;
mod import_descriptor;
pub mod query;

pub use import_descriptor::get_table_import_descriptor;
pub use query::{get_table_structure, get_table_structure_seen_by};
