// src/lib.rs
pub mod db;
pub mod server;
pub mod adresar;
pub mod uctovnictvo;
pub mod shared;
pub mod table_structure;

// Re-export run_server from the inner server module:
pub use server::run_server;
