// src/dump/mod.rs
//
// Logical dumps of the application database.
//
// pgBackRest copies the cluster at disk level. A dump copies one database as
// data, which is what survives a move to another machine or a PostgreSQL major
// version upgrade. Everything here is about producing a file that is either
// complete and restorable, or absent.

mod config;
pub mod grpc;
mod pgbackrest;
pub(crate) mod process;
mod restore;
mod runner;

pub use config::DumpConfig;
pub use restore::{DumpArchive, list_archives, resolve_archive, restore};
pub use runner::{DumpReport, run};
