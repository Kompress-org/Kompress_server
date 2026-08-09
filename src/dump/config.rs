// src/dump/config.rs

use std::path::PathBuf;

/// Where dumps are written and which binaries write them.
///
/// The database to dump is not part of this: a dump always runs against the
/// server's own database, whose credentials come from `DatabaseConfig`.
#[derive(Clone, Debug)]
pub struct DumpConfig {
    pub dump_binary: String,
    pub restore_binary: String,
    pub dump_dir: PathBuf,
}

impl DumpConfig {
    pub fn from_env() -> Self {
        Self {
            dump_binary: std::env::var("PG_DUMP_BIN").unwrap_or_else(|_| "pg_dump".to_string()),
            restore_binary: std::env::var("PG_RESTORE_BIN")
                .unwrap_or_else(|_| "pg_restore".to_string()),
            dump_dir: std::env::var("PG_DUMP_DIR")
                .unwrap_or_else(|_| "dumps".to_string())
                .into(),
        }
    }
}
