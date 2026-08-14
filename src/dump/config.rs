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
    pub fn from_env(postgres_binary_dir: Option<&std::path::Path>) -> Self {
        let default_dump = postgres_binary_dir
            .map(|directory| directory.join("pg_dump").display().to_string())
            .unwrap_or_else(|| "pg_dump".to_string());
        let default_restore = postgres_binary_dir
            .map(|directory| directory.join("pg_restore").display().to_string())
            .unwrap_or_else(|| "pg_restore".to_string());
        Self {
            dump_binary: std::env::var("PG_DUMP_BIN").unwrap_or(default_dump),
            restore_binary: std::env::var("PG_RESTORE_BIN")
                .unwrap_or(default_restore),
            dump_dir: std::env::var("PG_DUMP_DIR")
                .unwrap_or_else(|_| "dumps".to_string())
                .into(),
        }
    }
}
