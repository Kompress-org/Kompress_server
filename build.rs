use std::collections::BTreeSet;
use std::env;
use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::process::Command;

// Keep in sync with `server/src/capabilities/runtime/builtins.rs` so
// cross-module foreign keys (e.g. einvoicing -> xml) and legal_archive
// (which takes over documents archive) apply in the same order as runtime.
const MODULE_MIGRATION_ORDER: &[&str] = &[
    "eshop",
    "sales",
    "bank_reconciliation",
    "companies",
    "company_directory",
    "pricing",
    "inventory_valuation",
    "accounting",
    "single_entry_accounting",
    "exchange_rates",
    "documents",
    "financial_reports_basic",
    "posting_templates",
    "carry_accounts",
    "carry_manual",
    "connect_tables",
    "warehouse_dispatch",
    "xml",
    "einvoicing",
];

const LAST_MODULE: &str = "legal_archive";

fn main() {
    let manifest_dir = PathBuf::from(
        env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR must be set by Cargo"),
    );
    let migrations_dir = manifest_dir.join("migrations");
    let custom_eshop = env::var_os("CARGO_FEATURE_CUSTOM_ESHOP").is_some();

    println!("cargo:rerun-if-env-changed=DATABASE_URL");
    println!("cargo:rerun-if-env-changed=SQLX_OFFLINE");
    println!("cargo:rerun-if-changed=migrations");
    println!("cargo:rerun-if-changed=migrations/modules");
    for env_path in ancestor_env_files(&manifest_dir) {
        println!("cargo:rerun-if-changed={}", env_path.display());
    }

    let migration_files = collect_migrations(&migrations_dir, custom_eshop);
    for path in &migration_files {
        println!("cargo:rerun-if-changed={}", path.display());
    }

    let env_config = resolve_sqlx_env(&manifest_dir);
    if env_config.offline {
        return;
    }
    let Some(database_url) = env_config.database_url.filter(|v| !v.is_empty()) else {
        return;
    };

    let comptime_db = if custom_eshop {
        "_sqlx_comptime_eshop"
    } else {
        "_sqlx_comptime"
    };
    let fingerprint = schema_fingerprint(&migrations_dir, &migration_files, custom_eshop);
    let comptime_url = ensure_comptime_database(&database_url, comptime_db, &fingerprint, &migration_files);
    println!("cargo:rustc-env=DATABASE_URL={comptime_url}");
}

struct SqlxEnv {
    database_url: Option<String>,
    offline: bool,
}

fn ancestor_env_files(manifest_dir: &Path) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    for dir in manifest_dir.ancestors() {
        let candidate = dir.join(".env");
        if candidate.is_file() {
            paths.push(candidate);
        }
    }
    paths
}

fn resolve_sqlx_env(manifest_dir: &Path) -> SqlxEnv {
    let mut dotenv_database_url = None;
    let mut dotenv_offline = None;

    // Match sqlx-macros-core: check closest .env first, process env takes precedence.
    for path in ancestor_env_files(manifest_dir) {
        let Ok(content) = fs::read_to_string(&path) else {
            continue;
        };
        for raw_line in content.lines() {
            let line = raw_line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let line = line.strip_prefix("export ").map(str::trim).unwrap_or(line);
            let Some((key, value)) = line.split_once('=') else {
                continue;
            };
            let key = key.trim();
            let value = unquote_dotenv_value(value.trim());
            match key {
                "DATABASE_URL" if dotenv_database_url.is_none() => {
                    dotenv_database_url = Some(value);
                }
                "SQLX_OFFLINE" if dotenv_offline.is_none() => {
                    dotenv_offline = Some(is_truthy(&value));
                }
                _ => {}
            }
        }
    }

    let database_url = env::var("DATABASE_URL").ok().or(dotenv_database_url);
    let offline = env::var("SQLX_OFFLINE")
        .ok()
        .map(|v| is_truthy(&v))
        .or(dotenv_offline)
        .unwrap_or(false);

    SqlxEnv {
        database_url,
        offline,
    }
}

fn unquote_dotenv_value(value: &str) -> String {
    if value.len() >= 2
        && ((value.starts_with('"') && value.ends_with('"'))
            || (value.starts_with('\'') && value.ends_with('\'')))
    {
        return value[1..value.len() - 1].to_string();
    }
    value.to_string()
}

fn is_truthy(value: &str) -> bool {
    value.eq_ignore_ascii_case("true") || value == "1"
}

fn collect_migrations(migrations_dir: &Path, custom_eshop: bool) -> Vec<PathBuf> {
    let mut files = sorted_sql_files(migrations_dir);
    let modules_dir = migrations_dir.join("modules");
    if !modules_dir.is_dir() {
        return files;
    }

    let mut available_modules = BTreeSet::new();
    let entries = fs::read_dir(&modules_dir)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", modules_dir.display()));
    for entry in entries {
        let entry = entry.expect("failed to read modules migration directory entry");
        let path = entry.path();
        if path.is_dir()
            && let Some(name) = path.file_name().and_then(|n| n.to_str())
        {
            println!("cargo:rerun-if-changed={}", path.display());
            available_modules.insert(name.to_string());
        }
    }

    let mut ordered_modules = Vec::new();
    for &module in MODULE_MIGRATION_ORDER {
        if module == "eshop" && !custom_eshop {
            available_modules.remove(module);
            continue;
        }
        if available_modules.remove(module) {
            ordered_modules.push(module.to_string());
        }
    }
    let has_last = available_modules.remove(LAST_MODULE);
    // Any newly added module directory runs before `legal_archive`.
    ordered_modules.extend(available_modules);
    if has_last {
        ordered_modules.push(LAST_MODULE.to_string());
    }

    for module in ordered_modules {
        files.extend(sorted_sql_files(&modules_dir.join(module)));
    }
    files
}

fn sorted_sql_files(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let entries =
        fs::read_dir(dir).unwrap_or_else(|e| panic!("failed to read {}: {e}", dir.display()));
    for entry in entries {
        let entry = entry.expect("failed to read migration file entry");
        let path = entry.path();
        if path.is_file() && path.extension().and_then(|e| e.to_str()) == Some("sql") {
            files.push(path);
        }
    }
    files.sort();
    files
}

fn schema_fingerprint(migrations_dir: &Path, files: &[PathBuf], custom_eshop: bool) -> String {
    // Two independent 64-bit FNV-1a hashes (different seeds/primes) over ordered paths and contents.
    let mut h1: u64 = 0xcbf2_9ce4_8422_2325;
    let mut h2: u64 = 0x8422_2325_cbf2_9ce4;
    let mut feed = |bytes: &[u8]| {
        for &b in bytes {
            h1 ^= u64::from(b);
            h1 = h1.wrapping_mul(0x0000_0100_0000_01b3);
            h2 = h2.wrapping_mul(0x0000_0100_0000_01b3);
            h2 ^= u64::from(b);
        }
    };

    feed(if custom_eshop { b"eshop:1\0" } else { b"eshop:0\0" });
    for path in files {
        let rel = path.strip_prefix(migrations_dir).unwrap_or(path);
        feed(rel.to_string_lossy().as_bytes());
        feed(&[0]);
        let content = fs::read(path)
            .unwrap_or_else(|e| panic!("failed to read migration {}: {e}", path.display()));
        feed(&(content.len() as u64).to_le_bytes());
        feed(&content);
        feed(&[0xff]);
    }
    format!("kompress_comptime_schema:{h1:016x}{h2:016x}")
}

fn replace_database_name(url: &str, new_db: &str) -> String {
    let scheme_end = url
        .find("://")
        .map(|i| i + 3)
        .unwrap_or_else(|| panic!("invalid DATABASE_URL (missing scheme): {url}"));
    let (without_query, query) = match url.find('?') {
        Some(idx) => (&url[..idx], &url[idx..]),
        None => (url, ""),
    };
    let slash_rel = without_query[scheme_end..]
        .rfind('/')
        .unwrap_or_else(|| panic!("invalid DATABASE_URL (missing database name): {url}"));
    let slash_idx = scheme_end + slash_rel;
    format!("{}{new_db}{query}", &without_query[..=slash_idx])
}

fn comptime_lock_path(comptime_db: &str) -> PathBuf {
    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR must be set by Cargo"));
    // OUT_DIR is `<target_dir>/<profile>/build/server-<hash>/out`; place the lock at `<target_dir>`
    // so concurrent builds across profiles/features (e.g. rust-analyzer + cargo watch) share it.
    let lock_dir = out_dir
        .ancestors()
        .nth(4)
        .filter(|dir| dir.is_dir())
        .unwrap_or(&out_dir);
    lock_dir.join(format!(".{comptime_db}.lock"))
}

fn ensure_comptime_database(
    database_url: &str,
    comptime_db: &str,
    fingerprint: &str,
    migration_files: &[PathBuf],
) -> String {
    let admin_url = replace_database_name(database_url, "postgres");
    let comptime_url = replace_database_name(database_url, comptime_db);

    let lock_path = comptime_lock_path(comptime_db);
    let lock_file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&lock_path)
        .unwrap_or_else(|e| panic!("failed to open lock file {}: {e}", lock_path.display()));
    lock_file
        .lock()
        .unwrap_or_else(|e| panic!("failed to lock {}: {e}", lock_path.display()));

    let check_sql = format!(
        "SELECT COALESCE((SELECT pg_catalog.shobj_description(oid, 'pg_database') FROM pg_database WHERE datname = '{comptime_db}'), '');"
    );
    let check_output = Command::new("psql")
        .arg(&admin_url)
        .args(["-X", "-v", "ON_ERROR_STOP=1", "-qAt", "-c", &check_sql])
        .output()
        .expect("failed to invoke `psql` to inspect SQLx compile-time schema database");
    if !check_output.status.success() {
        panic!(
            "failed to query PostgreSQL while preparing `{comptime_db}`:\n{}",
            String::from_utf8_lossy(&check_output.stderr)
        );
    }
    if String::from_utf8_lossy(&check_output.stdout).trim() == fingerprint {
        return comptime_url;
    }

    let recreate = Command::new("psql")
        .arg(&admin_url)
        .args([
            "-X",
            "-v",
            "ON_ERROR_STOP=1",
            "-q",
            "-c",
            &format!("DROP DATABASE IF EXISTS \"{comptime_db}\" WITH (FORCE);"),
            "-c",
            &format!("CREATE DATABASE \"{comptime_db}\";"),
        ])
        .output()
        .expect("failed to invoke `psql` to recreate SQLx compile-time schema database");
    if !recreate.status.success() {
        panic!(
            "failed to recreate SQLx compile-time schema database `{comptime_db}`:\n{}",
            String::from_utf8_lossy(&recreate.stderr)
        );
    }

    let mut apply = Command::new("psql");
    apply
        .arg(&comptime_url)
        .args(["-X", "-v", "ON_ERROR_STOP=1", "-q"]);
    for file in migration_files {
        apply.arg("-f").arg(file);
    }
    let apply_output = apply
        .output()
        .expect("failed to invoke `psql` to apply migrations to compile-time schema database");
    if !apply_output.status.success() {
        panic!(
            "failed to apply migrations to `{comptime_db}`:\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&apply_output.stdout),
            String::from_utf8_lossy(&apply_output.stderr),
        );
    }

    let comment = Command::new("psql")
        .arg(&admin_url)
        .args([
            "-X",
            "-v",
            "ON_ERROR_STOP=1",
            "-q",
            "-c",
            &format!("COMMENT ON DATABASE \"{comptime_db}\" IS '{fingerprint}';"),
        ])
        .output()
        .expect("failed to invoke `psql` to stamp SQLx compile-time schema database");
    if !comment.status.success() {
        panic!(
            "failed to stamp `{comptime_db}`:\n{}",
            String::from_utf8_lossy(&comment.stderr)
        );
    }

    comptime_url
}
