//! Typed reads and writes of the static catalog metadata tables.
//!
//! Each function runs one static query and returns `sqlx::Result`, so callers
//! keep their own error codes and i18n keys. Lookups by a key return `Option`;
//! a caller that requires the row maps `None` through [`required`], which
//! gives the same error `fetch_one` would.

pub mod columns;
pub mod profile_modules;
pub mod profiles;
pub mod storage_bindings;
pub mod tables;

/// The error `fetch_one` gives when no row matched, for a lookup whose row
/// must exist.
pub fn required<T>(row: Option<T>) -> sqlx::Result<T> {
    row.ok_or(sqlx::Error::RowNotFound)
}
