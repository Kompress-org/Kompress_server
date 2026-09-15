//! Open/closed account-balance projection.

mod projection;
mod provisioning;
mod relations;
#[path = "../catalog.rs"]
mod catalog;

pub use projection::{ensure_account, external_account_for_id, resolve_external_account_id};
pub(crate) use projection::{
    ensure_account_path, load_account_full_paths, load_account_paths, record_inserted_journal_lines, record_journal_closed,
    record_journal_reopened, record_removed_journal_lines,
    resolve_account_path_id, validate_account_id,
};
pub(crate) use catalog::{
    account_column_physical_name, account_source_for_profile, register_account_catalog,
    remove_account_row, require_account_catalog,
    resolve_account_definition_input,
};
pub use provisioning::provision_accounts_system_table;
pub use relations::LEDGER_ACCOUNTS_TABLE_NAME;
pub(crate) use relations::resolve_account_tracking_relation;
