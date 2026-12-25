//! Open/closed account-balance projection.

#[path = "../catalog.rs"]
mod catalog;
mod projection;
mod ledger;
mod provisioning;
mod relations;

pub(crate) use catalog::{
    account_column_physical_name, account_source_for_profile, guard_account_edit, register_account_catalog,
    remove_account_row, require_account_catalog, resolve_account_definition_input,
};
pub use projection::{external_account_for_id, resolve_external_account_id};
pub(crate) use projection::{
    ensure_account_number, load_account_numbers, resolve_account_number_id,
    resolve_account_number_ids, resolve_external_account_id_on, validate_account_id,
};
pub use provisioning::provision_accounts_system_table;
pub use relations::LEDGER_ACCOUNTS_TABLE_NAME;
pub(crate) use relations::resolve_account_tracking_relation;

pub(crate) use ledger::{
    record_journal_lines, record_journal_lines_with_context, record_removed_journal_lines,
    record_removed_journal_lines_with_context,
};
