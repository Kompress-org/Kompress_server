//! Standard open/closed account-balance projection.

mod projection;
mod provisioning;
mod relations;

pub use projection::{ensure_account, external_account_for_id, resolve_external_account_id};
pub(crate) use projection::{
    ensure_account_path, load_account_paths, record_inserted_journal_lines, record_journal_closed,
    record_journal_reopened, record_removed_journal_lines,
};
pub use provisioning::provision_accounts_system_table;
pub use relations::ACCOUNTS_TABLE_NAME;
pub(crate) use relations::resolve_account_tracking_relation;
