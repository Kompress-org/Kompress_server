//! Standard open/closed account-balance projection.

mod projection;
mod provisioning;
mod relations;

pub(crate) use projection::{
    ensure_account_path, load_account_paths, record_inserted_journal_lines, record_journal_closed,
    record_journal_reopened, record_removed_journal_lines,
};
pub(crate) use relations::resolve_account_tracking_relation;
pub use projection::ensure_account;
pub use provisioning::provision_accounts_system_table;
pub use relations::ACCOUNTS_TABLE_NAME;
