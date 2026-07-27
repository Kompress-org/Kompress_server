//! Standard open/closed account-balance projection.

mod projection;
mod provisioning;
mod relations;

pub(crate) use projection::refresh_journal_accounts;
pub use provisioning::provision_accounts_system_table;
pub use relations::ACCOUNTS_TABLE_NAME;
