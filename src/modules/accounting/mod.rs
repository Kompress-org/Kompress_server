pub mod accounts;
pub mod account_values;
pub(crate) mod capability;
pub(crate) mod data_exports;
pub(crate) mod value_binding;
pub(crate) mod index_projection;
mod public_projection;
mod search;
mod metadata;
pub(crate) mod tables;
mod profile;
mod blueprint;
mod column_roles;
mod cash_rounding;
pub(crate) use column_roles::AccountingColumnRole;
mod operations;
pub mod schema;
pub(crate) mod table_definition;
mod column_restrictions;
mod record_api;
pub use record_api::{post_accounting_table_data_idempotent_for_timezone, put_accounting_table_data_for_actor_timezone};
mod definition;
pub mod grpc;
pub mod periods;
pub mod posting;
pub mod reports;
mod provisioning;
mod relations;
pub(crate) mod inventory;
pub(crate) mod inventory_rules;
mod inventory_tables;
pub(crate) mod transfer_policy;

pub use accounts::{
    LEDGER_ACCOUNTS_TABLE_NAME, AccountPath, ensure_account, external_account_for_id,
    provision_accounts_system_table, resolve_external_account_id,
};
pub(crate) use accounts::{
    account_column_physical_name, account_source_for_profile, register_account_catalog,
    remove_account_row, require_account_catalog,
    resolve_account_definition_input,
};
pub use definition::{
    accounting_reference_currency, clone_accounting_definitions, register_accounting_definition,
};
pub(crate) use definition::{AccountingColumns, accounting_columns};
pub use periods::{
    approve_profile, close_accounting_period, clone_accounting_transfer_definitions,
    configure_accounting_period, configure_closing_period, list_closing_periods, generate_accounting_transfer, get_accounting_period,
    get_profile_approval, list_accounting_periods, list_opening_balance_accounts,
    list_period_balances, map_opening_balance_account, register_accounting_transfer_definition,
    reopen_accounting_period, unmap_opening_balance_account,
};
pub use posting::{
    AccountSide, PostingLine, PostingPlan, ValidatedPosting, close_journal, correct_journal,
    get_accounting_status, get_journal, list_unbalanced_journals, post_after_insert, post_journal,
    post_journal_for_actor, reopen_journal, repost_after_update, search_journals,
    soft_delete_journal_line, soft_delete_source_lines,
};
pub(crate) use posting::journal_id_for_source;
pub use provisioning::provision_journal_system_table;
pub use relations::{
    GENERAL_LEDGER_TABLE_NAME, JOURNAL_LINES_TABLE_NAME,
};

pub(super) async fn require_enabled_anywhere(pool: &sqlx::PgPool) -> Result<(), tonic::Status> {
    let enabled = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM profile_modules WHERE module_id = 'accounting')",
    ).fetch_one(pool).await.map_err(crate::error::internal)?;
    if !enabled {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-d8dcc4e0848a"));
    }
    Ok(())
}
