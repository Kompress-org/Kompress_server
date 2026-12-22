pub mod account_values;
pub mod accounts;
mod blueprint;
pub(crate) mod capability;
mod cash_rounding;
mod column_roles;
pub(crate) mod data_exports;
pub(crate) mod index_projection;
mod metadata;
mod profile;
mod public_projection;
mod search;
pub(crate) mod tables;
pub(crate) mod value_binding;
pub(crate) use column_roles::AccountingColumnRole;
pub(crate) mod column_restrictions;
mod operations;
mod record_api;
pub mod schema;
pub(crate) mod table_definition;
pub use record_api::{
    post_accounting_table_data_idempotent_for_timezone,
    put_accounting_table_data_for_actor_timezone,
};
mod definition;
pub mod grpc;
pub(crate) mod inventory;
pub(crate) mod inventory_rules;
mod inventory_tables;
pub mod periods;
pub mod posting;
mod provisioning;
pub(crate) mod relations;
pub mod reports;
pub(crate) mod transfer_policy;

pub use accounts::{
    AccountNumber, LEDGER_ACCOUNTS_TABLE_NAME, external_account_for_id,
    provision_accounts_system_table, resolve_external_account_id,
};
pub(crate) use accounts::{
    account_column_physical_name, account_source_for_profile, register_account_catalog,
    remove_account_row, require_account_catalog, resolve_account_definition_input,
    resolve_external_account_id_on,
};
pub(crate) use definition::{AccountingColumns, accounting_columns};
pub use definition::{clone_accounting_definitions, register_accounting_definition};
pub use periods::{
    approve_profile, archive_profile_approval, close_accounting_period,
    configure_accounting_period, configure_closing_period, get_accounting_period,
    get_profile_approval, list_accounting_periods, list_carry_forward, list_closing_periods,
    list_period_balances, reopen_accounting_period,
};
pub(crate) use posting::journal_id_for_source;
pub use posting::{
    AccountSide, PostingLine, PostingPlan, ValidatedPosting, close_journal, correct_journal,
    get_accounting_status, get_journal, list_unbalanced_journals, post_after_insert, post_journal,
    post_journal_for_actor, reopen_journal, repost_after_update, search_journals,
    reverse_source_lines, soft_delete_journal_line,
};
pub use provisioning::provision_journal_system_table;
pub use relations::{JOURNAL_BOOKS_TABLE_NAME, JOURNAL_LINES_TABLE_NAME};

pub(super) async fn require_enabled_anywhere(pool: &sqlx::PgPool) -> Result<(), tonic::Status> {
    let enabled = crate::catalog::repo::profile_modules::any_profile_selects(pool, "accounting")
        .await
        .map_err(crate::error::internal)?;
    if !enabled {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-d8dcc4e0848a",
        ));
    }
    Ok(())
}
