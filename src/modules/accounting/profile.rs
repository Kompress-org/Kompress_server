use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{ProfileCopyContext, ProfileCopyPhase};

pub(super) async fn copy(
    tx: &mut Transaction<'_, Postgres>,
    phase: ProfileCopyPhase,
    context: &ProfileCopyContext<'_>,
) -> Result<(), Status> {
    match phase {
        ProfileCopyPhase::AfterScripts => {}
        ProfileCopyPhase::ProfileCreated => {
            let currency = sqlx::query_scalar::<_, Option<String>>(
                "SELECT accounting_currency FROM schemas WHERE id = $1",
            )
            .bind(context.source_schema_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to copy accounting currency: {error}"))
            })?;
            if let Some(currency) = currency {
                crate::capabilities::runtime::configuration::set_accounting_currency(
                    tx,
                    context.target_schema_id,
                    &currency,
                )
                .await?;
            }
            activate(
                tx,
                crate::capabilities::contracts::ModuleContext {
                    schema_id: context.target_schema_id,
                    profile_name: context.target_profile_name,
                    global: false,
                },
            )
            .await?;
            super::transfer_policy::copy(tx, context.source_schema_id, context.target_schema_id)
                .await?;
        }
        ProfileCopyPhase::BeforeTables => {
            let copies_catalog = sqlx::query_scalar::<_, bool>(
                r#"
                SELECT EXISTS (
                    SELECT 1
                    FROM table_definition_columns
                    WHERE table_definition_id = ANY($1)
                      AND LOWER(field_type) = 'account'
                )
                "#,
            )
            .bind(context.source_table_ids)
            .fetch_one(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!(
                    "Failed to inspect copied account catalogue: {error}"
                ))
            })?;
            if copies_catalog {
                let currency = sqlx::query_scalar::<_, Option<String>>(
                    "SELECT accounting_currency FROM schemas WHERE id = $1",
                )
                .bind(context.target_schema_id)
                .fetch_one(&mut **tx)
                .await
                .map_err(|error| {
                    crate::error::internal(format!(
                        "Failed to read target accounting currency: {error}"
                    ))
                })?;
                super::provision_journal_system_table(
                    tx,
                    context.target_schema_id,
                    context.target_profile_name,
                    currency.as_deref(),
                )
                .await?;
                super::provision_accounts_system_table(
                    tx,
                    context.target_schema_id,
                    context.target_profile_name,
                )
                .await?;
            }
            let count = copied_posting_count(tx, context.source_table_ids).await?;
            if count > 1 {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-9e44a1459687",
                ));
            }
            if count == 1 {
                let target_has_posting = sqlx::query_scalar::<_, bool>(
                    r#"
                    SELECT EXISTS (
                        SELECT 1
                        FROM table_accounting_definitions accounting
                        JOIN table_definitions definition
                          ON definition.id = accounting.table_definition_id
                        WHERE definition.schema_id = $1
                    )
                    "#,
                )
                .bind(context.target_schema_id)
                .fetch_one(&mut **tx)
                .await
                .map_err(|error| {
                    crate::error::internal(format!(
                        "Target ACCOUNTING definition lookup failed: {error}"
                    ))
                })?;
                if target_has_posting {
                    return Err(crate::i18n::status(
                        tonic::Code::AlreadyExists,
                        "server-ebb5105c864d",
                    ));
                }
            }
        }
        ProfileCopyPhase::TablesCreated => {
            let ids = context
                .source_table_ids
                .iter()
                .filter_map(|source| context.table_id_map.get(source).copied())
                .collect::<Vec<_>>();
            let catalogs = sqlx::query_as::<_, (i64, String, String)>(
                r#"
                SELECT definition.id, definition.table_name, column_definition.display_name
                FROM table_definitions definition
                JOIN table_definition_columns column_definition
                  ON column_definition.table_definition_id = definition.id
                WHERE definition.id = ANY($1)
                  AND column_definition.field_type = 'account'
                ORDER BY definition.id, column_definition.ordinal
                "#,
            )
            .bind(&ids)
            .fetch_all(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!(
                    "Failed to resolve copied account catalogue: {error}"
                ))
            })?;
            for (id, table, column) in catalogs {
                super::register_account_catalog(
                    tx,
                    context.target_schema_id,
                    context.target_profile_name,
                    id,
                    &table,
                    &column,
                )
                .await?;
            }
        }
        ProfileCopyPhase::AfterTables => {
            if copied_posting_count(tx, context.source_table_ids).await? > 0 {
                super::require_account_catalog(tx, context.target_schema_id).await?;
            }
            super::clone_accounting_definitions(tx, context.table_id_map).await?;
        }
    }
    Ok(())
}

async fn copied_posting_count(
    tx: &mut Transaction<'_, Postgres>,
    ids: &[i64],
) -> Result<i64, Status> {
    sqlx::query_scalar(
        r#"
        SELECT COUNT(*)
        FROM table_accounting_definitions
        WHERE table_definition_id = ANY($1)
        "#,
    )
    .bind(ids)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to inspect copied accounting definitions: {error}"
        ))
    })
}

pub(super) async fn activate(
    tx: &mut Transaction<'_, Postgres>,
    context: crate::capabilities::contracts::ModuleContext<'_>,
) -> Result<(), Status> {
    crate::capabilities::runtime::selection::require_enabled_on(
        &mut **tx,
        context.profile_name,
        "accounting",
    )
    .await?;
    if context.global {
        return Ok(());
    }
    super::tables::register(tx, context.schema_id, context.profile_name).await?;
    let has_accounts: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM profile_account_definitions WHERE schema_id = $1)",
    )
    .bind(context.schema_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if has_accounts {
        super::periods::revaluation_setup::provision_currency(
            tx,
            context.schema_id,
            context.profile_name,
        )
        .await?;
    }
    Ok(())
}

pub(super) async fn validate_deactivation(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<(), Status> {
    let has_data = sqlx::query_scalar::<_, bool>(
        r#"
        SELECT EXISTS (SELECT 1 FROM profile_account_definitions WHERE schema_id = $1)
            OR EXISTS (SELECT 1 FROM accounting_periods WHERE schema_id = $1)
            OR EXISTS (SELECT 1 FROM accounting_profile_approvals WHERE schema_id = $1)
            OR EXISTS (SELECT 1 FROM journal_line_corrections WHERE schema_id = $1)
        "#,
    )
    .bind(schema_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to inspect accounting module usage: {error}"
        ))
    })?;
    if has_data {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-a09f6d7821d4",
        ));
    }
    Ok(())
}

pub(super) async fn delete(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<(), Status> {
    let has_journal_corrections = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM journal_line_corrections WHERE schema_id = $1)",
    )
    .bind(schema_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Journal-history lookup failed: {error}")))?;
    let has_accounting_periods = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM accounting_periods WHERE schema_id = $1)",
    )
    .bind(schema_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Accounting-period lookup failed: {error}")))?;
    let has_profile_approval = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM accounting_profile_approvals WHERE schema_id = $1)",
    )
    .bind(schema_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Accounting-approval lookup failed: {error}"))
    })?;
    if has_journal_corrections || has_accounting_periods || has_profile_approval {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-5f91cd1f8926",
        ));
    }
    sqlx::query("DELETE FROM accounting_cash_rounding_rules WHERE schema_id = $1")
        .bind(schema_id)
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    sqlx::query("DELETE FROM accounting_cash_rounding_accounts WHERE schema_id = $1")
        .bind(schema_id)
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    sqlx::query("DELETE FROM accounting_closing_accounts WHERE schema_id = $1")
        .bind(schema_id)
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    sqlx::query("DELETE FROM accounting_transfer_settings WHERE schema_id = $1")
        .bind(schema_id)
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    sqlx::query("DELETE FROM accounting_transfer_policy_history WHERE schema_id = $1")
        .bind(schema_id)
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    sqlx::query("DELETE FROM accounting_transfer_policy WHERE schema_id = $1")
        .bind(schema_id)
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    sqlx::query("DELETE FROM profile_account_definitions WHERE schema_id = $1")
        .bind(schema_id)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Account catalogue cleanup failed: {error}"))
        })?;
    Ok(())
}
