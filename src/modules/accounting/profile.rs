use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{ProfileCopyContext, ProfileCopyPhase};

pub(super) async fn copy(
    tx: &mut Transaction<'_, Postgres>,
    phase: ProfileCopyPhase,
    context: &ProfileCopyContext<'_>,
) -> Result<(), Status> {
    match phase {
        ProfileCopyPhase::ProfileCreated => {
            sqlx::query(
                r#"
                UPDATE schemas target
                SET accounting_currency = source.accounting_currency
                FROM schemas source
                WHERE target.id = $1
                  AND source.id = $2
                "#,
            )
            .bind(context.target_schema_id)
            .bind(context.source_schema_id)
            .execute(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to copy accounting currency: {error}"))
            })?;
            activate(tx, crate::capabilities::contracts::ModuleContext {
                schema_id: context.target_schema_id,
                profile_name: context.target_profile_name,
                global: false,
            }).await?;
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
                return Err(Status::failed_precondition(
                    "The selected tables contain more than one ACCOUNTING definition",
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
                    return Err(Status::already_exists(
                        "The target profile already contains an ACCOUNTING definition",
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
            super::clone_accounting_transfer_definitions(tx, context.table_id_map).await?;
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
    crate::capabilities::runtime::selection::require_enabled_on(&mut **tx, context.profile_name, "accounting").await?;
    let profile = sqlx::query_as::<_, (Option<String>, bool)>(
        r#"SELECT profile.accounting_currency,
                  EXISTS (SELECT 1 FROM table_definitions WHERE schema_id = profile.id AND table_name = 'ledger_accounts' AND table_kind = 'system' AND deleted = FALSE)
           FROM schemas profile
           WHERE profile.id = $1 AND profile.name = $2
           FOR UPDATE OF profile"#,
    )
    .bind(context.schema_id)
    .bind(context.profile_name)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| Status::invalid_argument("Accounting profile does not match its schema"))?;
    if context.global || !profile.1 {
        return Ok(());
    }
    let currency = profile.0.ok_or_else(|| Status::failed_precondition(format!(
        "Profile '{}' has accounting storage but no accounting currency",
        context.profile_name,
    )))?;
    super::provision_journal_system_table(tx, context.schema_id, context.profile_name, Some(&currency)).await?;
    super::provision_accounts_system_table(tx, context.schema_id, context.profile_name).await?;
    super::periods::revaluation_setup::provision_currency(tx, context.schema_id, context.profile_name).await
}

pub(super) async fn validate_deactivation(tx: &mut Transaction<'_, Postgres>, schema_id: i64) -> Result<(), Status> {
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
    .map_err(|error| crate::error::internal(format!("Failed to inspect accounting module usage: {error}")))?;
    if has_data {
        return Err(Status::failed_precondition("Accounting cannot be disabled while the profile contains accounting configuration or history"));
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
        return Err(Status::failed_precondition(
            "The profile cannot be deleted because it contains document, import, posted-record, or accounting data",
        ));
    }
    sqlx::query("DELETE FROM profile_account_definitions WHERE schema_id = $1")
        .bind(schema_id)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Account catalogue cleanup failed: {error}"))
        })?;
    Ok(())
}
