use std::collections::HashSet;

use common::alias::canonical_table_name;
use common::proto::komp_ac::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use common::system_column::ACCOUNT_API_COLUMN;
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{ColumnPolicy, DefinitionContext, DefinitionPhase};
use crate::column_types::money::normalize_currency_code;
use crate::table_definition::managed_table::ManagedColumnDefinition;
use crate::table_definition::models::{GeneratedAliases, link_target};

use super::schema::*;
use super::{
    LEDGER_ACCOUNTS_TABLE_NAME, provision_accounts_system_table, provision_journal_system_table,
    register_accounting_definition,
};

pub(crate) const PROFILE_ACCOUNTING_LOCK_NAMESPACE: i32 = 20_260_813;

#[derive(Debug)]
pub(crate) struct AccountingDefinition {
    pub(crate) accounting: bool,
    pub(crate) account_column: Option<String>,
    pub(crate) accounting_columns: AccountingColumnNames,
    pub(crate) accounting_currency: Option<String>,
    aliases: GeneratedAliases,
}

/// The names ACCOUNTING's generated columns carry in this table.
///
/// The posting definition is registered against physical columns, which are
/// found by display name -- so once an alias renames one, this is what says
/// which column is the debit and which is the credit.
#[derive(Debug)]
pub(crate) struct AccountingColumnNames {
    pub(crate) name: String,
    pub(crate) tax_point_date: String,
    pub(crate) debit: String,
    pub(crate) credit: String,
    pub(crate) account: String,
}

impl AccountingColumnNames {
    fn resolve(aliases: &GeneratedAliases) -> Self {
        Self {
            name: aliases.of(ACCOUNTING_NAME_COLUMN).to_string(),
            tax_point_date: aliases.of(ACCOUNTING_TAX_POINT_DATE_COLUMN).to_string(),
            debit: aliases.of(ACCOUNTING_DEBIT_COLUMN).to_string(),
            credit: aliases.of(ACCOUNTING_CREDIT_COLUMN).to_string(),
            account: aliases.of(ACCOUNT_API_COLUMN).to_string(),
        }
    }
}

pub(crate) fn prepare_definition(
    request: &mut PostTableDefinitionRequest,
    global: bool,
) -> Result<AccountingDefinition, Status> {
    let aliases = GeneratedAliases::new(&request.generated_aliases)?;
    let accounting = has_accounting_column(&request.columns);
    let account = has_account_column(&request.columns);
    if global && (account || accounting) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-ab481b7b76e9",
        ));
    }
    if account && accounting {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-5a751e384624",
        ));
    }
    let account_columns = request
        .columns
        .iter()
        .filter(|column| column.field_type.eq_ignore_ascii_case(ACCOUNT_FIELD_TYPE))
        .collect::<Vec<_>>();
    if account_columns.len() > 1 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-9cd36c338dbd",
        ));
    }
    let account_column = account_columns.first().map(|column| column.name.clone());
    if accounting {
        // Asking for the definition row as a display column means asking for
        // the column it generates to stand for it -- under whatever that column
        // ended up being called.
        for column in &mut request.row_display_columns {
            if column == "accounting" {
                *column = aliases.of(ACCOUNTING_NAME_COLUMN).to_string();
            }
        }
    }
    if request
        .columns
        .iter()
        .filter(|column| column.field_type.eq_ignore_ascii_case("accounting"))
        .count()
        > 1
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-f3a5da396249",
        ));
    }
    let definition_name = ACCOUNTING_FIELD_TYPE;
    if request.indexes.iter().any(|index| index == definition_name)
        && request.columns.iter().any(|column| {
            column.name == definition_name
                && column.field_type.eq_ignore_ascii_case(definition_name)
        })
    {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-14d27d973b0c",
            &[("v0", format!("{}", definition_name))],
        ));
    }
    if let Some(account_column) = &account_column
        && request.indexes.iter().any(|index| index == account_column)
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-a6f83a8929e0",
        ));
    }
    let accounting_currency = if request.accounting_currency.is_empty() {
        None
    } else {
        Some(normalize_currency_code(&request.accounting_currency)?)
    };
    Ok(AccountingDefinition {
        accounting,
        account_column,
        accounting_columns: AccountingColumnNames::resolve(&aliases),
        accounting_currency,
        aliases,
    })
}

pub(crate) fn definition_column_names(
    state: Option<&AccountingDefinition>,
    requested_column_names: &mut HashSet<String>,
) {
    let Some(definition) = state else {
        return;
    };
    if definition.accounting {
        requested_column_names.remove("accounting");
        requested_column_names.extend(
            [
                ACCOUNTING_NAME_COLUMN,
                ACCOUNTING_TAX_POINT_DATE_COLUMN,
                ACCOUNTING_DEBIT_COLUMN,
                ACCOUNTING_CREDIT_COLUMN,
                ACCOUNT_API_COLUMN,
            ]
            .into_iter()
            .map(|generated_name| definition.aliases.of(generated_name).to_string()),
        );
    }
}

pub(crate) fn column_policy(
    column: &ColumnDefinition,
    state: Option<&AccountingDefinition>,
) -> Result<ColumnPolicy, Status> {
    let definition = state;
    let is_account = definition.is_some_and(|definition| {
        definition.accounting && column.name == definition.accounting_columns.account
    });
    if link_target(&column.field_type)
        .is_some_and(|target| canonical_table_name(&target) == LEDGER_ACCOUNTS_TABLE_NAME)
        && !is_account
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-267ca4ce4477",
        ));
    }
    Ok(ColumnPolicy {
        required: column.field_type.eq_ignore_ascii_case(ACCOUNT_FIELD_TYPE)
            || definition.is_some_and(|definition| {
                definition.accounting
                    && (column.name == definition.accounting_columns.tax_point_date || is_account)
            }),
        physical_name: is_account.then(|| "account_id".to_string()),
    })
}

pub(crate) async fn definition(
    tx: &mut Transaction<'_, Postgres>,
    phase: DefinitionPhase,
    context: DefinitionContext<'_>,
    columns: &[ManagedColumnDefinition],
    state: Option<&AccountingDefinition>,
) -> Result<(), Status> {
    let schema_id = context.schema_id;
    let profile_name = context.profile_name;
    if phase == DefinitionPhase::AfterChange {
        return super::periods::revaluation::validate_catalogue(
            tx,
            profile_name,
            stored_id(context)?,
        )
        .await;
    }
    if phase == DefinitionPhase::BeforeDelete {
        return before_delete(tx, context).await;
    }
    let definition = state
        .ok_or_else(|| crate::error::internal("Accounting definition preparation is missing"))?;
    if phase == DefinitionPhase::ProfileCreated {
        if !context.global {
            sqlx::query(
                r#"UPDATE schemas
                   SET accounting_currency = $2
                   WHERE id = $1
                     AND accounting_currency IS NULL"#,
            )
            .bind(schema_id)
            .bind(definition.accounting_currency.as_deref())
            .execute(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to initialize accounting currency: {error}"))
            })?;
        }
        return Ok(());
    }
    if phase == DefinitionPhase::BeforeCreate {
        if !context.global && definition.account_column.is_some() {
            provision_journal_system_table(tx, schema_id, &profile_name, None).await?;
            provision_accounts_system_table(tx, schema_id, &profile_name).await?;
        }
        sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
            .bind(PROFILE_ACCOUNTING_LOCK_NAMESPACE)
            .bind(&profile_name)
            .execute(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!(
                    "Failed to lock profile accounting definition: {error}"
                ))
            })?;
        if definition.accounting {
            crate::modules::accounting::require_account_catalog(tx, schema_id).await?;
        }
        if definition.accounting {
            let exists = sqlx::query_scalar::<_, bool>(
                r#"SELECT EXISTS (
                   SELECT 1 FROM table_accounting_definitions accounting_definition
                   JOIN table_definitions definition
                     ON definition.id = accounting_definition.table_definition_id
                   WHERE definition.schema_id = $1
               )"#,
            )
            .bind(schema_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Accounting definition lookup failed: {error}"))
            })?;
            if exists {
                return Err(crate::i18n::status(
                    tonic::Code::AlreadyExists,
                    "server-188fd9e86a73",
                ));
            }
        }
        return Ok(());
    }
    let table_definition_id = stored_id(context)?;
    let account_column = &definition.account_column;
    let accounting = definition.accounting;
    let accounting_columns = &definition.accounting_columns;
    if let Some(account_column) = &account_column {
        Box::pin(crate::modules::accounting::register_account_catalog(
            tx,
            schema_id,
            profile_name,
            table_definition_id,
            context.table_name,
            account_column,
        ))
        .await?;
    }

    if accounting {
        let physical_column = |display_name: &str| {
            columns
                .iter()
                .find(|column| column.display_name == display_name)
                .map(|column| column.physical_name.as_str())
                .ok_or_else(|| {
                    crate::error::internal(format!(
                        "Generated accounting column '{}' is missing",
                        display_name
                    ))
                })
        };
        register_accounting_definition(
            tx,
            table_definition_id,
            physical_column(&accounting_columns.name)?,
            physical_column(&accounting_columns.account)?,
            physical_column(&accounting_columns.tax_point_date)?,
            physical_column(&accounting_columns.debit)?,
            physical_column(&accounting_columns.credit)?,
        )
        .await?;
    }

    crate::modules::accounting::periods::revaluation::validate_catalogue(
        tx,
        profile_name,
        table_definition_id,
    )
    .await?;
    Ok(())
}

fn stored_id(context: DefinitionContext<'_>) -> Result<i64, Status> {
    context
        .table_definition_id
        .ok_or_else(|| crate::error::internal("Stored definition hook has no table ID"))
}

async fn before_delete(
    tx: &mut Transaction<'_, Postgres>,
    context: DefinitionContext<'_>,
) -> Result<(), Status> {
    use sqlx::Row;
    let table_def_id = stored_id(context)?;
    let schema_id = context.schema_id;
    let profile_name = context.profile_name;
    let is_account_catalog = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM profile_account_definitions WHERE table_definition_id = $1)",
    )
    .bind(table_def_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Account catalogue lookup failed: {error}")))?;
    if is_account_catalog {
        sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
            .bind(PROFILE_ACCOUNTING_LOCK_NAMESPACE)
            .bind(&profile_name)
            .execute(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!(
                    "Failed to lock profile accounting definition: {error}"
                ))
            })?;

        let dependencies = sqlx::query(
            r#"SELECT definition.table_name
               FROM table_definitions definition
               JOIN table_accounting_definitions accounting
                 ON accounting.table_definition_id = definition.id
               WHERE definition.schema_id = $1
                 AND definition.deleted = FALSE
               ORDER BY definition.canonical_table_name"#,
        )
        .bind(schema_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Accounting dependency lookup failed: {error}"))
        })?;
        if !dependencies.is_empty() {
            let dependencies = dependencies
                .into_iter()
                .map(|dependency| {
                    let table_name: String = dependency.get("table_name");
                    format!("{table_name} (ACCOUNTING)")
                })
                .collect::<Vec<_>>()
                .join(", ");
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-7d3746ceb15d",
                &[("v0", format!("{}", dependencies))],
            ));
        }
    }

    // An empty ACCOUNT catalogue can be removed safely. Its registration must
    // be deleted first because it intentionally restricts definition deletion.
    sqlx::query("DELETE FROM profile_account_definitions WHERE table_definition_id = $1")
        .bind(table_def_id)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Account catalogue cleanup failed: {error}"))
        })?;

    Ok(())
}
