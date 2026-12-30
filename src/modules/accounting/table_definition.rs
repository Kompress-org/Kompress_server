use common::field_type::{AccountingField, FieldType};
use std::collections::HashSet;

use common::alias::{canonical_alias, canonical_table_name};
use common::system_column::ACCOUNT_API_COLUMN;
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{ColumnPolicy, DefinitionContext, DefinitionPhase};
use crate::column_types::money::normalize_currency_code;
use crate::table_definition::managed_table::ManagedColumnDefinition;
use crate::table_definition::models::{ColumnDeclaration, GeneratedAliases, TableDefinitionRequest};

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
    pub(crate) name_bound: bool,
    pub(crate) tax_point_date_bound: bool,
    pub(crate) accounting_currency: Option<String>,
    aliases: GeneratedAliases,
}

/// The names ACCOUNTING's columns carry in this table.
///
/// The posting definition is registered against physical columns, which are
/// found by display name -- whether generated (optionally aliased) or bound
/// to an existing column in the table.
#[derive(Debug)]
pub(crate) struct AccountingColumnNames {
    pub(crate) name: String,
    pub(crate) tax_point_date: String,
    pub(crate) accounting_amount: Option<String>,
    pub(crate) debit: String,
    pub(crate) credit: String,
    pub(crate) account: String,
}

impl AccountingColumnNames {
    fn resolve(aliases: &GeneratedAliases) -> Self {
        Self {
            name: aliases.of(ACCOUNTING_NAME_COLUMN).to_string(),
            tax_point_date: aliases.of(ACCOUNTING_TAX_POINT_DATE_COLUMN).to_string(),
            accounting_amount: None,
            debit: aliases.of(ACCOUNTING_DEBIT_COLUMN).to_string(),
            credit: aliases.of(ACCOUNTING_CREDIT_COLUMN).to_string(),
            account: aliases.of(ACCOUNT_API_COLUMN).to_string(),
        }
    }
}

fn find_bound_column<'a>(
    columns: &'a [ColumnDeclaration],
    target_name: &str,
    role: &str,
) -> Result<&'a ColumnDeclaration, Status> {
    let target_canonical = canonical_alias(target_name);
    let found = columns
        .iter()
        .find(|column| canonical_alias(&column.name) == target_canonical)
        .ok_or_else(|| {
            Status::invalid_argument(format!(
                "Accounting {role} column '{target_name}' does not exist in this table"
            ))
        })?;
    if found.field_type == FieldType::Accounting(AccountingField::Accounting) {
        return Err(Status::invalid_argument(format!(
            "Accounting {role} column cannot reference the accounting definition column"
        )));
    }
    Ok(found)
}

pub(crate) fn prepare_definition(
    request: &mut TableDefinitionRequest,
    global: bool,
) -> Result<AccountingDefinition, Status> {
    let aliases = GeneratedAliases::new(&request.generated_aliases)?;
    for column in &request.columns {
        if column.accounting.is_some()
            && column.field_type != FieldType::Accounting(AccountingField::Accounting)
        {
            return Err(Status::invalid_argument(format!(
                "Only ACCOUNTING columns may declare accounting bindings (found on '{}')",
                column.name
            )));
        }
    }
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
        .filter(|column| column.field_type == FieldType::Accounting(AccountingField::Account))
        .collect::<Vec<_>>();
    if account_columns.len() > 1 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-9cd36c338dbd",
        ));
    }
    let account_column = account_columns.first().map(|column| column.name.clone());
    if request
        .columns
        .iter()
        .filter(|column| column.field_type == FieldType::Accounting(AccountingField::Accounting))
        .count()
        > 1
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-f3a5da396249",
        ));
    }
    let mut accounting_columns = AccountingColumnNames::resolve(&aliases);
    let mut name_bound = false;
    let mut tax_point_date_bound = false;
    if accounting {
        let binding = request
            .columns
            .iter()
            .find(|column| column.field_type == FieldType::Accounting(AccountingField::Accounting))
            .and_then(|column| column.accounting.as_ref());
        if let Some(binding) = binding {
            if !binding.name_column.is_empty() {
                let target = find_bound_column(&request.columns, &binding.name_column, "name")?;
                let valid_name_type = match &target.field_type {
                    FieldType::Text => true,
                    FieldType::Link(link_target) => {
                        canonical_table_name(link_target) != LEDGER_ACCOUNTS_TABLE_NAME
                    }
                    _ => false,
                };
                if !valid_name_type {
                    return Err(Status::invalid_argument(format!(
                        "Accounting name column '{}' must be TEXT or LINK",
                        target.name
                    )));
                }
                accounting_columns.name = target.name.clone();
                name_bound = true;
            }
            if !binding.tax_point_date_column.is_empty() {
                let target = find_bound_column(
                    &request.columns,
                    &binding.tax_point_date_column,
                    "tax_point_date",
                )?;
                if target.field_type != FieldType::Date {
                    return Err(Status::invalid_argument(format!(
                        "Accounting tax_point_date column '{}' must be DATE",
                        target.name
                    )));
                }
                if name_bound
                    && canonical_alias(&target.name) == canonical_alias(&accounting_columns.name)
                {
                    return Err(Status::invalid_argument(
                        "Accounting name and tax_point_date cannot bind to the same column",
                    ));
                }
                accounting_columns.tax_point_date = target.name.clone();
                tax_point_date_bound = true;
            }
            if !binding.accounting_amount_column.is_empty() {
                let target = find_bound_column(&request.columns, &binding.accounting_amount_column, "accounting_amount")?;
                accounting_columns.accounting_amount = Some(target.name.clone());
            }
        }
        // Asking for the definition row as a display column means asking for
        // the name column to stand for it -- whether generated or bound.
        for column in &mut request.row_display_columns {
            if column == "accounting" {
                *column = accounting_columns.name.clone();
            }
        }
    }
    let definition_name = "accounting";
    if request.indexes.iter().any(|index| index == definition_name)
        && request.columns.iter().any(|column| {
            column.name == definition_name
                && column.field_type == FieldType::Accounting(AccountingField::Accounting)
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
        accounting_columns,
        name_bound,
        tax_point_date_bound,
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
        for (generated_name, bound) in [
            (ACCOUNTING_NAME_COLUMN, definition.name_bound),
            (ACCOUNTING_TAX_POINT_DATE_COLUMN, definition.tax_point_date_bound),
            (ACCOUNTING_DEBIT_COLUMN, false),
            (ACCOUNTING_CREDIT_COLUMN, false),
            (ACCOUNT_API_COLUMN, false),
            (crate::table_definition::models::DEFAULT_CURRENCY_COLUMN, false),
        ] {
            if !bound {
                requested_column_names.insert(definition.aliases.of(generated_name).to_string());
            }
        }
    }
}

pub(crate) fn column_policy(
    column: &ColumnDeclaration,
    state: Option<&AccountingDefinition>,
) -> Result<ColumnPolicy, Status> {
    let definition = state;
    let is_account = definition.is_some_and(|definition| {
        definition.accounting && column.name == definition.accounting_columns.account
    });
    if column.field_type.link_target()
        .is_some_and(|target| canonical_table_name(&target) == LEDGER_ACCOUNTS_TABLE_NAME)
        && !is_account
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-267ca4ce4477",
        ));
    }
    Ok(ColumnPolicy {
        required: column.field_type == FieldType::Accounting(AccountingField::Account)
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
    if phase == DefinitionPhase::BeforeRename {
        return Ok(());
    }
    let definition = state
        .ok_or_else(|| crate::error::internal("Accounting definition preparation is missing"))?;
    if phase == DefinitionPhase::ProfileCreated {
        if !context.global
            && let Some(currency) = definition.accounting_currency.as_deref()
        {
            crate::capabilities::runtime::configuration::set_accounting_currency(
                tx, schema_id, currency,
            )
            .await?;
        }
        return Ok(());
    }
    if phase == DefinitionPhase::BeforeCreate {
        if !context.global && definition.account_column.is_some() {
            provision_journal_system_table(tx, schema_id, &profile_name, None).await?;
            provision_accounts_system_table(tx, schema_id, &profile_name).await?;
        }
        sqlx::query!("SELECT pg_advisory_xact_lock($1, hashtext($2))", PROFILE_ACCOUNTING_LOCK_NAMESPACE, profile_name)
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
            let exists = sqlx::query_scalar!(
                r#"SELECT EXISTS (
                   SELECT 1 FROM table_accounting_definitions accounting_definition
                   JOIN table_definitions definition
                     ON definition.id = accounting_definition.table_definition_id
                   WHERE definition.deleted = FALSE AND definition.schema_id = $1
               ) AS "exists!""#,
                schema_id,
            )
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
        let amount = if let Some(name) = &accounting_columns.accounting_amount {
            let currency = crate::catalog::repo::profiles::accounting_currency_by_id(&mut **tx, schema_id)
                .await.map_err(crate::error::internal)?.flatten();
            let column = columns.iter().find(|column| column.display_name == *name
                && column.field_type == FieldType::Money
                && column.currency.is_some() && column.currency == currency)
                .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-accounting-amount-column"))?;
            Some(column.physical_name.as_str())
        } else {
            None
        };
        register_accounting_definition(
            tx,
            table_definition_id,
            physical_column(&accounting_columns.name)?,
            physical_column(&accounting_columns.account)?,
            physical_column(&accounting_columns.tax_point_date)?,
            physical_column(&accounting_columns.debit)?,
            physical_column(&accounting_columns.credit)?,
            amount,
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
    let table_def_id = stored_id(context)?;
    let schema_id = context.schema_id;
    let profile_name = context.profile_name;
    let is_account_catalog = sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM profile_account_definitions WHERE table_definition_id = $1) AS "exists!""#,
        table_def_id,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Account catalogue lookup failed: {error}")))?;
    if is_account_catalog {
        sqlx::query!("SELECT pg_advisory_xact_lock($1, hashtext($2))", PROFILE_ACCOUNTING_LOCK_NAMESPACE, profile_name)
            .execute(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!(
                    "Failed to lock profile accounting definition: {error}"
                ))
            })?;

        let dependencies = sqlx::query_scalar!(
            r#"SELECT definition.table_name
               FROM table_definitions definition
               JOIN table_accounting_definitions accounting
                 ON accounting.table_definition_id = definition.id
               WHERE definition.deleted = FALSE AND definition.schema_id = $1
               ORDER BY definition.canonical_table_name"#,
            schema_id,
        )
        .fetch_all(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Accounting dependency lookup failed: {error}"))
        })?;
        if !dependencies.is_empty() {
            let dependencies = dependencies
                .into_iter()
                .map(|table_name| format!("{table_name} (ACCOUNTING)"))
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
    if context.preview_template_removal.is_some() {
        return Ok(());
    }
    sqlx::query!("DELETE FROM profile_account_definitions WHERE table_definition_id = $1", table_def_id)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Account catalogue cleanup failed: {error}"))
        })?;

    Ok(())
}
