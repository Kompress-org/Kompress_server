use crate::catalog::object_naming::column_index_name;
use std::collections::HashSet;

use common::alias::canonical_table_name;
use common::proto::komp_ac::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use common::system_column::ACCOUNT_API_COLUMN;
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::{ColumnPolicy, DefinitionContext, DefinitionPhase, Extensions};
use crate::column_types::money::normalize_currency_code;
use crate::table_definition::managed_table::ManagedColumnDefinition;
use crate::table_definition::models::{GeneratedAliases, link_target};
use crate::table_definition::operations::post_table_definition::validate_exact_identifier;

use super::schema::*;
use super::{
    LEDGER_ACCOUNTS_TABLE_NAME, provision_accounts_system_table, provision_journal_system_table,
    register_accounting_definition, register_accounting_transfer_definition,
};

pub(crate) const PROFILE_ACCOUNTING_LOCK_NAMESPACE: i32 = 20_260_813;

#[derive(Debug)]
pub(crate) struct AccountingDefinition {
    pub(crate) accounting: bool,
    pub(crate) accounting_transfer: bool,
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
    state: &mut Extensions,
) -> Result<(), Status> {
    let aliases = GeneratedAliases::new(&request.generated_aliases)?;
    let accounting = has_accounting_column(&request.columns);
    let account = has_account_column(&request.columns);
    let accounting_transfer = has_accounting_transfer_column(&request.columns);
    if global && (account || accounting || accounting_transfer) {
        return Err(Status::invalid_argument(
            "Global tables cannot use account, accounting, or ledger-backed columns",
        ));
    }
    if account && (accounting || accounting_transfer) {
        return Err(Status::invalid_argument(
            "ACCOUNTING features can only be used after the profile's ACCOUNT table has been created",
        ));
    }
    let account_columns = request
        .columns
        .iter()
        .filter(|column| column.field_type.eq_ignore_ascii_case(ACCOUNT_FIELD_TYPE))
        .collect::<Vec<_>>();
    if account_columns.len() > 1 {
        return Err(Status::invalid_argument(
            "A table can contain only one ACCOUNT column",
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
        return Err(Status::invalid_argument(
            "A table can contain only one ACCOUNTING definition",
        ));
    }
    if request
        .columns
        .iter()
        .filter(|column| {
            column
                .field_type
                .eq_ignore_ascii_case(ACCOUNTING_TRANSFER_FIELD_TYPE)
        })
        .count()
        > 1
    {
        return Err(Status::invalid_argument(
            "A table can contain only one ACCOUNTING_TRANSFER definition",
        ));
    }
    for definition_name in ["accounting", ACCOUNTING_TRANSFER_FIELD_TYPE] {
        if request.indexes.iter().any(|index| index == definition_name)
            && request.columns.iter().any(|column| {
                column.name == definition_name
                    && column.field_type.eq_ignore_ascii_case(definition_name)
            })
        {
            return Err(Status::invalid_argument(format!(
                "Definition row '{}' cannot be indexed",
                definition_name
            )));
        }
    }
    if let Some(account_column) = &account_column
        && request.indexes.iter().any(|index| index == account_column)
    {
        return Err(Status::invalid_argument(
            "The ACCOUNT column is unique and indexed automatically",
        ));
    }
    let accounting_currency = if request.accounting_currency.is_empty() {
        None
    } else {
        Some(normalize_currency_code(&request.accounting_currency)?)
    };
    state.insert(AccountingDefinition {
        accounting,
        accounting_transfer,
        account_column,
        accounting_columns: AccountingColumnNames::resolve(&aliases),
        accounting_currency,
        aliases,
    });
    Ok(())
}

pub(crate) fn definition_column_names(
    state: &Extensions,
    requested_column_names: &mut HashSet<String>,
) {
    let Some(definition) = state.get::<AccountingDefinition>() else {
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
    if definition.accounting_transfer {
        requested_column_names.remove(ACCOUNTING_TRANSFER_FIELD_TYPE);
        requested_column_names.extend(ACCOUNTING_TRANSFER_COLUMNS.into_iter().map(str::to_string));
    }
}

pub(crate) fn column_policy(
    column: &ColumnDefinition,
    state: &Extensions,
) -> Result<ColumnPolicy, Status> {
    let definition = state.get::<AccountingDefinition>();
    if is_accounting_transfer_generated_type(&column.field_type) {
        validate_exact_identifier(&column.name, "Column name")?;
    }
    let is_account = definition.is_some_and(|definition| {
        definition.accounting && column.name == definition.accounting_columns.account
    });
    if link_target(&column.field_type)
        .is_some_and(|target| canonical_table_name(&target) == LEDGER_ACCOUNTS_TABLE_NAME)
        && !is_account
    {
        return Err(Status::invalid_argument(
            "The account relationship is built into ACCOUNTING and cannot be declared as a link",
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
    state: &Extensions,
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
        .get::<AccountingDefinition>()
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
            provision_journal_system_table(
                tx,
                schema_id,
                &profile_name,
                definition.accounting_currency.as_deref(),
            )
            .await?;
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
        if definition.accounting || definition.accounting_transfer {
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
                return Err(Status::already_exists(
                    "A profile can contain only one ACCOUNTING definition",
                ));
            }
        }
        return Ok(());
    }
    let table_definition_id = stored_id(context)?;
    let account_column = &definition.account_column;
    let accounting = definition.accounting;
    let accounting_transfer = definition.accounting_transfer;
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

    if accounting_transfer {
        let physical_columns = ACCOUNTING_TRANSFER_COLUMNS
            .iter()
            .map(|display_name| {
                columns
                    .iter()
                    .find(|column| column.display_name == *display_name)
                    .map(|column| column.physical_name.clone())
                    .ok_or_else(|| {
                        crate::error::internal(format!(
                            "Generated accounting transfer column '{}' is missing",
                            display_name
                        ))
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        register_accounting_transfer_definition(tx, table_definition_id, &physical_columns).await?;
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
            r#"SELECT definition.table_name,
                      accounting.table_definition_id IS NOT NULL AS uses_accounting,
                      transfer.table_definition_id IS NOT NULL AS uses_accounting_transfer
               FROM table_definitions definition
               LEFT JOIN table_accounting_definitions accounting
                 ON accounting.table_definition_id = definition.id
               LEFT JOIN table_accounting_transfer_definitions transfer
                 ON transfer.table_definition_id = definition.id
               WHERE definition.schema_id = $1
                 AND definition.deleted = FALSE
                 AND (accounting.table_definition_id IS NOT NULL
                      OR transfer.table_definition_id IS NOT NULL)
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
                    let mut features = Vec::new();
                    if dependency.get::<bool, _>("uses_accounting") {
                        features.push("ACCOUNTING");
                    }
                    if dependency.get::<bool, _>("uses_accounting_transfer") {
                        features.push("ACCOUNTING_TRANSFER");
                    }
                    format!("{table_name} ({})", features.join(", "))
                })
                .collect::<Vec<_>>()
                .join(", ");
            return Err(Status::failed_precondition(format!(
                "The ACCOUNT table cannot be deleted while these tables depend on it: {dependencies}. Delete those tables first"
            )));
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

pub(crate) fn accounting_transfer_index_sql(
    profile_name: &str,
    table_name: &str,
    columns: &[(&str, &str)],
    indexes: &[String],
) -> Result<Vec<String>, Status> {
    let qualified_table = format!(
        "{}.{}",
        quote_identifier(profile_name),
        quote_identifier(table_name)
    );
    [TRANSFER_SOURCE_PERIOD_COLUMN, TRANSFER_TARGET_PERIOD_COLUMN]
        .into_iter()
        .filter(|display_name| !indexes.iter().any(|index| index == display_name))
        .map(|display_name| {
            let physical_name = columns
                .iter()
                .find(|(column_name, _)| *column_name == display_name)
                .map(|(_, physical_name)| *physical_name)
                .ok_or_else(|| {
                    crate::error::internal(format!(
                        "Generated accounting transfer column '{}' is missing",
                        display_name
                    ))
                })?;
            Ok(format!(
                "CREATE INDEX {} ON {} ({}) WHERE deleted = FALSE",
                quote_identifier(&column_index_name(table_name, physical_name)),
                qualified_table,
                quote_identifier(physical_name)
            ))
        })
        .collect()
}

fn quote_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}
