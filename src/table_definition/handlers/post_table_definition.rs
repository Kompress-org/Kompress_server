// src/table_definition/handlers/post_table_definition.rs

use crate::accounting::{
    ACCOUNTS_TABLE_NAME, CUSTOM_EXCHANGE_RATES_TABLE_NAME, JOURNAL_LINES_TABLE_NAME,
    provision_accounts_system_table, provision_journal_system_table,
    register_accounting_definition,
};
use crate::quantity_ledger::{QUANTITY_LEDGER_TABLE_NAME, provision_quantity_ledger_system_table};
use crate::shared::money::normalize_currency_code;
use crate::table_definition::managed_table::{
    ManagedColumnDefinition, ManagedTableDefinition, ManagedTableKind, create_managed_table,
};
use crate::table_definition::models::{
    ACCOUNTING_ACCOUNT_COLUMN, ACCOUNTING_CREDIT_COLUMN, ACCOUNTING_DEBIT_COLUMN,
    ACCOUNTING_NAME_COLUMN, expand_generated_columns, has_accounting_column, map_field_type,
};
use common::proto::komp_ac::table_definition::{ColumnDefinition, MoneyRounding};
use common::proto::komp_ac::table_definition::{
    PostTableDefinitionRequest, TableDefinitionResponse,
};
use common::search::JOURNAL_TABLE_NAME;
use sqlx::{PgPool, Postgres, Transaction};
use std::collections::HashSet;
use tonic::Status;

const MAX_IDENTIFIER_LENGTH: usize = 63;

#[derive(Debug)]
pub(crate) struct PreparedTableDefinition {
    profile_name: String,
    table_name: String,
    stored_columns: Vec<ColumnDefinition>,
    sql_columns: Vec<SqlColumnDefinition>,
    indexes: Vec<String>,
    links: Vec<(String, bool)>,
    base_currency: Option<String>,
    /// Currency the profile keeps its books in. Unrelated to `base_currency`, which
    /// describes this table's own MONEY columns: tables may hold money in any
    /// currency, and amounts convert to this one when they reach the ledger.
    accounting_currency: Option<String>,
    row_display_columns: Vec<String>,
    accounting: bool,
    accounting_account_physical_column: Option<String>,
    accounting_account_is_reference: bool,
}

type SqlColumnDefinition = ManagedColumnDefinition;

pub(crate) fn validate_identifier_format(s: &str, identifier_type: &str) -> Result<(), Status> {
    if s.is_empty() {
        return Err(Status::invalid_argument(format!(
            "{} cannot be empty",
            identifier_type
        )));
    }

    if s.starts_with('_') {
        return Err(Status::invalid_argument(format!(
            "{} cannot start with underscore",
            identifier_type
        )));
    }

    if s.chars().next().is_some_and(|c| c.is_ascii_digit()) {
        return Err(Status::invalid_argument(format!(
            "{} cannot start with a number",
            identifier_type
        )));
    }

    let invalid_chars: Vec<char> = s
        .chars()
        .filter(|c| !c.is_ascii_lowercase() && !c.is_ascii_digit() && *c != '_')
        .collect();

    if !invalid_chars.is_empty() {
        return Err(Status::invalid_argument(format!(
            "{} contains invalid characters: {:?}. Only lowercase letters, numbers, and underscores are allowed",
            identifier_type, invalid_chars
        )));
    }

    if s.chars().any(|c| c.is_ascii_uppercase()) {
        return Err(Status::invalid_argument(format!(
            "{} contains uppercase letters. Only lowercase letters are allowed",
            identifier_type
        )));
    }

    Ok(())
}

fn is_invalid_table_name(table_name: &str) -> bool {
    table_name.ends_with("_id")
        || table_name == "id"
        || table_name == "deleted"
        || table_name == "created_at"
        || table_name == "row_revision"
}

pub(crate) fn is_reserved_schema(schema_name: &str) -> bool {
    let lower = schema_name.to_lowercase();
    lower == "public" || lower == "information_schema" || lower.starts_with("pg_")
}

pub(crate) fn validate_exact_identifier(s: &str, identifier_type: &str) -> Result<String, Status> {
    if s != s.trim() {
        return Err(Status::invalid_argument(format!(
            "{} cannot have leading or trailing whitespace",
            identifier_type
        )));
    }

    validate_identifier_format(s, identifier_type)?;

    if s.len() > MAX_IDENTIFIER_LENGTH {
        return Err(Status::invalid_argument(format!(
            "{} '{}' exceeds the {} character limit.",
            identifier_type, s, MAX_IDENTIFIER_LENGTH
        )));
    }

    Ok(s.to_string())
}

pub(crate) fn validate_table_identifier(
    table_name: &str,
    identifier_type: &str,
) -> Result<String, Status> {
    let table_name = validate_exact_identifier(table_name, identifier_type)?;

    if identifier_type == "Table name"
        && matches!(
            table_name.as_str(),
            JOURNAL_TABLE_NAME
                | JOURNAL_LINES_TABLE_NAME
                | QUANTITY_LEDGER_TABLE_NAME
                | ACCOUNTS_TABLE_NAME
                | CUSTOM_EXCHANGE_RATES_TABLE_NAME
        )
    {
        return Err(Status::invalid_argument(format!(
            "Table name '{}' is reserved",
            table_name
        )));
    }

    if is_invalid_table_name(&table_name) {
        return Err(Status::invalid_argument(format!(
            "{} cannot be 'id', 'deleted', 'created_at', 'row_revision' or end with '_id'",
            identifier_type
        )));
    }

    Ok(table_name)
}

pub(crate) fn prepare_table_definition(
    request: PostTableDefinitionRequest,
) -> Result<PreparedTableDefinition, Status> {
    let base_currency = request.base_currency.clone();
    let accounting_currency = request.accounting_currency.clone();
    let mut row_display_columns = request.row_display_columns.clone();
    let profile_name = validate_exact_identifier(&request.profile_name, "Profile name")?;

    if is_reserved_schema(&profile_name) {
        return Err(Status::invalid_argument(
            "Profile name is reserved and cannot be used",
        ));
    }

    let table_name = validate_table_identifier(&request.table_name, "Table name")?;

    let accounting = has_accounting_column(&request.columns);
    if accounting {
        for column in &mut row_display_columns {
            if column == "accounting" {
                *column = ACCOUNTING_NAME_COLUMN.to_string();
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
    let mut requested_column_names = request
        .columns
        .iter()
        .map(|column| column.name.clone())
        .collect::<HashSet<_>>();
    if accounting {
        requested_column_names.remove("accounting");
        requested_column_names.extend(
            [
                ACCOUNTING_NAME_COLUMN,
                ACCOUNTING_DEBIT_COLUMN,
                ACCOUNTING_CREDIT_COLUMN,
            ]
            .into_iter()
            .map(str::to_string),
        );
    }
    let columns = expand_generated_columns(request.columns)?;
    let mut seen_columns = HashSet::new();
    let mut stored_columns = Vec::new();
    let mut sql_columns = Vec::new();
    let mut has_money = false;
    for (idx, col_def) in columns.into_iter().enumerate() {
        let col_name = validate_table_identifier(&col_def.name, "Column name")?;

        if !seen_columns.insert(col_name.clone()) {
            return Err(Status::invalid_argument(format!(
                "Duplicate column name '{}'",
                col_name
            )));
        }

        map_field_type(&col_def.field_type)?;
        let is_money = col_def.field_type.eq_ignore_ascii_case("money");
        has_money |= is_money;
        let rounding = MoneyRounding::try_from(col_def.rounding)
            .map_err(|_| Status::invalid_argument("Invalid money rounding value"))?;
        if !is_money && rounding != MoneyRounding::None {
            return Err(Status::invalid_argument(format!(
                "Money settings can only be applied to MONEY column '{}'",
                col_name
            )));
        }
        sql_columns.push(SqlColumnDefinition {
            ordinal: (idx + 1) as i32,
            display_name: col_name.clone(),
            physical_name: (idx + 1).to_string(),
            field_type: col_def.field_type.clone(),
            rounding,
            required: false,
        });
        stored_columns.push(ColumnDefinition {
            name: col_name,
            field_type: col_def.field_type,
            rounding: rounding.into(),
            recompute_on_dependency_change: col_def.recompute_on_dependency_change,
        });
    }

    // "id" is no longer spelled out: an empty list already says a row is
    // identified by its id alone, so naming it is a contradiction.
    let mut seen_display_columns = HashSet::new();
    for column in &row_display_columns {
        if column == "id" {
            return Err(Status::invalid_argument(
                "Row display columns cannot include 'id'; leave them empty to \
                 identify rows by id alone",
            ));
        }
        if !requested_column_names.contains(column) {
            return Err(Status::invalid_argument(format!(
                "Row display column '{}' does not exist in the table definition",
                column
            )));
        }
        if !seen_display_columns.insert(column.clone()) {
            return Err(Status::invalid_argument(format!(
                "Row display column '{}' is listed more than once",
                column
            )));
        }
    }

    let base_currency = if has_money {
        if base_currency.is_empty() {
            return Err(Status::invalid_argument(
                "Base currency is required when the table has MONEY columns",
            ));
        } else {
            Some(normalize_currency_code(&base_currency)?)
        }
    } else {
        if !base_currency.is_empty() {
            return Err(Status::invalid_argument(
                "Base currency can only be set when the table has MONEY columns",
            ));
        }
        None
    };
    let accounting_currency = if accounting_currency.is_empty() {
        None
    } else {
        Some(normalize_currency_code(&accounting_currency)?)
    };

    let mut seen_indexes = HashSet::new();
    let mut indexes = Vec::new();
    for idx in request.indexes {
        let idx_name = validate_exact_identifier(&idx, "Index name")?;

        if !seen_indexes.insert(idx_name.clone()) {
            return Err(Status::invalid_argument(format!(
                "Duplicate index '{}'",
                idx_name
            )));
        }

        if !requested_column_names.contains(&idx_name) {
            return Err(Status::invalid_argument(format!(
                "Index column '{}' not found",
                idx_name
            )));
        }

        indexes.push(idx_name);
    }

    let mut seen_links = HashSet::new();
    let mut links = Vec::new();
    for link in request.links {
        let linked_table_name =
            validate_table_identifier(&link.linked_table_name, "Linked table name")?;

        if !seen_links.insert(linked_table_name.clone()) {
            return Err(Status::invalid_argument(format!(
                "Duplicate link to table '{}'",
                linked_table_name
            )));
        }

        links.push((linked_table_name, link.required));
    }

    // Frontend contract: ACCOUNTING owns only name/debit/credit. Account is a
    // user-defined dimension and must be supplied explicitly as either a
    // column named `account` or a link to a table named `account`.
    let accounting_account_physical_column = if accounting {
        let column = sql_columns
            .iter()
            .find(|column| column.display_name == ACCOUNTING_ACCOUNT_COLUMN)
            .map(|column| column.physical_name.clone());
        let link = links
            .iter()
            .find(|(linked_table_name, _)| linked_table_name == ACCOUNTING_ACCOUNT_COLUMN)
            .map(|(_, required)| *required);
        match (column, link) {
            (Some(_), Some(_)) => {
                return Err(Status::invalid_argument(
                    "ACCOUNTING account is ambiguous: define either column 'account' or link 'account', not both",
                ));
            }
            (Some(column), None) => Some(column),
            (None, Some(true)) => Some("account_id".to_string()),
            (None, Some(false)) => {
                return Err(Status::invalid_argument(
                    "ACCOUNTING link to table 'account' must be required",
                ));
            }
            (None, None) => {
                return Err(Status::invalid_argument(
                    "ACCOUNTING requires a user-defined column named 'account' or a link to table 'account'",
                ));
            }
        }
    } else {
        None
    };
    let accounting_account_is_reference = accounting
        && links
            .iter()
            .any(|(linked_table_name, _)| linked_table_name == ACCOUNTING_ACCOUNT_COLUMN);

    Ok(PreparedTableDefinition {
        profile_name,
        table_name,
        stored_columns,
        sql_columns,
        indexes,
        links,
        base_currency,
        accounting_currency,
        row_display_columns,
        accounting,
        accounting_account_physical_column,
        accounting_account_is_reference,
    })
}

pub async fn post_table_definition(
    db_pool: &PgPool,
    request: PostTableDefinitionRequest,
) -> Result<TableDefinitionResponse, Status> {
    let prepared = prepare_table_definition(request)?;

    save_table_definition(db_pool, prepared).await
}

async fn save_table_definition(
    db_pool: &PgPool,
    prepared: PreparedTableDefinition,
) -> Result<TableDefinitionResponse, Status> {
    let mut tx = db_pool
        .begin()
        .await
        .map_err(|e| Status::internal(format!("Failed to start transaction: {}", e)))?;

    match execute_table_definition(&mut tx, prepared).await {
        Ok(response) => {
            tx.commit()
                .await
                .map_err(|e| Status::internal(format!("Failed to commit transaction: {}", e)))?;
            Ok(response)
        }
        Err(e) => {
            let _ = tx.rollback().await;
            Err(e)
        }
    }
}

pub(crate) async fn execute_table_definition(
    tx: &mut Transaction<'_, Postgres>,
    prepared: PreparedTableDefinition,
) -> Result<TableDefinitionResponse, Status> {
    let PreparedTableDefinition {
        profile_name,
        table_name,
        stored_columns,
        sql_columns,
        indexes,
        links,
        base_currency,
        accounting_currency,
        row_display_columns,
        accounting,
        accounting_account_physical_column,
        accounting_account_is_reference,
    } = prepared;

    let existing_schema = sqlx::query!("SELECT id FROM schemas WHERE name = $1", &profile_name)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| Status::internal(format!("Schema lookup failed: {}", e)))?;

    let schema_id = existing_schema.map(|schema| schema.id);
    let mut resolved_links = Vec::new();
    let mut accounting_account_table_definition_id = None;
    for (linked_table_name, required) in links {
        let Some(schema_id) = schema_id else {
            return Err(Status::not_found(format!(
                "Linked table {} not found",
                linked_table_name
            )));
        };

        let linked_table = sqlx::query!(
            "SELECT id FROM table_definitions
             WHERE schema_id = $1 AND table_name = $2",
            schema_id,
            &linked_table_name
        )
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| Status::internal(format!("Linked table lookup failed: {}", e)))?;

        let linked_id = linked_table
            .ok_or_else(|| {
                Status::not_found(format!("Linked table {} not found", linked_table_name))
            })?
            .id;

        if accounting_account_is_reference && linked_table_name == ACCOUNTING_ACCOUNT_COLUMN {
            accounting_account_table_definition_id = Some(linked_id);
        }

        resolved_links.push((linked_id, required));
    }

    let profile_is_new = schema_id.is_none();
    let schema_id = match schema_id {
        Some(schema_id) => schema_id,
        None => {
            let schema_id = sqlx::query!(
                "INSERT INTO schemas (name) VALUES ($1)
                 ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name
                 RETURNING id",
                &profile_name
            )
            .fetch_one(&mut **tx)
            .await
            .map_err(|e| Status::internal(format!("Schema error: {}", e)))?
            .id;
            schema_id
        }
    };
    // Opening a profile opens its books, so the call that creates the profile is the
    // one that must state the currency they are kept in. Later calls find the bundle
    // already provisioned and the currency is ignored.
    if profile_is_new && accounting_currency.is_none() {
        return Err(Status::invalid_argument(format!(
            "Creating profile '{profile_name}' requires accounting_currency, the currency \
             its books are kept in"
        )));
    }
    provision_journal_system_table(tx, schema_id, &profile_name, accounting_currency.as_deref())
        .await?;
    provision_quantity_ledger_system_table(tx, schema_id, &profile_name).await?;
    provision_accounts_system_table(tx, schema_id, &profile_name).await?;

    let managed_table = ManagedTableDefinition {
        schema_id,
        profile_name,
        table_name,
        stored_columns,
        columns: sql_columns,
        indexes,
        links: resolved_links,
        base_currency,
        row_display_columns,
        table_kind: ManagedTableKind::Dynamic,
    };
    let created_table = create_managed_table(tx, &managed_table).await?;

    if accounting {
        let physical_column = |display_name: &str| {
            managed_table
                .columns
                .iter()
                .find(|column| column.display_name == display_name)
                .map(|column| column.physical_name.as_str())
                .ok_or_else(|| {
                    Status::internal(format!(
                        "Generated accounting column '{}' is missing",
                        display_name
                    ))
                })
        };
        let account_reference = if accounting_account_is_reference {
            Some(accounting_account_table_definition_id.ok_or_else(|| {
                Status::internal("Referenced accounting account table is missing")
            })?)
        } else {
            None
        };

        register_accounting_definition(
            tx,
            created_table.table_definition_id,
            physical_column(ACCOUNTING_NAME_COLUMN)?,
            accounting_account_physical_column
                .as_deref()
                .ok_or_else(|| Status::internal("Accounting account source is missing"))?,
            physical_column(ACCOUNTING_DEBIT_COLUMN)?,
            physical_column(ACCOUNTING_CREDIT_COLUMN)?,
            account_reference,
        )
        .await?;
    }

    Ok(TableDefinitionResponse {
        success: true,
        sql: format!(
            "{}\n{}",
            created_table.create_sql,
            created_table.index_sql.join("\n")
        ),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn money_request() -> PostTableDefinitionRequest {
        PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "invoice".into(),
            row_display_columns: Vec::new(),
            columns: vec![ColumnDefinition {
                name: "total".into(),
                field_type: "money".into(),
                rounding: MoneyRounding::None.into(),
                recompute_on_dependency_change: false,
            }],
            ..Default::default()
        }
    }

    #[test]
    fn money_definition_uses_unconstrained_numeric_and_currency() {
        let prepared = prepare_table_definition(PostTableDefinitionRequest {
            base_currency: "EUR".into(),
            columns: vec![ColumnDefinition {
                name: "total".into(),
                field_type: "money".into(),
                rounding: MoneyRounding::HalfUp.into(),
                recompute_on_dependency_change: false,
            }],
            ..money_request()
        })
        .unwrap();

        assert_eq!(prepared.base_currency.as_deref(), Some("EUR"));
        assert_eq!(
            map_field_type(&prepared.sql_columns[0].field_type).unwrap(),
            "NUMERIC"
        );
        assert_eq!(prepared.sql_columns[0].rounding, MoneyRounding::HalfUp);
    }

    #[test]
    fn accounting_currency_is_independent_of_the_tables_own_money_currency() {
        let prepared = prepare_table_definition(PostTableDefinitionRequest {
            base_currency: "USD".into(),
            accounting_currency: "EUR".into(),
            ..money_request()
        })
        .unwrap();

        assert_eq!(prepared.base_currency.as_deref(), Some("USD"));
        assert_eq!(prepared.accounting_currency.as_deref(), Some("EUR"));
    }

    #[test]
    fn a_table_without_money_columns_still_states_the_accounting_currency() {
        let prepared = prepare_table_definition(PostTableDefinitionRequest {
            accounting_currency: "EUR".into(),
            columns: vec![ColumnDefinition {
                name: "label".into(),
                field_type: "TEXT".into(),
                rounding: MoneyRounding::None.into(),
                recompute_on_dependency_change: false,
            }],
            ..money_request()
        })
        .unwrap();

        assert_eq!(prepared.accounting_currency.as_deref(), Some("EUR"));
        assert_eq!(prepared.base_currency, None);
    }

    #[test]
    fn accounting_currency_must_be_a_known_iso_code() {
        for currency in ["eur", " EUR", "AAA", "EURO"] {
            assert!(
                prepare_table_definition(PostTableDefinitionRequest {
                    accounting_currency: currency.into(),
                    ..money_request()
                })
                .is_err(),
                "unexpectedly accepted {currency:?}"
            );
        }
    }

    #[test]
    fn money_definition_requires_currency() {
        let error = prepare_table_definition(money_request()).err().unwrap();
        assert_eq!(
            error.message(),
            "Base currency is required when the table has MONEY columns"
        );
    }

    #[test]
    fn accounting_requires_user_owned_account_source() {
        let error = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "journal_rows".into(),
            row_display_columns: vec!["name".into()],
            base_currency: "EUR".into(),
            columns: vec![ColumnDefinition {
                name: "accounting".into(),
                field_type: "accounting".into(),
                rounding: MoneyRounding::None.into(),
                recompute_on_dependency_change: false,
            }],
            ..Default::default()
        })
        .unwrap_err();

        assert_eq!(
            error.message(),
            "ACCOUNTING requires a user-defined column named 'account' or a link to table 'account'"
        );
    }

    #[test]
    fn accounting_accepts_non_text_account_column() {
        let prepared = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "journal_rows".into(),
            row_display_columns: vec!["name".into()],
            base_currency: "EUR".into(),
            columns: vec![
                ColumnDefinition {
                    name: "account".into(),
                    field_type: "bigint".into(),
                    rounding: MoneyRounding::None.into(),
                    recompute_on_dependency_change: false,
                },
                ColumnDefinition {
                    name: "accounting".into(),
                    field_type: "accounting".into(),
                    rounding: MoneyRounding::None.into(),
                    recompute_on_dependency_change: false,
                },
            ],
            ..Default::default()
        })
        .unwrap();

        let account = prepared
            .sql_columns
            .iter()
            .find(|column| column.display_name == "account")
            .unwrap();
        assert_eq!(map_field_type(&account.field_type).unwrap(), "BIGINT");
        assert_eq!(
            prepared.accounting_account_physical_column.as_deref(),
            Some(account.physical_name.as_str())
        );
        assert!(!prepared.accounting_account_is_reference);
    }

    #[test]
    fn accounting_accepts_required_account_link() {
        let prepared = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "journal_rows".into(),
            row_display_columns: vec!["name".into()],
            base_currency: "EUR".into(),
            columns: vec![ColumnDefinition {
                name: "accounting".into(),
                field_type: "accounting".into(),
                rounding: MoneyRounding::None.into(),
                recompute_on_dependency_change: false,
            }],
            links: vec![common::proto::komp_ac::table_definition::TableLink {
                linked_table_name: "account".into(),
                required: true,
            }],
            ..Default::default()
        })
        .unwrap();

        assert_eq!(
            prepared.accounting_account_physical_column.as_deref(),
            Some("account_id")
        );
        assert!(prepared.accounting_account_is_reference);
    }

    #[test]
    fn preserves_column_recomputation_policy() {
        let prepared = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "invoice".into(),
            row_display_columns: Vec::new(),
            columns: vec![ColumnDefinition {
                name: "total".into(),
                field_type: "decimal(12,2)".into(),
                rounding: MoneyRounding::None.into(),
                recompute_on_dependency_change: true,
            }],
            ..Default::default()
        })
        .unwrap();

        assert!(prepared.stored_columns[0].recompute_on_dependency_change);
    }

    #[test]
    fn accepts_an_existing_user_column_as_the_row_display_column() {
        let prepared = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "customer".into(),
            row_display_columns: vec!["name".into()],
            columns: vec![ColumnDefinition {
                name: "name".into(),
                field_type: "text".into(),
                rounding: MoneyRounding::None.into(),
                recompute_on_dependency_change: false,
            }],
            ..Default::default()
        })
        .unwrap();

        assert_eq!(prepared.row_display_columns, ["name"]);
    }

    #[test]
    fn accepts_several_display_columns_in_the_order_given() {
        let prepared = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "customer".into(),
            row_display_columns: vec!["name".into(), "ico".into()],
            columns: vec![
                ColumnDefinition {
                    name: "ico".into(),
                    field_type: "text".into(),
                    rounding: MoneyRounding::None.into(),
                    recompute_on_dependency_change: false,
                },
                ColumnDefinition {
                    name: "name".into(),
                    field_type: "text".into(),
                    rounding: MoneyRounding::None.into(),
                    recompute_on_dependency_change: false,
                },
            ],
            ..Default::default()
        })
        .unwrap();

        // Selection order, not column order: it is what the label reads as.
        assert_eq!(prepared.row_display_columns, ["name", "ico"]);
    }

    #[test]
    fn rejects_id_among_the_display_columns() {
        let error = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "customer".into(),
            row_display_columns: vec!["id".into()],
            columns: vec![ColumnDefinition {
                name: "name".into(),
                field_type: "text".into(),
                rounding: MoneyRounding::None.into(),
                recompute_on_dependency_change: false,
            }],
            ..Default::default()
        })
        .unwrap_err();

        assert!(error.message().contains("cannot include 'id'"));
    }

    #[test]
    fn rejects_a_display_column_listed_twice() {
        let error = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "customer".into(),
            row_display_columns: vec!["name".into(), "name".into()],
            columns: vec![ColumnDefinition {
                name: "name".into(),
                field_type: "text".into(),
                rounding: MoneyRounding::None.into(),
                recompute_on_dependency_change: false,
            }],
            ..Default::default()
        })
        .unwrap_err();

        assert!(error.message().contains("listed more than once"));
    }

    #[test]
    fn rejects_journal_id_as_a_stored_user_column() {
        let error = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "invoice".into(),
            row_display_columns: Vec::new(),
            columns: vec![ColumnDefinition {
                name: "journal_id".into(),
                field_type: "bigint".into(),
                rounding: MoneyRounding::None.into(),
                recompute_on_dependency_change: false,
            }],
            ..Default::default()
        })
        .unwrap_err();

        assert_eq!(
            error.message(),
            "Column name cannot be 'id', 'deleted', 'created_at', 'row_revision' or end with '_id'"
        );
    }

    #[test]
    fn reserves_the_journal_search_table_name() {
        let error = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: JOURNAL_TABLE_NAME.into(),
            row_display_columns: Vec::new(),
            ..Default::default()
        })
        .unwrap_err();

        assert_eq!(error.message(), "Table name 'general_ledger' is reserved");
    }

    #[test]
    fn rejects_a_missing_row_display_column() {
        let error = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "customer".into(),
            row_display_columns: vec!["missing".into()],
            columns: vec![ColumnDefinition {
                name: "name".into(),
                field_type: "text".into(),
                rounding: MoneyRounding::None.into(),
                recompute_on_dependency_change: false,
            }],
            ..Default::default()
        })
        .unwrap_err();

        assert_eq!(
            error.message(),
            "Row display column 'missing' does not exist in the table definition"
        );
    }
}
