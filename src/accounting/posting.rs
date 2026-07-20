use rust_decimal::Decimal;
use serde_json::Value;
use sqlx::{Postgres, Row, Transaction};
use std::collections::{HashMap, HashSet};
use std::str::FromStr;
use tonic::Status;

use crate::steel::server::execution::execute_posting_script;
use crate::steel::server::functions::{ScriptValue, SteelContext};
use crate::steel::server::money::SteelMoney;

use super::ValidatedPosting;

#[derive(sqlx::FromRow)]
struct ActivePostingScript {
    id: i64,
    script: String,
}

struct ColumnMapping {
    physical_name: String,
    display_name: String,
    field_type: String,
}

pub async fn post_after_insert(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table_definition_id: i64,
    table_name: &str,
    qualified_table: &str,
    source_record_id: i64,
    source_row_revision: i64,
    base_currency: Option<&str>,
) -> Result<Option<i64>, Status> {
    let Some(posting_script) = sqlx::query_as::<_, ActivePostingScript>(
        r#"SELECT id, script
           FROM table_posting_scripts
           WHERE table_definition_id = $1
             AND trigger_kind = 'after_insert'
             AND active = TRUE"#,
    )
    .bind(table_definition_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to load posting script: {}", error)))?
    else {
        return Ok(None);
    };

    let base_currency = base_currency.ok_or_else(|| {
        Status::failed_precondition(format!(
            "Table '{}' has an active posting script but no base currency",
            table_name
        ))
    })?;
    let context = prepare_stored_row_context(
        tx,
        table_definition_id,
        table_name,
        qualified_table,
        source_record_id,
        base_currency,
    )
    .await?;

    let posting = execute_posting_script(posting_script.script, context)
        .await
        .map_err(|error| {
            Status::invalid_argument(format!(
                "Double-entry posting script failed for '{}': {}",
                table_name, error
            ))
        })?
        .validate()
        .map_err(|error| {
            Status::failed_precondition(format!(
                "Double-entry posting rejected for '{}': {}",
                table_name, error
            ))
        })?;

    if posting.currency() != base_currency {
        return Err(Status::failed_precondition(format!(
            "Double-entry posting for '{}' must use table currency {}, got {}",
            table_name,
            base_currency,
            posting.currency()
        )));
    }

    persist_posting(
        tx,
        schema_id,
        table_definition_id,
        source_record_id,
        source_row_revision,
        posting_script.id,
        &posting,
    )
    .await
    .map(Some)
}

async fn prepare_stored_row_context(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    table_name: &str,
    qualified_table: &str,
    source_record_id: i64,
    base_currency: &str,
) -> Result<SteelContext, Status> {
    let mappings = sqlx::query(
        r#"SELECT physical_name, display_name, field_type
           FROM table_definition_columns
           WHERE table_definition_id = $1
           ORDER BY ordinal"#,
    )
    .bind(table_definition_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to load posting columns: {}", error)))?
    .into_iter()
    .map(|row| {
        Ok(ColumnMapping {
            physical_name: row.try_get("physical_name")?,
            display_name: row.try_get("display_name")?,
            field_type: row.try_get("field_type")?,
        })
    })
    .collect::<Result<Vec<_>, sqlx::Error>>()
    .map_err(|error| Status::internal(format!("Failed to read posting columns: {}", error)))?;

    let sql = format!(
        "SELECT to_jsonb(row_data) FROM {} row_data WHERE id = $1 AND deleted = FALSE",
        qualified_table
    );
    let stored_row = sqlx::query_scalar::<_, Value>(sqlx::AssertSqlSafe(sql))
        .bind(source_record_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|error| Status::internal(format!("Failed to load stored posting row: {}", error)))?
        .ok_or_else(|| Status::failed_precondition("Inserted posting source row is unavailable"))?;
    let stored_row = stored_row
        .as_object()
        .ok_or_else(|| Status::internal("Stored posting row was not a JSON object"))?;

    let mut column_values = HashMap::new();
    let mut present_variables = HashSet::new();
    let physical_names = mappings
        .iter()
        .map(|mapping| mapping.physical_name.clone())
        .collect::<HashSet<_>>();

    for mapping in mappings {
        let value = stored_row
            .get(&mapping.physical_name)
            .map(json_scalar_to_string)
            .transpose()?
            .unwrap_or_default();
        let script_value = if mapping.field_type.eq_ignore_ascii_case("money")
            && !value.is_empty()
        {
            let amount = Decimal::from_str(&value).map_err(|_| {
                Status::failed_precondition(format!(
                    "Stored MONEY column '{}.{}' is invalid",
                    table_name, mapping.display_name
                ))
            })?;
            ScriptValue::Money(
                SteelMoney::new(amount, base_currency).map_err(Status::failed_precondition)?,
            )
        } else {
            ScriptValue::Plain(value)
        };

        present_variables.insert(mapping.display_name.clone());
        column_values.insert(
            (table_name.to_string(), mapping.display_name),
            script_value,
        );
    }

    for (column, value) in stored_row {
        if physical_names.contains(column.as_str()) {
            continue;
        }
        if matches!(column.as_str(), "id" | "deleted" | "created_at" | "row_revision")
            || column.ends_with("_id")
        {
            present_variables.insert(column.clone());
            column_values.insert(
                (table_name.to_string(), column.clone()),
                ScriptValue::Plain(json_scalar_to_string(value)?),
            );
        }
    }

    Ok(SteelContext::new(
        column_values,
        HashMap::new(),
        present_variables,
        None,
    ))
}

fn json_scalar_to_string(value: &Value) -> Result<String, Status> {
    match value {
        Value::Null => Ok(String::new()),
        Value::String(value) => Ok(value.clone()),
        Value::Number(value) => Ok(value.to_string()),
        Value::Bool(value) => Ok(value.to_string()),
        Value::Array(_) | Value::Object(_) => Err(Status::failed_precondition(
            "Posting scripts can only read scalar stored values",
        )),
    }
}

async fn persist_posting(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table_definition_id: i64,
    source_record_id: i64,
    source_row_revision: i64,
    posting_script_id: i64,
    posting: &ValidatedPosting,
) -> Result<i64, Status> {
    let journal_entry_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO journal_entries
           (schema_id, source_table_definition_id, source_record_id,
            source_row_revision, posting_script_id, event_kind, currency,
            total_debit, total_credit)
           VALUES ($1, $2, $3, $4, $5, 'after_insert', $6, $7, $8)
           RETURNING id"#,
    )
    .bind(schema_id)
    .bind(table_definition_id)
    .bind(source_record_id)
    .bind(source_row_revision)
    .bind(posting_script_id)
    .bind(posting.currency())
    .bind(posting.total_debit())
    .bind(posting.total_credit())
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| {
        if error
            .as_database_error()
            .is_some_and(|database_error| database_error.code().as_deref() == Some("23505"))
        {
            Status::already_exists("This source row has already been posted")
        } else {
            Status::internal(format!("Failed to create journal entry: {}", error))
        }
    })?;

    for (index, line) in posting.lines().iter().enumerate() {
        let line_number = i32::try_from(index + 1)
            .map_err(|_| Status::out_of_range("Journal entry has too many lines"))?;
        sqlx::query(
            r#"INSERT INTO journal_lines
               (journal_entry_id, line_number, account_code, side, amount, description)
               VALUES ($1, $2, $3, $4, $5, $6)"#,
        )
        .bind(journal_entry_id)
        .bind(line_number)
        .bind(line.account_code())
        .bind(line.side().as_str())
        .bind(line.amount())
        .bind(line.description())
        .execute(&mut **tx)
        .await
        .map_err(|error| Status::internal(format!("Failed to create journal line: {}", error)))?;
    }

    Ok(journal_entry_id)
}
