use rust_decimal::Decimal;
use serde_json::Value;
use sqlx::{Postgres, Row, Transaction};
use std::collections::{HashMap, HashSet};
use tonic::Status;

use crate::indexer::{SearchIndexOperation, enqueue_search_index_job};
use crate::steel::server::execution::execute_posting_script;
use crate::steel::server::functions::{ScriptValue, SteelContext};
use crate::steel::server::money::money_from_decimal;

use super::journal::{journal_mutation_error, refresh_journal_totals};
use super::relations::resolve_accounting_relations_for_schema_id;
use super::ValidatedPosting;
use common::search::JOURNAL_TABLE_NAME;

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
    journal_id: i64,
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
        if journal_id != 0 {
            return Err(Status::failed_precondition(format!(
                "Table '{}' has no active posting script, so journal_id cannot be used",
                table_name
            )));
        }
        return Ok(None);
    };

    if journal_id <= 0 {
        return Err(Status::invalid_argument(format!(
            "A positive journal_id is required when inserting into posted table '{}'",
            table_name
        )));
    }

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
                "Journal posting script failed for '{}': {}",
                table_name, error
            ))
        })?
        .validate()
        .map_err(|error| {
            Status::failed_precondition(format!(
                "Journal contribution rejected for '{}': {}",
                table_name, error
            ))
        })?;

    if posting.currency() != base_currency {
        return Err(Status::failed_precondition(format!(
            "Journal contribution for '{}' must use table currency {}, got {}",
            table_name,
            base_currency,
            posting.currency()
        )));
    }

    persist_posting(
        tx,
        journal_id,
        schema_id,
        table_definition_id,
        source_record_id,
        source_row_revision,
        posting_script.id,
        &posting,
    )
    .await?;
    Ok(Some(journal_id))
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
        "SELECT row_data.*, to_jsonb(row_data) AS __komp_ac_row_json FROM {} row_data WHERE id = $1 AND deleted = FALSE",
        qualified_table
    );
    let stored_row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(source_record_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|error| Status::internal(format!("Failed to load stored posting row: {}", error)))?
        .ok_or_else(|| Status::failed_precondition("Inserted posting source row is unavailable"))?;
    let stored_row_json: Value = stored_row
        .try_get("__komp_ac_row_json")
        .map_err(|error| Status::internal(format!("Failed to decode stored posting row: {}", error)))?;
    let stored_row_json = stored_row_json
        .as_object()
        .ok_or_else(|| Status::internal("Stored posting row was not a JSON object"))?;

    let mut column_values = HashMap::new();
    let mut present_variables = HashSet::new();
    let physical_names = mappings
        .iter()
        .map(|mapping| mapping.physical_name.clone())
        .collect::<HashSet<_>>();

    for mapping in mappings {
        let value = stored_row_json
            .get(&mapping.physical_name)
            .map(json_scalar_to_string)
            .transpose()?
            .unwrap_or_default();
        let script_value = if mapping.field_type.eq_ignore_ascii_case("money") {
            let amount = stored_row
                .try_get::<Option<Decimal>, _>(mapping.physical_name.as_str())
                .map_err(|error| {
                    Status::failed_precondition(format!(
                        "Stored MONEY column '{}.{}' is invalid: {}",
                        table_name, mapping.display_name, error
                    ))
                })?;
            match amount {
                Some(amount) => ScriptValue::Money(
                    money_from_decimal(amount, base_currency)
                        .map_err(Status::failed_precondition)?,
                ),
                None => ScriptValue::Plain(String::new()),
            }
        } else {
            ScriptValue::Plain(value)
        };

        present_variables.insert(mapping.display_name.clone());
        column_values.insert(
            (table_name.to_string(), mapping.display_name),
            script_value,
        );
    }

    for (column, value) in stored_row_json {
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
    journal_id: i64,
    schema_id: i64,
    table_definition_id: i64,
    source_record_id: i64,
    source_row_revision: i64,
    posting_script_id: i64,
    posting: &ValidatedPosting,
) -> Result<i64, Status> {
    let relations = resolve_accounting_relations_for_schema_id(tx, schema_id).await?;
    let journal = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT currency, locked_at IS NOT NULL AS locked
           FROM {}
           WHERE id = $1
           FOR UPDATE"#,
        relations.general_ledger()
    )))
    .bind(journal_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to lock journal: {}", error)))?
    .ok_or_else(|| Status::not_found(format!("Journal {} was not found", journal_id)))?;
    let locked: bool = journal.try_get("locked").map_err(|error| {
        Status::internal(format!("Failed to read journal lock state: {}", error))
    })?;
    if locked {
        return Err(Status::failed_precondition(format!(
            "Journal {} is permanently locked",
            journal_id
        )));
    }
    let journal_currency: String = journal.try_get("currency").map_err(|error| {
        Status::internal(format!("Failed to read journal currency: {}", error))
    })?;
    if journal_currency != posting.currency() {
        return Err(Status::failed_precondition(format!(
            "Journal {} uses {}, but posting lines use {}",
            journal_id,
            journal_currency,
            posting.currency()
        )));
    }

    let first_line_number = sqlx::query_scalar::<_, i32>(sqlx::AssertSqlSafe(format!(
        r#"SELECT COALESCE(MAX(line_number), 0)::INTEGER + 1
           FROM {}
           WHERE journal_entry_id = $1"#,
        relations.journal_lines()
    )))
    .bind(journal_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to number journal lines: {}", error)))?;

    for (index, line) in posting.lines().iter().enumerate() {
        let line_offset = i32::try_from(index)
            .map_err(|_| Status::out_of_range("Journal entry has too many lines"))?;
        let line_number = first_line_number
            .checked_add(line_offset)
            .ok_or_else(|| Status::out_of_range("Journal line number overflow"))?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"INSERT INTO {}
               (journal_entry_id, line_number, source_table_definition_id,
                source_record_id, source_row_revision, posting_script_id,
                account_code, side, amount, description)
               VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)"#,
            relations.journal_lines()
        )))
        .bind(journal_id)
        .bind(line_number)
        .bind(table_definition_id)
        .bind(source_record_id)
        .bind(source_row_revision)
        .bind(posting_script_id)
        .bind(line.account_code())
        .bind(line.side().as_str())
        .bind(line.amount())
        .bind(line.description())
        .execute(&mut **tx)
        .await
        .map_err(|error| journal_mutation_error("create journal line", error))?;
    }
    refresh_journal_totals(tx, &relations, journal_id).await?;

    enqueue_search_index_job(
        tx,
        relations.profile_name(),
        JOURNAL_TABLE_NAME,
        journal_id,
        SearchIndexOperation::Upsert,
    )
    .await
    .map_err(|error| {
        Status::internal(format!("Failed to persist journal indexing job: {}", error))
    })?;

    Ok(journal_id)
}
