//! Automatic posting for the standard accounting workflow.

use rust_decimal::Decimal;
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use crate::indexer::{SearchIndexOperation, enqueue_search_index_job};
use crate::shared::money::money_from_decimal;

use super::definition::{AccountSource, validate_accounting_columns};
use super::journal::{MAX_JOURNAL_NAME_LENGTH, journal_mutation_error, refresh_journal_totals};
use super::periods::{ensure_journal_period_mutable, utc_accounting_date};
use super::relations::resolve_accounting_relations_for_schema_id;
use super::{PostingLine, PostingPlan, ValidatedPosting};
use common::search::JOURNAL_TABLE_NAME;

#[derive(sqlx::FromRow)]
struct AccountingDefinition {
    name_physical_column: String,
    account_physical_column: String,
    debit_physical_column: String,
    credit_physical_column: String,
    account_source_kind: String,
    account_table_definition_id: Option<i64>,
    account_table_name: Option<String>,
    account_value_physical_column: Option<String>,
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
    let definition = sqlx::query_as::<_, AccountingDefinition>(
        r#"SELECT accounting.name_physical_column,
                  accounting.account_physical_column,
                  accounting.debit_physical_column,
                  accounting.credit_physical_column,
                  accounting.account_source_kind,
                  accounting.account_table_definition_id,
                  account_table.table_name AS account_table_name,
                  CASE
                      WHEN account_table.row_display_column = 'id' THEN 'id'
                      ELSE account_value.physical_name
                  END AS account_value_physical_column
           FROM table_accounting_definitions accounting
           LEFT JOIN table_definitions account_table
             ON account_table.id = accounting.account_table_definition_id
           LEFT JOIN table_definition_columns account_value
             ON account_value.table_definition_id = account_table.id
            AND account_value.display_name = account_table.row_display_column
           WHERE accounting.table_definition_id = $1"#,
    )
    .bind(table_definition_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| {
        Status::internal(format!(
            "Failed to load table accounting definition: {error}"
        ))
    })?;

    let Some(definition) = definition else {
        return Ok(None);
    };
    validate_accounting_columns(
        &definition.name_physical_column,
        &definition.account_physical_column,
        &definition.debit_physical_column,
        &definition.credit_physical_column,
    )
    .map_err(|error| Status::internal(format!("Invalid table accounting definition: {error}")))?;
    let account_source = AccountSource::from_stored(
        &definition.account_source_kind,
        definition.account_table_definition_id,
    )
    .map_err(|error| Status::internal(format!("Invalid table accounting definition: {error}")))?;

    let currency = base_currency.ok_or_else(|| {
        Status::failed_precondition(format!(
            "Accounting-enabled table '{}' has no base currency",
            table_name
        ))
    })?;
    let relations = resolve_accounting_relations_for_schema_id(tx, schema_id).await?;
    let (journal_name, posting) = load_source_posting(
        tx,
        relations.profile_name(),
        qualified_table,
        source_record_id,
        currency,
        &definition,
        account_source,
    )
    .await?;
    let journal_id = resolve_mutable_journal(tx, &relations, &journal_name, currency).await?;

    persist_posting(
        tx,
        &relations,
        journal_id,
        table_definition_id,
        source_record_id,
        source_row_revision,
        &posting,
    )
    .await?;
    Ok(Some(journal_id))
}

pub async fn repost_after_update(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table_definition_id: i64,
    table_name: &str,
    qualified_table: &str,
    source_record_id: i64,
    source_row_revision: i64,
    base_currency: Option<&str>,
) -> Result<Option<i64>, Status> {
    let accounting_enabled = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1 FROM table_accounting_definitions
               WHERE table_definition_id = $1
           )"#,
    )
    .bind(table_definition_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| {
        Status::internal(format!(
            "Failed to inspect table accounting definition: {error}"
        ))
    })?;
    if !accounting_enabled {
        return Ok(None);
    }

    super::journal::soft_delete_source_lines(tx, table_definition_id, source_record_id).await?;
    post_after_insert(
        tx,
        schema_id,
        table_definition_id,
        table_name,
        qualified_table,
        source_record_id,
        source_row_revision,
        base_currency,
    )
    .await
}

async fn load_source_posting(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    qualified_table: &str,
    source_record_id: i64,
    currency: &str,
    definition: &AccountingDefinition,
    account_source: AccountSource,
) -> Result<(String, ValidatedPosting), Status> {
    let (account_expression, account_join) = match account_source {
        AccountSource::Direct => (
            format!(
                "source.{}::TEXT",
                quote_identifier(&definition.account_physical_column)
            ),
            String::new(),
        ),
        AccountSource::Reference { .. } => {
            let account_table_name = definition.account_table_name.as_deref().ok_or_else(|| {
                Status::internal("Referenced accounting account table is missing")
            })?;
            let account_value_physical_column = definition
                .account_value_physical_column
                .as_deref()
                .ok_or_else(|| {
                    Status::internal(
                        "Referenced accounting account table has no resolvable display column",
                    )
                })?;
            let account_table = format!(
                "{}.{}",
                quote_identifier(profile_name),
                quote_identifier(account_table_name)
            );
            (
                format!(
                    "account_row.{}::TEXT",
                    quote_identifier(account_value_physical_column)
                ),
                format!(
                    "LEFT JOIN {account_table} account_row ON account_row.id = source.{} AND account_row.deleted = FALSE",
                    quote_identifier(&definition.account_physical_column)
                ),
            )
        }
    };
    let sql = format!(
        r#"SELECT source.{name} AS journal_name, {account} AS account_code,
                  {debit} AS debit, {credit} AS credit
           FROM {qualified_table} source
           {account_join}
           WHERE source.id = $1 AND source.deleted = FALSE"#,
        name = quote_identifier(&definition.name_physical_column),
        account = account_expression,
        debit = format!(
            "source.{}",
            quote_identifier(&definition.debit_physical_column)
        ),
        credit = format!(
            "source.{}",
            quote_identifier(&definition.credit_physical_column)
        ),
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(source_record_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|error| {
            Status::internal(format!("Failed to load accounting source row: {error}"))
        })?
        .ok_or_else(|| Status::failed_precondition("Inserted accounting row is unavailable"))?;

    let journal_name = row
        .try_get::<Option<String>, _>("journal_name")
        .map_err(|error| Status::internal(format!("Failed to read journal name: {error}")))?
        .unwrap_or_default();
    if journal_name.is_empty() || journal_name != journal_name.trim() {
        return Err(Status::invalid_argument(
            "Accounting name must be non-empty and cannot have surrounding whitespace",
        ));
    }
    if journal_name.chars().count() > MAX_JOURNAL_NAME_LENGTH {
        return Err(Status::invalid_argument(format!(
            "Accounting name cannot exceed {} characters",
            MAX_JOURNAL_NAME_LENGTH
        )));
    }
    let account_code = row
        .try_get::<Option<String>, _>("account_code")
        .map_err(|error| Status::internal(format!("Failed to read accounting account: {error}")))?
        .unwrap_or_default();
    let debit = row
        .try_get::<Option<Decimal>, _>("debit")
        .map_err(|error| Status::internal(format!("Failed to read accounting debit: {error}")))?;
    let credit = row
        .try_get::<Option<Decimal>, _>("credit")
        .map_err(|error| Status::internal(format!("Failed to read accounting credit: {error}")))?;

    let line = match (debit, credit) {
        (Some(amount), None) => PostingLine::debit(
            account_code.clone(),
            money_from_decimal(amount, currency).map_err(Status::invalid_argument)?,
            String::new(),
        ),
        (None, Some(amount)) => PostingLine::credit(
            account_code,
            money_from_decimal(amount, currency).map_err(Status::invalid_argument)?,
            String::new(),
        ),
        (Some(_), Some(_)) => {
            return Err(Status::invalid_argument(
                "Exactly one of debit or credit must be supplied",
            ));
        }
        (None, None) => {
            return Err(Status::invalid_argument(
                "Exactly one of debit or credit must be supplied",
            ));
        }
    }
    .map_err(Status::invalid_argument)?;
    let posting = PostingPlan::new(vec![line])
        .validate()
        .map_err(Status::invalid_argument)?;
    Ok((journal_name, posting))
}

async fn resolve_mutable_journal(
    tx: &mut Transaction<'_, Postgres>,
    relations: &super::relations::AccountingRelations,
    journal_name: &str,
    currency: &str,
) -> Result<i64, Status> {
    let inserted_id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO {} (journal_name, currency, description, accounting_date)
           VALUES ($1, $2, '', $3)
           ON CONFLICT (journal_name) DO NOTHING
           RETURNING id"#,
        relations.general_ledger()
    )))
    .bind(journal_name)
    .bind(currency)
    .bind(jiff_sqlx::ToSqlx::to_sqlx(utc_accounting_date()))
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to create accounting journal: {error}")))?;
    if let Some(journal_id) = inserted_id {
        ensure_journal_period_mutable(tx, relations, journal_id).await?;
        return Ok(journal_id);
    }

    let journal = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT id, currency, closed_at IS NOT NULL AS closed
           FROM {}
           WHERE journal_name = $1
           FOR UPDATE"#,
        relations.general_ledger()
    )))
    .bind(journal_name)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to lock accounting journal: {error}")))?
    .ok_or_else(|| Status::aborted("Journal creation raced with another transaction; retry"))?;
    let journal_id: i64 = journal
        .try_get("id")
        .map_err(|error| Status::internal(format!("Failed to read journal id: {error}")))?;
    if journal
        .try_get::<bool, _>("closed")
        .map_err(|error| Status::internal(format!("Failed to read journal state: {error}")))?
    {
        return Err(Status::failed_precondition(format!(
            "Journal '{}' is closed",
            journal_name
        )));
    }
    let stored_currency: String = journal
        .try_get("currency")
        .map_err(|error| Status::internal(format!("Failed to read journal currency: {error}")))?;
    if stored_currency != currency {
        return Err(Status::failed_precondition(format!(
            "Journal '{}' uses {}, but table posting uses {}",
            journal_name, stored_currency, currency
        )));
    }
    ensure_journal_period_mutable(tx, relations, journal_id).await?;
    Ok(journal_id)
}

async fn persist_posting(
    tx: &mut Transaction<'_, Postgres>,
    relations: &super::relations::AccountingRelations,
    journal_id: i64,
    table_definition_id: i64,
    source_record_id: i64,
    source_row_revision: i64,
    posting: &ValidatedPosting,
) -> Result<(), Status> {
    let line = posting
        .lines()
        .first()
        .ok_or_else(|| Status::internal("Accounting posting did not contain a line"))?;
    let line_number = sqlx::query_scalar::<_, i32>(sqlx::AssertSqlSafe(format!(
        r#"SELECT COALESCE(MAX(line_number), 0)::INTEGER + 1
           FROM {}
           WHERE journal_entry_id = $1"#,
        relations.journal_lines()
    )))
    .bind(journal_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to number journal line: {error}")))?;

    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO {}
           (journal_entry_id, line_number, source_table_definition_id,
            source_record_id, source_row_revision, account_code, side, amount, description)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)"#,
        relations.journal_lines()
    )))
    .bind(journal_id)
    .bind(line_number)
    .bind(table_definition_id)
    .bind(source_record_id)
    .bind(source_row_revision)
    .bind(line.account_code())
    .bind(line.side().as_str())
    .bind(line.amount())
    .bind(line.description())
    .execute(&mut **tx)
    .await
    .map_err(|error| journal_mutation_error("create accounting journal line", error))?;
    refresh_journal_totals(tx, relations, journal_id).await?;
    super::account_tracking::refresh_journal_accounts(tx, relations, journal_id).await?;
    enqueue_search_index_job(
        tx,
        relations.profile_name(),
        JOURNAL_TABLE_NAME,
        journal_id,
        SearchIndexOperation::Upsert,
    )
    .await
    .map_err(|error| {
        Status::internal(format!("Failed to persist journal indexing job: {error}"))
    })?;
    Ok(())
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}
