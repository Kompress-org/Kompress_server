//! Automatic posting for the accounting workflow.

use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use rust_decimal::Decimal;
use sqlx::{PgPool, Postgres, Row, Transaction};
use tonic::Status;
use uuid::Uuid;

use common::proto::komp_ac::ecb::ExchangeRateSelection;

use crate::search::{SearchIndexOperation, enqueue_search_index_job};
use crate::column_types::money::money_from_decimal;

use crate::accounting::accounts::tracking::{load_account_paths, resolve_account_tracking_relation};
use crate::accounting::definition::validate_accounting_columns;
use super::journal::{
    MAX_JOURNAL_NAME_LENGTH, journal_mutation_error, prepare_journal_amount,
    refresh_journal_totals, reserve_journal_line_id,
};
use crate::accounting::periods::lifecycle::ensure_journal_period_mutable;
use crate::accounting::relations::{
    accounting_currency, journal_lines_definition_id, resolve_accounting_relations_for_schema_id,
};
use super::{AccountPath, PostingLine, PostingPlan, ValidatedPosting};
use common::search::JOURNAL_TABLE_NAME;

#[derive(sqlx::FromRow)]
struct AccountingDefinition {
    name_physical_column: String,
    account_physical_column: String,
    tax_point_date_physical_column: String,
    debit_physical_column: String,
    credit_physical_column: String,
    debit_currency: Option<String>,
}

pub async fn post_after_insert(
    db_pool: &PgPool,
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table_definition_id: i64,
    table_name: &str,
    qualified_table: &str,
    source_record_id: i64,
    source_row_revision: i64,
    exchange_rate_selection: Option<ExchangeRateSelection>,
    selected_by_user_id: Option<Uuid>,
) -> Result<Option<i64>, Status> {
    let definition = sqlx::query_as::<_, AccountingDefinition>(
        r#"SELECT accounting.name_physical_column,
                  accounting.account_physical_column,
                  accounting.tax_point_date_physical_column,
                  accounting.debit_physical_column,
                  accounting.credit_physical_column,
                  debit_column.currency AS debit_currency
           FROM table_accounting_definitions accounting
           LEFT JOIN table_definition_columns debit_column
             ON debit_column.table_definition_id = accounting.table_definition_id
            AND debit_column.physical_name = accounting.debit_physical_column
           WHERE accounting.table_definition_id = $1"#,
    )
    .bind(table_definition_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to load table accounting definition: {error}"
        ))
    })?;

    let Some(definition) = definition else {
        if exchange_rate_selection.is_some() {
            return Err(Status::invalid_argument(
                "exchange_rate_selection is allowed only for an ACCOUNTING-enabled table",
            ));
        }
        return Ok(None);
    };
    validate_accounting_columns(
        &definition.name_physical_column,
        &definition.account_physical_column,
        &definition.tax_point_date_physical_column,
        &definition.debit_physical_column,
        &definition.credit_physical_column,
    )
    .map_err(|error| crate::error::internal(format!("Invalid table accounting definition: {error}")))?;
    let currency = definition.debit_currency.as_deref().ok_or_else(|| {
        Status::failed_precondition(format!(
            "Accounting-enabled table '{}' has no currency on its debit column",
            table_name
        ))
    })?;
    let relations = resolve_accounting_relations_for_schema_id(tx, schema_id).await?;
    let (journal_name, tax_point_date, account_id, posting) = load_source_posting(
        tx,
        relations.profile_name(),
        qualified_table,
        source_record_id,
        currency,
        &definition,
    )
    .await?;
    let accounting_currency = accounting_currency(tx, &relations).await?;
    let journal_id = resolve_mutable_journal(
        tx,
        &relations,
        &journal_name,
        &accounting_currency,
        tax_point_date,
    )
    .await?;

    persist_posting(
        db_pool,
        tx,
        &relations,
        journal_id,
        table_definition_id,
        source_record_id,
        source_row_revision,
        account_id,
        &accounting_currency,
        tax_point_date,
        &posting,
        exchange_rate_selection,
        selected_by_user_id,
    )
    .await?;
    Ok(Some(journal_id))
}

pub async fn repost_after_update(
    db_pool: &PgPool,
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table_definition_id: i64,
    table_name: &str,
    qualified_table: &str,
    source_record_id: i64,
    source_row_revision: i64,
    exchange_rate_selection: Option<ExchangeRateSelection>,
    selected_by_user_id: Option<Uuid>,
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
        crate::error::internal(format!(
            "Failed to inspect table accounting definition: {error}"
        ))
    })?;
    if !accounting_enabled {
        if exchange_rate_selection.is_some() {
            return Err(Status::invalid_argument(
                "exchange_rate_selection is allowed only for an ACCOUNTING-enabled table",
            ));
        }
        return Ok(None);
    }

    let affected_journals = super::journal::soft_delete_source_lines(
        tx,
        table_definition_id,
        source_record_id,
        true,
    )
    .await?;
    let posted_journal_id = post_after_insert(
        db_pool,
        tx,
        schema_id,
        table_definition_id,
        table_name,
        qualified_table,
        source_record_id,
        source_row_revision,
        exchange_rate_selection,
        selected_by_user_id,
    )
    .await?;
    let relations = resolve_accounting_relations_for_schema_id(tx, schema_id).await?;
    for state in affected_journals.into_iter().filter(|state| state.was_closed) {
        if posted_journal_id != Some(state.journal_id) {
            return Err(Status::failed_precondition(
                "A closed source journal cannot be moved to another name or accounting date during correction",
            ));
        }
        let balanced = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
            "SELECT balance = 0 FROM {} WHERE id = $1",
            relations.general_ledger()
        )))
        .bind(state.journal_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to verify corrected journal balance: {error}")))?;
        if balanced {
            let closer = selected_by_user_id.or(state.closed_by_user_id).ok_or_else(|| {
                crate::error::internal("Closed journal has no user to attribute its corrected close to")
            })?;
            sqlx::query(sqlx::AssertSqlSafe(format!(
                r#"UPDATE {}
                   SET closed_at = CURRENT_TIMESTAMP, closed_by_user_id = $2
                   WHERE id = $1"#,
                relations.general_ledger()
            )))
            .bind(state.journal_id)
            .bind(closer)
            .execute(&mut **tx)
            .await
            .map_err(|error| journal_mutation_error("close corrected source journal", error))?;
            crate::accounting::accounts::tracking::record_journal_closed(
                tx,
                &relations,
                state.journal_id,
            )
            .await?;
        }
    }
    Ok(posted_journal_id)
}

/// Rebuild a posted account's path from the id the source row references.
async fn resolve_posted_account(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    account_id: i64,
) -> Result<AccountPath, Status> {
    let accounts = resolve_account_tracking_relation(&mut **tx, profile_name).await?;
    let segments = load_account_paths(&mut **tx, &accounts)
        .await?
        .remove(&account_id)
        .ok_or_else(|| crate::error::internal(format!("Account {account_id} was not found")))?;
    AccountPath::from_segments(segments).map_err(Status::invalid_argument)
}

async fn load_source_posting(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    qualified_table: &str,
    source_record_id: i64,
    currency: &str,
    definition: &AccountingDefinition,
) -> Result<(String, Date, i64, ValidatedPosting), Status> {
    let account_table = format!(
        "{}.{}",
        quote_identifier(profile_name),
        quote_identifier("accounts")
    );
    let account_join = format!(
        "LEFT JOIN {account_table} account_row ON account_row.id = source.{} AND account_row.deleted = FALSE",
        quote_identifier(&definition.account_physical_column)
    );
    let sql = format!(
        r#"SELECT source.{name} AS journal_name,
                  source.{tax_point_date} AS tax_point_date,
                  account_row.id AS account_id,
                  account_row.denomination_currency AS account_denomination_currency,
                  {debit} AS debit, {credit} AS credit
           FROM {qualified_table} source
           {account_join}
           WHERE source.id = $1 AND source.deleted = FALSE"#,
        name = quote_identifier(&definition.name_physical_column),
        tax_point_date = quote_identifier(&definition.tax_point_date_physical_column),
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
            crate::error::internal(format!("Failed to load accounting source row: {error}"))
        })?
        .ok_or_else(|| Status::failed_precondition("Inserted accounting row is unavailable"))?;

    let journal_name = row
        .try_get::<Option<String>, _>("journal_name")
        .map_err(|error| crate::error::internal(format!("Failed to read journal name: {error}")))?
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
    let tax_point_date = row
        .try_get::<Option<jiff_sqlx::Date>, _>("tax_point_date")
        .map_err(|error| crate::error::internal(format!("Failed to read tax point date: {error}")))?
        .ok_or_else(|| Status::invalid_argument("Tax point date is required"))?
        .to_jiff();
    // The source row already references the account by id; rebuild its path so
    // the posting plan carries the same segments a gRPC caller would have sent.
    let account_id = row
        .try_get::<Option<i64>, _>("account_id")
        .map_err(|error| crate::error::internal(format!("Failed to read accounting account: {error}")))?
        .ok_or_else(|| Status::invalid_argument("Accounting row must reference an account"))?;
    let account_denomination_currency = row
        .try_get::<Option<String>, _>("account_denomination_currency")
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to read account denomination currency: {error}"
            ))
        })?
        .ok_or_else(|| Status::invalid_argument("Accounting row must reference an account"))?;
    if account_denomination_currency != currency {
        return Err(Status::failed_precondition(format!(
            "Account {account_id} accepts {account_denomination_currency}, but the source table posts {currency}"
        )));
    }
    let account = resolve_posted_account(tx, profile_name, account_id).await?;
    let debit = row
        .try_get::<Option<Decimal>, _>("debit")
        .map_err(|error| crate::error::internal(format!("Failed to read accounting debit: {error}")))?;
    let credit = row
        .try_get::<Option<Decimal>, _>("credit")
        .map_err(|error| crate::error::internal(format!("Failed to read accounting credit: {error}")))?;

    let line = match (debit, credit) {
        (Some(amount), None) => PostingLine::debit(
            account.clone(),
            money_from_decimal(amount, currency).map_err(Status::invalid_argument)?,
            String::new(),
        ),
        (None, Some(amount)) => PostingLine::credit(
            account,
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
    Ok((journal_name, tax_point_date, account_id, posting))
}

async fn resolve_mutable_journal(
    tx: &mut Transaction<'_, Postgres>,
    relations: &crate::accounting::relations::AccountingRelations,
    journal_name: &str,
    accounting_currency: &str,
    tax_point_date: Date,
) -> Result<i64, Status> {
    let inserted_id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO {} (journal_name, currency, description, accounting_date)
           VALUES ($1, $2, '', $3)
           ON CONFLICT (journal_name) DO NOTHING
           RETURNING id"#,
        relations.general_ledger()
    )))
    .bind(journal_name)
    .bind(accounting_currency)
    .bind(tax_point_date.to_sqlx())
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to create accounting journal: {error}")))?;
    if let Some(journal_id) = inserted_id {
        let accounting_date = ensure_journal_period_mutable(tx, relations, journal_id).await?;
        if accounting_date != tax_point_date {
            return Err(crate::error::internal(
                "Created journal accounting date differs from its tax point date",
            ));
        }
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
    .map_err(|error| crate::error::internal(format!("Failed to lock accounting journal: {error}")))?
    .ok_or_else(|| Status::aborted("Journal creation raced with another transaction; retry"))?;
    let journal_id: i64 = journal
        .try_get("id")
        .map_err(|error| crate::error::internal(format!("Failed to read journal id: {error}")))?;
    if journal
        .try_get::<bool, _>("closed")
        .map_err(|error| crate::error::internal(format!("Failed to read journal state: {error}")))?
    {
        return Err(Status::failed_precondition(format!(
            "Journal '{}' is closed",
            journal_name
        )));
    }
    let stored_currency: String = journal
        .try_get("currency")
        .map_err(|error| crate::error::internal(format!("Failed to read journal currency: {error}")))?;
    if stored_currency != accounting_currency {
        return Err(Status::failed_precondition(format!(
            "Journal '{}' uses {}, but the profile accounting currency is {}",
            journal_name, stored_currency, accounting_currency
        )));
    }
    let accounting_date = ensure_journal_period_mutable(tx, relations, journal_id).await?;
    if accounting_date != tax_point_date {
        return Err(Status::failed_precondition(format!(
            "Journal '{}' has accounting date {}, but the source row has tax point date {}",
            journal_name, accounting_date, tax_point_date
        )));
    }
    Ok(journal_id)
}

async fn persist_posting(
    db_pool: &PgPool,
    tx: &mut Transaction<'_, Postgres>,
    relations: &crate::accounting::relations::AccountingRelations,
    journal_id: i64,
    table_definition_id: i64,
    source_record_id: i64,
    source_row_revision: i64,
    account_id: i64,
    accounting_currency: &str,
    conversion_basis_date: Date,
    posting: &ValidatedPosting,
    exchange_rate_selection: Option<ExchangeRateSelection>,
    selected_by_user_id: Option<Uuid>,
) -> Result<(), Status> {
    let line = posting
        .lines()
        .first()
        .ok_or_else(|| crate::error::internal("Accounting posting did not contain a line"))?;
    let line_number = sqlx::query_scalar::<_, i32>(sqlx::AssertSqlSafe(format!(
        r#"SELECT COALESCE(MAX(line_number), 0)::INTEGER + 1
           FROM {}
           WHERE journal_entry_id = $1"#,
        relations.journal_lines()
    )))
    .bind(journal_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to number journal line: {error}")))?;

    let line_id = reserve_journal_line_id(tx, relations).await?;
    let journal_lines_definition_id = journal_lines_definition_id(tx, relations).await?;
    let prepared_amount = prepare_journal_amount(
        db_pool,
        tx,
        relations,
        journal_lines_definition_id,
        line_id,
        &line.money(),
        accounting_currency,
        conversion_basis_date,
        exchange_rate_selection,
        selected_by_user_id,
    )
    .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO {}
           (id, journal_entry_id, line_number, source_table_definition_id,
            source_record_id, source_row_revision, account_id, side, amount, description,
            original_amount, original_currency, conversion_evidence_id)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)"#,
        relations.journal_lines()
    )))
    .bind(line_id)
    .bind(journal_id)
    .bind(line_number)
    .bind(table_definition_id)
    .bind(source_record_id)
    .bind(source_row_revision)
    .bind(account_id)
    .bind(line.side().as_str())
    .bind(prepared_amount.amount)
    .bind(line.description())
    .bind(prepared_amount.original_amount)
    .bind(prepared_amount.original_currency)
    .bind(prepared_amount.conversion_evidence_id)
    .execute(&mut **tx)
    .await
    .map_err(|error| journal_mutation_error("create accounting journal line", error))?;
    refresh_journal_totals(tx, relations, journal_id).await?;
    crate::accounting::accounts::tracking::record_inserted_journal_lines(tx, relations, &[line_id]).await?;
    enqueue_search_index_job(
        tx,
        relations.profile_name(),
        JOURNAL_TABLE_NAME,
        journal_id,
        SearchIndexOperation::Upsert,
    )
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to persist journal indexing job: {error}"))
    })?;
    Ok(())
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}
