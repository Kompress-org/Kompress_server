//! Automatic posting for the accounting workflow.

use crate::catalog::shared::schema_qualifier::quote_identifier;
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use rust_decimal::Decimal;
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;
use uuid::Uuid;

use crate::currency_conversion::CurrencyConversionOptions;

use crate::column_types::stored_money::read_optional_money;
use crate::search::{SearchIndexOperation, enqueue_search_index_job};
use crate::table_definition::managed_table::link_version_column_name;
use crate::table_definition::models::companion_role;

use super::journal::{
    MAX_JOURNAL_NAME_LENGTH, journal_mutation_error, prepare_journal_amount,
    refresh_journal_totals, reserve_journal_line_id,
};
use super::{AccountPath, PostingLine, PostingPlan, ValidatedPosting};
use crate::modules::accounting::accounts::tracking::{
    load_account_full_paths, resolve_account_tracking_relation,
};
use crate::modules::accounting::cash_rounding::{self, SourceComponent};
use crate::modules::accounting::definition::validate_accounting_columns;
use crate::modules::accounting::periods::lifecycle::{
    ensure_journal_period_mutable, resolve_accounting_period,
};
use crate::modules::accounting::relations::{
    accounting_currency, journal_lines_definition_id, resolve_accounting_relations_for_schema_id,
};
use common::search::JOURNAL_TABLE_NAME;

#[derive(sqlx::FromRow)]
struct AccountingDefinition {
    name_physical_column: String,
    account_physical_column: String,
    tax_point_date_physical_column: String,
    debit_physical_column: String,
    credit_physical_column: String,
    /// The column of the row holding the currency of its debit and credit.
    debit_currency_column: Option<String>,
}

pub async fn post_after_insert(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table_definition_id: i64,
    table_name: &str,
    qualified_table: &str,
    source_record_id: i64,
    source_row_revision: i64,
    selected_by_user_id: Option<Uuid>,
) -> Result<Option<i64>, Status> {
    let posted_journal_id = post_source(
        tx,
        schema_id,
        table_definition_id,
        table_name,
        qualified_table,
        source_record_id,
        source_row_revision,
        selected_by_user_id,
        None,
    )
    .await?;
    set_conversion_link(tx, schema_id, table_definition_id, source_record_id).await?;
    Ok(posted_journal_id)
}

/// Points the row's conversion link at the conversion of its primary journal
/// line, or empties it when that line needed none. Earlier conversions stay.
async fn set_conversion_link(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table_definition_id: i64,
    source_record_id: i64,
) -> Result<(), Status> {
    let link_column = sqlx::query_scalar::<_, String>(
        r#"SELECT link.physical_name
           FROM table_accounting_definitions accounting
           JOIN table_definition_columns link
             ON link.table_definition_id = accounting.table_definition_id
            AND link.generated_from_physical_column = accounting.debit_physical_column
            AND link.generated_role = $2
           WHERE accounting.table_definition_id = $1"#,
    )
    .bind(table_definition_id)
    .bind(companion_role::CONVERSION)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let Some(link_column) = link_column else {
        return Ok(());
    };
    let relations = resolve_accounting_relations_for_schema_id(tx, schema_id).await?;
    let evidence_id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        "SELECT conversion_evidence_id FROM {} WHERE source_table_definition_id = $1 AND source_record_id = $2 AND source_component = $3 AND conversion_evidence_id IS NOT NULL AND deleted = FALSE",
        relations.journal_lines()
    )))
    .bind(table_definition_id)
    .bind(source_record_id)
    .bind(SourceComponent::Primary.storage())
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let source = crate::catalog::shared::table_source::load(&mut **tx, table_definition_id).await?;
    let link = quote_identifier(&link_column);
    // An unchanged link writes nothing, so the row keeps its revision.
    let sql = format!(
        "UPDATE {} SET {link} = $2, {} = $3 WHERE id = $1 AND ({}) AND {link} IS DISTINCT FROM $2",
        source.physical_relation(),
        quote_identifier(&link_version_column_name(&link_column)),
        source.scope_predicate(),
    );
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(source_record_id)
        .bind(evidence_id)
        // Recorded conversions never change, so every link is to their first version.
        .bind(evidence_id.map(|_| 1_i64))
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    if let Some(evidence_id) = evidence_id {
        let mappings = crate::catalog::shared::column_mapping::load_table_column_mappings(&mut **tx, table_definition_id, &[])
            .await.map_err(crate::error::internal)?;
        if let Some(date) = mappings.iter().find(|mapping| mapping.generated_role.as_deref() == Some(companion_role::RATE_DATE)
            && mapping.generated_from_physical_column == mappings.iter().find(|mapping| mapping.physical_name == link_column)
                .and_then(|mapping| mapping.generated_from_physical_column.clone())) {
            let (_, conversions) = crate::modules::exchange_rates::application::storage::source(&mut **tx, relations.profile_name(), "conversions")
                .await?.ok_or_else(|| crate::error::internal("Conversions table is missing"))?;
            let (_, metadata) = crate::modules::exchange_rates::application::storage::source(&mut **tx, relations.profile_name(), "rate_evidence")
                .await?.ok_or_else(|| crate::error::internal("Conversion metadata table is missing"))?;
            let used_date = sqlx::query_scalar::<_, Option<jiff_sqlx::Date>>(sqlx::AssertSqlSafe(format!(
                "SELECT metadata.rate_date FROM {} conversion JOIN {} metadata ON metadata.id = conversion.metadata_id WHERE conversion.id = $1", conversions.read_sql(), metadata.read_sql()
            ))).bind(evidence_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            sqlx::query(sqlx::AssertSqlSafe(format!("UPDATE {} SET {} = $2 WHERE id = $1 AND ({}) AND {} IS DISTINCT FROM $2",
                source.physical_relation(), quote_identifier(&date.physical_name), source.scope_predicate(), quote_identifier(&date.physical_name))))
                .bind(source_record_id).bind(used_date).execute(&mut **tx).await.map_err(crate::error::internal)?;
        }
    }
    Ok(())
}

async fn post_source(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table_definition_id: i64,
    table_name: &str,
    qualified_table: &str,
    source_record_id: i64,
    source_row_revision: i64,
    selected_by_user_id: Option<Uuid>,
    original_journal_id: Option<i64>,
) -> Result<Option<i64>, Status> {
    let definition = sqlx::query_as::<_, AccountingDefinition>(
        r#"SELECT accounting.name_physical_column,
                  accounting.account_physical_column,
                  accounting.tax_point_date_physical_column,
                  accounting.debit_physical_column,
                  accounting.credit_physical_column,
                  debit_column.currency_column AS debit_currency_column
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
        return Ok(None);
    };
    validate_accounting_columns(
        &definition.name_physical_column,
        &definition.account_physical_column,
        &definition.tax_point_date_physical_column,
        &definition.debit_physical_column,
        &definition.credit_physical_column,
    )
    .map_err(|error| {
        crate::error::internal(format!("Invalid table accounting definition: {error}"))
    })?;
    let currency_column = definition.debit_currency_column.as_deref().ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-06891ffa2bfb",
            &[("v0", format!("{}", table_name))],
        )
    })?;
    let relations = resolve_accounting_relations_for_schema_id(tx, schema_id).await?;
    let (journal_name, tax_point_date, account_id, currency, posting) = load_source_posting(
        tx,
        relations.profile_name(),
        qualified_table,
        source_record_id,
        currency_column,
        &definition,
    )
    .await?;
    let accounting_currency = accounting_currency(tx, &relations).await?;
    let conversion_options = row_conversion_options(tx, table_definition_id, source_record_id,
        &definition.debit_physical_column, tax_point_date, &currency, &accounting_currency).await?;
    let journal_id = resolve_mutable_journal(
        tx,
        &relations,
        &journal_name,
        &accounting_currency,
        tax_point_date,
        original_journal_id,
    )
    .await?;

    let rounding = cash_rounding::prepare(
        tx,
        schema_id,
        table_definition_id,
        source_record_id,
        account_id,
        &posting,
    )
    .await?;
    persist_posting(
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
        SourceComponent::Primary,
        conversion_options,
        selected_by_user_id,
    )
    .await?;
    if let Some(rounding) = rounding {
        for (account, posting, component) in [
            (
                account_id,
                rounding.settlement,
                SourceComponent::RoundingSettlement,
            ),
            (
                rounding.result_account,
                rounding.result,
                SourceComponent::RoundingResult,
            ),
        ] {
            persist_posting(
                tx,
                &relations,
                journal_id,
                table_definition_id,
                source_record_id,
                source_row_revision,
                account,
                &accounting_currency,
                tax_point_date,
                &posting,
                component,
                None,
                selected_by_user_id,
            )
            .await?;
        }
    }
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
    row_changed: bool,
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
        return Ok(None);
    }

    let relations = resolve_accounting_relations_for_schema_id(tx, schema_id).await?;
    let original_journal_id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        "SELECT DISTINCT journal_entry_id FROM {} WHERE source_table_definition_id = $1 AND source_record_id = $2 AND deleted = FALSE", relations.journal_lines()
    )))
    .bind(table_definition_id).bind(source_record_id).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    if !row_changed { return Ok(original_journal_id); }
    super::journal::soft_delete_source_lines(tx, table_definition_id, source_record_id).await?;
    let posted_journal_id = post_source(
        tx,
        schema_id,
        table_definition_id,
        table_name,
        qualified_table,
        source_record_id,
        source_row_revision,
        selected_by_user_id,
        original_journal_id,
    )
    .await?;
    set_conversion_link(tx, schema_id, table_definition_id, source_record_id).await?;
    Ok(posted_journal_id)
}

/// Rebuild a posted account's path from the id the source row references.
async fn resolve_posted_account(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    account_id: i64,
) -> Result<AccountPath, Status> {
    let accounts = resolve_account_tracking_relation(&mut **tx, profile_name).await?;
    let path = load_account_full_paths(&mut **tx, &accounts)
        .await?
        .remove(&account_id)
        .ok_or_else(|| crate::error::internal(format!("Account {account_id} was not found")))?;
    AccountPath::parse(&path).map_err(Status::invalid_argument)
}

async fn load_source_posting(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    qualified_table: &str,
    source_record_id: i64,
    currency_column: &str,
    definition: &AccountingDefinition,
) -> Result<(String, Date, i64, String, ValidatedPosting), Status> {
    let accounts = resolve_account_tracking_relation(&mut **tx, profile_name).await?;
    let account_table = accounts.table();
    let account_join = format!(
        "LEFT JOIN {account_table} account_row ON account_row.id = source.{} AND account_row.deleted = FALSE",
        quote_identifier(&definition.account_physical_column)
    );
    let sql = format!(
        r#"SELECT source.{name} AS journal_name,
                  source.{tax_point_date} AS tax_point_date,
                  account_row.id AS account_id,
                  account_row.denomination_currency AS account_denomination_currency,
                  {debit} AS debit, {credit} AS credit,
                  source.{row_currency}::TEXT AS row_currency
           FROM {qualified_table} source
           {account_join}
           WHERE source.id = $1 AND source.deleted = FALSE"#,
        row_currency = quote_identifier(currency_column),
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
        .ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-d9d3478376df")
        })?;

    let journal_name = row
        .try_get::<Option<String>, _>("journal_name")
        .map_err(|error| crate::error::internal(format!("Failed to read journal name: {error}")))?
        .unwrap_or_default();
    if journal_name.is_empty() || journal_name != journal_name.trim() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-0bbc41a123e2",
        ));
    }
    if journal_name.chars().count() > MAX_JOURNAL_NAME_LENGTH {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-90a8559794f5",
            &[("v0", format!("{}", MAX_JOURNAL_NAME_LENGTH))],
        ));
    }
    let tax_point_date = row
        .try_get::<Option<jiff_sqlx::Date>, _>("tax_point_date")
        .map_err(|error| crate::error::internal(format!("Failed to read tax point date: {error}")))?
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-51c4bc11fac5"))?
        .to_jiff();
    // The source row already references the account by id; rebuild its path so
    // the posting plan carries the same segments a gRPC caller would have sent.
    let account_id = row
        .try_get::<Option<i64>, _>("account_id")
        .map_err(|error| {
            crate::error::internal(format!("Failed to read accounting account: {error}"))
        })?
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-a1fda2dbe788"))?;
    let account_denomination_currency = row
        .try_get::<Option<String>, _>("account_denomination_currency")
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to read account denomination currency: {error}"
            ))
        })?
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-a1fda2dbe788"))?;
    let currency = row
        .try_get::<Option<String>, _>("row_currency")
        .map_err(|error| crate::error::internal(format!("Failed to read row currency: {error}")))?
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-a1fda2dbe788"))?;
    let currency = currency.as_str();
    let row_iso = crate::column_types::money::require_iso_currency_code(currency)
        .map_err(crate::error::internal)?;
    if crate::column_types::money::require_iso_currency_code(&account_denomination_currency)
        .map_err(crate::error::internal)?
        != row_iso
    {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-4b4d82dcb8c8",
            &[
                ("v0", format!("{}", account_id)),
                ("v1", format!("{}", account_denomination_currency)),
                ("v2", format!("{}", currency)),
            ],
        ));
    }
    let account = resolve_posted_account(tx, profile_name, account_id).await?;
    let debit = read_optional_money(&row, "debit", currency)?;
    let credit = read_optional_money(&row, "credit", currency)?;

    // A row's debit and credit are two columns of one movement, so a zero typed
    // beside the amount that carries the row is not a posting on that side. Only
    // a row that is zero or blank on both sides moves nothing.
    let debit = debit.filter(|amount| !amount.is_zero());
    let credit = credit.filter(|amount| !amount.is_zero());

    let line = match (debit, credit) {
        (Some(amount), None) => PostingLine::debit(account.clone(), amount, String::new()),
        (None, Some(amount)) => PostingLine::credit(account, amount, String::new()),
        (Some(_), Some(_)) => {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-62466f135f5d",
            ));
        }
        (None, None) => {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-db2f412644e3",
            ));
        }
    }
    .map_err(Status::invalid_argument)?;
    let posting = PostingPlan::new(vec![line])
        .validate()?;
    Ok((journal_name, tax_point_date, account_id, currency.to_string(), posting))
}

async fn resolve_mutable_journal(
    tx: &mut Transaction<'_, Postgres>,
    relations: &crate::modules::accounting::relations::AccountingRelations,
    journal_name: &str,
    accounting_currency: &str,
    tax_point_date: Date,
    original_journal_id: Option<i64>,
) -> Result<i64, Status> {
    let period_id = resolve_accounting_period(tx, relations.schema_id(), tax_point_date).await?;
    if let Some(id) = original_journal_id {
        ensure_journal_period_mutable(tx, relations, id).await?;
    }
    let inserted_id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO {} (schema_id, journal_name, currency, description, accounting_period_id)
           VALUES ({profile_id}, $1, $2, '', $3)
           ON CONFLICT (schema_id, journal_name) DO NOTHING
           RETURNING id"#,
        relations.general_ledger_storage(),
        profile_id = relations.schema_id()
    )))
    .bind(journal_name)
    .bind(accounting_currency)
    .bind(period_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to create accounting journal: {error}"))
    })?;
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
    .map_err(|error| crate::error::internal(format!("Failed to lock accounting journal: {error}")))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::Aborted, "server-565fb12bf485"))?;
    let journal_id: i64 = journal
        .try_get("id")
        .map_err(|error| crate::error::internal(format!("Failed to read journal id: {error}")))?;
    if journal
        .try_get::<bool, _>("closed")
        .map_err(|error| crate::error::internal(format!("Failed to read journal state: {error}")))?
    {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-61a81038d31b",
            &[("v0", format!("{}", journal_name))],
        ));
    }
    let stored_currency: String = journal.try_get("currency").map_err(|error| {
        crate::error::internal(format!("Failed to read journal currency: {error}"))
    })?;
    if stored_currency != accounting_currency {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-5332dc03fd8e",
            &[
                ("v0", format!("{}", journal_name)),
                ("v1", format!("{}", stored_currency)),
                ("v2", format!("{}", accounting_currency)),
            ],
        ));
    }
    let stored_period_id = ensure_journal_period_mutable(tx, relations, journal_id).await?;
    if stored_period_id != period_id {
        let has_lines = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (SELECT 1 FROM {} WHERE journal_entry_id = $1 AND deleted = FALSE)",
            relations.journal_lines()
        )))
        .bind(journal_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if has_lines {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-700ae0aa16d3",
                &[
                    ("v0", format!("{}", journal_name)),
                    ("v1", format!("{}", stored_period_id)),
                    ("v2", format!("{}", tax_point_date)),
                    ("v3", format!("{}", period_id)),
                ],
            ));
        }
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {} SET accounting_period_id = $2 WHERE id = $1 AND schema_id = $3",
            relations.general_ledger_storage()
        )))
        .bind(journal_id)
        .bind(period_id)
        .bind(relations.schema_id())
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    }
    Ok(journal_id)
}

async fn persist_posting(
    tx: &mut Transaction<'_, Postgres>,
    relations: &crate::modules::accounting::relations::AccountingRelations,
    journal_id: i64,
    table_definition_id: i64,
    source_record_id: i64,
    source_row_revision: i64,
    account_id: i64,
    accounting_currency: &str,
    posting_date: Date,
    posting: &ValidatedPosting,
    component: SourceComponent,
    conversion_options: Option<CurrencyConversionOptions>,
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
        tx,
        relations,
        journal_lines_definition_id,
        line_id,
        &line.money(),
        accounting_currency,
        posting_date,
        conversion_options,
        selected_by_user_id,
    )
    .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO {}
           (schema_id, id, journal_entry_id, line_number, source_table_definition_id,
            source_record_id, source_row_revision, account_ref, side, amount, description,
            original_amount, original_currency, conversion_evidence_id, conversion_table_definition_id, source_component,
            posting_date)
           VALUES ({profile_id}, $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)"#,
        relations.journal_lines_storage(),
        profile_id = relations.schema_id()
    )))
    .bind(line_id)
    .bind(journal_id)
    .bind(line_number)
    .bind(table_definition_id)
    .bind(source_record_id)
    .bind(source_row_revision)
    .bind(account_id)
    .bind(line.side().as_str())
    .bind(*prepared_amount.amount.amount())
    .bind(line.description())
    .bind(prepared_amount.original.map(|money| *money.amount()))
    .bind(prepared_amount.original.map(|money| money.currency().iso_alpha_code))
    .bind(prepared_amount.conversion_evidence_id)
    .bind(prepared_amount.conversion_table_definition_id)
    .bind(component.storage())
    .bind(posting_date.to_sqlx())
    .execute(&mut **tx)
    .await
    .map_err(|error| journal_mutation_error("create accounting journal line", error))?;
    refresh_journal_totals(tx, relations, journal_id).await?;
    crate::modules::accounting::accounts::tracking::record_inserted_journal_lines(
        tx,
        relations,
        &[line_id],
    )
    .await?;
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

async fn row_conversion_options(
    tx: &mut Transaction<'_, Postgres>, table_id: i64, record_id: i64,
    debit: &str, basis: Date, currency: &str, target: &str,
) -> Result<Option<CurrencyConversionOptions>, Status> {
    let mappings = crate::catalog::shared::column_mapping::load_table_column_mappings(&mut **tx, table_id, &[])
        .await.map_err(crate::error::internal)?;
    let find = |role| crate::column_types::conversion::companion(&mappings, debit, role);
    if !mappings.iter().any(|mapping| mapping.generated_from_physical_column.as_deref() == Some(debit)
        && mapping.generated_role.as_deref() == Some(companion_role::RATE_MODE)) { return Ok(None); }
    let mode = find(companion_role::RATE_MODE)?;
    let date = find(companion_role::RATE_DATE)?;
    let rate = find(companion_role::RATE)?;
    let source = crate::catalog::shared::table_source::load(&mut **tx, table_id).await?;
    let proof = find(companion_role::CONVERSION)?;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {} AS mode, {} AS date, {} AS rate, {} AS proof, {} AS rate_version FROM {} current_source WHERE id = $1",
        quote_identifier(&mode.physical_name), quote_identifier(&date.physical_name), quote_identifier(&rate.physical_name), quote_identifier(&proof.physical_name), quote_identifier(&link_version_column_name(&rate.physical_name)), source.read_sql(),
    ))).bind(record_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    let mode_value = common::field_type::RateMode::parse(row.try_get::<String, _>("mode").map_err(crate::error::internal)?.as_str())
        .map_err(crate::error::internal)?;
    let profile = source.schema.as_str();
    let date_input = if row.try_get::<Option<i64>, _>("proof").map_err(crate::error::internal)?.is_some()
        && matches!(mode_value, common::field_type::RateMode::None | common::field_type::RateMode::Rate) { None } else {
        row.try_get::<Option<jiff_sqlx::Date>, _>("date").map_err(crate::error::internal)?.map(|date| date.to_jiff())
    };
    let options = crate::column_types::conversion::row_options(tx, profile, mode_value,
        date_input,
        row.try_get("rate").map_err(crate::error::internal)?, row.try_get("rate_version").map_err(crate::error::internal)?, basis, currency, target,
        &mode.display_name, &date.display_name, &rate.display_name).await?;
    if currency == target { return Ok(None); }
    // A row's explicit automatic mode is also a ledger rate choice.
    Ok(Some(match options {
        Some(options) => options,
        None => crate::modules::exchange_rates::conversion_options(common::proto::komp_ac::exchange_rates::ExchangeRateSelection {
            date_rule: common::proto::komp_ac::exchange_rates::ExchangeRateDateRule::PreviousPublication as i32,
            source: common::proto::komp_ac::exchange_rates::ExchangeRateSource::Official as i32,
            ..Default::default()
        })?,
    }))
}

pub(crate) async fn guard_conversion_edit(
    tx: &mut Transaction<'_, Postgres>, table_id: i64,
    previous: &crate::catalog::shared::row_data::PhysicalRow<crate::catalog::shared::cell::Cell>,
    changes: &crate::catalog::shared::row_data::PhysicalRow<crate::catalog::shared::cell::Cell>,
) -> Result<(), Status> {
    use crate::catalog::shared::cell::Cell;
    let definition = sqlx::query_as::<_, (String, String, String)>(
        "SELECT debit_physical_column, credit_physical_column, tax_point_date_physical_column FROM table_accounting_definitions WHERE table_definition_id = $1"
    ).bind(table_id).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    let Some((debit, credit, date)) = definition else { return Ok(()); };
    let mappings = crate::catalog::shared::column_mapping::load_table_column_mappings(&mut **tx, table_id, &[])
        .await.map_err(crate::error::internal)?;
    let Some(link) = mappings.iter().find(|mapping| mapping.generated_from_physical_column.as_deref() == Some(debit.as_str())
        && mapping.generated_role.as_deref() == Some(companion_role::CONVERSION)) else { return Ok(()); };
    let Some(proof) = previous.get(&link.physical_name).and_then(Cell::link_id) else { return Ok(()); };
    let currency = mappings.iter().find(|mapping| mapping.physical_name == debit)
        .and_then(|mapping| mapping.row_currency.currency_column());
    for mapping in &mappings {
        let input = [Some(debit.as_str()), Some(credit.as_str()), Some(date.as_str()), currency].contains(&Some(mapping.physical_name.as_str()))
            || (mapping.generated_from_physical_column.as_deref() == Some(debit.as_str())
                && matches!(mapping.generated_role.as_deref(), Some(companion_role::RATE_MODE | companion_role::RATE_DATE | companion_role::RATE)));
        let version_changed = mapping.generated_role.as_deref() == Some(companion_role::RATE)
            && matches!((changes.get(&mapping.physical_name), previous.get(&mapping.physical_name)),
                (Some(Cell::Link { version: Some(next), .. }), Some(Cell::Link { version: Some(old), .. })) if next != old);
        if input && (version_changed || changes.get(&mapping.physical_name).is_some_and(|value| !value.same_value(previous.get(&mapping.physical_name).unwrap_or(&Cell::Empty)))) {
            return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-conversion-final",
                &[("v0", mapping.display_name.clone()), ("v1", proof.to_string())]));
        }
    }
    Ok(())
}
