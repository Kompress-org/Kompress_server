//! Automatic posting for the accounting workflow.

use crate::modules::accounting::accounts::tracking::record_journal_lines;
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::catalog::shared::schema_qualifier::quote_identifier;
use crate::column_types::stored_decimal::StoredDecimal;
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use rust_decimal::Decimal;
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;
use uuid::Uuid;

use crate::catalog::repo::columns::{self as column_repo, StoredColumn};
use crate::catalog::shared::typed_column::{
    DateColumn, LinkColumn, MoneyColumn, RowReadable, TextColumn,
};
use crate::currency_conversion::CurrencyConversionOptions;

use crate::search::{SearchIndexOperation, enqueue_search_index_job};
use crate::table_definition::managed_table::link_version_column_name;
use crate::table_definition::models::companion_role;

use super::journal::{
    MAX_JOURNAL_NAME_LENGTH, journal_mutation_error, prepare_journal_amount,
    refresh_journal_totals, reserve_journal_line_id,
};
use super::{AccountNumber, PostingLine, PostingPlan, ValidatedPosting};
use crate::modules::accounting::accounts::tracking::{
    load_account_numbers, resolve_account_tracking_relation,
};
use crate::modules::accounting::cash_rounding::{self, SourceComponent};
use crate::modules::accounting::definition::validate_accounting_columns;
use crate::modules::accounting::periods::lifecycle::{
    ensure_journal_period_mutable, resolve_accounting_period,
};
use crate::modules::accounting::relations::{
    accounting_currency, journal_lines_definition_id, resolve_accounting_relations_for_schema_id,
};
use crate::modules::accounting::schema::{
    ACCOUNTING_ACCOUNT_SPEC, ACCOUNTING_CREDIT_SPEC, ACCOUNTING_DEBIT_SPEC, ACCOUNTING_NAME_SPEC,
    ACCOUNTING_TAX_POINT_DATE_SPEC,
};
use common::search::JOURNAL_TABLE_NAME;

struct AccountingDefinition {
    name_physical_column: String,
    account_physical_column: String,
    tax_point_date_physical_column: String,
    debit_physical_column: String,
    credit_physical_column: String,
}

enum AccountingNameColumn {
    Text(TextColumn),
    Link(LinkColumn),
}

struct ResolvedAccountingColumns {
    name: AccountingNameColumn,
    account: LinkColumn,
    tax_point_date: DateColumn,
    debit: MoneyColumn,
    credit: MoneyColumn,
}

impl ResolvedAccountingColumns {
    fn resolve(
        table_definition_id: i64,
        definition: &AccountingDefinition,
        stored: &[StoredColumn],
    ) -> Result<Self, Status> {
        let find = |physical: &str, role: &str| {
            stored
                .iter()
                .find(|column| column.physical_name == physical)
                .ok_or_else(|| {
                    crate::error::internal(format!(
                        "Accounting {role} column '{physical}' is missing from table {table_definition_id}"
                    ))
                })
        };
        let name_meta = find(&definition.name_physical_column, "name")?;
        let name = if matches!(name_meta.field_type, common::field_type::FieldType::Link(_)) {
            AccountingNameColumn::Link(
                LinkColumn::resolve(name_meta, table_definition_id)
                    .map_err(|error| error.into_internal("accounting name"))?,
            )
        } else {
            AccountingNameColumn::Text(
                ACCOUNTING_NAME_SPEC
                    .resolve(name_meta, table_definition_id)
                    .map_err(|error| error.into_internal("accounting name"))?,
            )
        };
        Ok(Self {
            name,
            account: ACCOUNTING_ACCOUNT_SPEC
                .resolve(find(&definition.account_physical_column, "account")?, table_definition_id)
                .map_err(|error| error.into_internal("accounting account"))?,
            tax_point_date: ACCOUNTING_TAX_POINT_DATE_SPEC
                .resolve(
                    find(&definition.tax_point_date_physical_column, "tax_point_date")?,
                    table_definition_id,
                )
                .map_err(|error| error.into_internal("accounting tax_point_date"))?,
            debit: ACCOUNTING_DEBIT_SPEC
                .resolve(find(&definition.debit_physical_column, "debit")?, table_definition_id)
                .map_err(|error| error.into_internal("accounting debit"))?,
            credit: ACCOUNTING_CREDIT_SPEC
                .resolve(find(&definition.credit_physical_column, "credit")?, table_definition_id)
                .map_err(|error| error.into_internal("accounting credit"))?,
        })
    }
}

pub async fn post_after_insert(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table_definition_id: i64,
    source_record_id: i64,
    source_row_revision: i64,
    selected_by_user_id: Option<Uuid>,
) -> Result<Option<i64>, Status> {
    let posted_journal_id = post_source(
        tx,
        schema_id,
        table_definition_id,
        SourceChange::Edit,
        source_record_id,
        source_row_revision,
        selected_by_user_id,
        None,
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
    let link_column = sqlx::query_scalar!(
        r#"SELECT link.physical_name
           FROM table_accounting_definitions accounting
           JOIN table_definition_columns link
             ON link.table_definition_id = accounting.table_definition_id
            AND link.generated_from_physical_column = accounting.debit_physical_column
            AND link.generated_role = $2
           WHERE accounting.table_definition_id = $1"#,
        table_definition_id,
        companion_role::CONVERSION,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let Some(link_column) = link_column else {
        return Ok(());
    };
    let relations = resolve_accounting_relations_for_schema_id(tx, schema_id).await?;
    let evidence_id = sqlx::query_scalar!(
        "SELECT line.conversion_evidence_id FROM journal_lines line
         WHERE line.schema_id = $1 AND NOT line.deleted AND line.reverses_line_id IS NULL
           AND NOT EXISTS (SELECT 1 FROM journal_lines reversal WHERE reversal.schema_id = $1 AND reversal.reverses_line_id = line.id)
           AND line.source_table_definition_id = $2 AND line.source_record_id = $3 AND line.source_component = $4 AND line.conversion_evidence_id IS NOT NULL",
        relations.schema_id(),
        table_definition_id,
        source_record_id,
        SourceComponent::Primary.storage(),
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?
    .flatten();
    let source = crate::catalog::shared::table_source::load(&mut **tx, table_definition_id).await?;
    let link = quote_identifier(&link_column);
    // An unchanged link writes nothing, so the row keeps its revision.
    let sql = format!(
        "UPDATE {} SET {link} = $2, {} = $3 WHERE id = $1 AND ({}) AND {link} IS DISTINCT FROM $2",
        source.physical_relation(),
        quote_identifier(&link_version_column_name(&link_column)),
        source.scope_predicate(),
    );
    let updated = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(source_record_id)
        .bind(evidence_id)
        // Recorded conversions never change, so every link is to their first version.
        .bind(evidence_id.map(|_| 1_i64))
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::tables_data::row_locks::immutability_status(&error)
                .unwrap_or_else(|| crate::error::internal(error))
        })?;
    if updated.rows_affected() != 0 {
        crate::tables_data::operations::live_results::module_changed(
            table_definition_id, source_record_id, [link_column.clone()].into(),
        );
    }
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
            let updated = sqlx::query(sqlx::AssertSqlSafe(format!("UPDATE {} SET {} = $2 WHERE id = $1 AND ({}) AND {} IS DISTINCT FROM $2",
                source.physical_relation(), quote_identifier(&date.physical_name), source.scope_predicate(), quote_identifier(&date.physical_name))))
                .bind(source_record_id).bind(used_date).execute(&mut **tx).await.map_err(|error| {
                    crate::tables_data::row_locks::immutability_status(&error)
                        .unwrap_or_else(|| crate::error::internal(error))
                })?;
            if updated.rows_affected() != 0 {
                crate::tables_data::operations::live_results::module_changed(
                    table_definition_id, source_record_id, [date.physical_name.clone()].into(),
                );
            }
        }
    }
    Ok(())
}

async fn plan_source(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table_definition_id: i64,
    source_record_id: i64,
    original_journal_id: Option<i64>,
    change: SourceChange,
    previous: Option<&PhysicalRow<Cell>>,
) -> Result<Option<SourcePlan>, Status> {
    let definition = sqlx::query_as!(
        AccountingDefinition,
        r#"SELECT accounting.name_physical_column,
                  accounting.account_physical_column,
                  accounting.tax_point_date_physical_column,
                  accounting.debit_physical_column,
                  accounting.credit_physical_column
           FROM table_accounting_definitions accounting
           WHERE accounting.table_definition_id = $1"#,
        table_definition_id,
    )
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
    if crate::modules::einvoicing::nonfinancial_correction(
        tx, schema_id, table_definition_id, source_record_id, previous,
    ).await? {
        return Ok(None);
    }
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
    let stored_columns = column_repo::by_table(&mut **tx, table_definition_id).await?;
    let resolved = ResolvedAccountingColumns::resolve(
        table_definition_id,
        &definition,
        &stored_columns,
    )?;
    let relations = resolve_accounting_relations_for_schema_id(tx, schema_id).await?;
    let (journal_name, tax_point_date, account_id, currency, posting) = load_source_posting(
        tx,
        relations.profile_name(),
        table_definition_id,
        source_record_id,
        &resolved,
    )
    .await?;
    let accounting_currency = accounting_currency(tx, &relations).await?;
    let conversion_options = row_conversion_options(tx, table_definition_id, source_record_id,
        resolved.debit.physical(), tax_point_date, &currency, &accounting_currency).await?;
    // A result refresh may leave every posted value intact. Compare the
    // complete plan, including rounding, before allowing it.
    let closed = if change == SourceChange::Refresh && let Some(id) = original_journal_id {
        sqlx::query_as::<_, (i64, String)>(
            "SELECT id, journal_name FROM journal_books WHERE schema_id = $1 AND id = $2 AND closed FOR UPDATE",
        )
        .bind(relations.schema_id()).bind(id)
        .fetch_optional(&mut **tx).await.map_err(crate::error::internal)?
    } else {
        None
    };
    let journal_id = if let Some((id, name)) = &closed {
        if *name != journal_name {
            return Err(closed_source(*id));
        }
        *id
    } else {
        resolve_mutable_journal(
            tx, &relations, &journal_name, &accounting_currency, tax_point_date, original_journal_id,
        ).await?
    };

    let rounding = cash_rounding::prepare(
        tx,
        schema_id,
        table_definition_id,
        source_record_id,
        account_id,
        &posting,
    )
    .await?;
    let mut lines = vec![PlannedLine {
        account_id, posting, component: SourceComponent::Primary, conversion_options, accounting_amount: Decimal::ZERO,
    }];
    if let Some(rounding) = rounding {
        lines.push(PlannedLine { account_id, posting: rounding.settlement,
            component: SourceComponent::RoundingSettlement, conversion_options: None, accounting_amount: Decimal::ZERO });
        lines.push(PlannedLine { account_id: rounding.result_account, posting: rounding.result,
            component: SourceComponent::RoundingResult, conversion_options: None, accounting_amount: Decimal::ZERO });
    }
    // A refresh is no reason to look up a newer rate for what is already posted.
    if change != SourceChange::Refresh {
        for line in &mut lines {
            line.accounting_amount = super::journal::preview_journal_amount(tx, &relations,
                &line.posting.lines()[0].money(), &accounting_currency, tax_point_date,
                line.conversion_options.clone()).await?;
        }
    }
    Ok(Some(SourcePlan { journal_id, change, closed: closed.is_some(), accounting_currency, posting_date: tax_point_date, lines }))
}

struct PlannedLine {
    accounting_amount: Decimal,
    account_id: i64,
    posting: ValidatedPosting,
    component: SourceComponent,
    conversion_options: Option<CurrencyConversionOptions>,
}

struct SourcePlan {
    journal_id: i64,
    change: SourceChange,
    closed: bool,
    accounting_currency: String,
    posting_date: Date,
    lines: Vec<PlannedLine>,
}

async fn post_source(
    tx: &mut Transaction<'_, Postgres>, schema_id: i64, table_definition_id: i64,
    change: SourceChange, source_record_id: i64,
    source_row_revision: i64, selected_by_user_id: Option<Uuid>, original_journal_id: Option<i64>,
    previous: Option<&PhysicalRow<Cell>>,
) -> Result<Option<i64>, Status> {
    let Some(plan) = plan_source(tx, schema_id, table_definition_id, source_record_id,
        original_journal_id, change, previous).await? else {
        return Ok(None);
    };
    apply_source_plan(tx, schema_id, table_definition_id, source_record_id, source_row_revision,
        selected_by_user_id, &plan).await?;
    Ok(Some(plan.journal_id))
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum SourceChange {
    Unchanged,
    Edit,
    Refresh,
}

pub async fn repost_after_update(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table_definition_id: i64,
    source_record_id: i64,
    source_row_revision: i64,
    previous: Option<&PhysicalRow<Cell>>,
    change: SourceChange,
    selected_by_user_id: Option<Uuid>,
) -> Result<Option<i64>, Status> {
    let accounting_enabled = sqlx::query_scalar!(
        r#"SELECT EXISTS (
               SELECT 1 FROM table_accounting_definitions
               WHERE table_definition_id = $1
           ) AS "exists!""#,
        table_definition_id,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to inspect table accounting definition: {error}"
        ))
    })?;
    if !accounting_enabled {
        // A header without its own posting rule can still change the
        // accounting treatment of its lines.
        if change != SourceChange::Unchanged {
            crate::modules::einvoicing::nonfinancial_correction(
                tx, schema_id, table_definition_id, source_record_id, previous,
            ).await?;
        }
        return Ok(None);
    }

    let relations = resolve_accounting_relations_for_schema_id(tx, schema_id).await?;
    let original_journal_id = sqlx::query_scalar!(
        "SELECT DISTINCT line.journal_book_id FROM journal_lines line
         WHERE line.schema_id = $1 AND NOT line.deleted AND line.reverses_line_id IS NULL
           AND NOT EXISTS (SELECT 1 FROM journal_lines reversal WHERE reversal.schema_id = $1 AND reversal.reverses_line_id = line.id)
           AND line.source_table_definition_id = $2 AND line.source_record_id = $3",
        relations.schema_id(), table_definition_id, source_record_id,
    )
    .fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    if change == SourceChange::Unchanged { return Ok(original_journal_id); }
    let posted_journal_id = post_source(
        tx,
        schema_id,
        table_definition_id,
        change,
        source_record_id,
        source_row_revision,
        selected_by_user_id,
        original_journal_id,
        previous,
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
) -> Result<AccountNumber, Status> {
    let accounts = resolve_account_tracking_relation(&mut **tx, profile_name).await?;
    let path = load_account_numbers(&mut **tx, &accounts)
        .await?
        .remove(&account_id)
        .ok_or_else(|| crate::error::internal(format!("Account {account_id} was not found")))?;
    Ok(path)
}

fn validate_journal_name_value(journal_name: String) -> Result<String, Status> {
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
    Ok(journal_name)
}

async fn link_name_mode(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    physical_name: &str,
) -> Result<common::proto::kompress::table_definition::LinkMode, Status> {
    let mode = sqlx::query_scalar!(
        r#"SELECT COALESCE(projection.mode, link.mode) AS "mode!"
           FROM table_definition_columns col
           JOIN table_definition_links link ON link.column_id = col.id
           LEFT JOIN table_definition_link_projections projection ON projection.output_column_id = col.id
           WHERE col.table_definition_id = $1 AND col.physical_name = $2"#,
        table_definition_id,
        physical_name,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load accounting link mode: {error}")))?;
    crate::table_definition::models::parse_link_mode(mode)
}

async fn resolve_name_from_row(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    name_column: &AccountingNameColumn,
    row: &sqlx::postgres::PgRow,
) -> Result<String, Status> {
    let journal_name = match name_column {
        AccountingNameColumn::Text(column) => column
            .read_from_row(row, "journal_name")?
            .unwrap_or_default(),
        AccountingNameColumn::Link(column) => {
            let link_id = row
                .try_get::<Option<i64>, _>("journal_name_link_id")
                .map_err(|error| {
                    crate::error::internal(format!("Failed to read accounting name link: {error}"))
                })?;
            let Some(link_id) = link_id else {
                return validate_journal_name_value(String::new());
            };
            let mode = link_name_mode(tx, table_definition_id, column.physical()).await?;
            let version = if mode == common::proto::kompress::table_definition::LinkMode::Copied {
                row.try_get::<Option<i64>, _>("journal_name_link_version")
                    .map_err(|error| {
                        crate::error::internal(format!(
                            "Failed to read accounting name link version: {error}"
                        ))
                    })?
                    .unwrap_or(0)
            } else {
                0
            };
            crate::catalog::shared::link_paths::row_label_at_version(
                tx,
                column.target_table_id(),
                link_id,
                version,
            )
            .await?
        }
    };
    validate_journal_name_value(journal_name)
}

fn name_select_sql(name_column: &AccountingNameColumn) -> String {
    match name_column {
        AccountingNameColumn::Text(column) => format!("{} AS journal_name", column.qualified("source")),
        AccountingNameColumn::Link(column) => {
            let version_expr = column
                .version_column()
                .map(|version| format!("source.{}", quote_identifier(version)))
                .unwrap_or_else(|| "NULL::BIGINT".to_string());
            format!(
                "{} AS journal_name_link_id, {version_expr} AS journal_name_link_version",
                column.qualified("source"),
            )
        }
    }
}

pub(super) async fn load_source_name_and_date(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    source_record_id: i64,
) -> Result<Option<(String, Date)>, Status> {
    let definition = sqlx::query_as!(
        AccountingDefinition,
        r#"SELECT accounting.name_physical_column,
                  accounting.account_physical_column,
                  accounting.tax_point_date_physical_column,
                  accounting.debit_physical_column,
                  accounting.credit_physical_column
           FROM table_accounting_definitions accounting
           WHERE accounting.table_definition_id = $1"#,
        table_definition_id,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load table accounting definition: {error}"))
    })?;
    let Some(definition) = definition else {
        return Ok(None);
    };
    let stored_columns = column_repo::by_table(&mut **tx, table_definition_id).await?;
    let resolved = ResolvedAccountingColumns::resolve(table_definition_id, &definition, &stored_columns)?;
    let source = crate::catalog::shared::link_paths::load(&mut **tx, table_definition_id, false, None).await?;
    let sql = format!(
        r#"SELECT {name_select},
                  {tax_point_date} AS tax_point_date
           FROM {source_sql} source
           WHERE source.id = $1 AND source.deleted = FALSE"#,
        name_select = name_select_sql(&resolved.name),
        tax_point_date = resolved.tax_point_date.qualified("source"),
        source_sql = source.read_sql(),
    );
    let Some(row) = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(source_record_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to load accounting source header: {error}")))?
    else {
        return Ok(None);
    };
    let journal_name = resolve_name_from_row(tx, table_definition_id, &resolved.name, &row).await?;
    let tax_point_date = resolved
        .tax_point_date
        .read_from_row(&row, "tax_point_date")?
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-51c4bc11fac5"))?;
    Ok(Some((journal_name, tax_point_date)))
}

async fn load_source_posting(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_definition_id: i64,
    source_record_id: i64,
    definition: &ResolvedAccountingColumns,
) -> Result<(String, Date, i64, String, ValidatedPosting), Status> {
    let source = crate::catalog::shared::link_paths::load(&mut **tx, table_definition_id, false, None).await?;
    let accounts = resolve_account_tracking_relation(&mut **tx, profile_name).await?;
    let account_table = accounts.table();
    let account_join = format!(
        "LEFT JOIN {account_table} account_row ON account_row.id = {} AND account_row.deleted = FALSE",
        definition.account.qualified("source")
    );
    let sql = format!(
        r#"SELECT {name_select},
                  {tax_point_date} AS tax_point_date,
                  account_row.id AS account_id,
                  account_row.denomination_currency AS account_denomination_currency,
                  {debit} AS debit, {credit} AS credit
           FROM {source_sql} source
           {account_join}
           WHERE source.id = $1 AND source.deleted = FALSE"#,
        name_select = name_select_sql(&definition.name),
        tax_point_date = definition.tax_point_date.qualified("source"),
        debit = definition.debit.qualified("source"),
        credit = definition.credit.qualified("source"),
        source_sql = source.read_sql(),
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

    let journal_name = resolve_name_from_row(tx, table_definition_id, &definition.name, &row).await?;
    let tax_point_date = definition
        .tax_point_date
        .read_from_row(&row, "tax_point_date")?
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-51c4bc11fac5"))?;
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
    // The row's amounts are in its account's currency: the row stores none.
    let currency = account_denomination_currency.as_str();
    crate::column_types::money::require_iso_currency_code(currency)
        .map_err(crate::error::internal)?;
    let account = resolve_posted_account(tx, profile_name, account_id).await?;
    let debit = definition.debit.read_from_row_in(&row, "debit", currency)?;
    let credit = definition.credit.read_from_row_in(&row, "credit", currency)?;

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

pub(super) fn closed_source(id: i64) -> Status {
    crate::i18n::status_args(tonic::Code::FailedPrecondition,
        "server-template-591cdb409f97", &[("v0", id.to_string())])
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
        let closed = sqlx::query_scalar!(
            r#"SELECT closed_at IS NOT NULL AS "closed!" FROM journal_books WHERE schema_id = $1 AND id = $2 FOR UPDATE"#,
            relations.schema_id(), id,
        ).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        ensure_journal_period_mutable(tx, relations, id).await?;
        if closed {
            return Err(closed_source(id));
        }
    }
    let inserted_id = sqlx::query_scalar!(
        r#"INSERT INTO journal_books (schema_id, journal_name, currency, description, accounting_period_id)
           VALUES ($1, $2, $3, '', $4)
           ON CONFLICT (schema_id, journal_name) DO NOTHING
           RETURNING id"#,
        relations.schema_id(),
        journal_name,
        accounting_currency,
        period_id,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to create accounting journal: {error}"))
    })?;
    if let Some(journal_id) = inserted_id {
        ensure_journal_period_mutable(tx, relations, journal_id).await?;
        return Ok(journal_id);
    }

    let journal = sqlx::query!(
        r#"SELECT id, currency, closed_at IS NOT NULL AS "closed!"
           FROM journal_books
           WHERE schema_id = $1 AND journal_name = $2
           FOR UPDATE"#,
        relations.schema_id(),
        journal_name,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to lock accounting journal: {error}")))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::Aborted, "server-565fb12bf485"))?;
    let journal_id = journal.id;
    if journal.closed {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-61a81038d31b",
            &[("v0", format!("{}", journal_name))],
        ));
    }
    let stored_currency = journal.currency;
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
        let has_lines = sqlx::query_scalar!(
            r#"SELECT EXISTS (SELECT 1 FROM journal_lines WHERE schema_id = $1 AND journal_book_id = $2 AND deleted = FALSE) AS "exists!""#,
            relations.schema_id(),
            journal_id,
        )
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
        sqlx::query!(
            "UPDATE journal_books SET accounting_period_id = $2 WHERE id = $1 AND schema_id = $3",
            journal_id,
            period_id,
            relations.schema_id(),
        )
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
    corrects_line_id: Option<i64>,
) -> Result<(), Status> {
    let line = posting
        .lines()
        .first()
        .ok_or_else(|| crate::error::internal("Accounting posting did not contain a line"))?;
    let line_id = reserve_journal_line_id(tx).await?;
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
    let stored = SourceLine {
        id: line_id, journal_book_id: journal_id, source_row_revision,
        account_ref: account_id, side: line.side().as_str().to_string(),
        amount: *prepared_amount.amount.amount(), description: line.description().to_string(),
        original_amount: prepared_amount.original().map(|money| *money.amount()),
        original_currency: prepared_amount.original().map(|money| money.currency().iso_alpha_code.to_string()),
        conversion_evidence_id: prepared_amount.conversion_evidence_id,
        conversion_table_definition_id: prepared_amount.conversion_table_definition_id,
        source_component: component.storage().to_string(), posting_date: posting_date.to_sqlx(),
        corrects_line_id,
    };
    insert_source_line(tx, relations, table_definition_id, source_record_id, &stored, None).await
}

struct SourceLine {
    id: i64,
    journal_book_id: i64,
    source_row_revision: i64,
    account_ref: i64,
    side: String,
    amount: Decimal,
    description: String,
    original_amount: Option<Decimal>,
    original_currency: Option<String>,
    conversion_evidence_id: Option<i64>,
    conversion_table_definition_id: Option<i64>,
    source_component: String,
    posting_date: jiff_sqlx::Date,
    corrects_line_id: Option<i64>,
}

async fn insert_source_line(
    tx: &mut Transaction<'_, Postgres>,
    relations: &crate::modules::accounting::relations::AccountingRelations,
    table_definition_id: i64, source_record_id: i64, line: &SourceLine,
    reverses_line_id: Option<i64>,
) -> Result<(), Status> {
    if let Some(root) = line.corrects_line_id {
        let valid = sqlx::query_scalar!(
            r#"SELECT EXISTS (SELECT 1 FROM journal_lines WHERE schema_id = $1 AND id = $2 AND corrects_line_id IS NULL) AS "exists!""#,
            relations.schema_id(), root,
        ).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if !valid { return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-a5bb604dd666")); }
    }
    let journal_id = line.journal_book_id;
    let line_id = line.id;
    let line_number = sqlx::query_scalar!(
        r#"SELECT COALESCE(MAX(line_number), 0)::INTEGER + 1 AS "line_number!"
           FROM journal_lines
           WHERE schema_id = $1 AND journal_book_id = $2"#,
        relations.schema_id(),
        journal_id,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to number journal line: {error}")))?;

    sqlx::query!(
        r#"INSERT INTO journal_lines
           (schema_id, id, journal_book_id, line_number, source_table_definition_id,
            source_record_id, source_row_revision, account_ref, side, amount, description,
            original_amount, original_currency, conversion_evidence_id, conversion_table_definition_id, source_component,
            posting_date, corrects_line_id, reverses_line_id)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19)"#,
        relations.schema_id(),
        line_id,
        journal_id,
        line_number,
        table_definition_id,
        source_record_id,
        line.source_row_revision,
        line.account_ref,
        line.side.as_str(),
        line.amount,
        line.description.as_str(),
        line.original_amount,
        line.original_currency.as_deref(),
        line.conversion_evidence_id,
        line.conversion_table_definition_id,
        line.source_component.as_str(),
        line.posting_date.to_jiff().to_sqlx() as _,
        line.corrects_line_id,
        reverses_line_id,
    )
    .execute(&mut **tx)
    .await
    .map_err(|error| journal_mutation_error("create accounting journal line", error))?;
    record_journal_lines(tx, relations, &[line_id]).await?;
    refresh_journal_totals(tx, relations, journal_id).await?;
    crate::tables_data::operations::live_results::journal_line(
        tx, relations.schema_id(), journal_id, line_id,
    ).await?;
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

async fn effective_source_lines(
    tx: &mut Transaction<'_, Postgres>,
    relations: &crate::modules::accounting::relations::AccountingRelations,
    table: i64, record: i64,
) -> Result<Vec<SourceLine>, Status> {
    let rows = sqlx::query!(
        r#"SELECT line.id, line.journal_book_id, line.source_row_revision, line.account_ref, line.side,
                  line.amount AS "amount: StoredDecimal", line.description,
                  line.original_amount AS "original_amount: StoredDecimal", line.original_currency,
                  line.conversion_evidence_id, line.conversion_table_definition_id, line.source_component,
                  line.posting_date AS "posting_date: jiff_sqlx::Date", line.corrects_line_id
           FROM journal_lines line
           WHERE line.schema_id = $1 AND NOT line.deleted AND line.reverses_line_id IS NULL
             AND NOT EXISTS (SELECT 1 FROM journal_lines reversal WHERE reversal.schema_id = $1 AND reversal.reverses_line_id = line.id)
             AND line.source_table_definition_id = $2 AND line.source_record_id = $3
           ORDER BY line.id FOR UPDATE OF line"#,
        relations.schema_id(), table, record,
    ).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    rows.into_iter().map(|row| Ok::<_, Status>(SourceLine {
        id: row.id, journal_book_id: row.journal_book_id,
        // Source lines always carry the revision they were posted from.
        source_row_revision: row.source_row_revision
            .ok_or_else(|| crate::error::internal("Source journal line has no source revision"))?,
        account_ref: row.account_ref, side: row.side, amount: row.amount.0, description: row.description,
        original_amount: row.original_amount.map(|amount| amount.0), original_currency: row.original_currency,
        conversion_evidence_id: row.conversion_evidence_id,
        conversion_table_definition_id: row.conversion_table_definition_id,
        source_component: row.source_component, posting_date: row.posting_date,
        corrects_line_id: row.corrects_line_id,
    })).collect()
}

async fn unchanged_line(
    tx: &mut Transaction<'_, Postgres>,
    relations: &crate::modules::accounting::relations::AccountingRelations,
    old: &SourceLine, new: &PlannedLine, plan: &SourcePlan,
) -> Result<bool, Status> {
    let line = &new.posting.lines()[0];
    if old.journal_book_id != plan.journal_id
        || old.account_ref != new.account_id
        || old.posting_date.to_jiff() != plan.posting_date
        || (plan.change != SourceChange::Refresh && old.amount != new.accounting_amount)
    {
        return Ok(false);
    }
    if line.money().currency().iso_alpha_code == plan.accounting_currency {
        return Ok(old.original_amount.is_none() && old.amount == line.amount());
    }
    if old.original_amount != Some(line.amount())
        || old.original_currency.as_deref() != Some(line.money().currency().iso_alpha_code) {
        return Ok(false);
    }
    let Some(proof) = old.conversion_evidence_id else { return Ok(false); };
    let (_, conversions) = crate::modules::exchange_rates::application::storage::source(&mut **tx, relations.profile_name(), "conversions")
        .await?.ok_or_else(|| crate::error::internal("Conversions table is missing"))?;
    let (_, metadata) = crate::modules::exchange_rates::application::storage::source(&mut **tx, relations.profile_name(), "rate_evidence")
        .await?.ok_or_else(|| crate::error::internal("Conversion metadata table is missing"))?;
    let options = sqlx::query_scalar::<_, serde_json::Value>(sqlx::AssertSqlSafe(format!(
        "SELECT metadata.requested_selection::JSONB -> 'options' FROM {} conversion JOIN {} metadata ON metadata.id = conversion.metadata_id WHERE conversion.id = $1",
        conversions.read_sql(), metadata.read_sql()
    ))).bind(proof).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    Ok(options == serde_json::to_value(&new.conversion_options).map_err(crate::error::internal)?)
}

async fn append_storno(
    tx: &mut Transaction<'_, Postgres>,
    relations: &crate::modules::accounting::relations::AccountingRelations,
    table: i64, record: i64, revision: i64, journal_id: i64, mut old: SourceLine,
) -> Result<(), Status> {
    let reverses = old.id;
    old.corrects_line_id = Some(old.corrects_line_id.unwrap_or(old.id));
    old.id = reserve_journal_line_id(tx).await?;
    old.journal_book_id = journal_id;
    old.source_row_revision = revision;
    old.amount = -old.amount;
    old.original_amount = old.original_amount.map(|amount| -amount);
    insert_source_line(tx, relations, table, record, &old, Some(reverses)).await
}

async fn apply_source_plan(
    tx: &mut Transaction<'_, Postgres>, schema_id: i64, table: i64, record: i64,
    revision: i64, actor: Option<Uuid>, plan: &SourcePlan,
) -> Result<(), Status> {
    let relations = resolve_accounting_relations_for_schema_id(tx, schema_id).await?;
    let mut old_lines = effective_source_lines(tx, &relations, table, record).await?;
    if plan.closed && old_lines.len() != plan.lines.len() {
        return Err(closed_source(plan.journal_id));
    }
    for new in &plan.lines {
        let side = new.posting.lines()[0].side().as_str();
        let old = old_lines.iter().position(|old| old.source_component == new.component.storage() && old.side == side)
            .map(|index| old_lines.remove(index));
        if let Some(old) = &old && unchanged_line(tx, &relations, old, new, plan).await? {
            continue;
        }
        if plan.closed {
            return Err(closed_source(plan.journal_id));
        }
        let mut root = None;
        if let Some(old) = old {
            if old.account_ref == new.account_id && old.journal_book_id == plan.journal_id {
                root = Some(old.corrects_line_id.unwrap_or(old.id));
            }
            let storno_journal = old.journal_book_id;
            append_storno(tx, &relations, table, record, revision, storno_journal, old).await?;
        }
        persist_posting(tx, &relations, plan.journal_id, table, record, revision, new.account_id,
            &plan.accounting_currency, plan.posting_date, &new.posting, new.component,
            new.conversion_options.clone(), actor, root).await?;
    }
    for old in old_lines {
        let storno_journal = old.journal_book_id;
        append_storno(tx, &relations, table, record, revision, storno_journal, old).await?;
    }
    Ok(())
}

pub async fn reverse_source_lines(
    tx: &mut Transaction<'_, Postgres>, table: i64, record: i64,
) -> Result<(), Status> {
    let schema_id = sqlx::query_scalar!("SELECT schema_id FROM table_definitions WHERE id = $1", table)
        .fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    let profile = crate::catalog::repo::profiles::name_by_id(&mut **tx, schema_id)
        .await
        .and_then(crate::catalog::repo::required)
        .map_err(crate::error::internal)?;
    let Some(relations) = crate::modules::accounting::relations::find_accounting_relations_in_transaction(tx, &profile)
        .await? else { return Ok(()); };
    let lines = effective_source_lines(tx, &relations, table, record).await?;
    for old in lines {
        let journal_id = old.journal_book_id;
        let journal = sqlx::query!(
            "SELECT journal_name, currency FROM journal_books WHERE schema_id = $1 AND id = $2 FOR UPDATE",
            relations.schema_id(), journal_id,
        ).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        resolve_mutable_journal(tx, &relations, &journal.journal_name,
            &journal.currency, old.posting_date.to_jiff(), Some(journal_id)).await?;
        append_storno(tx, &relations, table, record, old.source_row_revision, journal_id, old).await?;
    }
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
        None => crate::modules::exchange_rates::conversion_options(common::proto::kompress::exchange_rates::ExchangeRateSelection {
            date_rule: common::proto::kompress::exchange_rates::ExchangeRateDateRule::PreviousPublication as i32,
            source: common::proto::kompress::exchange_rates::ExchangeRateSource::Official as i32,
            ..Default::default()
        })?,
    }))
}
