//! Automatic posting for the accounting workflow.

use std::collections::{BTreeSet, HashMap, HashSet};

use crate::modules::accounting::accounts::tracking::record_journal_lines_with_context;
use crate::catalog::shared::schema_qualifier::quote_identifier;
use crate::column_types::stored_decimal::StoredDecimal;
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use rust_decimal::Decimal;
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;
use common::iso_money::{IsoMoney, money_from_decimal};

use crate::catalog::repo::columns::{self as column_repo, StoredColumn};
use crate::catalog::shared::typed_column::{
    DateColumn, LinkColumn, MoneyColumn, RowReadable, TextColumn,
};

use crate::search::{SearchIndexOperation, enqueue_search_index_job};

use super::journal::{
    MAX_JOURNAL_NAME_LENGTH, journal_mutation_error, refresh_journal_totals,
};
use super::{AccountNumber, AccountSide, PostingLine, PostingPlan, ValidatedPosting};
use crate::modules::accounting::accounts::tracking::resolve_account_tracking_relation;
use crate::modules::accounting::cash_rounding::{self, SourceComponent};
use crate::modules::accounting::{AccountingColumns, accounting_columns};
use crate::modules::accounting::periods::lifecycle::{
    ensure_journal_period_mutable, resolve_accounting_period,
};
use crate::modules::accounting::relations::{
    AccountingRelations, accounting_currency, resolve_accounting_relations_for_enabled_schema,
    resolve_accounting_relations_for_schema_id,
};
use crate::modules::accounting::schema::{
    ACCOUNTING_ACCOUNT_SPEC, ACCOUNTING_CREDIT_SPEC, ACCOUNTING_DEBIT_SPEC, ACCOUNTING_NAME_SPEC,
    ACCOUNTING_TAX_POINT_DATE_SPEC,
};
use common::search::JOURNAL_TABLE_NAME;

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
    accounting_amount: Option<MoneyColumn>,
}

impl ResolvedAccountingColumns {
    fn resolve(
        table_definition_id: i64,
        definition: &AccountingColumns,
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
        let name_meta = find(&definition.name, "name")?;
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
                .resolve(find(&definition.account, "account")?, table_definition_id)
                .map_err(|error| error.into_internal("accounting account"))?,
            tax_point_date: ACCOUNTING_TAX_POINT_DATE_SPEC
                .resolve(
                    find(&definition.tax_point_date, "tax_point_date")?,
                    table_definition_id,
                )
                .map_err(|error| error.into_internal("accounting tax_point_date"))?,
            debit: ACCOUNTING_DEBIT_SPEC
                .resolve(find(&definition.debit, "debit")?, table_definition_id)
                .map_err(|error| error.into_internal("accounting debit"))?,
            credit: ACCOUNTING_CREDIT_SPEC
                .resolve(find(&definition.credit, "credit")?, table_definition_id)
                .map_err(|error| error.into_internal("accounting credit"))?,
            accounting_amount: definition.accounting_amount.as_deref().map(|name| {
                MoneyColumn::resolve_fixed(find(name, "accounting_amount")?, table_definition_id)
                    .map_err(|error| error.into_internal("accounting amount"))
            }).transpose()?,
        })
    }
}

#[derive(Default)]
pub struct PostingOutput {
    pub(crate) journal_id: Option<i64>,
    pub(crate) changed: Option<AmountChange>,
}

pub struct AmountChange {
    pub(crate) table: i64,
    pub(crate) record: i64,
    pub(crate) column: String,
    pub(crate) before: IsoMoney,
}

pub async fn post_after_insert(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table_definition_id: i64,
    source_record_id: i64,
    source_row_revision: i64,
) -> Result<PostingOutput, Status> {
    let Some(definition) = accounting_columns(tx, table_definition_id).await? else {
        return Ok(PostingOutput::default());
    };
    let relations = resolve_accounting_relations_for_schema_id(tx, schema_id).await?;
    post_source(
        tx,
        &relations,
        table_definition_id,
        source_record_id,
        source_row_revision,
        &definition,
        None,
        SourceChange::Edit,
    )
    .await
}

pub(crate) async fn post_after_insert_with_definition(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table_definition_id: i64,
    source_record_id: i64,
    source_row_revision: i64,
    definition: &AccountingColumns,
) -> Result<PostingOutput, Status> {
    let relations = resolve_accounting_relations_for_enabled_schema(tx, schema_id).await?;
    post_source(
        tx,
        &relations,
        table_definition_id,
        source_record_id,
        source_row_revision,
        definition,
        None,
        SourceChange::Edit,
    )
    .await
}

async fn post_source(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    table_definition_id: i64,
    source_record_id: i64,
    source_row_revision: i64,
    definition: &AccountingColumns,
    original: Option<(i64, IsoMoney)>,
    change: SourceChange,
) -> Result<PostingOutput, Status> {
    let schema_id = relations.schema_id();
    let stored_columns = column_repo::by_table(&mut **tx, table_definition_id).await?;
    let resolved = ResolvedAccountingColumns::resolve(
        table_definition_id,
        definition,
        &stored_columns,
    )?;
    let accounting_currency = accounting_currency(tx, relations).await?;
    let (journal_name, tax_point_date, account_id, posting, amount) = load_source_posting(
        tx,
        relations.profile_name(),
        table_definition_id,
        source_record_id,
        &resolved,
        &accounting_currency,
    )
    .await?;
    let changed = original.and_then(|(_, old)| {
        if amount == Some(old) { return None }
        let line = &posting.lines()[0];
        let column = if line.currency_code() == accounting_currency {
            match line.side() {
                AccountSide::Debit => &resolved.debit,
                AccountSide::Credit => &resolved.credit,
            }
        } else {
            resolved.accounting_amount.as_ref()?
        };
        Some(AmountChange {
            table: table_definition_id, record: source_record_id,
            column: column.physical().to_owned(), before: old,
        })
    });
    let Some(accounting_amount) = amount else {
        if original.is_some() {
            reverse_source_lines_with_relations(
                tx,
                relations,
                table_definition_id,
                source_record_id,
                Some(&accounting_currency),
            )
            .await?;
        }
        return Ok(PostingOutput { journal_id: None, changed });
    };
    let original_journal_id = original.map(|(journal, _)| journal);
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
            tx, relations, &journal_name, &accounting_currency, tax_point_date, original_journal_id,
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
        account_id, posting, component: SourceComponent::Primary, accounting_amount,
    }];
    if let Some(rounding) = rounding {
        lines.push(PlannedLine { account_id, accounting_amount: rounding.settlement.lines()[0].money(),
            posting: rounding.settlement, component: SourceComponent::RoundingSettlement });
        lines.push(PlannedLine { account_id: rounding.result_account, accounting_amount: rounding.result.lines()[0].money(),
            posting: rounding.result, component: SourceComponent::RoundingResult });
    }
    let plan = SourcePlan { journal_id, closed: closed.is_some(), posting_date: tax_point_date, lines };
    apply_source_plan(
        tx,
        relations,
        table_definition_id,
        source_record_id,
        source_row_revision,
        &plan,
        &accounting_currency,
    )
    .await?;
    Ok(PostingOutput { journal_id: Some(journal_id), changed })
}

struct PlannedLine {
    accounting_amount: IsoMoney,
    account_id: i64,
    posting: ValidatedPosting,
    component: SourceComponent,
}

struct SourcePlan {
    journal_id: i64,
    closed: bool,
    posting_date: Date,
    lines: Vec<PlannedLine>,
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
    change: SourceChange,
) -> Result<PostingOutput, Status> {
    let Some(definition) = accounting_columns(tx, table_definition_id).await? else {
        return Ok(PostingOutput::default());
    };
    let relations = resolve_accounting_relations_for_schema_id(tx, schema_id).await?;
    repost_after_update_with_relations(
        tx,
        &relations,
        table_definition_id,
        source_record_id,
        source_row_revision,
        &definition,
        change,
    )
    .await
}

pub(crate) async fn repost_after_update_with_definition(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table_definition_id: i64,
    source_record_id: i64,
    source_row_revision: i64,
    definition: &AccountingColumns,
    change: SourceChange,
) -> Result<PostingOutput, Status> {
    let relations = resolve_accounting_relations_for_enabled_schema(tx, schema_id).await?;
    repost_after_update_with_relations(
        tx,
        &relations,
        table_definition_id,
        source_record_id,
        source_row_revision,
        definition,
        change,
    )
    .await
}

async fn repost_after_update_with_relations(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    table_definition_id: i64,
    source_record_id: i64,
    source_row_revision: i64,
    definition: &AccountingColumns,
    change: SourceChange,
) -> Result<PostingOutput, Status> {
    let original = sqlx::query!(
        r#"SELECT line.journal_book_id, line.amount AS "amount: StoredDecimal", book.currency
           FROM journal_lines line
           JOIN journal_books book ON book.schema_id = $1 AND book.id = line.journal_book_id
           WHERE line.schema_id = $1 AND NOT line.deleted AND line.reverses_line_id IS NULL
             AND NOT EXISTS (SELECT 1 FROM journal_lines reversal WHERE reversal.schema_id = $1 AND reversal.reverses_line_id = line.id)
             AND line.source_table_definition_id = $2 AND line.source_record_id = $3 AND line.source_component = $4"#,
        relations.schema_id(), table_definition_id, source_record_id, SourceComponent::Primary.storage(),
    ).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    if change == SourceChange::Unchanged {
        return Ok(PostingOutput { journal_id: original.map(|row| row.journal_book_id), changed: None });
    }
    let original = original.map(|row| {
        money_from_decimal(row.amount.0, &row.currency).map(|amount| (row.journal_book_id, amount))
    }).transpose().map_err(crate::error::internal)?;
    post_source(
        tx,
        relations,
        table_definition_id,
        source_record_id,
        source_row_revision,
        definition,
        original,
        change,
    )
    .await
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
    cached_mode: Option<common::proto::kompress::table_definition::LinkMode>,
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
            let mode = match cached_mode {
                Some(mode) => mode,
                None => link_name_mode(tx, table_definition_id, column.physical()).await?,
            };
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

fn push_name_needed_columns<'a>(name_column: &'a AccountingNameColumn, needed: &mut Vec<&'a str>) {
    match name_column {
        AccountingNameColumn::Text(column) => needed.push(column.physical()),
        AccountingNameColumn::Link(column) => {
            needed.push(column.physical());
            if let Some(version) = column.version_column() {
                needed.push(version);
            }
        }
    }
}

pub(super) async fn load_source_names_and_dates(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    source_record_ids: &[i64],
) -> Result<HashMap<i64, (String, Date)>, Status> {
    if source_record_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let Some(definition) = accounting_columns(tx, table_definition_id).await? else {
        return Ok(HashMap::new());
    };
    let stored_columns = column_repo::by_table(&mut **tx, table_definition_id).await?;
    let resolved = ResolvedAccountingColumns::resolve(table_definition_id, &definition, &stored_columns)?;
    let mut needed = Vec::with_capacity(3);
    push_name_needed_columns(&resolved.name, &mut needed);
    needed.push(resolved.tax_point_date.physical());
    let source = crate::catalog::shared::link_paths::load_columns(
        &mut **tx,
        table_definition_id,
        &needed,
    )
    .await?;
    let sql = format!(
        r#"SELECT source.id,
                  {name_select},
                  {tax_point_date} AS tax_point_date
           FROM {source_sql} source
           WHERE source.id = ANY($1::BIGINT[]) AND source.deleted = FALSE"#,
        name_select = name_select_sql(&resolved.name),
        tax_point_date = resolved.tax_point_date.qualified("source"),
        source_sql = source.read_sql(),
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(source_record_ids)
        .fetch_all(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to load accounting source header: {error}")))?;
    if rows.is_empty() {
        return Ok(HashMap::new());
    }
    let cached_mode = match &resolved.name {
        AccountingNameColumn::Link(column) => {
            Some(link_name_mode(tx, table_definition_id, column.physical()).await?)
        }
        AccountingNameColumn::Text(_) => None,
    };
    let mut headers = HashMap::with_capacity(rows.len());
    for row in rows {
        let id: i64 = row
            .try_get("id")
            .map_err(|error| crate::error::internal(format!("Failed to read source row id: {error}")))?;
        let journal_name =
            resolve_name_from_row(tx, table_definition_id, &resolved.name, cached_mode, &row)
                .await?;
        let tax_point_date = resolved
            .tax_point_date
            .read_from_row(&row, "tax_point_date")?
            .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-51c4bc11fac5"))?;
        headers.insert(id, (journal_name, tax_point_date));
    }
    Ok(headers)
}

async fn load_source_posting(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_definition_id: i64,
    source_record_id: i64,
    definition: &ResolvedAccountingColumns,
    accounting_currency: &str,
) -> Result<(String, Date, i64, ValidatedPosting, Option<IsoMoney>), Status> {
    let mut needed = Vec::with_capacity(7);
    push_name_needed_columns(&definition.name, &mut needed);
    needed.push(definition.account.physical());
    needed.push(definition.tax_point_date.physical());
    needed.push(definition.debit.physical());
    needed.push(definition.credit.physical());
    if let Some(accounting_amount) = &definition.accounting_amount {
        needed.push(accounting_amount.physical());
    }
    let source = crate::catalog::shared::link_paths::load_columns(
        &mut **tx,
        table_definition_id,
        &needed,
    )
    .await?;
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
                  account_row.number AS account_number,
                  account_row.denomination_currency AS account_denomination_currency,
                  {debit} AS debit, {credit} AS credit, {amount} AS accounting_amount
           FROM {source_sql} source
           {account_join}
           WHERE source.id = $1 AND source.deleted = FALSE"#,
        name_select = name_select_sql(&definition.name),
        tax_point_date = definition.tax_point_date.qualified("source"),
        debit = definition.debit.qualified("source"),
        credit = definition.credit.qualified("source"),
        amount = definition.accounting_amount.as_ref().map(|c| c.qualified("source")).unwrap_or_else(|| "NULL".into()),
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

    let journal_name =
        resolve_name_from_row(tx, table_definition_id, &definition.name, None, &row).await?;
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
    let account = row
        .try_get::<Option<AccountNumber>, _>("account_number")
        .map_err(|error| {
            crate::error::internal(format!("Failed to read accounting account number: {error}"))
        })?
        .ok_or_else(|| crate::error::internal(format!("Account {account_id} was not found")))?;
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
    let amount = if currency == accounting_currency {
        Some(posting.lines()[0].money())
    } else {
        definition.accounting_amount.as_ref()
            .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-accounting-amount-column"))?
            .read_from_row_in(&row, "accounting_amount", accounting_currency)?
            // The row moves a foreign amount, so zero only means it is not known yet.
            .filter(|amount| !amount.amount().is_zero())
    };
    Ok((journal_name, tax_point_date, account_id, posting, amount))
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

#[derive(Default)]
struct SourceLineBatch {
    inserted_line_ids: Vec<i64>,
    affected_journals: BTreeSet<i64>,
    next_line_numbers: HashMap<i64, i32>,
    verified_roots: HashSet<i64>,
}

impl SourceLineBatch {
    async fn finish(
        self,
        tx: &mut Transaction<'_, Postgres>,
        relations: &AccountingRelations,
        accounting_currency: Option<&str>,
    ) -> Result<(), Status> {
        if self.inserted_line_ids.is_empty() {
            return Ok(());
        }
        record_journal_lines_with_context(
            tx,
            relations,
            &self.inserted_line_ids,
            accounting_currency,
            None,
        )
        .await?;
        for journal_id in self.affected_journals {
            refresh_journal_totals(tx, relations, journal_id).await?;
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
        }
        Ok(())
    }
}

async fn persist_posting(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    journal_id: i64,
    table_definition_id: i64,
    source_record_id: i64,
    source_row_revision: i64,
    posting_date: Date,
    new: &PlannedLine,
    corrects_line_id: Option<i64>,
    batch: &mut SourceLineBatch,
) -> Result<(), Status> {
    let line = &new.posting.lines()[0];
    let foreign = line.money().currency() != new.accounting_amount.currency();
    let stored = SourceLine {
        id: 0, journal_book_id: journal_id, source_row_revision,
        account_ref: new.account_id, side: line.side().as_str().to_string(),
        amount: *new.accounting_amount.amount(), description: line.description().to_string(),
        original_amount: foreign.then(|| line.amount()),
        original_currency: foreign.then(|| line.currency_code().to_owned()),
        source_component: new.component.storage().to_string(), posting_date: posting_date.to_sqlx(),
        corrects_line_id,
    };
    insert_source_line(tx, relations, table_definition_id, source_record_id, &stored, None, batch).await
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
    source_component: String,
    posting_date: jiff_sqlx::Date,
    corrects_line_id: Option<i64>,
}

async fn insert_source_line(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    table_definition_id: i64, source_record_id: i64, line: &SourceLine,
    reverses_line_id: Option<i64>,
    batch: &mut SourceLineBatch,
) -> Result<(), Status> {
    if let Some(root) = line.corrects_line_id
        && !batch.verified_roots.contains(&root)
    {
        let valid = sqlx::query_scalar!(
            r#"SELECT EXISTS (SELECT 1 FROM journal_lines WHERE schema_id = $1 AND id = $2 AND corrects_line_id IS NULL) AS "exists!""#,
            relations.schema_id(), root,
        ).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if !valid { return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-a5bb604dd666")); }
        batch.verified_roots.insert(root);
    }
    let journal_id = line.journal_book_id;
    let line_number = match batch.next_line_numbers.get_mut(&journal_id) {
        Some(next) => {
            let current = *next;
            *next = current
                .checked_add(1)
                .ok_or_else(|| crate::i18n::status(tonic::Code::OutOfRange, "server-2027d56be049"))?;
            current
        }
        None => {
            let current = sqlx::query_scalar!(
                r#"SELECT COALESCE(MAX(line_number), 0)::INTEGER + 1 AS "line_number!"
                   FROM journal_lines
                   WHERE schema_id = $1 AND journal_book_id = $2"#,
                relations.schema_id(),
                journal_id,
            )
            .fetch_one(&mut **tx)
            .await
            .map_err(|error| crate::error::internal(format!("Failed to number journal line: {error}")))?;
            batch.next_line_numbers.insert(
                journal_id,
                current
                    .checked_add(1)
                    .ok_or_else(|| crate::i18n::status(tonic::Code::OutOfRange, "server-2027d56be049"))?,
            );
            current
        }
    };

    let line_id: i64 = sqlx::query_scalar(
        "INSERT INTO journal_lines
         (schema_id, journal_book_id, line_number, source_table_definition_id,
          source_record_id, source_row_revision, account_ref, side, amount, description,
          original_amount, original_currency, source_component,
          posting_date, corrects_line_id, reverses_line_id)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
         RETURNING id",
    )
    .bind(relations.schema_id())
    .bind(journal_id)
    .bind(line_number)
    .bind(table_definition_id)
    .bind(source_record_id)
    .bind(line.source_row_revision)
    .bind(line.account_ref)
    .bind(line.side.as_str())
    .bind(line.amount)
    .bind(line.description.as_str())
    .bind(line.original_amount)
    .bind(line.original_currency.as_deref())
    .bind(line.source_component.as_str())
    .bind(line.posting_date.to_jiff().to_sqlx())
    .bind(line.corrects_line_id)
    .bind(reverses_line_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| journal_mutation_error("create accounting journal line", error))?;
    batch.inserted_line_ids.push(line_id);
    batch.affected_journals.insert(journal_id);
    Ok(())
}

async fn effective_source_lines(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table: i64, record: i64,
) -> Result<Vec<SourceLine>, Status> {
    let rows = sqlx::query!(
        r#"SELECT line.id, line.journal_book_id, line.source_row_revision, line.account_ref, line.side,
                  line.amount AS "amount: StoredDecimal", line.description,
                  line.original_amount AS "original_amount: StoredDecimal", line.original_currency,
                  line.source_component,
                  line.posting_date AS "posting_date: jiff_sqlx::Date", line.corrects_line_id
           FROM journal_lines line
           WHERE line.schema_id = $1 AND NOT line.deleted AND line.reverses_line_id IS NULL
             AND NOT EXISTS (SELECT 1 FROM journal_lines reversal WHERE reversal.schema_id = $1 AND reversal.reverses_line_id = line.id)
             AND line.source_table_definition_id = $2 AND line.source_record_id = $3
           ORDER BY line.id FOR UPDATE OF line"#,
        schema_id, table, record,
    ).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    rows.into_iter().map(|row| Ok::<_, Status>(SourceLine {
        id: row.id, journal_book_id: row.journal_book_id,
        // Source lines always carry the revision they were posted from.
        source_row_revision: row.source_row_revision
            .ok_or_else(|| crate::error::internal("Source journal line has no source revision"))?,
        account_ref: row.account_ref, side: row.side, amount: row.amount.0, description: row.description,
        original_amount: row.original_amount.map(|amount| amount.0), original_currency: row.original_currency,
        source_component: row.source_component, posting_date: row.posting_date,
        corrects_line_id: row.corrects_line_id,
    })).collect()
}

fn unchanged_line(old: &SourceLine, new: &PlannedLine, plan: &SourcePlan) -> bool {
    let line = &new.posting.lines()[0];
    let foreign = line.money().currency() != new.accounting_amount.currency();
    old.journal_book_id == plan.journal_id
        && old.account_ref == new.account_id
        && old.posting_date.to_jiff() == plan.posting_date
        && old.amount == *new.accounting_amount.amount()
        && old.original_amount == foreign.then(|| line.amount())
        && old.original_currency.as_deref() == foreign.then(|| line.currency_code())
}

async fn append_storno(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    table: i64, record: i64, revision: i64, journal_id: i64, mut old: SourceLine,
    batch: &mut SourceLineBatch,
) -> Result<(), Status> {
    let reverses = old.id;
    old.corrects_line_id = Some(old.corrects_line_id.unwrap_or(old.id));
    old.id = 0;
    old.journal_book_id = journal_id;
    old.source_row_revision = revision;
    old.amount = -old.amount;
    old.original_amount = old.original_amount.map(|amount| -amount);
    insert_source_line(tx, relations, table, record, &old, Some(reverses), batch).await
}

async fn apply_source_plan(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    table: i64, record: i64, revision: i64, plan: &SourcePlan,
    accounting_currency: &str,
) -> Result<(), Status> {
    let mut old_lines = effective_source_lines(tx, relations.schema_id(), table, record).await?;
    if plan.closed && old_lines.len() != plan.lines.len() {
        return Err(closed_source(plan.journal_id));
    }
    let mut batch = SourceLineBatch::default();
    for new in &plan.lines {
        let side = new.posting.lines()[0].side().as_str();
        let old = old_lines.iter().position(|old| old.source_component == new.component.storage() && old.side == side)
            .map(|index| old_lines.remove(index));
        if let Some(old) = &old && unchanged_line(old, new, plan) {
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
            append_storno(tx, relations, table, record, revision, storno_journal, old, &mut batch).await?;
        }
        persist_posting(tx, relations, plan.journal_id, table, record, revision,
            plan.posting_date, new, root, &mut batch).await?;
    }
    for old in old_lines {
        let storno_journal = old.journal_book_id;
        append_storno(tx, relations, table, record, revision, storno_journal, old, &mut batch).await?;
    }
    batch.finish(tx, relations, Some(accounting_currency)).await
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
    reverse_source_lines_with_relations(tx, &relations, table, record, None).await
}

pub(crate) async fn reverse_source_lines_for_enabled_schema(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table: i64,
    record: i64,
) -> Result<(), Status> {
    let lines = effective_source_lines(tx, schema_id, table, record).await?;
    if lines.is_empty() {
        return Ok(());
    }
    let relations = resolve_accounting_relations_for_enabled_schema(tx, schema_id).await?;
    reverse_loaded_source_lines(tx, &relations, table, record, lines, None).await
}

async fn reverse_source_lines_with_relations(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    table: i64,
    record: i64,
    accounting_currency: Option<&str>,
) -> Result<(), Status> {
    let lines = effective_source_lines(tx, relations.schema_id(), table, record).await?;
    reverse_loaded_source_lines(tx, relations, table, record, lines, accounting_currency).await
}

async fn reverse_loaded_source_lines(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    table: i64,
    record: i64,
    lines: Vec<SourceLine>,
    accounting_currency: Option<&str>,
) -> Result<(), Status> {
    if lines.is_empty() {
        return Ok(());
    }
    let mut batch = SourceLineBatch::default();
    let mut checked_journals = HashSet::new();
    for old in lines {
        let journal_id = old.journal_book_id;
        let posting_date = old.posting_date.to_jiff();
        if checked_journals.insert((journal_id, posting_date)) {
            let journal = sqlx::query!(
                "SELECT journal_name, currency FROM journal_books WHERE schema_id = $1 AND id = $2 FOR UPDATE",
                relations.schema_id(), journal_id,
            ).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            resolve_mutable_journal(tx, relations, &journal.journal_name,
                &journal.currency, posting_date, Some(journal_id)).await?;
        }
        append_storno(tx, relations, table, record, old.source_row_revision, journal_id, old, &mut batch).await?;
    }
    batch.finish(tx, relations, accounting_currency).await
}

/// A row on a foreign account without its accounting amount was saved but
/// never posted, so its period must not close.
pub(crate) async fn require_accounting_amounts_until(
    tx: &mut Transaction<'_, Postgres>, schema_id: i64, until: Date,
) -> Result<(), Status> {
    let relations = resolve_accounting_relations_for_schema_id(tx, schema_id).await?;
    let currency = accounting_currency(tx, &relations).await?;
    let accounts = resolve_account_tracking_relation(&mut **tx, relations.profile_name()).await?;
    let tables = sqlx::query!(
        r#"SELECT t.id, t.table_name, a.account_physical_column AS account,
                  a.tax_point_date_physical_column AS date, a.accounting_amount_physical_column AS "amount!"
           FROM table_accounting_definitions a JOIN table_definitions t ON t.id = a.table_definition_id
           WHERE a.schema_id = $1 AND NOT t.deleted AND a.accounting_amount_physical_column IS NOT NULL ORDER BY t.id"#,
        schema_id,
    ).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    let mut missing = Vec::new();
    for table in tables {
        let source = crate::catalog::shared::link_paths::load_columns(
            &mut **tx,
            table.id,
            &[table.account.as_str(), table.date.as_str(), table.amount.as_str()],
        )
        .await?;
        let sql = format!(
            "SELECT source.id FROM {} source JOIN {} account_row ON account_row.id = source.{}
             WHERE NOT source.deleted AND source.{} <= $1 AND COALESCE(source.{}, 0) = 0
               AND account_row.denomination_currency <> $2 ORDER BY source.id",
            source.read_sql(), accounts.table(), quote_identifier(&table.account),
            quote_identifier(&table.date), quote_identifier(&table.amount),
        );
        let ids = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
            .bind(until.to_sqlx()).bind(&currency).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
        missing.extend(ids.into_iter().map(|id| format!("{} #{id}", table.table_name)));
    }
    if missing.is_empty() { return Ok(()) }
    let count = missing.len().to_string();
    missing.truncate(10);
    Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-accounting-amount-missing",
        &[("v0", count), ("v1", missing.join(", "))]))
}
