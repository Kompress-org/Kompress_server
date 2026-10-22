use common::proto::komp_ac::single_entry_accounting as api;
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use rust_decimal::Decimal;
use sqlx::{PgConnection, Row, postgres::PgRow};
use tonic::Status;
use uuid::Uuid;

use super::model::{self, StoredChoice};
use super::posting::{self, Flow, Line, Target};
use crate::column_types::money::{
    format_decimal, money_from_decimal, money_to_proto, optional_money_to_proto,
};
use crate::column_types::stored_decimal;
use crate::column_types::stored_money::read_money;

pub(super) async fn profile(connection: &mut PgConnection, name: &str) -> Result<i64, Status> {
    let schema =
        crate::catalog::shared::table_resolution::require_data_scope(&mut *connection, name)
            .await?;
    crate::capabilities::for_profile_on(&mut *connection, name)
        .await?
        .require_modules(&[super::ID])?;
    lock(connection, schema).await?;
    Ok(schema)
}

/// The profile accounting currency every accounting value is kept in. It is
/// required before the module is enabled and cannot change afterwards.
pub(super) async fn accounting_currency(
    connection: &mut PgConnection,
    schema: i64,
) -> Result<String, Status> {
    sqlx::query_scalar::<_, Option<String>>("SELECT accounting_currency FROM schemas WHERE id = $1")
        .bind(schema)
        .fetch_one(connection)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| {
            Status::failed_precondition(
                "Set the profile accounting currency before using single-entry books",
            )
        })
}

pub(super) async fn lock(connection: &mut PgConnection, schema: i64) -> Result<(), Status> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('single_entry_accounting', $1))")
        .bind(schema)
        .execute(connection)
        .await
        .map_err(crate::error::internal)?;
    Ok(())
}

pub(super) fn field<T>(row: &PgRow, name: &str) -> Result<T, Status>
where
    T: for<'r> sqlx::Decode<'r, sqlx::Postgres> + sqlx::Type<sqlx::Postgres>,
{
    row.try_get(name).map_err(crate::error::internal)
}

pub(super) fn amount(row: &PgRow, name: &str) -> Result<Decimal, Status> {
    stored_decimal::read(row, name).map_err(crate::error::internal)
}

/// The money amount in `name`, padded to `currency`'s decimals.
pub(super) fn money_field(
    row: &PgRow,
    name: &str,
    currency: &str,
) -> Result<Option<common::proto::komp_ac::common::Money>, Status> {
    money_from_decimal(amount(row, name)?, currency)
        .map(|money| Some(money_to_proto(&money)))
        .map_err(crate::error::internal)
}

fn id_text(row: &PgRow, name: &str) -> Result<String, Status> {
    Ok(field::<i64>(row, name)?.to_string())
}
fn optional_id_text(row: &PgRow, name: &str) -> Result<String, Status> {
    Ok(field::<Option<i64>>(row, name)?
        .map(|value| value.to_string())
        .unwrap_or_default())
}
fn date_text(row: &PgRow, name: &str) -> Result<String, Status> {
    Ok(field::<jiff_sqlx::Date>(row, name)?.to_jiff().to_string())
}
fn timestamp_text(row: &PgRow, name: &str) -> Result<String, Status> {
    Ok(field::<jiff_sqlx::Timestamp>(row, name)?
        .to_jiff()
        .to_string())
}

pub(super) fn source(row: &PgRow) -> Result<Option<api::SourceRecord>, Status> {
    match (
        field::<Option<i64>>(row, "source_table_id")?,
        field::<Option<i64>>(row, "source_record_id")?,
        field::<Option<i64>>(row, "source_revision")?,
    ) {
        (None, None, None) => Ok(None),
        (Some(table), Some(record), Some(revision)) => Ok(Some(api::SourceRecord {
            table_id: table.to_string(),
            record_id: record.to_string(),
            revision: revision.to_string(),
        })),
        _ => Err(Status::data_loss("Incomplete single-entry source record")),
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Source {
    pub table: i64,
    pub record: i64,
    pub revision: i64,
}

pub(super) async fn validate_source(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    source: Option<&api::SourceRecord>,
) -> Result<Option<Source>, Status> {
    let Some(source) = source else {
        return Ok(None);
    };
    let source = Source {
        table: model::id(&source.table_id, "source table")?,
        record: model::id(&source.record_id, "source record")?,
        revision: model::id(&source.revision, "source revision")?,
    };
    crate::auth::rbac::authorize_catalogue_read_on(&mut *connection, role, source.table).await?;
    let table = crate::catalog::shared::table_source::load(&mut *connection, source.table).await?;
    if table.schema_id != schema {
        return Err(Status::invalid_argument(
            "The source record must belong to the same profile",
        ));
    }
    let revision: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT row_revision FROM {} source WHERE id = $1 AND deleted = FALSE",
        table.read_sql(),
    )))
    .bind(source.record)
    .fetch_optional(connection)
    .await
    .map_err(crate::error::internal)?;
    if revision != Some(source.revision) {
        return Err(Status::failed_precondition(
            "The source record has changed; reload it before recording the transaction",
        ));
    }
    Ok(Some(source))
}

#[derive(Clone, Copy)]
pub(super) struct Period {
    pub id: i64,
    pub starts_on: Date,
    pub ends_on: Date,
    pub state: api::PeriodState,
}

pub(super) async fn period(
    connection: &mut PgConnection,
    schema: i64,
    id: i64,
) -> Result<Period, Status> {
    let row = sqlx::query("SELECT id, starts_on, ends_on, state FROM single_entry_periods WHERE schema_id = $1 AND id = $2")
        .bind(schema).bind(id).fetch_optional(connection).await.map_err(crate::error::internal)?
        .ok_or_else(|| Status::not_found("Single-entry period not found"))?;
    Ok(Period {
        id,
        starts_on: field::<jiff_sqlx::Date>(&row, "starts_on")?.to_jiff(),
        ends_on: field::<jiff_sqlx::Date>(&row, "ends_on")?.to_jiff(),
        state: api::PeriodState::from_storage(&field::<String>(&row, "state")?)?,
    })
}

pub(super) async fn open_period(
    connection: &mut PgConnection,
    schema: i64,
    id: i64,
) -> Result<Period, Status> {
    let period = period(connection, schema, id).await?;
    if period.state != api::PeriodState::Open {
        return Err(Status::failed_precondition(
            "The single-entry period is closed",
        ));
    }
    Ok(period)
}

pub(super) async fn require_open_date(
    connection: &mut PgConnection,
    schema: i64,
    date: Date,
) -> Result<Period, Status> {
    let id: Option<i64> = sqlx::query_scalar("SELECT id FROM single_entry_periods WHERE schema_id = $1 AND starts_on <= $2 AND ends_on >= $2")
        .bind(schema).bind(date.to_sqlx()).fetch_optional(&mut *connection).await.map_err(crate::error::internal)?;
    open_period(
        connection,
        schema,
        id.ok_or_else(|| {
            Status::failed_precondition("Open an accounting period covering this date")
        })?,
    )
    .await
}

pub(super) async fn periods(
    connection: &mut PgConnection,
    schema: i64,
) -> Result<Vec<api::Period>, Status> {
    sqlx::query("SELECT id, starts_on, ends_on, state, closed_at FROM single_entry_periods WHERE schema_id = $1 ORDER BY starts_on")
        .bind(schema).fetch_all(connection).await.map_err(crate::error::internal)?.iter().map(|row| {
            Ok(api::Period { id: id_text(row, "id")?, starts_on: date_text(row, "starts_on")?, ends_on: date_text(row, "ends_on")?,
                state: api::PeriodState::from_storage(&field::<String>(row, "state")?)? as i32,
                closed_at: field::<Option<jiff_sqlx::Timestamp>>(row, "closed_at")?.map(|value| value.to_jiff().to_string()).unwrap_or_default() })
        }).collect()
}

pub(super) async fn cash_account(
    connection: &mut PgConnection,
    schema: i64,
    id: i64,
    as_of: Option<Date>,
) -> Result<api::CashAccount, Status> {
    let accounting = accounting_currency(&mut *connection, schema).await?;
    let row = sqlx::query(
        "SELECT account.id, account.name, account.kind, account.currency, account.iban, account.line_id, account.overdraft_line_id,
                COALESCE(SUM(line.amount), 0) AS balance, COALESCE(SUM(line.amount_accounting), 0) AS balance_accounting
         FROM single_entry_cash_accounts account
         LEFT JOIN (single_entry_posting_lines line JOIN single_entry_postings posting ON posting.schema_id = line.schema_id AND posting.id = line.posting_id)
           ON line.schema_id = account.schema_id AND line.cash_account_id = account.id AND ($3::DATE IS NULL OR posting.booked_on <= $3)
         WHERE account.schema_id = $1 AND account.id = $2 GROUP BY account.id",
    ).bind(schema).bind(id).bind(as_of.map(|date| date.to_sqlx())).fetch_optional(connection).await.map_err(crate::error::internal)?
        .ok_or_else(|| Status::not_found("Cash or bank account not found"))?;
    Ok(api::CashAccount {
        line_id: id_text(&row, "line_id")?,
        overdraft_line_id: optional_id_text(&row, "overdraft_line_id")?,
        id: id_text(&row, "id")?,
        name: field(&row, "name")?,
        kind: api::CashAccountKind::from_storage(&field::<String>(&row, "kind")?)? as i32,
        currency: field(&row, "currency")?,
        iban: field(&row, "iban")?,
        balance: money_field(&row, "balance", &field::<String>(&row, "currency")?)?,
        balance_accounting: money_field(&row, "balance_accounting", &accounting)?,
    })
}

pub(super) fn category_from_row(row: &PgRow) -> Result<api::Category, Status> {
    Ok(api::Category {
        id: id_text(row, "id")?,
        name: field(row, "name")?,
        kind: api::CategoryKind::from_storage(&field::<String>(row, "kind")?)? as i32,
        line_id: optional_id_text(row, "line_id")?,
        archived: field(row, "archived")?,
        revision: id_text(row, "row_revision")?,
    })
}

pub(super) async fn category(
    connection: &mut PgConnection,
    schema: i64,
    id: i64,
) -> Result<api::Category, Status> {
    let row = sqlx::query("SELECT id, name, kind, line_id, archived, row_revision FROM single_entry_categories WHERE schema_id = $1 AND id = $2")
        .bind(schema).bind(id).fetch_optional(connection).await.map_err(crate::error::internal)?
        .ok_or_else(|| Status::not_found("Income or expense category not found"))?;
    category_from_row(&row)
}

pub(super) async fn categories(
    connection: &mut PgConnection,
    schema: i64,
) -> Result<Vec<api::Category>, Status> {
    sqlx::query("SELECT id, name, kind, line_id, archived, row_revision FROM single_entry_categories WHERE schema_id = $1 ORDER BY kind DESC, name, id")
        .bind(schema).fetch_all(connection).await.map_err(crate::error::internal)?
        .iter().map(category_from_row).collect()
}

pub(super) fn book_class_from_row(row: &PgRow) -> Result<api::BookClass, Status> {
    Ok(api::BookClass {
        id: id_text(row, "id")?,
        name: field(row, "name")?,
        book: api::ClassBook::from_storage(&field::<String>(row, "book")?)? as i32,
        line_id: id_text(row, "line_id")?,
        archived: field(row, "archived")?,
        revision: id_text(row, "row_revision")?,
    })
}

pub(super) async fn book_class(
    connection: &mut PgConnection,
    schema: i64,
    id: i64,
) -> Result<api::BookClass, Status> {
    let row = sqlx::query("SELECT id, name, book, line_id, archived, row_revision FROM single_entry_book_classes WHERE schema_id = $1 AND id = $2")
        .bind(schema).bind(id).fetch_optional(connection).await.map_err(crate::error::internal)?
        .ok_or_else(|| Status::not_found("Register, receivable or payable class not found"))?;
    book_class_from_row(&row)
}

pub(super) async fn book_classes(
    connection: &mut PgConnection,
    schema: i64,
) -> Result<Vec<api::BookClass>, Status> {
    sqlx::query("SELECT id, name, book, line_id, archived, row_revision FROM single_entry_book_classes WHERE schema_id = $1 ORDER BY book, name, id")
        .bind(schema).fetch_all(connection).await.map_err(crate::error::internal)?
        .iter().map(book_class_from_row).collect()
}

fn form_line_from_row(row: &PgRow) -> Result<api::FormLine, Status> {
    Ok(api::FormLine {
        id: id_text(row, "id")?,
        revision: id_text(row, "row_revision")?,
        statement: api::Statement::from_storage(&field::<String>(row, "statement")?)? as i32,
        form_row: field(row, "form_row")?,
        label: field(row, "label")?,
        section: field::<Option<String>>(row, "section")?
            .map(|value| api::LineSection::from_storage(&value))
            .transpose()?
            .map_or(0, |value| value as i32),
        parts: Vec::new(),
        archived: field(row, "archived")?,
    })
}

/// The lines of the statement form with their total parts, in form order.
pub(super) async fn form_lines(
    connection: &mut PgConnection,
    schema: i64,
) -> Result<Vec<api::FormLine>, Status> {
    let mut lines: Vec<api::FormLine> = sqlx::query(
        "SELECT id, row_revision, statement, form_row, label, section, archived FROM single_entry_form_lines WHERE schema_id = $1 ORDER BY statement DESC, archived, form_row, id",
    ).bind(schema).fetch_all(&mut *connection).await.map_err(crate::error::internal)?
        .iter().map(form_line_from_row).collect::<Result<_, _>>()?;
    let parts: Vec<(i64, i64, bool)> = sqlx::query_as("SELECT line_id, part_id, subtract FROM single_entry_form_line_parts WHERE schema_id = $1 ORDER BY line_id, part_id")
        .bind(schema).fetch_all(connection).await.map_err(crate::error::internal)?;
    for (line, part, subtract) in parts {
        let line = lines
            .iter_mut()
            .find(|value| value.id == line.to_string())
            .ok_or_else(|| Status::data_loss("A statement form total part has no line"))?;
        line.parts.push(api::FormLinePart {
            line_id: part.to_string(),
            subtract,
        });
    }
    Ok(lines)
}

pub(super) async fn form_line(
    connection: &mut PgConnection,
    schema: i64,
    id: i64,
) -> Result<api::FormLine, Status> {
    form_lines(connection, schema)
        .await?
        .into_iter()
        .find(|line| line.id == id.to_string())
        .ok_or_else(|| Status::not_found("Statement form line not found"))
}

fn revaluation_rule_from_row(row: &PgRow) -> Result<api::RevaluationRule, Status> {
    Ok(api::RevaluationRule {
        id: id_text(row, "id")?,
        revision: id_text(row, "row_revision")?,
        cash_account_id: optional_id_text(row, "cash_account_id")?,
        class_id: optional_id_text(row, "class_id")?,
        mode: api::RevaluationMode::from_storage(&field::<String>(row, "mode")?)? as i32,
        reason: field(row, "reason")?,
        rate_policy: field::<Option<String>>(row, "rate_policy")?
            .map(|value| api::RatePolicy::from_storage(&value))
            .transpose()?
            .map_or(0, |value| value as i32),
        rate_source: field(row, "rate_source")?,
        gain_category_id: optional_id_text(row, "gain_category_id")?,
        loss_category_id: optional_id_text(row, "loss_category_id")?,
    })
}

const RULE_COLUMNS: &str = "id, row_revision, cash_account_id, class_id, mode, reason, rate_policy, rate_source, gain_category_id, loss_category_id";

pub(super) async fn revaluation_rule(
    connection: &mut PgConnection,
    schema: i64,
    id: i64,
) -> Result<api::RevaluationRule, Status> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {RULE_COLUMNS} FROM single_entry_revaluation_rules WHERE schema_id = $1 AND id = $2"
    )))
    .bind(schema)
    .bind(id)
    .fetch_optional(connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| Status::not_found("Revaluation rule not found"))?;
    revaluation_rule_from_row(&row)
}

pub(super) async fn revaluation_rules(
    connection: &mut PgConnection,
    schema: i64,
) -> Result<Vec<api::RevaluationRule>, Status> {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {RULE_COLUMNS} FROM single_entry_revaluation_rules WHERE schema_id = $1 ORDER BY id"
    )))
    .bind(schema)
    .fetch_all(connection)
    .await
    .map_err(crate::error::internal)?
    .iter()
    .map(revaluation_rule_from_row)
    .collect()
}

/// The lines of a posting as the engine reads them.
pub(super) async fn lines(
    connection: &mut PgConnection,
    schema: i64,
    posting_id: i64,
) -> Result<Vec<Line>, Status> {
    let rows = sqlx::query(
        "SELECT line.cash_account_id, line.transfer_reference, line.obligation_id, line.register_item_id, line.category_id,
                category.kind AS category_kind, line.amount, line.amount_accounting, line.quantity,
                COALESCE(account.currency, obligation.currency, profile.accounting_currency) AS currency,
                profile.accounting_currency
         FROM single_entry_posting_lines line
         JOIN schemas profile ON profile.id = line.schema_id
         LEFT JOIN single_entry_cash_accounts account ON account.schema_id = line.schema_id AND account.id = line.cash_account_id
         LEFT JOIN single_entry_obligations obligation ON obligation.schema_id = line.schema_id AND obligation.id = line.obligation_id
         LEFT JOIN single_entry_categories category ON category.schema_id = line.schema_id AND category.id = line.category_id
         WHERE line.schema_id = $1 AND line.posting_id = $2 ORDER BY line.id",
    ).bind(schema).bind(posting_id).fetch_all(connection).await.map_err(crate::error::internal)?;
    rows.iter()
        .map(|row| {
            let target = match (
                field::<Option<i64>>(row, "cash_account_id")?,
                field::<Option<String>>(row, "transfer_reference")?,
                field::<Option<i64>>(row, "obligation_id")?,
                field::<Option<i64>>(row, "register_item_id")?,
                field::<Option<i64>>(row, "category_id")?,
            ) {
                (Some(id), None, None, None, None) => Target::Cash(id),
                (None, Some(reference), None, None, None) => Target::Transit(reference),
                (None, None, Some(id), None, None) => Target::Obligation(id),
                (None, None, None, Some(id), None) => Target::Register(id),
                (None, None, None, None, Some(id)) => {
                    let kind =
                        api::CategoryKind::from_storage(&field::<String>(row, "category_kind")?)?;
                    Target::Category(id, Flow::from_api(kind)?)
                }
                _ => {
                    return Err(Status::data_loss(
                        "A single-entry posting line has no single target",
                    ));
                }
            };
            let accounting: Option<String> = field(row, "accounting_currency")?;
            let accounting = accounting.ok_or_else(|| {
                Status::data_loss("Single-entry books have no accounting currency")
            })?;
            let mut line = Line::new(target, read_money(row, "amount_accounting", &accounting)?)?;
            let currency: String = field(row, "currency")?;
            if currency != accounting {
                line = line.with_foreign(read_money(row, "amount", &currency)?)?;
            }
            if let Some(quantity) =
                stored_decimal::read_optional(row, "quantity").map_err(crate::error::internal)?
            {
                line = line.with_quantity(quantity)?;
            }
            Ok(line)
        })
        .collect()
}

pub(super) fn line_to_proto(line: &Line) -> api::PostingLine {
    let mut result = api::PostingLine {
        amount_accounting: Some(money_to_proto(&line.amount_accounting())),
        amount: optional_money_to_proto(line.foreign().as_ref()),
        quantity: line
            .quantity()
            .map(|quantity| format_decimal(&quantity))
            .unwrap_or_default(),
        ..Default::default()
    };
    match line.target() {
        Target::Cash(id) => {
            result.target = api::LineTarget::CashAccount as i32;
            result.item_id = id.to_string();
        }
        Target::Transit(reference) => {
            result.target = api::LineTarget::Transit as i32;
            result.transfer_reference = reference.clone();
        }
        Target::Obligation(id) => {
            result.target = api::LineTarget::Obligation as i32;
            result.item_id = id.to_string();
        }
        Target::Register(id) => {
            result.target = api::LineTarget::RegisterItem as i32;
            result.item_id = id.to_string();
        }
        Target::Category(id, _) => {
            result.target = api::LineTarget::Category as i32;
            result.category_id = id.to_string();
        }
    }
    result
}

pub(super) async fn posting(
    connection: &mut PgConnection,
    schema: i64,
    id: i64,
) -> Result<api::Posting, Status> {
    let row = sqlx::query("SELECT * FROM single_entry_postings WHERE schema_id = $1 AND id = $2")
        .bind(schema)
        .bind(id)
        .fetch_optional(&mut *connection)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| Status::not_found("Single-entry posting not found"))?;
    let lines = lines(connection, schema, id).await?;
    Ok(api::Posting {
        id: id.to_string(),
        period_id: id_text(&row, "period_id")?,
        booked_on: date_text(&row, "booked_on")?,
        document_number: field(&row, "document_number")?,
        description: field(&row, "description")?,
        kind: posting::Kind::from_storage(&field::<String>(&row, "kind")?)?.to_api() as i32,
        lines: lines.iter().map(line_to_proto).collect(),
        exchange_rate: stored_decimal::read_optional(&row, "exchange_rate")
            .map_err(crate::error::internal)?
            .map(|rate| format_decimal(&rate))
            .unwrap_or_default(),
        exchange_rate_evidence: field(&row, "exchange_rate_evidence")?,
        reverses_posting_id: optional_id_text(&row, "reverses_posting_id")?,
        closes_posting_id: optional_id_text(&row, "closes_posting_id")?,
        source: source(&row)?,
        created_at: timestamp_text(&row, "created_at")?,
    })
}

/// The closing operation that completes posting `id`, or the reversal of that
/// closing operation when `id` reverses the posting it completes.
pub(super) async fn linked_closing(
    connection: &mut PgConnection,
    schema: i64,
    id: &str,
) -> Result<Option<String>, Status> {
    let linked: Option<i64> = sqlx::query_scalar(
        "SELECT id FROM single_entry_postings WHERE schema_id = $1 AND (closes_posting_id = $2
             OR reverses_posting_id IN (SELECT closing.id FROM single_entry_postings closing JOIN single_entry_postings reversal
                 ON reversal.schema_id = closing.schema_id AND reversal.reverses_posting_id = closing.closes_posting_id
                 WHERE closing.schema_id = $1 AND reversal.id = $2))",
    ).bind(schema).bind(model::id(id, "posting")?).fetch_optional(connection).await.map_err(crate::error::internal)?;
    Ok(linked.map(|id| id.to_string()))
}

pub(super) async fn obligation(
    connection: &mut PgConnection,
    schema: i64,
    id: i64,
    as_of: Option<Date>,
) -> Result<api::Obligation, Status> {
    let accounting = accounting_currency(&mut *connection, schema).await?;
    let row = sqlx::query(
        "SELECT obligation.*, COALESCE(SUM(line.amount), 0) AS outstanding, COALESCE(SUM(line.amount_accounting), 0) AS outstanding_accounting
         FROM single_entry_obligations obligation
         LEFT JOIN (single_entry_posting_lines line JOIN single_entry_postings posting ON posting.schema_id = line.schema_id AND posting.id = line.posting_id)
           ON line.schema_id = obligation.schema_id AND line.obligation_id = obligation.id AND ($3::DATE IS NULL OR posting.booked_on <= $3)
         WHERE obligation.schema_id = $1 AND obligation.id = $2 GROUP BY obligation.id",
    ).bind(schema).bind(id).bind(as_of.map(|date| date.to_sqlx())).fetch_optional(connection).await.map_err(crate::error::internal)?
        .ok_or_else(|| Status::not_found("Receivable or payable not found"))?;
    Ok(api::Obligation {
        id: id.to_string(),
        revision: id_text(&row, "revision")?,
        kind: api::ObligationKind::from_storage(&field::<String>(&row, "kind")?)? as i32,
        document_number: field(&row, "document_number")?,
        counterparty: field(&row, "counterparty")?,
        issued_on: date_text(&row, "issued_on")?,
        due_on: date_text(&row, "due_on")?,
        description: field(&row, "description")?,
        currency: field(&row, "currency")?,
        outstanding: money_field(&row, "outstanding", &field::<String>(&row, "currency")?)?,
        outstanding_accounting: money_field(&row, "outstanding_accounting", &accounting)?,
        line_id: optional_id_text(&row, "line_id")?,
        class_id: id_text(&row, "class_id")?,
        source: source(&row)?,
    })
}

pub(super) async fn register_item(
    connection: &mut PgConnection,
    schema: i64,
    id: i64,
    as_of: Option<Date>,
) -> Result<api::RegisterItem, Status> {
    let accounting = accounting_currency(&mut *connection, schema).await?;
    let row = sqlx::query(
        "SELECT item.id, item.class_id, item.name, item.reference, item.description, item.quantity_unit,
                COALESCE(SUM(line.quantity), 0) AS quantity, COALESCE(SUM(line.amount_accounting), 0) AS value_accounting
         FROM single_entry_register_items item
         LEFT JOIN (single_entry_posting_lines line JOIN single_entry_postings posting ON posting.schema_id = line.schema_id AND posting.id = line.posting_id)
           ON line.schema_id = item.schema_id AND line.register_item_id = item.id AND ($3::DATE IS NULL OR posting.booked_on <= $3)
         WHERE item.schema_id = $1 AND item.id = $2 GROUP BY item.id",
    ).bind(schema).bind(id).bind(as_of.map(|date| date.to_sqlx())).fetch_optional(connection).await.map_err(crate::error::internal)?
        .ok_or_else(|| Status::not_found("Auxiliary register item not found"))?;
    Ok(api::RegisterItem {
        id: id.to_string(),
        class_id: id_text(&row, "class_id")?,
        name: field(&row, "name")?,
        reference: field(&row, "reference")?,
        description: field(&row, "description")?,
        quantity_unit: field(&row, "quantity_unit")?,
        quantity: format_decimal(&amount(&row, "quantity")?),
        value_accounting: money_field(&row, "value_accounting", &accounting)?,
    })
}

pub(super) fn fingerprint(value: &impl serde::Serialize) -> Result<String, Status> {
    Ok(crate::digest::sha256_hex(
        &serde_json::to_vec(value).map_err(crate::error::internal)?,
    ))
}

#[derive(Clone, Copy)]
pub(super) enum Operation {
    Post,
    Reverse,
    Revalue,
    SaveInventoryCount,
}

impl Operation {
    fn storage(self) -> &'static str {
        match self {
            Self::Post => "post",
            Self::Reverse => "reverse",
            Self::Revalue => "revalue",
            Self::SaveInventoryCount => "save_inventory_count",
        }
    }
}

pub(super) struct RequestKey {
    key: Uuid,
    operation: Operation,
    fingerprint: String,
    actor: Uuid,
}

impl RequestKey {
    pub(super) fn new(
        key: &str,
        operation: Operation,
        input: &impl serde::Serialize,
        actor: Uuid,
    ) -> Result<Self, Status> {
        Ok(Self {
            key: key
                .parse()
                .map_err(|_| Status::invalid_argument("A request key must be a UUID"))?,
            operation,
            fingerprint: fingerprint(input)?,
            actor,
        })
    }

    pub(super) async fn existing(
        &self,
        connection: &mut PgConnection,
        schema: i64,
    ) -> Result<Option<i64>, Status> {
        let row = sqlx::query("SELECT operation, fingerprint, actor_id, result_id FROM single_entry_requests WHERE schema_id = $1 AND request_key = $2")
            .bind(schema).bind(self.key).fetch_optional(connection).await.map_err(crate::error::internal)?;
        let Some(row) = row else {
            return Ok(None);
        };
        if field::<String>(&row, "operation")? != self.operation.storage()
            || field::<String>(&row, "fingerprint")? != self.fingerprint
            || field::<Uuid>(&row, "actor_id")? != self.actor
        {
            return Err(Status::already_exists(
                "The request key was already used for another operation",
            ));
        }
        Ok(Some(field(&row, "result_id")?))
    }

    pub(super) async fn complete(
        &self,
        connection: &mut PgConnection,
        schema: i64,
        id: i64,
    ) -> Result<(), Status> {
        sqlx::query("INSERT INTO single_entry_requests (schema_id, request_key, operation, fingerprint, result_id, actor_id) VALUES ($1, $2, $3, $4, $5, $6)")
            .bind(schema).bind(self.key).bind(self.operation.storage()).bind(&self.fingerprint).bind(id).bind(self.actor)
            .execute(connection).await.map_err(crate::error::internal)?;
        Ok(())
    }
}
