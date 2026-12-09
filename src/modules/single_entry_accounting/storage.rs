use common::proto::kompress::single_entry_accounting as api;
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use sqlx::{PgConnection, Row, postgres::PgRow};
use tonic::Status;
use uuid::Uuid;

use super::model::{self, StoredChoice};
use super::posting::{self, Flow, Line, Target};
use crate::column_types::money::{
    format_decimal, money_from_decimal, money_to_proto, optional_money_to_proto,
};
use crate::column_types::stored_decimal::StoredDecimal;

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
    crate::catalog::repo::profiles::accounting_currency_by_id(connection, schema)
        .await
        .and_then(crate::catalog::repo::required)
        .map_err(crate::error::internal)?
        .ok_or_else(|| {
            crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-b50abb83394d",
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

pub(super) fn money_field(
    amount: StoredDecimal,
    currency: &str,
) -> Result<Option<common::proto::kompress::common::Money>, Status> {
    money_from_decimal(amount.0, currency)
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
fn source(
    table: Option<i64>,
    record: Option<i64>,
    revision: Option<i64>,
) -> Result<Option<api::SourceRecord>, Status> {
    match (table, record, revision) {
        (None, None, None) => Ok(None),
        (Some(table), Some(record), Some(revision)) => Ok(Some(api::SourceRecord {
            table_id: table.to_string(),
            record_id: record.to_string(),
            revision: revision.to_string(),
        })),
        _ => Err(crate::i18n::status(tonic::Code::DataLoss, "server-176fe0b32911")),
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
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-4d9fd2fd0bd6",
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
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-f9a195d62c39",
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
    let row = sqlx::query!(r#"SELECT starts_on AS "starts_on: jiff_sqlx::Date", ends_on AS "ends_on: jiff_sqlx::Date", state FROM se_periods WHERE schema_id = $1 AND id = $2"#, schema, id).fetch_optional(connection).await.map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-78cf4fcf33a4"))?;
    Ok(Period {
        id,
        starts_on: row.starts_on.to_jiff(),
        ends_on: row.ends_on.to_jiff(),
        state: api::PeriodState::from_storage(&row.state)?,
    })
}

pub(super) async fn open_period(
    connection: &mut PgConnection,
    schema: i64,
    id: i64,
) -> Result<Period, Status> {
    let period = period(connection, schema, id).await?;
    if period.state != api::PeriodState::Open {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-92ffebcbc52d",
        ));
    }
    Ok(period)
}

pub(super) async fn require_open_date(
    connection: &mut PgConnection,
    schema: i64,
    date: Date,
) -> Result<Period, Status> {
    let id: Option<i64> = sqlx::query_scalar!("SELECT id FROM se_periods WHERE schema_id = $1 AND starts_on <= $2 AND ends_on >= $2", schema, date.to_sqlx() as _).fetch_optional(&mut *connection).await.map_err(crate::error::internal)?;
    open_period(
        connection,
        schema,
        id.ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-aab72da9fa8e")
        })?,
    )
    .await
}

pub(super) async fn periods(
    connection: &mut PgConnection,
    schema: i64,
) -> Result<Vec<api::Period>, Status> {
    sqlx::query!(r#"SELECT id, starts_on AS "starts_on: jiff_sqlx::Date", ends_on AS "ends_on: jiff_sqlx::Date",
                  state, closed_at AS "closed_at: jiff_sqlx::Timestamp" FROM se_periods WHERE schema_id = $1 ORDER BY starts_on"#, schema).fetch_all(connection).await.map_err(crate::error::internal)?.iter().map(|row| {
            Ok(api::Period { id: row.id.to_string(), starts_on: row.starts_on.to_jiff().to_string(), ends_on: row.ends_on.to_jiff().to_string(),
                state: api::PeriodState::from_storage(&row.state)? as i32,
                closed_at: row.closed_at.map(|value| value.to_jiff().to_string()).unwrap_or_default() })
        }).collect()
}

pub(super) async fn cash_account(
    connection: &mut PgConnection,
    schema: i64,
    id: i64,
    as_of: Option<Date>,
) -> Result<api::CashAccount, Status> {
    let accounting = accounting_currency(&mut *connection, schema).await?;
    let row = sqlx::query!(
        r#"SELECT account.id, account.name, account.kind, account.currency, account.iban, account.line_id, account.overdraft_line_id,
                   COALESCE(SUM(line.amount), 0) AS "balance!: StoredDecimal",
                   COALESCE(SUM(line.amount_accounting), 0) AS "balance_accounting!: StoredDecimal"
         FROM se_cash_accounts account
         LEFT JOIN (se_posting_lines line JOIN se_postings posting ON posting.schema_id = line.schema_id AND posting.id = line.posting_id)
           ON line.schema_id = account.schema_id AND line.cash_account_id = account.id AND ($3::DATE IS NULL OR posting.booked_on <= $3)
         WHERE account.schema_id = $1 AND account.id = $2 GROUP BY account.id"#,
        schema, id, as_of.map(|date| date.to_sqlx()) as _,
    ).fetch_optional(connection).await.map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-68f29fff2369"))?;
    Ok(api::CashAccount {
        line_id: row.line_id.to_string(),
        overdraft_line_id: row.overdraft_line_id.map(|value| value.to_string()).unwrap_or_default(),
        id: row.id.to_string(),
        name: row.name,
        kind: api::CashAccountKind::from_storage(&row.kind)? as i32,
        iban: row.iban,
        balance: money_field(row.balance, &row.currency)?,
        balance_accounting: money_field(row.balance_accounting, &accounting)?,
        currency: row.currency,
    })
}

struct CategoryRow {
    id: i64,
    name: String,
    kind: String,
    line_id: Option<i64>,
    archived: bool,
    row_revision: i64,
}

fn category_from_row(row: CategoryRow) -> Result<api::Category, Status> {
    Ok(api::Category {
        id: row.id.to_string(),
        name: row.name,
        kind: api::CategoryKind::from_storage(&row.kind)? as i32,
        line_id: row.line_id.map(|value| value.to_string()).unwrap_or_default(),
        archived: row.archived,
        revision: row.row_revision.to_string(),
    })
}

pub(super) async fn category(
    connection: &mut PgConnection,
    schema: i64,
    id: i64,
) -> Result<api::Category, Status> {
    let row = sqlx::query_as!(CategoryRow, "SELECT id, name, kind, line_id, archived, row_revision FROM se_categories WHERE schema_id = $1 AND id = $2", schema, id).fetch_optional(connection).await.map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-68d1cff74358"))?;
    category_from_row(row)
}

pub(super) async fn categories(
    connection: &mut PgConnection,
    schema: i64,
) -> Result<Vec<api::Category>, Status> {
    sqlx::query_as!(CategoryRow, "SELECT id, name, kind, line_id, archived, row_revision FROM se_categories WHERE schema_id = $1 ORDER BY kind DESC, name, id", schema).fetch_all(connection).await.map_err(crate::error::internal)?
        .into_iter().map(category_from_row).collect()
}

struct BookClassRow {
    id: i64,
    name: String,
    book: String,
    line_id: i64,
    archived: bool,
    row_revision: i64,
}

fn book_class_from_row(row: BookClassRow) -> Result<api::BookClass, Status> {
    Ok(api::BookClass {
        id: row.id.to_string(),
        name: row.name,
        book: api::ClassBook::from_storage(&row.book)? as i32,
        line_id: row.line_id.to_string(),
        archived: row.archived,
        revision: row.row_revision.to_string(),
    })
}

pub(super) async fn book_class(
    connection: &mut PgConnection,
    schema: i64,
    id: i64,
) -> Result<api::BookClass, Status> {
    let row = sqlx::query_as!(BookClassRow, "SELECT id, name, book, line_id, archived, row_revision FROM se_book_classes WHERE schema_id = $1 AND id = $2", schema, id).fetch_optional(connection).await.map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-e744f94fbda1"))?;
    book_class_from_row(row)
}

pub(super) async fn book_classes(
    connection: &mut PgConnection,
    schema: i64,
) -> Result<Vec<api::BookClass>, Status> {
    sqlx::query_as!(BookClassRow, "SELECT id, name, book, line_id, archived, row_revision FROM se_book_classes WHERE schema_id = $1 ORDER BY book, name, id", schema).fetch_all(connection).await.map_err(crate::error::internal)?
        .into_iter().map(book_class_from_row).collect()
}

/// The lines of the statement form with their total parts, in form order.
pub(super) async fn form_lines(
    connection: &mut PgConnection,
    schema: i64,
) -> Result<Vec<api::FormLine>, Status> {
    let mut lines: Vec<api::FormLine> = sqlx::query!(
        "SELECT id, row_revision, statement, form_row, label, section, archived FROM se_form_lines WHERE schema_id = $1 ORDER BY statement DESC, archived, form_row, id",
        schema,
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    .into_iter()
    .map(|row| {
        Ok(api::FormLine {
            id: row.id.to_string(),
            revision: row.row_revision.to_string(),
            statement: api::Statement::from_storage(&row.statement)? as i32,
            form_row: row.form_row,
            label: row.label,
            section: row.section
                .map(|value| api::LineSection::from_storage(&value))
                .transpose()?
                .map_or(0, |value| value as i32),
            parts: Vec::new(),
            archived: row.archived,
        })
    })
    .collect::<Result<_, Status>>()?;
    let parts = sqlx::query!("SELECT line_id, part_id, subtract FROM se_form_parts WHERE schema_id = $1 ORDER BY line_id, part_id", schema).fetch_all(connection).await.map_err(crate::error::internal)?;
    for part in parts {
        let line = lines
            .iter_mut()
            .find(|value| value.id == part.line_id.to_string())
            .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-9badba708806"))?;
        line.parts.push(api::FormLinePart {
            line_id: part.part_id.to_string(),
            subtract: part.subtract,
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
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-68a233a87580"))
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
        "SELECT {RULE_COLUMNS} FROM se_fx_rules WHERE schema_id = $1 AND id = $2"
    )))
    .bind(schema)
    .bind(id)
    .fetch_optional(connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-267a564d6e5c"))?;
    revaluation_rule_from_row(&row)
}

pub(super) async fn revaluation_rules(
    connection: &mut PgConnection,
    schema: i64,
) -> Result<Vec<api::RevaluationRule>, Status> {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {RULE_COLUMNS} FROM se_fx_rules WHERE schema_id = $1 ORDER BY id"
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
    let rows = sqlx::query!(
        r#"SELECT line.cash_account_id, line.transfer_reference, line.obligation_id, line.register_item_id, line.category_id,
                category.kind AS "category_kind?",
                CASE WHEN COALESCE(account.currency, obligation.currency, profile.accounting_currency) <> profile.accounting_currency
                     THEN line.amount END AS "foreign_amount?: StoredDecimal",
                line.amount_accounting AS "amount_accounting: StoredDecimal", line.quantity AS "quantity: StoredDecimal",
                COALESCE(account.currency, obligation.currency, profile.accounting_currency) AS currency,
                profile.accounting_currency
         FROM se_posting_lines line
         JOIN schemas profile ON profile.id = line.schema_id
         LEFT JOIN se_cash_accounts account ON account.schema_id = line.schema_id AND account.id = line.cash_account_id
         LEFT JOIN se_obligations obligation ON obligation.schema_id = line.schema_id AND obligation.id = line.obligation_id
         LEFT JOIN se_categories category ON category.schema_id = line.schema_id AND category.id = line.category_id
         WHERE line.schema_id = $1 AND line.posting_id = $2 ORDER BY line.id"#,
        schema, posting_id,
    ).fetch_all(connection).await.map_err(crate::error::internal)?;
    rows.into_iter()
        .map(|row| {
            let target = match (
                row.cash_account_id,
                row.transfer_reference,
                row.obligation_id,
                row.register_item_id,
                row.category_id,
            ) {
                (Some(id), None, None, None, None) => Target::Cash(id),
                (None, Some(reference), None, None, None) => Target::Transit(reference),
                (None, None, Some(id), None, None) => Target::Obligation(id),
                (None, None, None, Some(id), None) => Target::Register(id),
                (None, None, None, None, Some(id)) => {
                    let kind = row.category_kind.as_deref()
                        .ok_or_else(|| crate::error::internal(sqlx::error::UnexpectedNullError))?;
                    let kind = api::CategoryKind::from_storage(kind)?;
                    Target::Category(id, Flow::from_api(kind)?)
                }
                _ => {
                    return Err(crate::i18n::status(
                        tonic::Code::DataLoss,
                        "server-008162d9a59a",
                    ));
                }
            };
            let accounting = row.accounting_currency.ok_or_else(|| {
                crate::i18n::status(tonic::Code::DataLoss, "server-c629833f222c")
            })?;
            let amount = money_from_decimal(row.amount_accounting.0, &accounting)
                .map_err(crate::error::internal)?;
            let mut line = Line::new(target, amount)?;
            if let Some(amount) = row.foreign_amount {
                let currency = row.currency
                    .ok_or_else(|| crate::error::internal(sqlx::error::UnexpectedNullError))?;
                let amount = money_from_decimal(amount.0, &currency).map_err(crate::error::internal)?;
                line = line.with_foreign(amount)?;
            }
            if let Some(quantity) = row.quantity {
                line = line.with_quantity(quantity.0)?;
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
    let row = sqlx::query!(
        r#"SELECT period_id, booked_on AS "booked_on: jiff_sqlx::Date", document_number, description, kind,
                  exchange_rate AS "exchange_rate: StoredDecimal", exchange_rate_evidence, conversion_evidence_id,
                  conversion_table_definition_id, reverses_posting_id, closes_posting_id, source_table_id,
                  source_record_id, source_revision, created_at AS "created_at: jiff_sqlx::Timestamp"
           FROM se_postings WHERE schema_id = $1 AND id = $2"#,
        schema,
        id,
    )
        .fetch_optional(&mut *connection)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-3c3a7a5976b1"))?;
    let lines = lines(connection, schema, id).await?;
    Ok(api::Posting {
        id: id.to_string(),
        period_id: row.period_id.to_string(),
        booked_on: row.booked_on.to_jiff().to_string(),
        document_number: row.document_number,
        description: row.description,
        kind: posting::Kind::from_storage(&row.kind)?.to_api() as i32,
        lines: lines.iter().map(line_to_proto).collect(),
        exchange_rate: row.exchange_rate.map(|rate| format_decimal(&rate.0))
            .unwrap_or_default(),
        exchange_rate_evidence: row.exchange_rate_evidence,
        conversion_evidence_id: row.conversion_evidence_id.unwrap_or_default(),
        conversion_table_definition_id: row.conversion_table_definition_id.unwrap_or_default(),
        reverses_posting_id: row.reverses_posting_id.map(|value| value.to_string()).unwrap_or_default(),
        closes_posting_id: row.closes_posting_id.map(|value| value.to_string()).unwrap_or_default(),
        source: source(row.source_table_id, row.source_record_id, row.source_revision)?,
        created_at: row.created_at.to_jiff().to_string(),
    })
}

/// The closing operation that completes posting `id`, or the reversal of that
/// closing operation when `id` reverses the posting it completes.
pub(super) async fn linked_closing(
    connection: &mut PgConnection,
    schema: i64,
    id: &str,
) -> Result<Option<String>, Status> {
    let linked: Option<i64> = sqlx::query_scalar!(
        "SELECT id FROM se_postings WHERE schema_id = $1 AND (closes_posting_id = $2
             OR reverses_posting_id IN (SELECT closing.id FROM se_postings closing JOIN se_postings reversal
                 ON reversal.schema_id = closing.schema_id AND reversal.reverses_posting_id = closing.closes_posting_id
                 WHERE closing.schema_id = $1 AND reversal.id = $2))",
        schema, model::id(id, "posting")?,
    ).fetch_optional(connection).await.map_err(crate::error::internal)?;
    Ok(linked.map(|id| id.to_string()))
}

pub(super) async fn obligation(
    connection: &mut PgConnection,
    schema: i64,
    id: i64,
    as_of: Option<Date>,
) -> Result<api::Obligation, Status> {
    let accounting = accounting_currency(&mut *connection, schema).await?;
    let row = sqlx::query!(
        r#"SELECT obligation.revision, obligation.kind, obligation.document_number, obligation.counterparty,
                   obligation.issued_on AS "issued_on: jiff_sqlx::Date", obligation.due_on AS "due_on: jiff_sqlx::Date",
                   obligation.description, obligation.currency, obligation.line_id, obligation.class_id,
                   obligation.source_table_id, obligation.source_record_id, obligation.source_revision,
                   COALESCE(SUM(line.amount), 0) AS "outstanding!: StoredDecimal",
                   COALESCE(SUM(line.amount_accounting), 0) AS "outstanding_accounting!: StoredDecimal"
         FROM se_obligations obligation
         LEFT JOIN (se_posting_lines line JOIN se_postings posting ON posting.schema_id = line.schema_id AND posting.id = line.posting_id)
           ON line.schema_id = obligation.schema_id AND line.obligation_id = obligation.id AND ($3::DATE IS NULL OR posting.booked_on <= $3)
         WHERE obligation.schema_id = $1 AND obligation.id = $2 GROUP BY obligation.id"#,
        schema, id, as_of.map(|date| date.to_sqlx()) as _,
    ).fetch_optional(connection).await.map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-0ca97e003ae0"))?;
    Ok(api::Obligation {
        id: id.to_string(),
        revision: row.revision.to_string(),
        kind: api::ObligationKind::from_storage(&row.kind)? as i32,
        document_number: row.document_number,
        counterparty: row.counterparty,
        issued_on: row.issued_on.to_jiff().to_string(),
        due_on: row.due_on.to_jiff().to_string(),
        description: row.description,
        outstanding: money_field(row.outstanding, &row.currency)?,
        outstanding_accounting: money_field(row.outstanding_accounting, &accounting)?,
        currency: row.currency,
        line_id: row.line_id.map(|value| value.to_string()).unwrap_or_default(),
        class_id: row.class_id.to_string(),
        source: source(row.source_table_id, row.source_record_id, row.source_revision)?,
    })
}

pub(super) async fn register_item(
    connection: &mut PgConnection,
    schema: i64,
    id: i64,
    as_of: Option<Date>,
) -> Result<api::RegisterItem, Status> {
    let accounting = accounting_currency(&mut *connection, schema).await?;
    let row = sqlx::query!(
        r#"SELECT item.class_id, item.name, item.reference, item.description, item.quantity_unit,
                   COALESCE(SUM(line.quantity), 0) AS "quantity!: StoredDecimal",
                   COALESCE(SUM(line.amount_accounting), 0) AS "value_accounting!: StoredDecimal"
         FROM se_stock item
         LEFT JOIN (se_posting_lines line JOIN se_postings posting ON posting.schema_id = line.schema_id AND posting.id = line.posting_id)
           ON line.schema_id = item.schema_id AND line.register_item_id = item.id AND ($3::DATE IS NULL OR posting.booked_on <= $3)
         WHERE item.schema_id = $1 AND item.id = $2 GROUP BY item.id"#,
        schema, id, as_of.map(|date| date.to_sqlx()) as _,
    ).fetch_optional(connection).await.map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-4096d80714cb"))?;
    Ok(api::RegisterItem {
        id: id.to_string(),
        class_id: row.class_id.to_string(),
        name: row.name,
        reference: row.reference,
        description: row.description,
        quantity_unit: row.quantity_unit,
        quantity: format_decimal(&row.quantity.0),
        value_accounting: money_field(row.value_accounting, &accounting)?,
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
                .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-875fefe03256"))?,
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
        let row = sqlx::query!("SELECT operation, fingerprint, actor_id, result_id FROM single_entry_requests WHERE schema_id = $1 AND request_key = $2", schema, self.key).fetch_optional(connection).await.map_err(crate::error::internal)?;
        let Some(row) = row else {
            return Ok(None);
        };
        if row.operation != self.operation.storage()
            || row.fingerprint != self.fingerprint
            || row.actor_id != self.actor
        {
            return Err(crate::i18n::status(
                tonic::Code::AlreadyExists,
                "server-69be8db3fec4",
            ));
        }
        Ok(Some(row.result_id))
    }

    pub(super) async fn complete(
        &self,
        connection: &mut PgConnection,
        schema: i64,
        id: i64,
    ) -> Result<(), Status> {
        sqlx::query!(
            "INSERT INTO single_entry_requests (schema_id, request_key, operation, fingerprint, result_id, actor_id) VALUES ($1, $2, $3, $4, $5, $6)",
            schema, self.key, self.operation.storage(), &self.fingerprint, id, self.actor,
        )
            .execute(connection).await.map_err(crate::error::internal)?;
        Ok(())
    }
}
