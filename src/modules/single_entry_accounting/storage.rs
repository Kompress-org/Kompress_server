use common::proto::komp_ac::single_entry_accounting as api;
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use rust_decimal::Decimal;
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, Row, postgres::PgRow};
use tonic::Status;
use uuid::Uuid;

use super::model::{self, StoredChoice};
use crate::column_types::stored_decimal;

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

fn amount_text(row: &PgRow, name: &str) -> Result<String, Status> {
    Ok(amount(row, name)?.normalize().to_string())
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
    let row = sqlx::query(
        "SELECT account.id, account.name, account.kind, account.currency, account.iban, account.statement_item,
                COALESCE(SUM(entry.amount), 0) AS balance, COALESCE(SUM(entry.amount_eur), 0) AS balance_eur
         FROM single_entry_cash_accounts account LEFT JOIN single_entry_journal entry
           ON entry.schema_id = account.schema_id AND entry.cash_account_id = account.id AND ($3::DATE IS NULL OR entry.booked_on <= $3)
         WHERE account.schema_id = $1 AND account.id = $2 GROUP BY account.id",
    ).bind(schema).bind(id).bind(as_of.map(|date| date.to_sqlx())).fetch_optional(connection).await.map_err(crate::error::internal)?
        .ok_or_else(|| Status::not_found("Cash or bank account not found"))?;
    Ok(api::CashAccount {
        statement_item: field(&row, "statement_item")?,
        id: id_text(&row, "id")?,
        name: field(&row, "name")?,
        kind: api::CashAccountKind::from_storage(&field::<String>(&row, "kind")?)? as i32,
        currency: field(&row, "currency")?,
        iban: field(&row, "iban")?,
        balance: amount_text(&row, "balance")?,
        balance_eur: amount_text(&row, "balance_eur")?,
    })
}

pub(super) async fn entry(
    connection: &mut PgConnection,
    schema: i64,
    id: i64,
) -> Result<api::JournalEntry, Status> {
    let row = sqlx::query("SELECT * FROM single_entry_journal WHERE schema_id = $1 AND id = $2")
        .bind(schema)
        .bind(id)
        .fetch_optional(&mut *connection)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| Status::not_found("Cash-journal entry not found"))?;
    let allocations = sqlx::query("SELECT category, amount_eur FROM single_entry_allocations WHERE schema_id = $1 AND entry_id = $2 ORDER BY id")
        .bind(schema).bind(id).fetch_all(connection).await.map_err(crate::error::internal)?.iter().map(|row| {
            Ok(api::Allocation { category: api::TaxCategory::from_storage(&field::<String>(row, "category")?)? as i32, amount_eur: amount_text(row, "amount_eur")? })
        }).collect::<Result<Vec<_>, Status>>()?;
    Ok(api::JournalEntry {
        id: id.to_string(),
        period_id: id_text(&row, "period_id")?,
        booked_on: date_text(&row, "booked_on")?,
        document_number: field(&row, "document_number")?,
        description: field(&row, "description")?,
        kind: api::EntryKind::from_storage(&field::<String>(&row, "kind")?)? as i32,
        cash_account_id: optional_id_text(&row, "cash_account_id")?,
        amount: amount_text(&row, "amount")?,
        amount_eur: amount_text(&row, "amount_eur")?,
        exchange_rate: amount_text(&row, "exchange_rate")?,
        exchange_rate_evidence: field(&row, "exchange_rate_evidence")?,
        allocations,
        transfer_reference: field(&row, "transfer_reference")?,
        reverses_entry_id: optional_id_text(&row, "reverses_entry_id")?,
        obligation_id: optional_id_text(&row, "obligation_id")?,
        source: source(&row)?,
        created_at: timestamp_text(&row, "created_at")?,
        closing_case: closing_case(&row)?,
        closes_entry_id: optional_id_text(&row, "closes_entry_id")?,
    })
}

/// The closing operation booked for a settlement, or the reversal of that
/// closing operation when `id` reverses the settlement.
pub(super) async fn linked_closing(connection: &mut PgConnection, schema: i64, id: &str) -> Result<Option<String>, Status> {
    let linked: Option<i64> = sqlx::query_scalar(
        "SELECT id FROM single_entry_journal WHERE schema_id = $1 AND (closes_entry_id = $2
             OR reverses_entry_id IN (SELECT closing.id FROM single_entry_journal closing JOIN single_entry_journal reversal
                 ON reversal.schema_id = closing.schema_id AND reversal.reverses_entry_id = closing.closes_entry_id
                 WHERE closing.schema_id = $1 AND reversal.id = $2))",
    ).bind(schema).bind(model::id(id, "entry")?).fetch_optional(connection).await.map_err(crate::error::internal)?;
    Ok(linked.map(|id| id.to_string()))
}

fn closing_case(row: &PgRow) -> Result<i32, Status> {
    field::<Option<String>>(row, "closing_case")?
        .map_or(Ok(0), |value| Ok(api::ClosingCase::from_storage(&value)? as i32))
}

pub(super) async fn obligation(
    connection: &mut PgConnection,
    schema: i64,
    id: i64,
    as_of: Option<Date>,
) -> Result<api::Obligation, Status> {
    let row = sqlx::query(
        "SELECT obligation.*, obligation.amount - COALESCE(paid.amount, 0) AS outstanding,
                obligation.amount_eur + COALESCE(valuation.amount_eur, 0) - COALESCE(paid.amount_eur, 0) AS outstanding_eur
         FROM single_entry_obligations obligation LEFT JOIN LATERAL (
             SELECT SUM(entry.obligation_amount) AS amount, SUM(entry.obligation_amount_eur) AS amount_eur
             FROM single_entry_journal entry WHERE entry.schema_id = obligation.schema_id AND entry.obligation_id = obligation.id
               AND ($3::DATE IS NULL OR entry.booked_on <= $3)
         ) paid ON TRUE LEFT JOIN LATERAL (
             SELECT SUM(value_change_eur) AS amount_eur FROM single_entry_obligation_valuations valuation
             WHERE valuation.schema_id = obligation.schema_id AND valuation.obligation_id = obligation.id
               AND ($3::DATE IS NULL OR valuation.effective_on <= $3)
         ) valuation ON TRUE WHERE obligation.schema_id = $1 AND obligation.id = $2",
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
        amount: amount_text(&row, "amount")?,
        amount_eur: amount_text(&row, "amount_eur")?,
        outstanding: amount_text(&row, "outstanding")?,
        outstanding_eur: amount_text(&row, "outstanding_eur")?,
        statement_item: field(&row, "statement_item")?,
        opening_period_id: optional_id_text(&row, "opening_period_id")?,
        classification: api::ObligationClass::from_storage(&field::<String>(&row, "classification")?)? as i32,
        allocations: serde_json::from_value(field(&row, "allocations")?)
            .map_err(crate::error::internal)?,
        source: source(&row)?,
        exchange_rate: amount_text(&row, "exchange_rate")?,
        exchange_rate_evidence: field(&row, "exchange_rate_evidence")?,
    })
}

pub(super) async fn register_item(
    connection: &mut PgConnection,
    schema: i64,
    id: i64,
    as_of: Option<Date>,
) -> Result<api::RegisterItem, Status> {
    let row = sqlx::query(
        "SELECT item.id, item.kind, item.name, item.reference, item.description, item.quantity_unit,
                COALESCE(SUM(movement.quantity_change), 0) AS quantity, COALESCE(SUM(movement.value_change_eur), 0) AS value_eur
         FROM single_entry_register_items item LEFT JOIN single_entry_register_movements movement
           ON movement.schema_id = item.schema_id AND movement.item_id = item.id AND ($3::DATE IS NULL OR movement.effective_on <= $3)
         WHERE item.schema_id = $1 AND item.id = $2 GROUP BY item.id",
    ).bind(schema).bind(id).bind(as_of.map(|date| date.to_sqlx())).fetch_optional(connection).await.map_err(crate::error::internal)?
        .ok_or_else(|| Status::not_found("Auxiliary register item not found"))?;
    Ok(api::RegisterItem {
        id: id.to_string(),
        kind: api::RegisterKind::from_storage(&field::<String>(&row, "kind")?)? as i32,
        name: field(&row, "name")?,
        reference: field(&row, "reference")?,
        description: field(&row, "description")?,
        quantity_unit: field(&row, "quantity_unit")?,
        quantity: amount_text(&row, "quantity")?,
        value_eur: amount_text(&row, "value_eur")?,
    })
}

pub(super) async fn register_movement(
    connection: &mut PgConnection,
    schema: i64,
    id: i64,
) -> Result<api::RegisterMovement, Status> {
    let row = sqlx::query(
        "SELECT * FROM single_entry_register_movements WHERE schema_id = $1 AND id = $2",
    )
    .bind(schema)
    .bind(id)
    .fetch_optional(connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| Status::not_found("Auxiliary register movement not found"))?;
    Ok(api::RegisterMovement {
        id: id.to_string(),
        item_id: id_text(&row, "item_id")?,
        period_id: id_text(&row, "period_id")?,
        effective_on: date_text(&row, "effective_on")?,
        kind: api::RegisterMovementKind::from_storage(&field::<String>(&row, "kind")?)? as i32,
        quantity_change: amount_text(&row, "quantity_change")?,
        value_change_eur: amount_text(&row, "value_change_eur")?,
        document_number: field(&row, "document_number")?,
        reason: field(&row, "reason")?,
        journal_entry_id: optional_id_text(&row, "journal_entry_id")?,
        source: source(&row)?,
        closing_case: closing_case(&row)?,
    })
}

pub(super) fn fingerprint(value: &impl serde::Serialize) -> Result<String, Status> {
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(value).map_err(crate::error::internal)?)
    ))
}

#[derive(Clone, Copy)]
pub(super) enum Operation {
    PostEntry,
    ReverseEntry,
    SettleObligation,
    RevalueObligation,
    PostRegisterMovement,
    SaveInventoryCount,
}

impl Operation {
    fn storage(self) -> &'static str {
        match self {
            Self::PostEntry => "post_entry",
            Self::ReverseEntry => "reverse_entry",
            Self::SettleObligation => "settle_obligation",
            Self::RevalueObligation => "revalue_obligation",
            Self::PostRegisterMovement => "post_register_movement",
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
