use common::proto::komp_ac::bank_reconciliation as api;
use prost::Message;
use sqlx::{PgConnection, Row, postgres::PgRow};
use tonic::Status;
use uuid::Uuid;

use super::model;
use crate::column_types::money::money_to_proto;
use crate::column_types::stored_money::read_money;

#[derive(Clone, Copy)]
pub(super) enum AuditAction {
    BindingSaved,
    Imported,
    Confirmed,
    Reversed,
    Reconciled,
    DuplicateResolved,
}

impl AuditAction {
    fn label(self) -> &'static str {
        match self {
            Self::BindingSaved => "binding_saved",
            Self::Imported => "imported",
            Self::Confirmed => "confirmed",
            Self::Reversed => "reversed",
            Self::Reconciled => "reconciled",
            Self::DuplicateResolved => "duplicate_resolved",
        }
    }
}

pub(super) fn decode<T: Message + Default>(bytes: &[u8]) -> Result<T, Status> {
    T::decode(bytes).map_err(crate::error::internal)
}

pub(super) async fn profile(connection: &mut PgConnection, name: &str) -> Result<i64, Status> {
    let id = crate::catalog::shared::table_resolution::require_data_scope(&mut *connection, name)
        .await?;
    crate::capabilities::runtime::for_profile_on(connection, name)
        .await?
        .require_modules(&[super::ID])?;
    Ok(id)
}

pub(super) async fn lock(connection: &mut PgConnection, schema: i64) -> Result<(), Status> {
    // Every allocation/import decision in a company shares this transaction lock.
    // Invoice allocations can span different accounts and therefore different bindings.
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('bank_reconciliation', $1))")
        .bind(schema)
        .execute(connection)
        .await
        .map_err(crate::error::internal)?;
    Ok(())
}

pub(super) async fn binding(
    connection: &mut PgConnection,
    schema: i64,
    id: &str,
) -> Result<api::Binding, Status> {
    let id = model::id(id)?;
    let row = sqlx::query(
        "SELECT binding.row_revision, binding.name, binding.bank, binding.account_table_id, binding.account_row_id,
                binding.iban_column_id, binding.currency_column_id, binding.account_link_column_id,
                binding.ledger_start_date, binding.ledger_opening_balance,
                account.iban, account.currency
         FROM bank_bindings binding
         LEFT JOIN bank_binding_accounts account ON account.binding_id = binding.id
         WHERE binding.schema_id = $1 AND binding.id = $2 AND binding.deleted = FALSE",
    )
    .bind(schema)
    .bind(id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-ded89f4262ae"))?;
    let sources: Vec<api::SourceBinding> = sqlx::query(
        "SELECT id, row_revision, kind, table_id, amount_column_id, credit_column_id, date_column_id,
                reference_column_id, counterparty_column_id, account_column_id, currency_column_id, flow
         FROM bank_binding_sources WHERE schema_id = $1 AND binding_id = $2 AND deleted = FALSE ORDER BY id",
    )
    .bind(schema)
    .bind(id)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    .iter()
    .map(|source| {
        Ok(api::SourceBinding {
            id: required(source, "id")?,
            revision: required(source, "row_revision")?,
            kind: model::kind_code(&text(source, "kind")?)? as i32,
            table_id: required(source, "table_id")?,
            amount_column_id: required(source, "amount_column_id")?,
            date_column_id: required(source, "date_column_id")?,
            reference_column_id: optional(source, "reference_column_id")?,
            counterparty_column_id: optional(source, "counterparty_column_id")?,
            account_column_id: optional(source, "account_column_id")?,
            currency_column_id: optional(source, "currency_column_id")?,
            flow: model::flow_code(&text(source, "flow")?)? as i32,
            credit_column_id: optional(source, "credit_column_id")?,
        })
    })
    .collect::<Result<_, Status>>()?;
    let currency = row
        .try_get::<Option<String>, _>("currency")
        .map_err(crate::error::internal)?;
    // The balance is money in the account's currency, so it exists only once
    // that currency is recorded. A binding read back in the middle of its first
    // save has no recorded account yet and therefore no balance; it is never a
    // bare number.
    let ledger_opening_balance = currency
        .as_deref()
        .map(|currency| read_money(&row, "ledger_opening_balance", currency))
        .transpose()?
        .map(|money| money_to_proto(&money));
    Ok(api::Binding {
        id: id.to_string(),
        revision: required(&row, "row_revision")?,
        name: text(&row, "name")?,
        account_table_id: required(&row, "account_table_id")?,
        account_row_id: required(&row, "account_row_id")?,
        iban_column_id: required(&row, "iban_column_id")?,
        currency_column_id: required(&row, "currency_column_id")?,
        sources,
        ledger_start_date: row
            .try_get::<jiff_sqlx::Date, _>("ledger_start_date")
            .map_err(crate::error::internal)?
            .to_jiff()
            .to_string(),
        ledger_opening_balance,
        // Recorded from the account row when the binding is written.
        iban: row
            .try_get::<Option<String>, _>("iban")
            .map_err(crate::error::internal)?
            .unwrap_or_default(),
        currency: currency.unwrap_or_default(),
        bank: model::bank_code(&text(&row, "bank")?)? as i32,
        account_link_column_id: optional(&row, "account_link_column_id")?,
    })
}

fn text(row: &PgRow, column: &str) -> Result<String, Status> {
    row.try_get(column).map_err(crate::error::internal)
}

fn required(row: &PgRow, column: &str) -> Result<String, Status> {
    row.try_get::<i64, _>(column)
        .map(|value| value.to_string())
        .map_err(crate::error::internal)
}

fn optional(row: &PgRow, column: &str) -> Result<String, Status> {
    row.try_get::<Option<i64>, _>(column)
        .map(|value| value.map(|value| value.to_string()).unwrap_or_default())
        .map_err(crate::error::internal)
}

pub(super) async fn statement(
    connection: &mut PgConnection,
    schema: i64,
    id: &str,
) -> Result<api::Statement, Status> {
    let bytes: Vec<u8> = sqlx::query_scalar(
        "SELECT statement FROM bank_statements WHERE schema_id = $1 AND id = $2",
    )
    .bind(schema)
    .bind(model::id(id)?)
    .fetch_optional(connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-fd45b4df0500"))?;
    decode(&bytes)
}

pub(super) async fn entry(
    connection: &mut PgConnection,
    schema: i64,
    id: &str,
) -> Result<(i64, api::Entry), Status> {
    let (binding, bytes): (i64, Vec<u8>) = sqlx::query_as(
        "SELECT binding_id, entry FROM bank_entries WHERE schema_id = $1 AND id = $2",
    )
    .bind(schema)
    .bind(model::id(id)?)
    .fetch_optional(connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-a524ef4e4792"))?;
    let mut entry: api::Entry = decode(&bytes)?;
    entry.id = id.into();
    Ok((binding, entry))
}

pub(super) async fn matches(
    connection: &mut PgConnection,
    schema: i64,
    entry: i64,
) -> Result<Vec<api::Match>, Status> {
    let rows: Vec<Vec<u8>> = sqlx::query_scalar(
        "SELECT decision FROM bank_matches WHERE schema_id = $1 AND entry_id = $2 ORDER BY id",
    )
    .bind(schema)
    .bind(entry)
    .fetch_all(connection)
    .await
    .map_err(crate::error::internal)?;
    rows.iter().map(|bytes| decode(bytes)).collect()
}

pub(super) async fn audit(
    connection: &mut PgConnection,
    schema: i64,
    binding: i64,
    entry: Option<i64>,
    matching: Option<i64>,
    actor: Uuid,
    action: AuditAction,
    reason: &str,
    evidence: &[u8],
) -> Result<(), Status> {
    sqlx::query("INSERT INTO bank_audit_events (schema_id, binding_id, entry_id, match_id, actor, action, reason, evidence)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)")
        .bind(schema).bind(binding).bind(entry).bind(matching).bind(actor).bind(action.label()).bind(reason).bind(evidence)
        .execute(connection).await.map_err(crate::error::internal)?;
    Ok(())
}

pub(super) async fn timestamp(connection: &mut PgConnection) -> Result<String, Status> {
    sqlx::query_scalar::<_, jiff_sqlx::Timestamp>("SELECT CURRENT_TIMESTAMP")
        .fetch_one(connection)
        .await
        .map(|value| value.to_jiff().to_string())
        .map_err(crate::error::internal)
}
