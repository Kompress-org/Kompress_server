use common::proto::kompress::bank_reconciliation as api;
use prost::Message;
use sqlx::error::BoxDynError;
use sqlx::postgres::{PgTypeInfo, PgValueRef};
use sqlx::{Decode, PgConnection, Postgres, Type};
use tonic::Status;
use uuid::Uuid;

use super::model;
use crate::column_types::money::{IsoMoney, money_from_decimal, money_to_proto};
use crate::column_types::stored_decimal::StoredDecimal;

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

/// The stored label of an audit event, as the contract carries it.
pub(super) fn audit_action(label: &str) -> Result<api::AuditAction, Status> {
    match label {
        "binding_saved" => Ok(api::AuditAction::BindingSaved),
        "imported" => Ok(api::AuditAction::Imported),
        "confirmed" => Ok(api::AuditAction::Confirmed),
        "reversed" => Ok(api::AuditAction::Reversed),
        "reconciled" => Ok(api::AuditAction::Reconciled),
        "duplicate_resolved" => Ok(api::AuditAction::DuplicateResolved),
        _ => Err(crate::error::internal(format!("Unknown bank audit action '{label}'"))),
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
    sqlx::query!("SELECT pg_advisory_xact_lock(hashtextextended('bank_reconciliation', $1))", schema)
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
    let row = sqlx::query!(
        "SELECT binding.row_revision, binding.name, binding.bank, binding.account_table_id, binding.account_row_id,
                binding.iban_column_id, binding.currency_column_id, binding.account_link_column_id,
                binding.ledger_start_date AS \"ledger_start_date: jiff_sqlx::Date\",
                binding.ledger_opening_balance AS \"ledger_opening_balance: StoredAmount\",
                account.iban AS \"iban?\", account.currency AS \"currency?\"
         FROM bank_links binding
         LEFT JOIN bank_binding_accounts account ON account.binding_id = binding.id
         WHERE binding.schema_id = $1 AND binding.id = $2 AND binding.deleted = FALSE",
        schema,
        id,
    )
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-ded89f4262ae"))?;
    let sources: Vec<api::SourceBinding> = sqlx::query!(
        "SELECT id, row_revision, kind, table_id, amount_column_id, credit_column_id, date_column_id,
                reference_column_id, counterparty_column_id, account_column_id, currency_column_id, flow
         FROM bank_sources WHERE schema_id = $1 AND binding_id = $2 AND deleted = FALSE ORDER BY id",
        schema,
        id,
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    .into_iter()
    .map(|source| {
        Ok(api::SourceBinding {
            id: source.id.to_string(),
            revision: source.row_revision.to_string(),
            kind: model::kind_code(&source.kind)? as i32,
            table_id: source.table_id.to_string(),
            amount_column_id: source.amount_column_id.to_string(),
            date_column_id: source.date_column_id.to_string(),
            reference_column_id: optional_id(source.reference_column_id),
            counterparty_column_id: optional_id(source.counterparty_column_id),
            account_column_id: optional_id(source.account_column_id),
            currency_column_id: optional_id(source.currency_column_id),
            flow: model::flow_code(&source.flow)? as i32,
            credit_column_id: optional_id(source.credit_column_id),
        })
    })
    .collect::<Result<_, Status>>()?;
    // The balance is money in the account's currency, so it exists only once
    // that currency is recorded. A binding read back in the middle of its first
    // save has no recorded account yet and therefore no balance; it is never a
    // bare number.
    let ledger_opening_balance = row
        .currency
        .as_deref()
        .map(|currency| row.ledger_opening_balance.money("ledger_opening_balance", currency))
        .transpose()?
        .map(|money| money_to_proto(&money));
    Ok(api::Binding {
        id: id.to_string(),
        revision: row.row_revision.to_string(),
        name: row.name,
        account_table_id: row.account_table_id.to_string(),
        account_row_id: row.account_row_id.to_string(),
        iban_column_id: row.iban_column_id.to_string(),
        currency_column_id: row.currency_column_id.to_string(),
        sources,
        ledger_start_date: row.ledger_start_date.to_jiff().to_string(),
        ledger_opening_balance,
        // Recorded from the account row when the binding is written.
        iban: row.iban.unwrap_or_default(),
        currency: row.currency.unwrap_or_default(),
        bank: model::bank_code(&row.bank)? as i32,
        account_link_column_id: optional_id(row.account_link_column_id),
    })
}

fn optional_id(value: Option<i64>) -> String {
    value.map(|value| value.to_string()).unwrap_or_default()
}

// Keep exact numeric decoding errors until the caller reads the amount.
#[derive(Debug)]
pub(super) struct StoredAmount(Result<StoredDecimal, BoxDynError>);

impl Type<Postgres> for StoredAmount {
    fn type_info() -> PgTypeInfo {
        StoredDecimal::type_info()
    }
}

impl<'r> Decode<'r, Postgres> for StoredAmount {
    fn decode(value: PgValueRef<'r>) -> Result<Self, BoxDynError> {
        Ok(Self(StoredDecimal::decode(value)))
    }
}

impl StoredAmount {
    pub(super) fn money(self, column: &str, currency: &str) -> Result<IsoMoney, Status> {
        let amount = self.0.map_err(|source| {
            let error = sqlx::Error::ColumnDecode {
                index: format!("{column:?}"),
                source,
            };
            crate::error::internal(format!("Failed to read stored money: {error}"))
        })?;
        money_from_decimal(amount.0, currency).map_err(crate::error::internal)
    }
}

pub(super) async fn statement(
    connection: &mut PgConnection,
    schema: i64,
    id: &str,
) -> Result<api::Statement, Status> {
    let bytes: Vec<u8> = sqlx::query_scalar!(
        "SELECT statement FROM bank_statements WHERE schema_id = $1 AND id = $2",
        schema,
        model::id(id)?,
    )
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
    let row = sqlx::query!(
        "SELECT binding_id, entry FROM bank_entries WHERE schema_id = $1 AND id = $2",
        schema,
        model::id(id)?,
    )
    .fetch_optional(connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-a524ef4e4792"))?;
    let mut entry: api::Entry = decode(&row.entry)?;
    entry.id = id.into();
    Ok((row.binding_id, entry))
}

pub(super) async fn matches(
    connection: &mut PgConnection,
    schema: i64,
    entry: i64,
) -> Result<Vec<api::Match>, Status> {
    let rows: Vec<Vec<u8>> = sqlx::query_scalar!(
        "SELECT decision FROM bank_matches WHERE schema_id = $1 AND entry_id = $2 ORDER BY id",
        schema,
        entry,
    )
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
    sqlx::query!("INSERT INTO bank_audit_events (schema_id, binding_id, entry_id, match_id, actor, action, reason, evidence)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        schema,
        binding,
        entry,
        matching,
        actor,
        action.label(),
        reason,
        evidence)
        .execute(connection).await.map_err(crate::error::internal)?;
    Ok(())
}

pub(super) async fn timestamp(connection: &mut PgConnection) -> Result<String, Status> {
    sqlx::query_scalar!("SELECT CURRENT_TIMESTAMP AS \"now!: jiff_sqlx::Timestamp\"")
        .fetch_one(connection)
        .await
        .map(|value| value.to_jiff().to_string())
        .map_err(crate::error::internal)
}
