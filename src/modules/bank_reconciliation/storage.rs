use common::proto::komp_ac::bank_reconciliation as api;
use prost::Message;
use sqlx::{PgConnection, Row};
use tonic::Status;
use uuid::Uuid;

use super::model;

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
    let row = sqlx::query(
        "SELECT id, revision, binding FROM bank_bindings WHERE schema_id = $1 AND id = $2",
    )
    .bind(schema)
    .bind(model::id(id)?)
    .fetch_optional(connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-ded89f4262ae"))?;
    let mut binding: api::Binding = decode(
        &row.try_get::<Vec<u8>, _>("binding")
            .map_err(crate::error::internal)?,
    )?;
    binding.id = row
        .try_get::<i64, _>("id")
        .map_err(crate::error::internal)?
        .to_string();
    binding.revision = row
        .try_get::<i64, _>("revision")
        .map_err(crate::error::internal)?
        .to_string();
    Ok(binding)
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
