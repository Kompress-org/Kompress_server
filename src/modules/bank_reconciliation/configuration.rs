use prost::Message;
use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase};

use super::{bindings, storage};

const ACCOUNT_IDENTITY: &str = "bank_binding_accounts_identity";

/// Validates a `bank_bindings` row write and records the IBAN and currency of
/// its account row, which imports use to find the binding of a statement.
pub(super) async fn binding<O>(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    context: &RowContext<'_, O>,
) -> Result<(), Status> {
    let schema = context.table.schema_id;
    if phase == RowPhase::BeforeWrite {
        storage::lock(&mut **tx, schema).await?;
        if context.mutation == RowMutation::Delete
            && has_history(&mut **tx, schema, record_id(context)?).await?
        {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-5b0e2c7d9a41",
            ));
        }
        return Ok(());
    }
    let id = record_id(context)?;
    if context.mutation == RowMutation::Delete {
        sqlx::query("DELETE FROM bank_binding_accounts WHERE schema_id = $1 AND binding_id = $2")
            .bind(schema)
            .bind(id)
            .execute(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
        return audit(tx, context, id, &[]).await;
    }
    let mut binding = storage::binding(&mut **tx, schema, &id.to_string()).await?;
    let recorded = (binding.iban.clone(), binding.currency.clone());
    bindings::validate_account(&mut **tx, schema, None, &mut binding).await?;
    for mapping in &binding.sources {
        bindings::validate_source(&mut **tx, schema, None, &binding, mapping).await?;
    }
    // `previous` only holds the columns this write changed.
    let replaced = context.previous.is_some_and(|previous| {
        [
            ("account_table_id", &binding.account_table_id),
            ("account_row_id", &binding.account_row_id),
        ]
        .into_iter()
        .any(|(column, value)| previous.get(column).is_some_and(|old| old != value))
    }) || (binding.iban.as_str(), binding.currency.as_str())
        != (recorded.0.as_str(), recorded.1.as_str());
    if context.mutation == RowMutation::Update
        && replaced
        && has_history(&mut **tx, schema, id).await?
    {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-a8941359d0e1",
        ));
    }
    sqlx::query(
        "INSERT INTO bank_binding_accounts (binding_id, schema_id, iban, currency) VALUES ($1, $2, $3, $4)
         ON CONFLICT (binding_id) DO UPDATE SET iban = EXCLUDED.iban, currency = EXCLUDED.currency",
    )
    .bind(id)
    .bind(schema)
    .bind(&binding.iban)
    .bind(&binding.currency)
    .execute(&mut **tx)
    .await
    .map_err(|error| match error.as_database_error() {
        Some(database)
            if database.code().as_deref() == Some("23505")
                && database.constraint() == Some(ACCOUNT_IDENTITY) =>
        {
            crate::i18n::status(tonic::Code::AlreadyExists, "server-9c4a1f6e3b27")
        }
        _ => crate::error::internal(error),
    })?;
    audit(tx, context, id, &binding.encode_to_vec()).await
}

/// Validates a `bank_binding_sources` row against its binding. Imports pin the
/// binding revision, so every source change also advances that revision.
pub(super) async fn source<O>(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    context: &RowContext<'_, O>,
) -> Result<(), Status> {
    let schema = context.table.schema_id;
    if phase == RowPhase::BeforeWrite {
        return storage::lock(&mut **tx, schema).await;
    }
    let id = record_id(context)?;
    let owner: i64 = sqlx::query_scalar(
        "SELECT binding_id FROM bank_binding_sources WHERE schema_id = $1 AND id = $2",
    )
    .bind(schema)
    .bind(id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let mut owners = vec![owner];
    if let Some(previous) = context
        .previous
        .and_then(|previous| previous.get("binding_id"))
        .and_then(|value| value.parse::<i64>().ok())
        .filter(|previous| *previous != owner)
    {
        owners.push(previous);
    }
    if context.mutation != RowMutation::Delete {
        let mut binding = storage::binding(&mut **tx, schema, &owner.to_string()).await?;
        bindings::validate_account(&mut **tx, schema, None, &mut binding).await?;
        let mapping = binding
            .sources
            .iter()
            .find(|source| source.id == id.to_string())
            .cloned()
            .ok_or_else(|| crate::error::internal("Saved bank source is missing"))?;
        bindings::validate_source(&mut **tx, schema, None, &binding, &mapping).await?;
    }
    // The revision trigger advances `row_revision` on every update.
    sqlx::query(
        "UPDATE bank_bindings SET row_revision = row_revision WHERE schema_id = $1 AND id = ANY($2)",
    )
    .bind(schema)
    .bind(&owners)
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    for owner in owners {
        let binding = storage::binding(&mut **tx, schema, &owner.to_string()).await?;
        audit(tx, context, owner, &binding.encode_to_vec()).await?;
    }
    Ok(())
}

async fn has_history(connection: &mut PgConnection, schema: i64, id: i64) -> Result<bool, Status> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM bank_imports WHERE schema_id = $1 AND binding_id = $2)",
    )
    .bind(schema)
    .bind(id)
    .fetch_one(connection)
    .await
    .map_err(crate::error::internal)
}

async fn audit<O>(
    tx: &mut Transaction<'_, Postgres>,
    context: &RowContext<'_, O>,
    binding: i64,
    evidence: &[u8],
) -> Result<(), Status> {
    let actor = context
        .actor_id
        .ok_or_else(|| crate::i18n::status(tonic::Code::Unauthenticated, "server-e83d5a0c7f12"))?;
    storage::audit(
        &mut **tx,
        context.table.schema_id,
        binding,
        None,
        None,
        actor,
        storage::AuditAction::BindingSaved,
        "",
        evidence,
    )
    .await
}

fn record_id<O>(context: &RowContext<'_, O>) -> Result<i64, Status> {
    context
        .record_id
        .ok_or_else(|| crate::error::internal("Bank configuration row identity is missing"))
}
