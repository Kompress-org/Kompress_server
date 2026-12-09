//! Bindings and their field rows are written through the catalog. Each write
//! is checked against the shop's manifest and the bound table, as strictly as
//! the exchange reads them.

use super::{mapping, model::Manifest, storage, tables};
use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase};
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

const REMAPPED: &str =
    "server-a1332e91940c";

pub(super) async fn row<O>(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    context: &RowContext<'_, O>,
) -> Result<(), Status> {
    let name = context.table.table_name;
    if !tables::EDITABLE.contains(&name) {
        return Ok(());
    }
    let schema = context.table.schema_id;
    if phase == RowPhase::BeforeWrite {
        // A running exchange reads the bindings; their change waits for it.
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('eshop_exchange', $1))")
            .bind(schema)
            .execute(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
        let (Some(id), RowMutation::Update | RowMutation::Delete) =
            (context.record_id, context.mutation)
        else {
            return Ok(());
        };
        return before_change(tx, schema, name, id, context).await;
    }
    let id = context
        .record_id
        .ok_or_else(|| crate::i18n::status(tonic::Code::Internal, "server-7597ef0bda76"))?;
    let mut changed = Vec::new();
    if name == tables::BINDINGS {
        if context.mutation == RowMutation::Delete {
            return Ok(());
        }
        changed.push(id);
    } else {
        let binding_id = field_binding(tx, schema, id).await?;
        if context.mutation != RowMutation::Delete
            && synchronized_binding(tx, schema, binding_id).await?
        {
            return Err(crate::i18n::status(tonic::Code::FailedPrecondition, REMAPPED));
        }
        changed.push(binding_id);
        // A row moved to another binding leaves the previous one to check too.
        let previous = context
            .previous
            .and_then(|row| row.get("binding_id"))
            .and_then(Cell::link_id);
        if let Some(previous) = previous.filter(|previous| *previous != binding_id) {
            changed.push(previous);
        }
    }
    let bindings = storage::bindings(&mut **tx, schema).await?;
    let current = bindings
        .iter()
        .find(|b| b.id == changed[0])
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-5ad1c6fefe86"))?;
    // Disabling always succeeds; enabling checks the whole mapping again.
    if name == tables::BINDINGS && context.mutation == RowMutation::Update && !current.enabled {
        return Ok(());
    }
    let connection =
        sqlx::query("SELECT manifest, currency FROM shops WHERE schema_id = $1")
            .bind(schema)
            .fetch_optional(&mut **tx)
            .await
            .map_err(crate::error::internal)?
            .ok_or_else(|| {
                crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-e0a9af317194",
                )
            })?;
    let manifest: Manifest =
        serde_json::from_value(connection.try_get("manifest").map_err(crate::error::internal)?)
            .map_err(crate::error::internal)?;
    let currency = storage::currency(&connection)?;
    for binding in bindings.iter().filter(|b| changed.contains(&b.id)) {
        let resource = manifest
            .resources
            .iter()
            .find(|r| r.name == binding.resource)
            .ok_or_else(|| {
                let known: Vec<_> = manifest.resources.iter().map(|r| r.name.as_str()).collect();
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-982dcdab3a55",
                    &[
                        ("v0", format!("{}", binding.resource)),
                        ("v1", format!("{}", known.join(", "))),
                    ],
                )
            })?;
        mapping::check(&mut **tx, schema, currency, resource, binding).await?;
    }
    Ok(())
}

/// A binding whose records are linked to shop records keeps its resource,
/// table and field rows; it may still be enabled or disabled.
async fn before_change<O>(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    name: &str,
    id: i64,
    context: &RowContext<'_, O>,
) -> Result<(), Status> {
    if name == tables::FIELDS {
        let binding_id = field_binding(tx, schema, id).await?;
        if synchronized_binding(tx, schema, binding_id).await? {
            return Err(crate::i18n::status(tonic::Code::FailedPrecondition, REMAPPED));
        }
        return Ok(());
    }
    let stored = sqlx::query(
        "SELECT resource, table_id FROM shop_links WHERE schema_id = $1 AND id = $2",
    )
    .bind(schema)
    .bind(id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let resource: String = stored.try_get("resource").map_err(crate::error::internal)?;
    let table_id: i64 = stored.try_get("table_id").map_err(crate::error::internal)?;
    let remapped = context.mutation == RowMutation::Delete
        || context.changes.is_some_and(|changes| {
            text_differs(changes, "resource", &resource)
                || id_differs(changes, "table_id", table_id)
        });
    if remapped && synchronized(tx, schema, &resource).await? {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, REMAPPED));
    }
    Ok(())
}

fn text_differs(changes: &PhysicalRow<Cell>, column: &str, stored: &str) -> bool {
    changes
        .get(column)
        .is_some_and(|value| !matches!(value, Cell::Text(value) if value == stored))
}

fn id_differs(changes: &PhysicalRow<Cell>, column: &str, stored: i64) -> bool {
    changes
        .get(column)
        .is_some_and(|value| *value != Cell::Integer(stored))
}

async fn field_binding(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    id: i64,
) -> Result<i64, Status> {
    sqlx::query_scalar(
        "SELECT binding_id FROM shop_fields WHERE schema_id = $1 AND id = $2",
    )
    .bind(schema)
    .bind(id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)
}

async fn synchronized_binding(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    binding_id: i64,
) -> Result<bool, Status> {
    let resource: Option<String> =
        sqlx::query_scalar("SELECT resource FROM shop_links WHERE schema_id = $1 AND id = $2")
            .bind(schema)
            .bind(binding_id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
    match resource {
        Some(resource) => synchronized(tx, schema, &resource).await,
        None => Ok(false),
    }
}

async fn synchronized(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    resource: &str,
) -> Result<bool, Status> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM shop_syncs WHERE schema_id = $1 AND resource = $2)",
    )
    .bind(schema)
    .bind(resource)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)
}
