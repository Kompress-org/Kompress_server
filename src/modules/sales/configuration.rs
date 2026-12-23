use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::auth::rbac::{self, action};
use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase};
use crate::tables_data::row_locks::{self, LookupHold};

use super::{model, storage, tables};

pub(super) async fn lock(tx: &mut Transaction<'_, Postgres>, schema: i64) -> Result<(), Status> {
    sqlx::query!("SELECT pg_advisory_xact_lock(hashtextextended('sales_rules', $1))", schema)
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    Ok(())
}

/// Validates the binding left behind by a write to either Sales table, so form
/// writes and blueprint imports follow the same rules.
pub(super) async fn row(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    context: &RowContext<'_, ()>,
) -> Result<(), Status> {
    let schema = context.table.schema_id;
    if phase == RowPhase::BeforeWrite {
        lock(tx, schema).await?;
        return Ok(());
    }
    if context.mutation == RowMutation::Delete {
        if context.table.table_name == tables::BINDINGS {
            let id = context
                .record_id
                .ok_or_else(|| crate::error::internal("Missing Sales configuration identity"))?;
            let table: Option<i64> =
                sqlx::query_scalar("SELECT table_id FROM sales_rules WHERE schema_id = $1 AND id = $2")
                    .bind(schema)
                    .bind(id)
                    .fetch_optional(&mut **tx)
                    .await
                    .map_err(crate::error::internal)?;
            if let Some(table) = table {
                release_document_locks(tx, schema, table, context.actor_id).await?;
            }
        }
        return Ok(());
    }
    let id = context
        .record_id
        .ok_or_else(|| crate::error::internal("Missing Sales configuration identity"))?;
    let binding_id = if context.table.table_name == tables::BINDINGS {
        let name: String =
            sqlx::query_scalar!("SELECT name FROM sales_rules WHERE schema_id = $1 AND id = $2", schema, id)
                .fetch_one(&mut **tx)
                .await
                .map_err(crate::error::internal)?;
        if name.trim().is_empty() || name.len() > 2048 || name.chars().any(char::is_control) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-97dc1eed8c30",
            ));
        }
        id
    } else {
        sqlx::query_scalar!(
            "SELECT binding_id FROM sales_line_rules WHERE schema_id = $1 AND id = $2",
            schema,
            id,
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?
    };
    let binding = storage::binding(&mut **tx, schema, binding_id).await?;
    if let Some(actor) = context.actor_id {
        let role: String = sqlx::query_scalar!("SELECT role FROM users WHERE id = $1", actor)
            .fetch_optional(&mut **tx)
            .await
            .map_err(crate::error::internal)?
            .ok_or_else(|| {
                crate::i18n::status(tonic::Code::Unauthenticated, "server-bb0bb8377cf2")
            })?;
        rbac::authorize_catalogue_on(&mut **tx, &role, binding.table_id, action::READ).await?;
        for &link in &binding.line_link_column_ids {
            let (line_table, _, _) = storage::column(&mut **tx, link).await?;
            rbac::authorize_catalogue_on(&mut **tx, &role, line_table, action::READ).await?;
        }
    }
    let changed = |field: &str, current: &str| {
        context
            .previous
            .and_then(|row| row.get(field))
            .is_some_and(|previous| previous.to_string() != current)
    };
    let workflow_changed = context.table.table_name == tables::BINDINGS
        && (context.mutation == RowMutation::Insert
            || changed("table_id", &binding.table_id.to_string())
            || changed("kind", model::stored_kind(binding.kind)?)
            || changed("state_column_id", &binding.state_column_id.to_string()));
    let previous_table = context
        .previous
        .filter(|_| context.table.table_name == tables::BINDINGS)
        .and_then(|row| row.get("table_id"))
        .and_then(|value| value.to_string().parse::<i64>().ok())
        .filter(|table| *table != binding.table_id);
    if let Some(table) = previous_table {
        release_document_locks(tx, schema, table, context.actor_id).await?;
    }
    storage::validate_binding(&mut **tx, schema, &binding, workflow_changed).await
}

/// A table that stops being a Sales document no longer carries the locks its
/// states took; a seal from another owner stays.
async fn release_document_locks(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    table: i64,
    actor: Option<uuid::Uuid>,
) -> Result<(), Status> {
    let documents: Vec<i64> = sqlx::query_scalar(
        "SELECT row_id FROM table_row_locks
         WHERE schema_id = $1 AND table_definition_id = $2 AND owner_module = $3",
    )
    .bind(schema).bind(table).bind(super::ID)
    .fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    let holds = documents.into_iter()
        .map(|document| LookupHold::Sales { table, document })
        .collect::<Vec<_>>();
    let released = row_locks::release_lookups(tx, schema, &holds).await?;
    row_locks::release_locks_for_table_owner_in_tx(tx, schema, table, super::ID, actor, released).await
}
