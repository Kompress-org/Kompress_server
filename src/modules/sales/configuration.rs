use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::auth::rbac::{self, action};
use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase};

use super::{model, storage, tables};

pub(super) async fn lock(tx: &mut Transaction<'_, Postgres>, schema: i64) -> Result<(), Status> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('sales_bindings', $1))")
        .bind(schema)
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
        return lock(tx, schema).await;
    }
    if context.mutation == RowMutation::Delete {
        return Ok(());
    }
    let id = context
        .record_id
        .ok_or_else(|| crate::error::internal("Missing Sales configuration identity"))?;
    let binding_id = if context.table.table_name == tables::BINDINGS {
        let name: String =
            sqlx::query_scalar("SELECT name FROM sales_bindings WHERE schema_id = $1 AND id = $2")
                .bind(schema)
                .bind(id)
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
        sqlx::query_scalar(
            "SELECT binding_id FROM sales_line_bindings WHERE schema_id = $1 AND id = $2",
        )
        .bind(schema)
        .bind(id)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?
    };
    let binding = storage::binding(&mut **tx, schema, binding_id).await?;
    if let Some(actor) = context.actor_id {
        let role: String = sqlx::query_scalar("SELECT role FROM users WHERE id = $1")
            .bind(actor)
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
    storage::validate_binding(&mut **tx, schema, &binding, workflow_changed).await
}
