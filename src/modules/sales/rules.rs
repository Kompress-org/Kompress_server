use super::{model, storage};
use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase};
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::typed_column::{self, ResolvedTable, RowLock, RowVisibility};
use common::proto::komp_ac::sales::SaleState;
use sqlx::{Postgres, Transaction};
use tonic::Status;

fn text(value: &Cell) -> Result<&str, Status> {
    match value {
        Cell::Text(value) => Ok(value),
        _ => Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-ec4da3fcc6d9",
        )),
    }
}

pub(super) fn parent_id(value: &Cell) -> Result<i64, Status> {
    value.link_id().filter(|id| *id > 0).ok_or_else(|| {
        crate::i18n::status(tonic::Code::InvalidArgument, "server-6fdafa400b0c")
    })
}

pub(super) async fn guard(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    context: &RowContext<'_, ()>,
) -> Result<(), Status> {
    if phase != RowPhase::BeforeWrite {
        return Ok(());
    }
    let schema = context.table.schema_id;
    let table = context.table.table_definition_id;
    let binding = sqlx::query!(
        "SELECT b.kind, b.state_column_id, b.customer_column_id, b.total_column_id FROM sales_rules b
         WHERE b.schema_id = $1 AND b.table_id = $2 AND NOT b.deleted",
        schema,
        table,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let target = ResolvedTable::from_context(&context.table);
    if let Some(binding) = binding {
        let state_column = storage::state_column(&mut **tx, table, binding.state_column_id).await?;
        storage::business_columns(
            &mut **tx,
            table,
            binding.customer_column_id,
            binding.total_column_id,
        )
        .await?;
        let kind = model::kind(&binding.kind)?;
        let changes = context.changes;
        let supplied = changes.and_then(|row| row.get(state_column.physical()));
        if context.mutation == RowMutation::Insert {
            let state = model::state(text(supplied.ok_or_else(|| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-4ce506371e54")
            })?)?)?;
            if state != SaleState::Draft {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-da030b8e32f5",
                ));
            }
            return Ok(());
        }
        let record_id = context
            .record_id
            .ok_or_else(|| crate::error::internal("Missing Sales record identity"))?;
        let current = typed_column::read_existing_cell(
            &mut **tx,
            &target,
            record_id,
            &state_column,
            RowVisibility::Any,
            RowLock::None,
        )
        .await?;
        let from = model::state(current.as_deref().ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-b86b1a21520c")
        })?)?;
        model::validate_state(kind, from)?;
        if context.mutation == RowMutation::Delete {
            return if from == SaleState::Draft {
                Ok(())
            } else {
                Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-9fb9d1640def",
                ))
            };
        }
        let to = supplied
            .map(|value| model::state(text(value)?))
            .transpose()?
            .unwrap_or(from);
        model::transition(kind, from, to)?;
        let other_fields =
            changes.is_some_and(|row| row.keys().any(|key| key != state_column.physical()));
        if (from != SaleState::Draft || to != from) && other_fields {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-bfa7fe33634d",
            ));
        }
        return Ok(());
    }

    let link = sqlx::query!(
        "SELECT l.link_column_id, b.table_id, b.state_column_id
         FROM sales_line_rules l
         JOIN table_definition_columns link ON link.id = l.link_column_id
         JOIN sales_rules b ON b.id = l.binding_id AND NOT b.deleted
         WHERE l.schema_id = $1 AND NOT l.deleted AND link.table_definition_id = $2",
        schema,
        table,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let Some(line) = link else {
        return Ok(());
    };
    let link = storage::line_link_column(&mut **tx, table, line.table_id, line.link_column_id)
        .await?;
    let state_column = storage::state_column(&mut **tx, line.table_id, line.state_column_id)
        .await?;
    let mut parents = std::collections::BTreeSet::new();
    if context.mutation != RowMutation::Insert {
        let record_id = context
            .record_id
            .ok_or_else(|| crate::error::internal("Missing Sales line identity"))?;
        let previous = typed_column::read_existing_cell(
            &mut **tx,
            &target,
            record_id,
            &link,
            RowVisibility::Any,
            RowLock::None,
        )
        .await?;
        parents.insert(previous.ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-a67d661d57e4")
        })?);
    }
    if let Some(value) = context.changes.and_then(|row| row.get(link.physical())) {
        parents.insert(parent_id(value)?);
    } else if context.mutation == RowMutation::Insert {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-6fdafa400b0c",
        ));
    }
    let source = storage::ordinary(&mut *tx, schema, line.table_id).await?;
    let document_table = ResolvedTable::from_source(line.table_id, &source);
    for parent in parents {
        // Lock the authoritative document, not a duplicated status. Acceptance
        // and a line edit serialize on this row even on separate connections.
        let value = typed_column::read_cell(
            &mut **tx,
            &document_table,
            parent,
            &state_column,
            RowVisibility::Live,
            RowLock::ForShare,
        )
        .await?;
        let value = value.flatten().ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-3c239c844aa1")
        })?;
        if model::state(&value)? != SaleState::Draft {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-6f8bb169a952",
            ));
        }
    }
    Ok(())
}
