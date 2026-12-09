use super::{model, storage};
use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase};
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::typed_column::{self, ResolvedTable, RowLock, RowVisibility};
use common::proto::kompress::sales::{DocumentKind, SaleState};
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

/// The lock a Sales document holds while it is not a draft.
const LOCK_REF: &str = "document_state";

/// Whether the document can never leave `state`.
pub(super) fn is_terminal(kind: DocumentKind, state: SaleState) -> bool {
    [
        SaleState::Draft,
        SaleState::Sent,
        SaleState::Accepted,
        SaleState::Confirmed,
        SaleState::Cancelled,
    ]
    .into_iter()
    .all(|to| to == state || model::transition(kind, state, to).is_err())
}

/// Mirrors a written document's state into its row lock, so every writer
/// meets the same rule: a draft is open, a document on its way locks every
/// business column but the state, and a terminal document is frozen.
pub(super) async fn hold_document_lock(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    context: &RowContext<'_, ()>,
) -> Result<(), Status> {
    use crate::tables_data::row_locks::{self, RowLockLevel, RowLockSpec};
    if phase != RowPhase::AfterWrite || context.mutation != RowMutation::Update {
        return Ok(());
    }
    let schema = context.table.schema_id;
    let table = context.table.table_definition_id;
    let binding: Option<(String, i64)> = sqlx::query_as(
        "SELECT kind, state_column_id FROM sales_rules WHERE schema_id = $1 AND table_id = $2 AND NOT deleted",
    )
    .bind(schema)
    .bind(table)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let Some((kind, state_column_id)) = binding else {
        return Ok(());
    };
    let record_id = context
        .record_id
        .ok_or_else(|| crate::error::internal("Missing Sales record identity"))?;
    let state_column = storage::state_column(&mut **tx, table, state_column_id).await?;
    let current = typed_column::read_existing_cell(
        &mut **tx,
        &ResolvedTable::from_context(&context.table),
        record_id,
        &state_column,
        RowVisibility::Any,
        RowLock::None,
    )
    .await?;
    let kind = model::kind(&kind)?;
    let state = model::state(current.as_deref().ok_or_else(|| {
        crate::i18n::status(tonic::Code::FailedPrecondition, "server-b86b1a21520c")
    })?)?;
    let spec = |lock_level, locked_columns, allow_projection_columns, reason: &str| RowLockSpec {
        owner_module: super::ID.into(),
        owner_ref: LOCK_REF.into(),
        lock_level,
        locked_columns,
        allow_projection_columns,
        locked_by: context.actor_id,
        reason: reason.into(),
    };
    let lock = if state == SaleState::Draft {
        None
    } else if is_terminal(kind, state) {
        let allowed =
            crate::table_definition::lifecycle_policy::frozen_projection_columns_in_tx(
                &mut **tx, table,
            )
            .await?;
        Some(spec(RowLockLevel::Frozen, Vec::new(), allowed, "sales_document_final"))
    } else {
        // Ledger projections still reach their columns; the state column
        // keeps its allowed transitions.
        let ledger =
            crate::table_definition::lifecycle_policy::declared_ledger_projection_columns_in_tx(
                &mut **tx, table,
            )
            .await?;
        let business = crate::catalog::shared::column_mapping::load_table_column_mappings(
            &mut **tx,
            table,
            &[],
        )
        .await
        .map_err(crate::error::internal)?
        .into_iter()
        .map(|column| column.physical_name)
        .filter(|name| {
            name != state_column.physical()
                && !common::system_column::is_system_column(name)
                && !ledger.contains(name)
        })
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
        (!business.is_empty())
            .then(|| spec(RowLockLevel::Columns, business, Vec::new(), "sales_document_issued"))
    };
    match lock {
        Some(spec) => {
            row_locks::acquire_row_locks_batch_in_tx(&mut **tx, schema, table, &[record_id], &spec)
                .await?;
        }
        None => {
            let held = row_locks::list_row_locks(tx, schema, table, record_id)
                .await?
                .iter()
                .any(|lock| lock.owner_module == super::ID && lock.owner_ref == LOCK_REF);
            if held {
                let source = crate::catalog::shared::table_source::load(&mut **tx, table).await?;
                row_locks::release_row_lock(tx, &source, schema, table, record_id, super::ID, LOCK_REF)
                    .await?;
            }
        }
    }
    Ok(())
}
