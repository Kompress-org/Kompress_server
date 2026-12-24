use std::collections::BTreeSet;

use super::{model, storage};
use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase, TableContext};
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::schema_qualifier::quote_identifier;
use crate::catalog::shared::typed_column::{
    self, LinkColumn, ResolvedTable, RowLock, RowVisibility, TextColumn,
};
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

/// The document a line belongs to and where its state is.
struct LineRule {
    link: LinkColumn,
    documents: ResolvedTable,
    state_column: TextColumn,
}

impl LineRule {
    async fn load(
        tx: &mut Transaction<'_, Postgres>,
        schema: i64,
        table: i64,
    ) -> Result<Option<Self>, Status> {
        let line = sqlx::query!(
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
        let Some(line) = line else {
            return Ok(None);
        };
        let link = storage::line_link_column(&mut **tx, table, line.table_id, line.link_column_id)
            .await?;
        let state_column =
            storage::state_column(&mut **tx, line.table_id, line.state_column_id).await?;
        let source = storage::ordinary(&mut *tx, schema, line.table_id).await?;
        let documents = ResolvedTable::from_source(line.table_id, &source);
        Ok(Some(Self { link, documents, state_column }))
    }
}

/// A document past its draft keeps its results and those of its lines. An
/// offer sent at one price does not follow the price list.
pub(super) async fn held_rows(
    tx: &mut Transaction<'_, Postgres>,
    context: &TableContext<'_>,
    ids: &[i64],
) -> Result<BTreeSet<i64>, Status> {
    let schema = context.schema_id;
    let table = context.table_definition_id;
    let rows = ResolvedTable::from_context(context);
    let state_column: Option<i64> = sqlx::query_scalar(
        "SELECT state_column_id FROM sales_rules WHERE schema_id = $1 AND table_id = $2 AND NOT deleted",
    )
    .bind(schema)
    .bind(table)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let sql = if let Some(id) = state_column {
        let state = storage::state_column(&mut **tx, table, id).await?;
        format!("SELECT live.id, {} FROM {} live WHERE live.id = ANY($1)", state.qualified("live"), rows.relation())
    } else if let Some(line) = LineRule::load(tx, schema, table).await? {
        format!(
            "SELECT live.id, {} FROM {} live JOIN {} document ON document.id = {} WHERE live.id = ANY($1)",
            line.state_column.qualified("document"), rows.relation(), line.documents.relation(),
            line.link.qualified("live"),
        )
    } else {
        return Ok(BTreeSet::new());
    };
    let states: Vec<(i64, Option<String>)> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
        .bind(ids)
        .fetch_all(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    let mut held = BTreeSet::new();
    for (id, state) in states {
        if let Some(state) = state && model::state(&state)? != SaleState::Draft {
            held.insert(id);
        }
    }
    Ok(held)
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

    let Some(line) = LineRule::load(tx, schema, table).await? else {
        return Ok(());
    };
    let LineRule { link, documents, state_column } = line;
    let mut parents = BTreeSet::new();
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
    for parent in parents {
        // Lock the authoritative document, not a duplicated status. Acceptance
        // and a line edit serialize on this row even on separate connections.
        let value = typed_column::read_cell(
            &mut **tx,
            &documents,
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
pub(super) const LOCK_REF: &str = "document_state";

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

/// The live lines of the selected documents, by table.
async fn lines(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    table: i64,
    documents: &[i64],
) -> Result<Vec<(i64, Vec<i64>)>, Status> {
    let links: Vec<(i64, String)> = sqlx::query_as(
        "SELECT link.table_definition_id, link.physical_name FROM sales_line_rules l
         JOIN table_definition_columns link ON link.id = l.link_column_id
         JOIN sales_rules b ON b.id = l.binding_id AND NOT b.deleted
         WHERE l.schema_id = $1 AND NOT l.deleted AND b.table_id = $2 ORDER BY link.table_definition_id",
    )
    .bind(schema)
    .bind(table)
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let mut lines = Vec::with_capacity(links.len());
    for (line_table, link) in links {
        let source = storage::ordinary(&mut **tx, schema, line_table).await?;
        let rows = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT id FROM {} WHERE {} = ANY($1) AND NOT deleted ORDER BY id",
            source.physical_relation(),
            quote_identifier(&link),
        )))
        .bind(documents)
        .fetch_all(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        lines.push((line_table, rows));
    }
    Ok(lines)
}

async fn business_lock_columns(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    state_column: &str,
) -> Result<Vec<String>, Status> {
    // Ledger projections still reach their columns; the state column
    // keeps its allowed transitions.
    let ledger =
        crate::table_definition::lifecycle_policy::declared_ledger_projection_columns_in_tx(
            &mut **tx, table,
        )
        .await?;
    let policy = crate::table_definition::lifecycle_policy::load_table_lifecycle_policy(&mut **tx, table).await?;
    Ok(crate::catalog::shared::column_mapping::load_table_column_mappings(
        &mut **tx,
        table,
        &[],
    )
    .await
    .map_err(crate::error::internal)?
    .into_iter()
    .map(|column| column.physical_name)
    .filter(|name| {
        name != state_column
            && !common::system_column::is_system_column(name)
            && !ledger.contains(name)
            && !policy.live_when_locked.contains(name)
    })
    .collect::<std::collections::BTreeSet<_>>()
    .into_iter()
    .collect())
}

/// Keep the generated Sales lock in step with policy edits on issued documents.
/// Locks set explicitly by other owners still take precedence.
pub(super) async fn refresh_document_locks(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
) -> Result<(), Status> {
    let Some(state) = sqlx::query_scalar(
        "SELECT state_column_id FROM sales_rules WHERE table_id = $1 AND NOT deleted",
    )
    .bind(table)
    .fetch_optional(&mut **tx).await.map_err(crate::error::internal)? else {
        return Ok(());
    };
    let state = storage::state_column(&mut **tx, table, state).await?;
    let business = business_lock_columns(tx, table, state.physical()).await?;
    sqlx::query(
        "UPDATE table_row_locks SET locked_columns = $4
         WHERE table_definition_id = $1 AND owner_module = $2 AND owner_ref = $3 AND lock_level = $5",
    )
    .bind(table).bind(super::ID).bind(LOCK_REF).bind(business)
    .bind(crate::tables_data::row_locks::RowLockLevel::Columns.as_str())
    .execute(&mut **tx).await.map_err(crate::error::internal)?;
    Ok(())
}

/// Mirrors a written document's state into its row lock, so every writer
/// meets the same rule: a draft is open, a document on its way locks every
/// business column but the state, and a terminal document is frozen.
pub(super) async fn hold_document_lock(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    context: &RowContext<'_, ()>,
) -> Result<Option<crate::tables_data::row_locks::TreeRows>, Status> {
    use crate::tables_data::row_locks::{self, LookupHold, RowLockLevel, RowLockSpec};
    if phase != RowPhase::AfterWrite || context.mutation != RowMutation::Update {
        return Ok(None);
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
        return Ok(None);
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
    let spec = |lock_level, locked_columns, reason: &str| RowLockSpec {
        owner_module: super::ID.into(),
        owner_ref: LOCK_REF.into(),
        lock_level,
        locked_columns,
        locked_by: context.actor_id,
        reason: reason.into(),
    };
    let lock = if state == SaleState::Draft {
        None
    } else if is_terminal(kind, state) {
        Some(spec(RowLockLevel::Frozen, Vec::new(), "sales_document_final"))
    } else {
        let business = business_lock_columns(tx, table, state_column.physical()).await?;
        (!business.is_empty())
            .then(|| spec(RowLockLevel::Columns, business, "sales_document_issued"))
    };
    let hold = LookupHold::Sales { table, document: record_id };
    match lock {
        Some(spec) => {
            row_locks::acquire_with_lookups(tx, schema, table, &[record_id], &spec, hold).await?;
            // Sales lines need not declare the document as their owner.
            for (line_table, ids) in lines(tx, schema, table, &[record_id]).await? {
                row_locks::hold_lookups(tx, schema, line_table, &ids, hold).await?;
            }
        }
        None => {
            let held = row_locks::list_row_locks(tx, schema, table, record_id)
                .await?
                .iter()
                .any(|lock| lock.owner_module == super::ID && lock.owner_ref == LOCK_REF);
            if held {
                let source = crate::catalog::shared::table_source::load(&mut **tx, table).await?;
                let mut released = row_locks::release_lookups(tx, schema, &[hold]).await?;
                released.extend(lines(tx, schema, table, &[record_id]).await?);
                return row_locks::release_row_lock_changing(
                    tx, &source, schema, table, record_id, super::ID, LOCK_REF, released, None,
                ).await.map(Some);
            }
        }
    }
    Ok(None)
}
