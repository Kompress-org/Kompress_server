use super::{model, storage};
use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase};
use common::proto::komp_ac::sales::SaleState;
use prost_types::{Value, value::Kind};
use sqlx::{Postgres, Transaction};
use tonic::Status;

fn text(value: &Value) -> Result<&str, Status> {
    match value.kind.as_ref() {
        Some(Kind::StringValue(value)) => Ok(value),
        _ => Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-ec4da3fcc6d9",
        )),
    }
}

pub(super) fn parent_id(value: &Value) -> Result<i64, Status> {
    match value.kind.as_ref() {
        Some(Kind::StringValue(value)) => model::id(value),
        Some(Kind::StructValue(value)) => value
            .fields
            .get("id")
            .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-56b7ecd80236"))
            .and_then(parent_id),
        Some(Kind::NumberValue(value))
            if value.is_finite()
                && value.fract() == 0.0
                && *value > 0.0
                && *value <= 9_007_199_254_740_991.0 =>
        {
            Ok(*value as i64)
        }
        _ => Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-6fdafa400b0c",
        )),
    }
}

pub(super) async fn guard(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    context: &RowContext<'_, ()>,
) -> Result<(), Status> {
    if phase != RowPhase::BeforeWrite {
        return Ok(());
    }
    let profile = context.table.profile_name;
    let table = context.table.table_definition_id;
    let binding: Option<(String, i32, Option<i64>, Option<i64>)> = sqlx::query_as(storage::sql(
        profile,
        "SELECT c.physical_name, b.kind, b.customer_column_id, b.total_column_id FROM {sales}sales_bindings b
         JOIN table_definition_columns c ON c.id = b.state_column_id WHERE b.table_id = $1",
    ))
    .bind(table)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if let Some((state_column, kind, customer, total)) = binding {
        let configured = if let (Some(customer), Some(total)) = (customer, total) {
            storage::business_columns(&mut **tx, table, customer, total).await?;
            true
        } else {
            false
        };
        let kind = model::kind(kind)?;
        let changes = context.changes;
        let supplied = changes.and_then(|row| row.get(&state_column));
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
        let current: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT {} FROM {} WHERE id = $1",
            storage::quote(&state_column),
            context.table.qualified_table
        )))
        .bind(
            context
                .record_id
                .ok_or_else(|| crate::error::internal("Missing Sales record identity"))?,
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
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
        if !configured && to != from {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-2b13cef25abc",
            ));
        }
        let other_fields = changes.is_some_and(|row| row.keys().any(|key| key != &state_column));
        if (from != SaleState::Draft || to != from) && other_fields {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-bfa7fe33634d",
            ));
        }
        return Ok(());
    }

    let link: Option<(String, i64, String)> = sqlx::query_as(storage::sql(
        profile,
        "SELECT link.physical_name, b.table_id, state.physical_name
         FROM {sales}sales_line_bindings l
         JOIN table_definition_columns link ON link.id = l.link_column_id
         JOIN {sales}sales_bindings b ON b.table_id = l.document_table_id
         JOIN table_definition_columns state ON state.id = b.state_column_id
         WHERE link.table_definition_id = $1",
    ))
    .bind(table)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let Some((link, document_table, state_column)) = link else {
        return Ok(());
    };
    let mut parents = std::collections::BTreeSet::new();
    if context.mutation != RowMutation::Insert {
        let previous: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT {} FROM {} WHERE id = $1",
            storage::quote(&link),
            context.table.qualified_table
        )))
        .bind(
            context
                .record_id
                .ok_or_else(|| crate::error::internal("Missing Sales line identity"))?,
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        parents.insert(previous.ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-a67d661d57e4")
        })?);
    }
    if let Some(value) = context.changes.and_then(|row| row.get(&link)) {
        parents.insert(parent_id(value)?);
    } else if context.mutation == RowMutation::Insert {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-6fdafa400b0c",
        ));
    }
    let source = storage::ordinary(&mut *tx, context.table.schema_id, document_table).await?;
    for parent in parents {
        // Lock the authoritative document, not a duplicated status. Acceptance
        // and a line edit serialize on this row even on separate connections.
        let value: Option<Option<String>> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT {} FROM {} WHERE id = $1 AND deleted = FALSE FOR SHARE",
            storage::quote(&state_column),
            source.physical_relation()
        )))
        .bind(parent)
        .fetch_optional(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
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
