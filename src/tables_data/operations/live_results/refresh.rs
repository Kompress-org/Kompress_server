//! Saves one row again because a value its scripts read has changed.

use std::collections::{BTreeSet, HashMap};

use sqlx::{Postgres, Row, Transaction};
use tonic::{Code, Status};
use uuid::Uuid;

use super::Change;
use crate::capabilities::{self, RowContext, RowMutation, RowPhase, TableContext};
use crate::catalog::module_tables::table_spec::HistoryPolicy;
use crate::catalog::shared::row_data::{PhysicalRow, read_stored_row, stored_row_select};
use crate::catalog::shared::table_resolution::{GLOBAL_SCHEMA_NAME, ResolvedTable};
use crate::column_types::conversion::{self, SaveContext};
use crate::error::internal;
use crate::ledgers::TouchedTarget;
use crate::tables_data::operations::write_pipeline::{Evaluation, ExistingRow, WriteSchema, WriteTarget};
use crate::tables_data::operations::{link_positions, owned_history, put_table_data};
use crate::tables_data::row_locks::{self, ResultColumns};

pub(super) struct Refreshed {
    pub(super) change: Change,
    pub(super) amount_document: Option<TouchedTarget>,
    pub(super) ledgers: BTreeSet<TouchedTarget>,
}

pub(super) async fn load_schema(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
) -> Result<WriteSchema, Status> {
    crate::catalog::repo::tables::lock_for_share(&mut **tx, table).await.map_err(internal)?;
    let (schema_id, schema_name, table_name): (i64, String, String) = sqlx::query_as(
        "SELECT profile.id, profile.name, definition.table_name FROM active_table_definitions definition
         JOIN schemas profile ON profile.id = definition.schema_id WHERE definition.id = $1",
    )
    .bind(table)
    .fetch_one(&mut **tx)
    .await
    .map_err(internal)?;
    let is_global = schema_name == GLOBAL_SCHEMA_NAME;
    let resolved = ResolvedTable {
        schema_id, schema_name, table_definition_id: table, table_name, is_global,
    };
    WriteSchema::load(tx, &resolved).await
}

/// A rule of the row, as opposed to a failed query or a conflict.
fn allowed<T>(result: Result<T, Status>) -> Result<Option<T>, Status> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(status) if status.code() == Code::FailedPrecondition => Ok(None),
        Err(status) => Err(status),
    }
}

/// The change fails as a whole when a result breaks a rule of its row. Say
/// which row, because it is not the one the user is saving.
fn refused(schema: &WriteSchema, row: i64, status: Status) -> Status {
    if !matches!(status.code(), Code::InvalidArgument | Code::FailedPrecondition) {
        return status;
    }
    crate::i18n::status_args(
        status.code(),
        "server-live-result-refused",
        &[
            ("table", schema.table.table_name.clone()),
            ("row", row.to_string()),
            ("reason", status.message().to_owned()),
        ],
    )
}

/// Returns nothing when every result stays as it is.
pub(super) async fn row(
    tx: &mut Transaction<'_, Postgres>,
    schema: &WriteSchema,
    id: i64,
    actor: Option<Uuid>,
    mut effects: Option<&mut super::Effects>,
    rate_changes: Option<&mut Vec<crate::modules::accounting::posting::AmountChange>>,
) -> Result<Option<Refreshed>, Status> {
    let table = &schema.table;
    let source = &schema.source;
    let columns = schema.read_columns();
    let (selection, currencies) = stored_row_select(
        &mut **tx, schema.id, &columns, &schema.logical_types, &schema.mappings, "current_source.",
    )
    .await?;
    let read = source.read_sql();
    let Some(stored) = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {selection} FROM {read} current_source WHERE id = $1 AND NOT deleted FOR UPDATE",
    )))
    .bind(id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(internal)?
    else {
        return Ok(None);
    };
    let before = read_stored_row(&stored, &columns, &schema.logical_types, &schema.mappings)?;
    let revision: i64 = stored.try_get("row_revision").map_err(internal)?;

    let Some(scope) = allowed(row_locks::result_columns(
        tx, table.schema_id, schema.id, id, &schema.lifecycle,
    ).await)? else {
        return Ok(None);
    };
    let accepted = HashMap::new();
    let target = WriteTarget::Update(ExistingRow { id, revision, data: &before });
    let evaluated = schema
        .parse((PhysicalRow::from_storage(HashMap::new()), HashMap::new()))?
        .resolve(tx, target, &accepted, None)
        .await?
        .evaluate(tx, Evaluation::Refresh(&scope))
        .await
        .map_err(|status| refused(schema, id, status))?;
    let results = evaluated.changes().keys().cloned().collect::<Vec<_>>();
    if results.is_empty() {
        if matches!(scope, ResultColumns::Frozen(_)) {
            return Ok(None);
        }
        let kept = evaluated.keep(tx).await?;
        if let Some(effects) = effects.as_deref_mut() {
            effects.capture(tx, table, id, kept.effective()).await?;
        }
        let ledgers = kept.reconcile(tx, &table.schema_name).await?;
        // No result moved, but a script may still have posted another amount.
        if ledgers.is_empty() {
            return Ok(None);
        }
        crate::ledgers::refresh::recompute_targets(tx, &table.schema_name, &ledgers).await?;
        let change = Change::updated(schema.id, id, BTreeSet::new(), &before);
        if let Some(effects) = effects {
            effects.references.push((schema.id, id, revision));
        }
        return Ok(Some(Refreshed { change, amount_document: None, ledgers }));
    }
    let guard = scope.guard(tx, table.schema_id, schema.id, id, &results).await;
    if allowed(guard)?.is_none() {
        return Ok(None);
    }

    let amounts = |changed: &[String]| changed.iter()
        .any(|name| schema.logical_types.get(name).is_some_and(|ty| ty.is_numeric()));

    if let ResultColumns::Frozen(_) = scope {
        let bound = evaluated.validate_frozen(tx).await
            .map_err(|status| refused(schema, id, status))?.bind("UTC", None)?;
        let changed = bound.differences(tx).await?;
        if changed.is_empty() {
            return Ok(None);
        }
        let amount_document = amounts(&changed).then_some((schema.id, id));
        if let Some(effects) = effects {
            effects.followed(tx, table, id, revision, &before).await?;
        }
        let written = bound.persist(tx, &[]).await?;
        written.save_temporal_inputs(tx).await?;
        written.finish(tx, &table.schema_name).await?;
        let change = Change::updated(schema.id, id, changed.into_iter().collect(), &before);
        return Ok(Some(Refreshed { change, amount_document, ledgers: BTreeSet::new() }));
    }

    let saved = conversion::read_saved(tx, &schema.conversions, &currencies, source, id).await?;
    let context = TableContext {
        schema_id: table.schema_id,
        profile_name: &table.schema_name,
        table_definition_id: schema.id,
        table_name: &table.table_name,
        qualified_table: &read,
    };
    let (validated, owners) = evaluated
        .validate(tx, context, actor, None)
        .await
        .map_err(|status| refused(schema, id, status))?;
    if validated.moves_owner() {
        return Err(crate::i18n::status(Code::FailedPrecondition, "server-owner-refresh"));
    }
    let bound = validated.bind("UTC", None)?;
    let changed = bound.differences(tx).await?;
    if changed.is_empty() {
        return Ok(None);
    }
    let amount_document = amounts(&changed).then(|| super::document(schema.id, id, owners.as_ref()));
    if let Some(effects) = effects.as_deref_mut() {
        effects.followed(tx, table, id, revision, &before).await?;
    }
    let mut columns = changed.iter().cloned().collect::<BTreeSet<_>>();
    columns.extend(conversion::outputs_reached(
        &schema.conversions, &saved, &columns, source.history() == HistoryPolicy::ManagedVersions,
    ));
    let author = actor.unwrap_or_else(Uuid::nil);
    put_table_data::before_server_edit(tx, table, source, id, columns.clone(), author).await?;
    if let Some(owners) = &owners {
        owned_history::before_change(tx, owners, author).await?;
    }

    let written = bound.persist(tx, &[]).await?;
    if written.writes_links() {
        link_positions::after_write(tx, schema.id, source, id, Some(&changed)).await?;
    }
    if let Some(effects) = effects {
        effects.capture(tx, table, id, written.effective()).await?;
    }
    let ledgers = written.reconcile(tx, &table.schema_name).await?;
    crate::ledgers::refresh::recompute_targets(tx, &table.schema_name, &ledgers).await?;
    written.save_temporal_inputs(tx).await?;
    conversion::settle(
        tx,
        &schema.conversions,
        &currencies,
        SaveContext {
            profile_name: &table.schema_name,
            table_definition_id: schema.id,
            source,
            names: &schema.names,
            record_id: id,
            actor,
        },
        Some(saved),
    )
    .await?;
    let revision = written.revision(tx).await?;
    let mut output = capabilities::registry()
        .row(
            tx,
            RowPhase::AfterWrite,
            &RowContext {
                table: context,
                mutation: RowMutation::Update,
                record_id: Some(id),
                revision,
                actor_id: actor,
                previous: Some(&before),
                changes: Some(written.changes()),
                options: None,
            },
        )
        .await?;
    let amounts = crate::modules::accounting::posting::sync_after_parent_update(
        tx, schema.id, id, &before, written.changes(), &mut output,
    )
    .await?;
    if let Some(changes) = rate_changes {
        changes.extend(amounts);
    }
    written.finish(tx, &table.schema_name).await?;
    Ok(Some(Refreshed { change: Change::updated(schema.id, id, columns, &before), amount_document, ledgers }))
}
