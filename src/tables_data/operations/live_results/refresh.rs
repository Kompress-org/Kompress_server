//! Saves one row again because a value its scripts read has changed.

use std::collections::{BTreeSet, HashMap, HashSet};

use sqlx::{Postgres, Row as _, Transaction};
use tonic::{Code, Status};
use uuid::Uuid;

use super::Output;
use crate::capabilities::{self, RowContext, RowMutation, TableContext};
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::{PhysicalRow, read_stored_row, stored_row_select};
use crate::catalog::shared::table_resolution::{GLOBAL_SCHEMA_NAME, ResolvedTable};
use crate::error::internal;
use crate::ledgers::{TouchedTarget, TouchedTargets, posting};
use crate::tables_data::operations::write_pipeline::{ExistingRow, RateInput, WriteSchema, WriteTarget};
use crate::tables_data::operations::link_positions;
use crate::tables_data::row_locks::{self, RowMutationKind};

pub(super) struct Row {
    pub(super) document: TouchedTarget,
    pub(super) before: PhysicalRow<Cell>,
    revision: i64,
    pub(super) held: HashSet<String>,
    pub(super) manual: Vec<String>,
    pub(super) changed: BTreeSet<String>,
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
    WriteSchema::load_for_refresh(tx, &resolved).await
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
    if crate::table_validation::calculated::is_failure(&status)
        || !matches!(status.code(), Code::InvalidArgument | Code::FailedPrecondition)
    {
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

pub(super) async fn read(
    tx: &mut Transaction<'_, Postgres>,
    schema: &WriteSchema,
    id: i64,
) -> Result<Option<(PhysicalRow<Cell>, i64)>, Status> {
    let source = &schema.source;
    let columns = schema.read_columns();
    let selection = stored_row_select(
        &mut **tx, schema.id, &columns, &schema.logical_types, &schema.mappings, "current_source.",
    )
    .await?;
    let read = source.read_sql();
    let Some(stored) = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {selection} FROM {read} current_source WHERE id = $1 AND NOT deleted FOR NO KEY UPDATE",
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

    Ok(Some((before, revision)))
}

fn context<'a>(schema: &'a WriteSchema, read: &'a str) -> TableContext<'a> {
    TableContext {
        schema_id: schema.table.schema_id,
        profile_name: &schema.table.schema_name,
        table_definition_id: schema.id,
        table_name: &schema.table.table_name,
        qualified_table: read,
    }
}

pub(super) async fn open(
    tx: &mut Transaction<'_, Postgres>,
    schema: &WriteSchema,
    id: i64,
    editing: bool,
) -> Result<Option<Row>, Status> {
    let Some((before, revision)) = read(tx, schema, id).await? else {
        return Ok(None);
    };
    let table = &schema.table;
    let source = &schema.source;
    let Some(owners) = allowed(row_locks::guard_result_refresh(
        tx, table.schema_id, schema.id, id, &schema.lifecycle,
    ).await)? else {
        return Ok(None);
    };
    if !editing
        && !capabilities::registry().held_rows(tx, &context(schema, &source.read_sql()), &[id]).await?.is_empty()
    {
        return Ok(None);
    }
    let document = super::document(schema.id, id, owners.as_ref());
    let held = row_locks::held_columns(tx, table.schema_id, schema.id, id).await?;
    let manual = super::super::value_overrides::overridden_columns(&mut **tx, schema.id, id).await?;
    Ok(Some(Row { document, before, revision, held, manual, changed: BTreeSet::new() }))
}

impl Row {
    pub(super) async fn apply(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        schema: &WriteSchema,
        id: i64,
        output: &Output,
        dirty: &super::order::Dirty,
        saving: Option<&mut super::Saving<'_>>,
        mut effects: Option<&mut super::super::ledger_review::Effects>,
        results: Option<&mut super::Results>,
    ) -> Result<(TouchedTargets, BTreeSet<String>), Status> {
        let table = &schema.table;
        let source = &schema.source;
        let mut ledgers = TouchedTargets::default();
        let Some((before, revision)) = read(tx, schema, id).await? else {
            return Ok((ledgers, BTreeSet::new()));
        };
        if let Output::Posting(name) = output {
            let postings = schema.postings.iter()
                .filter(|posting| posting.source == *name).cloned().collect::<Vec<_>>();
            if let Some(effects) = effects.as_deref_mut() {
                effects.capture(tx, table, id, &before).await?;
            }
            posting::reconcile(
                tx, &table.schema_name, schema.id, id, revision, &before, &postings, &mut ledgers,
            ).await?;
            if saving.is_none() && !ledgers.rows.is_empty() && let Some(effects) = effects {
                effects.references.push((schema.id, id, self.revision));
            }
            return Ok((ledgers, BTreeSet::new()));
        }
        let accepted = HashMap::new();
        let target = WriteTarget::Update(ExistingRow { id, revision, data: &before });
        let resolved = schema
            .parse((PhysicalRow::from_storage(HashMap::new()), HashMap::new()))?
            .resolve(tx, target, &accepted, None)
            .await?;
        let evaluated = match output {
            Output::Rate => {
                let input = match (dirty.rate_input, &saving) {
                    (RateInput::Currency { .. }, Some(save)) => RateInput::Currency {
                        date_supplied: save.date_supplied, rate_supplied: save.rate_supplied,
                    },
                    (input, _) => input,
                };
                resolved.evaluate_rate(tx, input).await
            }
            Output::Script(name) => resolved.evaluate_output(tx, name).await,
            Output::Posting(_) => unreachable!(),
        }.map_err(|status| refused(schema, id, status))?;
        let bound = evaluated.bind_result()?;
        let changed = bound.differences(tx).await?;
        // Even an unchanged result can have lost its last ledger effect.
        let written = if changed.is_empty() {
            bound.keep(tx).await?
        } else {
            if schema.lifecycle.owner_link_column.as_ref().is_some_and(|name| changed.contains(name)) {
                return Err(crate::i18n::status(Code::FailedPrecondition, "server-owner-refresh"));
            }
            let guard = row_locks::guard_row_mutation(
                tx, table.schema_id, schema.id, id, &changed, RowMutationKind::Update,
            ).await;
            if allowed(guard)?.is_none() {
                return Ok((ledgers, BTreeSet::new()));
            }
            if saving.is_none() && let Some(effects) = effects.as_deref_mut() {
                effects.followed(tx, table, id, self.revision, &self.before).await?;
            }
            let written = bound.persist(tx, &[]).await?;
            if let Some(results) = results {
                written.record_results(results);
            }
            if written.writes_links() {
                link_positions::after_write(tx, schema.id, source, id, Some(&changed)).await?;
            }
            written.save_temporal_inputs(tx).await?;
            self.changed.extend(written.changes().keys().cloned());
            written
        };
        if let Some(effects) = effects.as_deref_mut() {
            effects.capture(tx, table, id, written.effective()).await?;
        }
        ledgers = written.reconcile_scripts(tx, &table.schema_name).await?;
        if saving.is_none() && changed.is_empty() && !ledgers.rows.is_empty() && let Some(effects) = effects {
            effects.references.push((schema.id, id, self.revision));
        }
        let unchanged = written.unchanged_linked_values();
        if let Some(save) = saving {
            written.collect_review(save);
        }
        Ok((ledgers, unchanged))
    }

    pub(super) async fn finish(
        self,
        tx: &mut Transaction<'_, Postgres>,
        schema: &WriteSchema,
        id: i64,
        actor: Option<Uuid>,
        review: &mut super::Review<'_>,
    ) -> Result<(), Status> {
        let table = &schema.table;
        let read_sql = schema.source.read_sql();
        let context = context(schema, &read_sql);
        let Some((effective, revision)) = read(tx, schema, id).await? else {
            return Ok(());
        };
        let changes = PhysicalRow::from_storage(self.changed.iter()
            .map(|column| (column.clone(), effective[column].clone())).collect());
        let original = ExistingRow { id, revision: self.revision, data: &self.before };
        let evaluated = schema.settled(tx, original, actor, effective, changes).await
            .map_err(|status| refused(schema, id, status))?;
        let (validated, _) = evaluated.validate(tx, context, actor, None).await
            .map_err(|status| refused(schema, id, status))?;
        super::hooks::run(
            tx,
            &RowContext {
                result_refresh: true,
                table: context, mutation: RowMutation::Update, record_id: Some(id), revision,
                actor_id: actor, previous: Some(&self.before), changes: Some(validated.changes()), options: None,
            },
            review,
        ).await.map_err(|status| refused(schema, id, status))?;
        crate::search::enqueue_search_index_job(
            tx, &table.schema_name, &table.table_name, id, crate::search::SearchIndexOperation::Upsert,
        ).await.map_err(internal)?;
        Ok(())
    }
}
