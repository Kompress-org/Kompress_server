//! Saves one row again because a value its scripts read has changed.

use std::collections::{BTreeSet, HashMap, HashSet};

use sqlx::{Postgres, Row as _, Transaction};
use tonic::{Code, Status};
use uuid::Uuid;

use super::Output;
use crate::capabilities::{self, RowContext, RowMutation, TableContext};
use crate::catalog::module_tables::table_spec::HistoryPolicy;
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::{PhysicalRow, read_stored_row, stored_row_select};
use crate::catalog::shared::table_resolution::{GLOBAL_SCHEMA_NAME, ResolvedTable};
use crate::column_types::conversion::{self, SaveContext};
use crate::column_types::row_currency::CurrencySources;
use crate::error::internal;
use crate::ledgers::{TouchedTarget, posting};
use crate::tables_data::operations::write_pipeline::{ExistingRow, WriteSchema, WriteTarget};
use crate::tables_data::operations::link_positions;
use crate::tables_data::row_locks::{self, ResultColumns, RowMutationKind};

pub(super) struct Row {
    pub(super) document: TouchedTarget,
    pub(super) scope: ResultColumns,
    pub(super) before: PhysicalRow<Cell>,
    revision: i64,
    pub(super) held: HashSet<String>,
    pub(super) manual: Vec<String>,
    saved: Vec<conversion::SavedConversion>,
    currencies: CurrencySources,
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

pub(super) async fn read(
    tx: &mut Transaction<'_, Postgres>,
    schema: &WriteSchema,
    id: i64,
) -> Result<Option<(PhysicalRow<Cell>, i64, CurrencySources)>, Status> {
    let source = &schema.source;
    let columns = schema.read_columns();
    let (selection, currencies) = stored_row_select(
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

    Ok(Some((before, revision, currencies)))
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

/// Narrows the scan before `open` locks a row. `open` checks each of them again.
pub(super) async fn waiting_rows(
    tx: &mut Transaction<'_, Postgres>,
    schema: &WriteSchema,
) -> Result<BTreeSet<i64>, Status> {
    use crate::catalog::shared::table_source::{self, quote};

    let mut frozen = "EXISTS (SELECT 1 FROM table_row_locks WHERE schema_id = $1 AND table_definition_id = $2
             AND row_id = live.id AND lock_level = 'frozen')".to_owned();
    let mut joins = String::new();
    let mut child = "live".to_owned();
    let mut table = schema.id;
    let mut seen = BTreeSet::new();
    while let Some((parent, column)) = row_locks::owner_link(tx, table).await? {
        if !seen.insert(table) {
            return Err(crate::table_definition::lifecycle_policy::invalid_owner());
        }
        let source = table_source::load(&mut **tx, parent).await?;
        let owner = format!("owner_{}", seen.len());
        joins.push_str(&format!(
            " LEFT JOIN {} {owner} ON {owner}.id = {child}.{}",
            source.physical_relation(), quote(&column),
        ));
        frozen.push_str(&format!(" OR {owner}.freeze_state = 'frozen'"));
        table = parent;
        child = owner;
    }
    let read = schema.source.read_sql();
    let rows: Vec<(i64, bool)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT live.id, COALESCE({frozen}, FALSE) FROM {read} live{joins} WHERE NOT live.deleted",
    )))
    .bind(schema.table.schema_id)
    .bind(schema.id)
    .fetch_all(&mut **tx).await.map_err(internal)?;
    let ids = rows.iter().map(|(id, _)| *id).collect::<Vec<_>>();
    let mut waiting = capabilities::registry().held_rows(tx, &context(schema, &read), &ids).await?;
    waiting.extend(rows.into_iter().filter(|(_, frozen)| *frozen).map(|(id, _)| id));
    Ok(waiting)
}

pub(super) async fn open(
    tx: &mut Transaction<'_, Postgres>,
    schema: &WriteSchema,
    id: i64,
    editing: bool,
) -> Result<Option<Row>, Status> {
    let Some((before, revision, currencies)) = read(tx, schema, id).await? else {
        return Ok(None);
    };
    let table = &schema.table;
    let source = &schema.source;
    let Some((mut scope, owners)) = allowed(row_locks::result_columns(
        tx, table.schema_id, schema.id, id, &schema.lifecycle,
    ).await)? else {
        return Ok(None);
    };
    if matches!(scope, ResultColumns::Open) && !editing
        && !capabilities::registry().held_rows(tx, &context(schema, &source.read_sql()), &[id]).await?.is_empty()
    {
        scope = ResultColumns::Chosen(schema.lifecycle.live_when_locked.clone());
    }
    if matches!(&scope, ResultColumns::Chosen(live) if live.is_empty()) {
        return Ok(None);
    }
    let document = super::document(schema.id, id, owners.as_ref());
    let saved = if matches!(scope, ResultColumns::Open) {
        conversion::read_saved(tx, &schema.conversions, &currencies, source, id).await?
    } else {
        Vec::new()
    };
    let held = row_locks::held_columns(tx, table.schema_id, schema.id, id).await?;
    let manual = super::super::value_overrides::overridden_columns(&mut **tx, schema.id, id).await?;
    Ok(Some(Row { document, scope, before, revision, held, manual, saved, currencies, changed: BTreeSet::new() }))
}

impl Row {
    pub(super) fn conversions(&self, schema: &WriteSchema, columns: &BTreeSet<String>) -> BTreeSet<String> {
        if !matches!(self.scope, ResultColumns::Open) {
            return BTreeSet::new();
        }
        conversion::outputs_reached(
            &schema.conversions, &self.saved, columns, schema.source.history() == HistoryPolicy::ManagedVersions,
        )
    }

    pub(super) async fn apply(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        schema: &WriteSchema,
        id: i64,
        output: &Output,
        actor: Option<Uuid>,
        saving: Option<&mut super::Saving<'_>>,
        mut effects: Option<&mut super::super::ledger_review::Effects>,
    ) -> Result<BTreeSet<TouchedTarget>, Status> {
        let table = &schema.table;
        let source = &schema.source;
        let mut ledgers = BTreeSet::new();
        let Some((before, revision, _)) = read(tx, schema, id).await? else {
            return Ok(ledgers);
        };
        let name = match output {
            Output::Posting(name) => {
                let postings = schema.postings.iter()
                    .filter(|posting| posting.source == *name).cloned().collect::<Vec<_>>();
                if let Some(effects) = effects.as_deref_mut() {
                    effects.capture(tx, table, id, &before).await?;
                }
                posting::reconcile(
                    tx, &table.schema_name, schema.id, id, revision, &before, &postings, &mut ledgers,
                ).await?;
                if saving.is_none() && !ledgers.is_empty() && let Some(effects) = effects {
                    effects.references.push((schema.id, id, self.revision));
                }
                return Ok(ledgers);
            }
            Output::Convert(index) => {
                let context = SaveContext {
                    profile_name: &table.schema_name,
                    table_definition_id: schema.id, source, names: &schema.names, record_id: id, actor,
                };
                let saved = saving.as_ref().map_or(self.saved.as_slice(), |save| save.before);
                let editing = saving.is_some();
                let explain = |status| if editing { status } else { refused(schema, id, status) };
                let mut plan = conversion::plan_settlement(
                    tx, std::slice::from_ref(&schema.conversions[*index]), &self.currencies,
                    &context, saved.get(*index).map(std::slice::from_ref),
                ).await.map_err(explain)?;
                if let Some(save) = saving {
                    if let Some(history) = save.history {
                        history.before_settlement(tx, &mut plan, save.wrote_data).await?;
                    }
                    if !plan.is_empty() {
                        save.wrote_data = true;
                        save.settled = true;
                    }
                } else {
                    let columns = plan.changed_columns().iter().cloned().collect::<Vec<_>>();
                    let guard = row_locks::guard_row_mutation(
                        tx, table.schema_id, schema.id, id, &columns, RowMutationKind::Update,
                    ).await;
                    if allowed(guard)?.is_none() {
                        return Ok(ledgers);
                    }
                    if !plan.is_empty() && let Some(effects) = effects {
                        effects.followed(tx, table, id, self.revision, &self.before).await?;
                    }
                }
                if !plan.changed_columns().is_empty() {
                    self.changed.extend(plan.changed_columns().iter().cloned());
                }
                conversion::apply_settlement(tx, plan, &context).await.map_err(explain)?;
                return Ok(ledgers);
            }
            Output::Script(name) => name,
        };
        let accepted = HashMap::new();
        let target = WriteTarget::Update(ExistingRow { id, revision, data: &before });
        let evaluated = schema
            .parse((PhysicalRow::from_storage(HashMap::new()), HashMap::new()))?
            .resolve(tx, target, &accepted, None)
            .await?
            .evaluate_output(tx, name)
            .await
            .map_err(|status| refused(schema, id, status))?;
        let bound = evaluated.bind_result()?;
        let changed = bound.differences(tx).await?;
        // Even an unchanged result can have lost its last ledger effect.
        let written = if changed.is_empty() {
            bound.keep(tx).await?
        } else {
            if schema.lifecycle.owner_link_column.as_ref() == Some(name) {
                return Err(crate::i18n::status(Code::FailedPrecondition, "server-owner-refresh"));
            }
            let columns = changed.iter().cloned().collect::<BTreeSet<_>>();
            let converted = self.conversions(schema, &columns);
            let affected = columns.iter().chain(&converted).cloned().collect::<Vec<_>>();
            let guard = self.scope.guard(
                tx, table.schema_id, schema.id, id, &affected,
            ).await;
            if allowed(guard)?.is_none() {
                return Ok(ledgers);
            }
            if saving.is_none() && let Some(effects) = effects.as_deref_mut() {
                effects.followed(tx, table, id, self.revision, &self.before).await?;
            }
            let written = bound.persist(tx, &[]).await?;
            if written.writes_links() {
                link_positions::after_write(tx, schema.id, source, id, Some(&changed)).await?;
            }
            written.save_temporal_inputs(tx).await?;
            self.changed.extend(written.changes().keys().cloned());
            written
        };
        if matches!(self.scope, ResultColumns::Open) {
            if let Some(effects) = effects.as_deref_mut() {
                effects.capture(tx, table, id, written.effective()).await?;
            }
            ledgers = written.reconcile_scripts(tx, &table.schema_name).await?;
            if saving.is_none() && changed.is_empty() && !ledgers.is_empty() && let Some(effects) = effects {
                effects.references.push((schema.id, id, self.revision));
            }
        }
        if let Some(save) = saving {
            written.collect_review(save);
        }
        Ok(ledgers)
    }

    pub(super) async fn finish(
        self,
        tx: &mut Transaction<'_, Postgres>,
        schema: &WriteSchema,
        id: i64,
        actor: Option<Uuid>,
    ) -> Result<(), Status> {
        let table = &schema.table;
        let read_sql = schema.source.read_sql();
        let context = context(schema, &read_sql);
        let Some((effective, revision, _)) = read(tx, schema, id).await? else {
            return Ok(());
        };
        let changes = PhysicalRow::from_storage(self.changed.iter()
            .map(|column| (column.clone(), effective[column].clone())).collect());
        let original = ExistingRow { id, revision: self.revision, data: &self.before };
        if matches!(self.scope, ResultColumns::Open) {
            let evaluated = schema.settled(tx, original, effective, changes).await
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
            ).await.map_err(|status| refused(schema, id, status))?;
        } else {
            schema.validate_chosen(tx, original, &changes).await
                .map_err(|status| refused(schema, id, status))?;
        }
        crate::search::enqueue_search_index_job(
            tx, &table.schema_name, &table.table_name, id, crate::search::SearchIndexOperation::Upsert,
        ).await.map_err(internal)?;
        Ok(())
    }
}
