use std::collections::{BTreeMap, BTreeSet};

use common::proto::kompress::tables_data::ValueOverride;
use sqlx::{Arguments, postgres::PgArguments};

use super::super::{
    cell_binding::{BoundColumn, RawTemporal, bind_cell},
    live_results, row_id_conflict_status,
};
use super::*;
use crate::capabilities::ModuleWriteState;
use crate::catalog::shared::column_mapping::{dangling_link_status, duplicate_value_status};
use crate::catalog::shared::table_source::quote;
use crate::ledgers::{self, ContributionOrigin, TouchedTargets};
use crate::search::{SearchIndexOperation, enqueue_search_index_job};

/// The SQL and the comparison before an edit use the very same parameters.
/// No caller may add columns between validation and persistence.
pub(in crate::tables_data::operations) struct BoundWrite<'a> {
    row: RowWrite<'a>,
    actor: Option<Uuid>,
    params: PgArguments,
    assignments: Vec<(String, String)>,
    temporal: Vec<(String, Option<RawTemporal>)>,
}

impl<'a> ValidatedRow<'a> {
    pub fn bind(
        self,
        timezone: &str,
        inherited_instants: Option<&HashSet<String>>,
    ) -> Result<BoundWrite<'a>, Status> {
        BoundWrite::bind(self.row, self.actor, self.owner_version.as_ref(), timezone, inherited_instants)
    }
}

impl<'a> EvaluatedRow<'a> {
    /// Downstream scripts read through SQL. Stage just this result so they
    /// can see it before the complete row goes through validation.
    pub fn bind_result(self) -> Result<BoundWrite<'a>, Status> {
        BoundWrite::bind(self.row, None, None, "UTC", None)
    }
}

impl<'a> BoundWrite<'a> {
    fn bind(
        row: RowWrite<'a>,
        actor: Option<Uuid>,
        owner_version: Option<&link_positions::OwnerVersion>,
        timezone: &str,
        inherited_instants: Option<&HashSet<String>>,
    ) -> Result<Self, Status> {
        let schema = row.schema;
        let mut params = PgArguments::default();
        let mut assignments = Vec::new();
        let mut temporal = Vec::new();
        for (name, cell) in row.changes.iter() {
            let label = schema.names.alias(name)?;
            let storage = *schema.storage.get(name).ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-b201b9e8514a",
                    &[("v0", label.to_string())],
                )
            })?;
            let column = BoundColumn {
                label,
                storage,
                mapping: schema
                    .mappings
                    .iter()
                    .find(|mapping| &mapping.physical_name == name),
            };
            let zone = if inherited_instants.is_some_and(|names| names.contains(name)) {
                "UTC"
            } else {
                timezone
            };
            let raw = bind_cell(&mut params, cell.clone(), &column, zone)?;
            if raw.is_some() || (row.existing.is_some() && matches!(storage, Storage::Temporal(_)))
            {
                temporal.push((name.clone(), raw));
            }
            assignments.push((
                name.clone(),
                schema.source.write_parameter(name, assignments.len() + 1),
            ));
        }
        for (key, version) in &row.links.versions {
            params.add(*version).map_err(internal)?;
            let value = link_positions::version_parameter(
                owner_version,
                key,
                *version,
                assignments.len() + 1,
            );
            assignments.push((key.clone(), value));
        }
        if let Some(stored) = row.existing {
            params.add(stored.id).map_err(internal)?;
        } else if let Some(owner) = schema.source.owner_column() {
            params.add(schema.table.schema_id).map_err(internal)?;
            assignments.push((owner.to_owned(), format!("${}", assignments.len() + 1)));
        }
        Ok(BoundWrite {
            row,
            actor,
            params,
            assignments,
            temporal,
        })
    }
}

/// Compare intent independently of the payload. This includes switching
/// between a manual empty cell and an automatic empty cell.
fn include_mode_changes(
    previous: &HashSet<String>,
    overrides: &[(String, Option<ManualOverride>)],
    changed: &mut Vec<String>,
) {
    for (column, manual) in overrides {
        if previous.contains(column) != manual.is_some() && !changed.contains(column) {
            changed.push(column.clone());
        }
    }
}

impl<'a> BoundWrite<'a> {
    pub fn is_empty(&self) -> bool {
        self.assignments.is_empty() && self.row.overrides.is_empty()
    }

    pub fn unchanged(self) -> Result<StoredRow<'a>, Status> {
        let stored = self.row.existing.ok_or_else(|| internal("Missing row for update"))?;
        Ok(StoredRow {
            id: stored.id,
            revision: stored.revision,
            row: self.row,
            temporal: Vec::new(),
        })
    }

    pub fn projection_names(&self) -> impl Iterator<Item = &String> {
        self.row
            .links
            .projections
            .iter()
            .map(|projection| &projection.output_physical_name)
    }

    pub async fn differences(
        &self,
        tx: &mut Transaction<'_, Postgres>,
    ) -> Result<Vec<String>, Status> {
        let row = &self.row;
        let source = &row.schema.source;
        let mut changed = Vec::new();
        if !self.assignments.is_empty() {
            let comparisons = self
                .assignments
                .iter()
                .map(|(column, value)| format!("{} IS DISTINCT FROM {value}", quote(column)))
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!(
                "SELECT ARRAY[{comparisons}] FROM {} WHERE id = ${} AND ({})",
                source.physical_relation(),
                self.assignments.len() + 1,
                source.scope_predicate()
            );
            let differences = sqlx::query_scalar_with::<_, Vec<bool>, _>(
                sqlx::AssertSqlSafe(sql),
                self.params.clone(),
            )
            .fetch_one(&mut **tx)
            .await
            .map_err(internal)?;
            for ((column, _), differs) in self.assignments.iter().zip(differences) {
                if differs {
                    changed.push(column.clone());
                }
            }
        }
        include_mode_changes(&row.stored_manual, &row.overrides, &mut changed);
        Ok(changed)
    }

    pub async fn persist(
        self,
        tx: &mut Transaction<'_, Postgres>,
        module_state: &[ModuleWriteState],
    ) -> Result<StoredRow<'a>, Status> {
        let row = self.row;
        let schema = row.schema;
        let source = &schema.source;
        let relation = source.physical_relation();
        let update = row.existing.is_some();
        let sql = if update {
            // Mode-only and source pin changes require a revision,
            // even when the displayed values stay identical.
            let assignments = if self.assignments.is_empty() {
                "\"row_revision\" = \"row_revision\"".to_string()
            } else {
                self.assignments
                    .iter()
                    .map(|(key, value)| format!("{} = {value}", quote(key)))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            format!(
                "UPDATE {relation} SET {assignments} WHERE id = ${} AND ({}) RETURNING id, row_revision",
                self.assignments.len() + 1,
                source.scope_predicate()
            )
        } else if self.assignments.is_empty() {
            if schema.deferred.is_empty() {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-c515ecaf3da8",
                ));
            }
            format!("INSERT INTO {relation} DEFAULT VALUES RETURNING id, row_revision")
        } else {
            let columns = self
                .assignments
                .iter()
                .map(|(key, _)| quote(key))
                .collect::<Vec<_>>()
                .join(", ");
            let values = self
                .assignments
                .iter()
                .map(|(_, value)| value.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            format!(
                "INSERT INTO {relation} ({columns}) VALUES ({values}) RETURNING id, row_revision"
            )
        };
        let (id, revision) =
            sqlx::query_as_with::<_, (i64, i64), _>(sqlx::AssertSqlSafe(sql), self.params)
                .fetch_optional(&mut **tx)
                .await
                .map_err(|error| storage_error(error, schema, update, module_state))?
                .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-60de363f3674"))?;

        // Subsequent projections, ledger writes and callbacks must already
        // see the mode belonging to this revision.
        value_overrides::persist(
            &mut **tx,
            schema.id,
            id,
            &row.overrides,
            self.actor,
        )
        .await?;
        Ok(StoredRow {
            id,
            revision,
            row,
            temporal: self.temporal,
        })
    }

    /// A refresh that moved no result writes no row. For an overridden value,
    /// what its script now expects is still saved.
    pub async fn keep(self, tx: &mut Transaction<'_, Postgres>) -> Result<StoredRow<'a>, Status> {
        let row = self.row;
        let stored = row.existing.ok_or_else(|| internal("Only a stored row can be kept"))?;
        value_overrides::persist(&mut **tx, row.schema.id, stored.id, &row.overrides, None).await?;
        Ok(StoredRow {
            id: stored.id,
            revision: stored.revision,
            row,
            temporal: Vec::new(),
        })
    }
}

fn storage_error(
    error: sqlx::Error,
    schema: &WriteSchema,
    update: bool,
    module_state: &[ModuleWriteState],
) -> Status {
    let table = &schema.table.table_name;
    if update && let Some(status) = row_locks::immutability_status(&error) {
        return status;
    }
    if let Some(status) = dangling_link_status(&error, &schema.mappings)
        .or_else(|| duplicate_value_status(&error, table, &schema.mappings, &schema.unique_groups))
        .or_else(|| capabilities::registry().storage_error(&error, module_state))
    {
        return status;
    }
    if let Some(db) = error.as_database_error() {
        match db.code().as_deref() {
            // These errors describe the caller's own input without physical names.
            Some("22P02" | "22003") => {
                return crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-b2f87e98cc99",
                    &[("v0", db.message().to_string())],
                );
            }
            Some("42P01") if !update => {
                return internal(format!(
                    "Table '{table}' is defined but does not physically exist in the database as {}",
                    schema.source.read_sql()
                ));
            }
            Some("23505")
                if !update && db.constraint().is_some_and(|name| name.ends_with("_pkey")) =>
            {
                return row_id_conflict_status(
                    "server-detail-d7b22c6a8dad",
                    &[("v0", table.clone())],
                );
            }
            Some(code @ ("40001" | "40P01")) if update => {
                return internal(format!("Failed to update the row: SQLSTATE {code}"));
            }
            _ => {}
        }
    }
    if update {
        tracing::error!(error = %error, table = %table, "Row update failed");
        internal("Failed to update the row")
    } else {
        internal(format!("Row insert failed for table '{table}': {error}"))
    }
}

/// This revision identifies the source of ledger effects. Module
/// callbacks can still advance it before the response is produced.
pub(in crate::tables_data::operations) struct StoredRow<'a> {
    pub id: i64,
    pub revision: i64,
    row: RowWrite<'a>,
    temporal: Vec<(String, Option<RawTemporal>)>,
}

pub(in crate::tables_data::operations) struct PendingFinish {
    pub id: i64,
    table_id: i64,
    table_name: String,
    read_sql: String,
    has_overrides: bool,
}

impl PendingFinish {
    pub async fn finish(
        self,
        tx: &mut Transaction<'_, Postgres>,
        profile: &str,
    ) -> Result<CommittedRow, Status> {
        let revision = StoredRow::read_revision(tx, &self.read_sql, self.id).await?;
        let value_overrides = if self.has_overrides {
            value_overrides::warnings(&mut **tx, self.table_id, self.id).await?
        } else {
            Vec::new()
        };
        enqueue_search_index_job(
            tx, profile, &self.table_name, self.id, SearchIndexOperation::Upsert,
        )
        .await
        .map_err(|error| internal(format!("Failed to persist search indexing job: {error}")))?;
        Ok(CommittedRow {
            id: self.id,
            revision,
            value_overrides,
        })
    }
}

/// The result to publish once the owning transaction commits. Batch,
/// preview and restore callers retain ownership of their outer transaction.
pub(in crate::tables_data::operations) struct CommittedRow {
    pub id: i64,
    pub revision: i64,
    pub value_overrides: Vec<ValueOverride>,
}

impl StoredRow<'_> {
    pub fn changes(&self) -> &PhysicalRow<Cell> {
        &self.row.changes
    }

    pub fn effective(&self) -> &PhysicalRow<Cell> {
        &self.row.effective
    }

    pub fn record_results(&self, results: &mut live_results::Results) {
        let Some(old) = self.row.existing else { return };
        let projections = self.row.links.projections.iter().map(|p| &p.output_physical_name);
        for name in self.row.changes.keys().chain(projections) {
            if let Some((before, after)) = old.data.get(name).zip(self.row.effective.get(name)) {
                results.record((self.row.schema.id, self.id), name, before, after);
            }
        }
    }

    pub fn writes_links(&self) -> bool {
        !self.row.links.versions.is_empty()
    }

    pub fn collect_review(mut self, save: &mut live_results::Saving<'_>) {
        save.effects.append(&mut self.row.effects);
        save.projections.append(&mut self.row.links.projections);
    }

    pub async fn review_duplicate(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        review: record_duplicate::LedgerReview<'_>,
    ) -> Result<bool, Status> {
        self.row.review_duplicate(tx, review).await
    }

    pub fn unchanged_linked_values(&self) -> BTreeSet<String> {
        self.row.links.projections.iter().filter_map(|projection| {
            let name = &projection.output_physical_name;
            self.row.existing?.data.get(name)?.same_value(self.row.effective.get(name)?)
                .then(|| name.clone())
        }).collect()
    }

    async fn stage(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        change: live_results::Change,
        lookup_only: bool,
    ) -> Result<(Vec<live_results::Change>, TouchedTargets), Status> {
        let schema = self.row.schema;
        let period_date = schema.lifecycle.closed_period_date_column.as_ref().and_then(|column| {
            Some((schema.table.schema_id, self.row.existing?.data.get(column)?))
        });
        let changes = change.saved(tx, lookup_only, self.unchanged_linked_values(), period_date).await?;
        let balances = if !schema.deferred.is_empty() {
            self.reconcile_scripts(tx, &schema.table.schema_name).await?
        } else {
            self.reconcile(tx, &schema.table.schema_name).await?
        };
        Ok((changes, balances))
    }

    pub async fn settle_and_follow(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        change: live_results::Change,
        table: TableContext<'_>,
        actor: Option<Uuid>,
        options: Option<&ModuleRowOptions>,
        review: &mut live_results::Review<'_>,
    ) -> Result<TouchedTargets, Status> {
        let schema = self.row.schema;
        // This save must wait for its sources before checking assertions,
        // validating the row and reporting its ledger effects to the caller.
        let (changes, balances) = self.stage(tx, change, review.document.is_some()).await?;
        if let Some(results) = &mut review.results {
            self.record_results(results);
        }
        if let Some(effects) = review.effects.as_deref_mut() {
            effects.touched.extend(&balances.rows);
        }
        let save = live_results::Saving::new(schema, self.id, &self.row.changes);
        let key = (schema.id, self.id);
        let mut saves = BTreeMap::from([(key, save)]);
        let touched = live_results::Saving::follow(&mut saves, tx, changes, balances, actor, review).await?;
        let save = saves.remove(&key).unwrap();
        self.row.complete(tx, self.id, save, table, actor, options).await?;
        Ok(touched)
    }
}

impl RowWrite<'_> {
    async fn complete(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        id: i64,
        save: live_results::Saving<'_>,
        table: TableContext<'_>,
        actor: Option<Uuid>,
        options: Option<&ModuleRowOptions>,
    ) -> Result<(), Status> {
        let schema = self.schema;
        self.links.projections.extend(save.projections);
        for (id, effect) in save.effects {
            self.effects.retain(|(script, _)| *script != id);
            self.effects.push((id, effect));
        }
        if !schema.deferred.is_empty() || !save.changed.is_empty()
            || (self.effective.is_empty() && !self.links.projections.is_empty())
        {
            self.effective = live_results::current_values(tx, schema, id).await?;
            for name in save.changed {
                self.changes.insert(name.clone(), self.effective[&name].clone());
            }
            // An import can assert a LOOKUP value that moved with this save.
            for projection in &mut self.links.projections {
                if !projection.overridable {
                    projection.cell = self.effective[&projection.output_physical_name].clone();
                }
            }
        }
        if !schema.deferred.is_empty() {
            self.check_assertions()?;
            evaluation::check_extensions(schema, &self.effective)?;
            schema.derived.check_presence(
                tx, schema.id, &schema.validations, actor, schema.check_site, &self.effective, &mut Default::default(),
            ).await?;
            self.validate_rules(tx, table, actor, options).await?;
        }
        Ok(())
    }
}

impl StoredRow<'_> {
    pub async fn reconcile(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        profile: &str,
    ) -> Result<TouchedTargets, Status> {
        let mut touched = self.reconcile_scripts(tx, profile).await?;
        posting::reconcile(
            tx, profile, self.row.schema.id, self.id, self.revision,
            &self.row.effective, &self.row.schema.postings, &mut touched,
        )
        .await?;
        Ok(touched)
    }

    pub async fn reconcile_scripts(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        profile: &str,
    ) -> Result<TouchedTargets, Status> {
        let mut touched = TouchedTargets::default();
        let table = self.row.schema.id;
        let effective = &self.row.effective;
        for (script, effects) in &self.row.effects {
            let origin = ContributionOrigin::Script(*script);
            ledgers::numeric::reconcile_effects(
                tx,
                profile,
                table,
                self.id,
                self.revision,
                origin,
                effective,
                &effects.quantity,
                &mut touched,
            )
            .await?;
            ledgers::boolean::reconcile_effects(
                tx,
                profile,
                table,
                self.id,
                origin,
                effective,
                &effects.boolean,
                &mut touched,
            )
            .await?;
            ledgers::enumeration::reconcile_effects(
                tx,
                profile,
                table,
                self.id,
                origin,
                effective,
                &effects.enumeration,
                &mut touched,
            )
            .await?;
        }
        Ok(touched)
    }

    pub async fn save_temporal_inputs(
        &self,
        tx: &mut Transaction<'_, Postgres>,
    ) -> Result<(), Status> {
        for (physical_column, value) in &self.temporal {
            if let Some((raw_value, source_timezone)) = value {
                let result = if self.row.existing.is_none() {
                    sqlx::query!(
                        r#"INSERT INTO table_temporal_raw_values
               (table_definition_id, row_id, physical_column, raw_value, source_timezone)
               VALUES ($1, $2, $3, $4, $5)"#,
                        self.row.schema.id,
                        self.id,
                        physical_column,
                        raw_value,
                        source_timezone.as_deref(),
                    )
                    .execute(&mut **tx)
                    .await
                } else {
                    sqlx::query!(
                        r#"INSERT INTO table_temporal_raw_values
                   (table_definition_id, row_id, physical_column, raw_value, source_timezone)
                   VALUES ($1, $2, $3, $4, $5)
                   ON CONFLICT (table_definition_id, row_id, physical_column)
                   DO UPDATE SET raw_value = EXCLUDED.raw_value,
                                 source_timezone = EXCLUDED.source_timezone"#,
                        self.row.schema.id,
                        self.id,
                        physical_column,
                        raw_value,
                        source_timezone.as_deref(),
                    )
                    .execute(&mut **tx)
                    .await
                };
                result.map_err(|error| {
                    internal(format!("Failed to store raw temporal value: {error}"))
                })?;
            } else {
                sqlx::query!(
                    "DELETE FROM table_temporal_raw_values WHERE table_definition_id = $1 AND row_id = $2 AND physical_column = $3",
                    self.row.schema.id, self.id, physical_column,
                )
                .execute(&mut **tx).await.map_err(|error| internal(format!("Failed to clear raw temporal value: {error}")))?;
            }
        }
        Ok(())
    }

    pub async fn revision(&self, tx: &mut Transaction<'_, Postgres>) -> Result<i64, Status> {
        Self::read_revision(tx, &self.row.schema.source.read_sql(), self.id).await
    }

    async fn read_revision(
        tx: &mut Transaction<'_, Postgres>,
        read: &str,
        id: i64,
    ) -> Result<i64, Status> {
        let sql = format!("SELECT row_revision FROM {read} current_source WHERE id = $1");
        sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
            .bind(id)
            .fetch_one(&mut **tx)
            .await
            .map_err(internal)
    }

    async fn enqueue(&self, tx: &mut Transaction<'_, Postgres>, profile: &str) -> Result<(), Status> {
        enqueue_search_index_job(
            tx, profile, &self.row.schema.table.table_name, self.id, SearchIndexOperation::Upsert,
        )
        .await
        .map_err(|error| internal(format!("Failed to persist search indexing job: {error}")))?;
        Ok(())
    }

    pub fn into_pending(self) -> PendingFinish {
        let schema = self.row.schema;
        PendingFinish {
            id: self.id,
            table_id: schema.id,
            table_name: schema.table.table_name.clone(),
            read_sql: schema.source.read_sql(),
            has_overrides: !self.row.overrides.is_empty() || !self.row.stored_manual.is_empty(),
        }
    }

    pub async fn finish(
        self,
        tx: &mut Transaction<'_, Postgres>,
        profile: &str,
    ) -> Result<CommittedRow, Status> {
        self.into_pending().finish(tx, profile).await
    }
}

/// The import owns one group of inserts until the next table needs its results.
#[derive(Default)]
pub(crate) struct ImportChanges {
    pub(in crate::tables_data::operations) schema: Option<WriteSchema>,
    changes: Vec<live_results::Change>,
    balances: TouchedTargets,
    rows: Vec<ImportedRow>,
}

struct ImportedRow {
    id: i64,
    index: usize,
    changes: PhysicalRow<Cell>,
    projections: Vec<link_projections::ProjectionWrite>,
    assertions: HashMap<String, Cell>,
    linked: link_projections::ImportAssertions,
}

impl ImportChanges {
    pub(in crate::tables_data::operations) async fn push(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        stored: StoredRow<'_>,
        index: usize,
        linked: link_projections::ImportAssertions,
    ) -> Result<(), Status> {
        let schema = stored.row.schema;
        let change = live_results::Change::whole(schema.id, stored.id);
        let (changes, balances) = stored.stage(tx, change, false).await?;
        self.changes.extend(changes);
        self.balances.rows.extend(balances.rows);
        stored.enqueue(tx, &schema.table.schema_name).await?;
        self.rows.push(ImportedRow {
            id: stored.id, index, linked,
            changes: stored.row.changes,
            projections: stored.row.links.projections,
            assertions: stored.row.assertions,
        });
        Ok(())
    }

    pub(crate) async fn follow(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        actor: Uuid,
    ) -> Result<(), Status> {
        let Self { schema, rows, changes, balances } = std::mem::take(self);
        let Some(schema) = schema else { return Ok(()) };
        let mut saves = rows.iter().map(|row| {
            ((schema.id, row.id), live_results::Saving::new(&schema, row.id, &row.changes))
        }).collect::<BTreeMap<_, _>>();
        live_results::Saving::follow(
            &mut saves, tx, changes, balances, Some(actor), &mut Default::default(),
        ).await?;

        let read = schema.source.read_sql();
        let table = TableContext {
            schema_id: schema.table.schema_id, profile_name: &schema.table.schema_name,
            table_definition_id: schema.id, table_name: &schema.table.table_name, qualified_table: &read,
        };
        for pending in rows {
            let id = pending.id;
            let save = saves.remove(&(schema.id, id)).unwrap();
            let mut row = RowWrite {
                schema: &schema, existing: None,
                changes: pending.changes, effective: PhysicalRow::from_storage(HashMap::new()),
                links: LinkWrites { versions: Vec::new(), projections: pending.projections },
                overrides: Vec::new(), stored_manual: HashSet::new(),
                effects: Vec::new(), assertions: pending.assertions,
            };
            let result = async {
                row.complete(tx, id, save, table, Some(actor), None).await?;
                link_projections::verify_import_assertions(tx, &row.links.projections, pending.linked).await?;
                let revision = StoredRow::read_revision(tx, &read, id).await?;
                live_results::run_callbacks(tx, &RowContext {
                    table, mutation: RowMutation::Insert, result_refresh: false, record_id: Some(id), revision,
                    actor_id: Some(actor), previous: None, changes: None, options: None,
                }, &mut Default::default()).await?;
                Ok(())
            }.await;
            result.map_err(|status| crate::tables_data::import::import_row_failure(status, pending.index))?;
        }
        live_results::settle(tx, Some(actor)).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mode_only_changes_protect_the_row_and_its_history_once() {
        let previous = HashSet::from(["old".to_owned(), "retained".to_owned()]);
        let overrides = [
            ("old".to_owned(), None),
            ("new".to_owned(), Some(ManualOverride::copied())),
            (
                "retained".to_owned(),
                Some(ManualOverride::script(&Cell::Empty).retained()),
            ),
        ];
        let mut changed = vec!["new".to_owned()];
        include_mode_changes(&previous, &overrides, &mut changed);
        assert_eq!(changed, ["new", "old"]);
    }
}
