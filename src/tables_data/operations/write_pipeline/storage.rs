use std::collections::BTreeSet;

use common::proto::kompress::tables_data::ValueOverride;
use sqlx::{Arguments, postgres::PgArguments};

use super::super::{
    cell_binding::{BoundColumn, RawTemporal, bind_cell},
    row_id_conflict_status,
};
use super::*;
use crate::capabilities::ModuleWriteState;
use crate::catalog::shared::column_mapping::{dangling_link_status, duplicate_value_status};
use crate::catalog::shared::table_source::quote;
use crate::ledgers::{self, ContributionOrigin, TouchedTarget};
use crate::search::{SearchIndexOperation, enqueue_search_index_job};

/// The SQL and the comparison before an edit use the very same parameters.
/// No caller may add columns between validation and persistence.
pub(in crate::tables_data::operations) struct BoundWrite<'a> {
    validated: ValidatedRow<'a>,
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
        let row = &self.row;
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
                self.owner_version.as_ref(),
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
            validated: self,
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
        let row = &self.validated.row;
        self.assignments.is_empty() && row.overrides.is_empty()
            && row.previous_waiting == row.waiting && row.settlement.is_empty()
    }

    pub fn projection_names(&self) -> impl Iterator<Item = &String> {
        self.validated
            .row
            .links
            .projections
            .iter()
            .map(|projection| &projection.output_physical_name)
    }

    pub async fn differences(
        &self,
        tx: &mut Transaction<'_, Postgres>,
    ) -> Result<Vec<String>, Status> {
        let row = &self.validated.row;
        let source = &row.schema.source;
        let mut changed = row.settlement.changed_columns().iter().cloned().collect::<Vec<_>>();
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
        for name in row.previous_waiting.keys().chain(row.waiting.keys()) {
            if row.previous_waiting.get(name) != row.waiting.get(name) && !changed.contains(name) {
                changed.push(name.clone());
            }
        }
        Ok(changed)
    }

    pub fn unchanged(self) -> Result<StoredRow<'a>, Status> {
        let row = self.validated.row;
        let existing = row.existing.ok_or_else(|| internal("Missing recalculation source"))?;
        Ok(StoredRow {
            id: existing.id, revision: existing.revision, row,
            actor: self.validated.actor, temporal: Vec::new(),
        })
    }

    pub async fn persist(
        self,
        tx: &mut Transaction<'_, Postgres>,
        module_state: &[ModuleWriteState],
        profile: &str,
    ) -> Result<StoredRow<'a>, Status> {
        let mut row = self.validated.row;
        let schema = row.schema;
        let source = &schema.source;
        let relation = source.physical_relation();
        let update = row.existing.is_some();
        let sql = if update {
            // Rate-only, mode-only and source pin changes require a revision,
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
        } else {
            if self.assignments.is_empty() {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-c515ecaf3da8",
                ));
            }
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
            self.validated.actor,
        )
        .await?;
        for state in row.waiting.values_mut() {
            if state.source_id == 0 {
                state.source_id = id;
            }
        }
        if row.previous_waiting != row.waiting {
            waiting::save(tx, schema.id, id, &row.waiting).await?;
        }
        let context = conversion::SaveContext {
            profile_name: profile,
            table_definition_id: schema.id,
            source,
            names: &schema.names,
            record_id: id,
            actor: self.validated.actor,
        };
        let revision = conversion::apply_settlement(
            tx, std::mem::take(&mut row.settlement), &context, revision,
        ).await?;
        Ok(StoredRow {
            actor: self.validated.actor,
            id,
            revision,
            row,
            temporal: self.temporal,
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
        .or_else(|| duplicate_value_status(&error, table, &schema.mappings))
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

/// This revision identifies the source of ledger effects, including proofs.
/// Module callbacks can still advance it before the response is produced.
pub(in crate::tables_data::operations) struct StoredRow<'a> {
    pub id: i64,
    pub revision: i64,
    row: RowWrite<'a>,
    actor: Option<Uuid>,
    temporal: Vec<(String, Option<RawTemporal>)>,
}

/// The result to publish once the owning transaction commits. Batch,
/// preview and restore callers retain ownership of their outer transaction.
pub(in crate::tables_data::operations) struct CommittedRow {
    pub id: i64,
    pub revision: i64,
    pub value_overrides: Vec<ValueOverride>,
    pub affected: Option<AffectedRecord>,
}

impl StoredRow<'_> {
    pub fn changes(&self) -> &PhysicalRow<Cell> {
        &self.row.changes
    }

    pub fn writes_links(&self) -> bool {
        !self.row.links.versions.is_empty()
    }

    pub fn proposal(&self) -> Option<Proposal> {
        let row = &self.row;
        if row.effects.is_empty() && row.schema.postings.is_empty() {
            return None;
        }
        Some(Proposal {
            table: row.schema.id,
            id: self.id,
            revision: self.revision,
            effective: row.effective.clone(),
            effects: row.effects.clone(),
            postings: row.schema.postings.clone(),
            had_pending: !row.previous_waiting.is_empty(),
            waiting: row.waiting.clone(),
        })
    }
}

/// A batch can outlive a row's schema and request. Retain the evaluated
/// inputs until all contributions for this record are final.
pub(in crate::tables_data::operations) struct Proposal {
    pub(in crate::tables_data::operations) table: i64,
    pub(in crate::tables_data::operations) id: i64,
    pub(in crate::tables_data::operations) effective: PhysicalRow<Cell>,
    revision: i64,
    effects: Vec<(i64, ScriptLedgerEffects)>,
    postings: Vec<LedgerPosting>,
    pub(in crate::tables_data::operations) had_pending: bool,
    waiting: waiting::States,
}

impl Proposal {
    pub(in crate::tables_data::operations) async fn review_duplicate(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        review: record_duplicate::LedgerReview<'_>,
    ) -> Result<bool, Status> {
        let declared = posting::effects(&self.effective, &self.postings, &self.waiting)?;
        let effects = self.effects.iter().map(|(_, effects)| effects).chain(std::iter::once(&declared));
        review.inspect(tx, self.table, &self.effective, effects).await
    }

    pub(in crate::tables_data::operations) fn origins(&self) -> impl Iterator<Item = ContributionOrigin> {
        self.effects.iter().map(|(script, _)| ContributionOrigin::Script(*script))
            .chain(self.postings.iter().map(LedgerPosting::origin))
    }

    /// Whether the selected posters would still post what `other` posted.
    pub(in crate::tables_data::operations) fn same_effects(
        &self,
        other: &Self,
        selected: impl Fn(ContributionOrigin) -> bool,
    ) -> bool {
        let script = |origin: &i64| selected(ContributionOrigin::Script(*origin));
        let effects = |row: &Self| row.effects.iter().filter(|(id, _)| script(id)).cloned().collect::<Vec<_>>();
        let same_input = |name: &str| self.effective.get(name) == other.effective.get(name);
        effects(self) == effects(other)
            && self.postings.iter().filter(|posting| selected(posting.origin())).all(|posting| {
                posting.row_columns().all(|name| same_input(name) && self.waiting.get(name) == other.waiting.get(name))
            })
            && self.effects.iter().filter(|(id, _)| script(id)).all(|(_, effects)| {
                effects.quantity.iter().all(|effect| same_input(&effect.target_table))
                    && effects.boolean.iter().all(|effect| same_input(&effect.target_table))
                    && effects.enumeration.iter().all(|effect| same_input(&effect.target_table))
            })
    }

    pub(in crate::tables_data::operations) async fn reconcile_pending(
        tx: &mut Transaction<'_, Postgres>,
        table: i64,
        id: i64,
        effective: &PhysicalRow<Cell>,
        postings: &[LedgerPosting],
        waiting: &waiting::States,
        touched: &mut BTreeSet<TouchedTarget>,
    ) -> Result<(), Status> {
        use crate::table_script::dependencies::{DependencyKind, ScriptDependencyContext};
        clear_pending(tx, table, id, touched).await?;
        if waiting.is_empty() { return Ok(()) }
        let mut pending = BTreeSet::new();
        for posting in postings {
            let Some(name) = posting.row_columns().find(|name| waiting.contains_key(*name)) else { continue };
            let (link, column) = posting.target();
            let Some(id) = effective.get(link).and_then(Cell::link_id) else { continue };
            let target = row_currency::linked_table_of(&mut **tx, table, link).await?;
            pending.insert((name.to_owned(), target, id, column.to_owned()));
        }
        // A waiting script never executes. Its declared effects identify the
        // balances that cannot be complete until the script can run.
        let effects = sqlx::query_as::<_, (String, String, i64, serde_json::Value)>(
            "SELECT s.target_column, link.physical_name, dep.target_table_id, dep.context_info
             FROM script_dependencies dep
             JOIN table_scripts s ON s.id = dep.script_id
             JOIN table_definition_columns link ON link.id = dep.link_column_id
             WHERE dep.source_table_id = $1 AND dep.dependency_type = $2",
        ).bind(table).bind(DependencyKind::LedgerEffect.as_str())
            .fetch_all(&mut **tx).await.map_err(internal)?;
        for (name, link, target, info) in effects {
            if !waiting.contains_key(&name) { continue }
            let Some(id) = effective.get(&link).and_then(Cell::link_id) else { continue };
            let ScriptDependencyContext::LedgerEffect { column, .. } =
                crate::table_script::derived::decode_dependency(DependencyKind::LedgerEffect, info)?
                else { return Err(internal("Expected a ledger dependency")) };
            pending.insert((name, target, id, column));
        }
        for (name, target, target_id, column) in pending {
            sqlx::query(
                "INSERT INTO pending_ledger_inputs
                    (source_table_id, source_row_id, source_column, target_table_id, target_row_id, target_column)
                 VALUES ($1, $2, $3, $4, $5, $6)",
            ).bind(table).bind(id).bind(name).bind(target).bind(target_id).bind(column)
                .execute(&mut **tx).await.map_err(internal)?;
            touched.insert((target, target_id));
        }
        Ok(())
    }

    /// Replaces what the selected posters of this row contribute.
    pub(in crate::tables_data::operations) async fn reconcile(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        profile: &str,
        selected: impl Fn(ContributionOrigin) -> bool,
    ) -> Result<BTreeSet<TouchedTarget>, Status> {
        let mut touched = BTreeSet::new();
        if self.had_pending || !self.waiting.is_empty() {
            Self::reconcile_pending(
                tx, self.table, self.id, &self.effective, &self.postings, &self.waiting, &mut touched,
            ).await?;
        }
        let table = self.table;
        let effective = &self.effective;
        for (script, effects) in &self.effects {
            let origin = ContributionOrigin::Script(*script);
            if !selected(origin) { continue }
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
        let postings = self.postings.iter().filter(|posting| selected(posting.origin())).cloned().collect::<Vec<_>>();
        posting::reconcile(
            tx,
            profile,
            table,
            self.id,
            self.revision,
            effective,
            &postings,
            &self.waiting,
            &mut touched,
        )
        .await?;
        Ok(touched)
    }

}

impl StoredRow<'_> {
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
        let sql = format!(
            "SELECT row_revision FROM {} current_source WHERE id = $1",
            self.row.schema.source.read_sql()
        );
        sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
            .bind(self.id)
            .fetch_one(&mut **tx)
            .await
            .map_err(internal)
    }

    pub async fn affected(&self, tx: &mut Transaction<'_, Postgres>, revision: i64) -> Result<Option<AffectedRecord>, Status> {
        let row = &self.row;
        let role = if let Some(actor) = self.actor {
            let Some(role) = sqlx::query_scalar::<_, String>("SELECT role FROM users WHERE id = $1")
                .bind(actor).fetch_optional(&mut **tx).await.map_err(internal)? else { return Ok(None) };
            if let Err(status) = crate::auth::rbac::authorize_catalogue_read_on(tx, &role, row.schema.id).await {
                if status.code() == tonic::Code::PermissionDenied { return Ok(None) }
                return Err(status);
            }
            Some(role)
        } else { None };
        let visibility = crate::capabilities::for_table_on(tx, row.schema.id).await?
            .column_visibility(&row.schema.table.table_name, &row.schema.mappings)?;
        let mut field_states = waiting::public(tx, row.schema.id, &row.waiting).await?;
        field_states.retain(|name, _| visibility.is_visible(name));
        super::super::dependents::redact(
            tx, &row.schema.table.schema_name, row.schema.id, role.as_deref(), &mut field_states,
        ).await?;
        let mut changes = Vec::new();
        for mapping in &row.schema.mappings {
            if !visibility.is_visible(&mapping.display_name) || mapping.field_type.is_exchange_rate()
                || mapping.generated_role.as_deref() == Some(crate::table_definition::models::companion_role::CONVERSION)
            {
                continue;
            }
            let name = &mapping.physical_name;
            let Some(after) = row.effective.get(name) else { continue };
            let before = row.existing.and_then(|stored| stored.data.get(name)).unwrap_or(&Cell::Empty);
            if let Some(change) = super::super::ledger_correction::value_change(
                mapping, before, after, Default::default(), Default::default(),
            ) {
                changes.push(change);
            }
        }
        let waiting_amounts = row.schema.conversions.iter().filter(|column| {
            column.member.as_ref().is_some_and(|member| {
                row.waiting.contains_key(&column.accepted)
                    && row.effective.get(&member.amount).is_some_and(|amount| !matches!(amount, Cell::Empty))
            }) && visibility.is_visible(&column.rate_column)
        }).count();
        Ok(Some(AffectedRecord {
            table_name: row.schema.table.table_name.clone(), id: self.id, row_revision: revision,
            field_states, changes, waiting_amounts: u32::try_from(waiting_amounts).unwrap_or(u32::MAX),
        }))
    }

    pub async fn finish(
        self,
        tx: &mut Transaction<'_, Postgres>,
        profile: &str,
    ) -> Result<CommittedRow, Status> {
        let schema = self.row.schema;
        let revision = self.revision(tx).await?;
        let value_overrides = if self.row.overrides.is_empty() && self.row.stored_manual.is_empty()
        {
            Vec::new()
        } else {
            value_overrides::warnings(&mut **tx, schema.id, self.id).await?
        };
        enqueue_search_index_job(
            tx,
            profile,
            &schema.table.table_name,
            self.id,
            SearchIndexOperation::Upsert,
        )
        .await
        .map_err(|error| internal(format!("Failed to persist search indexing job: {error}")))?;
        let affected = self.affected(tx, revision).await?;
        Ok(CommittedRow {
            affected,
            id: self.id,
            revision,
            value_overrides,
        })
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
