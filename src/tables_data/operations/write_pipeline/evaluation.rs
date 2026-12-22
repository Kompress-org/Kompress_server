use common::proto::kompress::tables_data::ImportRowProblem;
use common::steel::presence::DerivationDecision;

use super::super::computed_value::{
    ComparedValueSource, request_value, values_match,
};
use super::super::computed_value_mismatch_status;
use super::*;
use crate::steel::{
    execution,
    snapshot::{self, LinkedInputs},
};

#[derive(Default, Clone, Copy)]
pub(in crate::tables_data::operations) struct ScriptTimings {
    pub execution_ms: u128,
    pub context_ms: u128,
    pub engine_ms: u128,
}

impl<'a> ResolvedRow<'a> {
    pub async fn evaluate(
        mut self,
        tx: &mut Transaction<'_, Postgres>,
        profile: &str,
        actor: Option<Uuid>,
        saved: &[conversion::SavedConversion],
        review: Option<&conversion::RateReview<'_>>,
    ) -> Result<EvaluatedRow<'a>, Status> {
        let schema = self.row.schema;
        if self.row.existing.is_some() {
            check_extensions(schema, &self.row.effective)?;
        }
        self.project_waiting(tx).await?;
        self.row.refresh_balance_states(tx).await?;
        let mut linked = LinkedInputs::default();
        linked.refreshed.extend(self.accepted.keys().cloned());
        let mut timings = ScriptTimings::default();
        let context = conversion::SaveContext {
            profile_name: profile,
            table_definition_id: schema.id,
            source: &schema.source,
            names: &schema.names,
            record_id: self.row.existing.map_or(0, |row| row.id),
            actor,
        };
        for name in &schema.steps {
            if let Some(script) = schema.scripts.iter().find(|script| &script.target_column == name) {
                if let Some(old) = self.row.existing && !schema.derived.applies_to(name, old.id) {
                    if self.row.changes.get(name).is_some_and(|new| !old.data.get(name).is_some_and(|v| v.same_value(new))) {
                        return Err(crate::table_script::flow::in_use(&schema.table.table_name));
                    }
                    continue;
                }
                if schema.derived.is_live(name) {
                    self.live_override(script)?;
                } else {
                    let refresh_pin = review.is_some_and(|rates| rates.implicit_pins.contains(name));
                    self.evaluate_one(tx, script, refresh_pin, &mut linked, &mut timings).await?;
                }
                continue;
            }
            let row = &mut self.row;
            if let Some((index, column)) = schema.conversions.iter().enumerate()
                .find(|(_, column)| &column.accepted == name)
            {
                row.settlement.select(
                    tx, &context, column, index, saved.get(index), review,
                    &mut row.effective, &mut row.changes, &mut row.waiting,
                ).await?;
            } else if let Some((index, column, member)) = schema.conversions.iter().enumerate()
                .find_map(|(index, column)| column.member.as_ref()
                    .filter(|member| &member.converted == name).map(|member| (index, column, member)))
            {
                row.settlement.convert(
                    &context, column, member, saved.get(index), review,
                    &mut row.effective, &mut row.changes, &mut row.waiting,
                )?;
            }
        }
        // A newly waiting price defers the total's inherited quantity
        // requirement. A newly resolved price must restore it on this save.
        // Explicit requirements on editable fields remain in force.
        schema
            .derived
            .check_presence(
                tx,
                schema.id,
                &self.row.validations(),
                &self.row.effective,
                &mut linked,
            )
            .await?;
        Ok(EvaluatedRow {
            row: self.row,
            timings,
        })
    }

    async fn project_waiting(&mut self, tx: &mut Transaction<'_, Postgres>) -> Result<(), Status> {
        let row = &mut self.row;
        if !row.schema.derived.projection_outputs().is_empty() {
            waiting::project(
                tx, row.schema.id, row.existing.map(|stored| stored.id),
                &row.effective, &row.links.projections, self.terms.map(|plan| &plan.positions), &mut row.waiting,
            ).await?;
            for name in &self.manual_copies {
                row.waiting.remove(name);
            }
        }
        Ok(())
    }

    fn live_override(&mut self, script: &Script) -> Result<(), Status> {
        let name = &script.target_column;
        let row = &mut self.row;
        row.waiting.remove(name);
        match self.modes.get(name) {
            Some(OverrideWrite::Manual) => {
                row.overrides.push((name.clone(), Some(ManualOverride::script(&Cell::Empty))));
            }
            Some(OverrideWrite::Automatic) => {
                row.overrides.push((name.clone(), None));
                row.changes.insert(name.clone(), Cell::Empty);
                row.effective.insert(name.clone(), Cell::Empty);
            }
            None if row.changes.contains_key(name) => {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument, "server-cell-value-mode",
                    &[("v0", row.schema.names.alias(name)?.to_owned())],
                ));
            }
            None => {}
        }
        Ok(())
    }

    async fn evaluate_one(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        script: &Script,
        refresh_pin: bool,
        linked: &mut LinkedInputs,
        timings: &mut ScriptTimings,
    ) -> Result<(), Status> {
        let row = &mut self.row;
        let schema = row.schema;
        let table = &schema.table;
        let name = &script.target_column;
        let label = schema.names.alias(name)?;
        let mapping = schema
            .mappings
            .iter()
            .find(|mapping| &mapping.physical_name == name)
            .ok_or_else(|| {
                internal(format!(
                    "Script target column '{name}' has no column mapping"
                ))
            })?;
        let storage = *schema
            .storage
            .get(name)
            .ok_or_else(|| internal(format!("Script target column '{name}' has no SQL type")))?;
        let supplied = row.changes.get(name);
        let id = row.existing.map(|stored| stored.id);
        let current = row
            .existing
            .map(|stored| {
                stored.data.get(name).ok_or_else(|| {
                    internal(format!(
                        "Current value for '{name}' is missing from fetched row data"
                    ))
                })
            })
            .transpose()?;
        let (decision, state) = schema
            .derived
            .decision(tx, schema.id, id, name, &row.effective, &row.waiting, linked)
            .await?;
        let (automatic, effects) = match decision {
            DerivationDecision::Waiting | DerivationDecision::Empty => {
                (Cell::Empty, ScriptLedgerEffects::default())
            }
            DerivationDecision::Invalid => {
                let state = state.ok_or_else(|| internal("Invalid input has no diagnostic"))?;
                return Err(waiting::blocked(&state));
            }
            DerivationDecision::Run => {
                let start = Instant::now();
                let context = snapshot::prepare_script_context(
                    tx,
                    script.id,
                    &table.schema_name,
                    &table.table_name,
                    id,
                    &row.effective,
                    linked,
                )
                .await?;
                timings.context_ms += start.elapsed().as_millis();
                let engine_start = Instant::now();
                let result =
                    execution::execute_script_with_reused_engine(script.script.clone(), context)
                        .await
                        .map_err(|error| {
                            crate::i18n::status_args(
                                tonic::Code::InvalidArgument,
                                "server-template-bd3109af328e",
                                &[("v0", format!("{} #{} · {label}", table.table_name, id.unwrap_or_default())),
                                    ("detail1", error.to_string())],
                            )
                        })?;
                timings.engine_ms += engine_start.elapsed().as_millis();
                timings.execution_ms += start.elapsed().as_millis();
                let (mut output, effects) = result.into_values_and_ledger_effects();
                let value = output
                    .pop()
                    .ok_or_else(|| internal("Script returned no values"))?;
                (request_value(storage, mapping, value)?, effects)
            }
        };
        row.effects.push((script.id, effects));
        row.waiting.remove(name);
        if decision == DerivationDecision::Waiting {
            row.waiting.insert(name.clone(), state.ok_or_else(|| internal("Waiting input has no source"))?);
        }
        let mode = self.modes.get(name).copied();
        // A refresh pins an existing custom rate before the calculated link
        // runs. That pin is not a request assertion or manual override.
        let supplied = supplied.filter(|_| !refresh_pin);
        let effective = match script.enforcement {
            ScriptEnforcement::Strict => {
                match strict_result(supplied, current, &automatic, mapping)? {
                    StrictResult::Store => {
                        row.changes.insert(name.clone(), automatic.clone());
                    }
                    StrictResult::Unchanged => {}
                    StrictResult::Mismatch(value, source) => {
                        let (script, inputs) = snapshot::import_script_details(
                            tx,
                            script.id,
                            &script.script,
                            &table.schema_name,
                            &table.table_name,
                            id,
                            &row.effective,
                            decision,
                            linked,
                        )
                        .await;
                        return Err(mismatch(label, value, source, &automatic, script, inputs));
                    }
                }
                automatic
            }
            ScriptEnforcement::Overridable => {
                let previous = current.filter(|_| row.stored_manual.contains(name));
                if let Some(value) = value_overrides::resolve(mode, supplied, previous)? {
                    if let Some(state) = row.waiting.remove(name)
                        && sqlx::query_scalar::<_, bool>(
                            "SELECT EXISTS(SELECT 1 FROM script_dependencies WHERE script_id = $1 AND dependency_type = $2)",
                        ).bind(script.id).bind(crate::table_script::dependencies::DependencyKind::LedgerEffect.as_str())
                            .fetch_one(&mut **tx).await.map_err(internal)?
                    {
                        // A manual output cannot supply a missing posting instruction.
                        return Err(waiting::blocked(&state));
                    }
                    if mode.is_none() && !refresh_pin {
                        return Ok(());
                    }
                    let entry = ManualOverride::script(&automatic);
                    let entry = if previous.is_some_and(|old| old.same_value(&value)) {
                        entry.retained()
                    } else {
                        entry
                    };
                    row.overrides.push((name.clone(), Some(entry)));
                    value
                } else {
                    if previous.is_some() {
                        row.overrides.push((name.clone(), None));
                    }
                    if previous.is_some() || !current.is_some_and(|old| old.same_value(&automatic)) {
                        row.changes.insert(name.clone(), automatic.clone());
                    }
                    automatic
                }
            }
        };
        row.effective.insert(name.clone(), effective);
        if !schema.derived.is_calculated_link(schema.id, name) {
            return Ok(());
        }
        let mut pins = HashMap::new();
        let accepted = if refresh_pin && current.and_then(Cell::link_id) != row.effective.get(name).and_then(Cell::link_id) {
            pins.clone_from(self.accepted);
            pins.remove(name);
            &pins
        } else if row.existing.is_some() {
            self.accepted
        } else {
            &pins
        };
        link_projections::refresh_calculated_link(
            tx,
            schema.id,
            &schema.derived,
            name,
            &mut row.effective,
            row.existing
                .map(|stored| stored.data)
                .or(self.duplicate_inputs.as_ref()),
            accepted,
            &mut row.links.versions,
            &mut row.links.projections,
            &self.manual_copies,
        )
        .await?;
        expose_link_versions(&mut row.effective, &row.links.versions);
        self.project_waiting(tx).await
    }
}

enum StrictResult<'a> {
    Store,
    Unchanged,
    Mismatch(&'a Cell, ComparedValueSource),
}

/// An explicit assertion is always binding, even for trusted internal writers.
/// Omission asks the server to calculate, including on partial edits.
fn strict_result<'a>(
    submitted: Option<&'a Cell>,
    current: Option<&'a Cell>,
    automatic: &Cell,
    mapping: &TableColumnMapping,
) -> Result<StrictResult<'a>, Status> {
    if let Some(value) = submitted {
        let source = ComparedValueSource::Request;
        return Ok(if values_match(value, automatic, mapping, source)? {
            StrictResult::Store
        } else {
            StrictResult::Mismatch(value, source)
        });
    }
    if let Some(value) = current {
        let source = ComparedValueSource::StoredRow;
        if values_match(value, automatic, mapping, source)? {
            return Ok(StrictResult::Unchanged);
        }
    }
    Ok(StrictResult::Store)
}

fn mismatch(
    label: &str,
    value: &Cell,
    source: ComparedValueSource,
    automatic: &Cell,
    script: String,
    script_inputs: Vec<common::proto::kompress::tables_data::ImportScriptInput>,
) -> Status {
    let mismatch = match source {
        ComparedValueSource::Request => computed_value_mismatch_status(
            "server-detail-03b9bf6b9b80",
            &[
                ("v0", label.to_owned()),
                ("v1", automatic.to_string()),
                ("v2", value.to_string()),
            ],
        ),
        ComparedValueSource::StoredRow => computed_value_mismatch_status(
            "server-detail-75555d3e4e5c",
            &[
                ("v0", label.to_owned()),
                ("v1", value.to_string()),
                ("v2", automatic.to_string()),
                ("v3", label.to_owned()),
            ],
        ),
    };
    common::grpc_error::with_import_row_problem(
        mismatch,
        &ImportRowProblem {
            title: crate::i18n::text_args("server-import-calculated-mismatch", &[]),
            column: label.to_owned(),
            received: Some(value.to_string()),
            database: crate::i18n::text_args(
                "server-import-calculated-database",
                &[
                    ("column", label.to_owned()),
                    ("value", automatic.to_string()),
                ],
            ),
            help: crate::i18n::text_args(
                "server-import-calculated-help",
                &[("column", label.to_owned())],
            ),
            script,
            script_inputs,
            ..Default::default()
        },
    )
}

fn check_extensions(schema: &WriteSchema, effective: &PhysicalRow<Cell>) -> Result<(), Status> {
    for (phone, kind) in &schema.logical_types {
        if *kind != FieldType::Phone {
            continue;
        }
        let extension = schema
            .companions
            .of(
                phone,
                crate::table_definition::models::companion_role::EXTENSION,
            )
            .ok_or_else(|| {
                internal(format!(
                    "Phone column '{phone}' has no recorded extension column"
                ))
            })?;
        if effective
            .get(extension)
            .is_some_and(|cell| !cell.is_empty())
            && effective.get(phone).is_none_or(Cell::is_empty)
        {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-cf6efe7d3c88",
                &[("v0", extension.to_string()), ("v1", phone.clone())],
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn number() -> TableColumnMapping {
        TableColumnMapping {
            id: 1,
            ordinal: 1,
            physical_name: "1".into(),
            display_name: "Total".into(),
            field_type: FieldType::Int,
            rounding: common::money::MoneyRounding::None,
            currency: None,
            row_currency: Default::default(),
            generated_from_physical_column: None,
            generated_role: None,
        }
    }

    #[test]
    fn omitted_values_are_calculated_for_inserts_and_partial_changes() {
        let mapping = number();
        let new = Cell::Integer(20);
        for previous in [None, Some(&Cell::Integer(10))] {
            assert!(matches!(strict_result(None, previous, &new, &mapping).unwrap(), StrictResult::Store));
        }
        assert!(matches!(strict_result(None, Some(&new), &new, &mapping).unwrap(), StrictResult::Unchanged));
    }

    #[test]
    fn an_explicit_strict_value_is_an_assertion_even_if_it_matches_the_old_row() {
        let old = Cell::Integer(10);
        let result = strict_result(Some(&old), Some(&old), &Cell::Integer(20), &number()).unwrap();
        assert!(matches!(result, StrictResult::Mismatch(_, ComparedValueSource::Request)));
    }
}
