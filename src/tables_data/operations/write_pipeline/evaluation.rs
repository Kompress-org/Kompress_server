use common::proto::kompress::tables_data::ImportRowProblem;
use common::steel::presence::DerivationDecision;

use super::super::computed_value::{
    ComparedValueSource, ComputedValues, request_value, values_match,
};
use super::super::computed_value_mismatch_status;
use super::*;
use crate::steel::{
    execution,
    snapshot::{self, LinkedInputs},
};
use crate::table_definition::managed_table::link_version_column_name;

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
        computed: ComputedValues,
    ) -> Result<EvaluatedRow<'a>, Status> {
        let schema = self.row.schema;
        if !schema.conversions.is_empty() && !schema.scripts.is_empty() {
            // Conversion proofs require a stored id and revision. Leave their
            // readers to the graph, including readers of calculated links.
            let generated = schema.conversions.iter()
                .flat_map(|conversion| conversion.outputs().map(str::to_owned))
                .collect();
            let later = super::super::live_results::with_derived(&schema.derived, generated, true);
            for script in &schema.scripts {
                let name = &script.target_column;
                if !later.contains(name) {
                    continue;
                }
                self.row.deferred.insert(name.clone());
                if script.enforcement.is_strict() {
                    if let Some(value) = self.row.changes.remove(name) {
                        self.row.assertions.insert(name.clone(), value);
                    }
                } else if let Some(mode) = self.modes.get(name) {
                    // Store the choice with this write. The ordered evaluation
                    // replaces the baseline, retaining the user and timestamp.
                    let entry = match mode {
                        OverrideWrite::Automatic => None,
                        OverrideWrite::Manual => Some(ManualOverride::script(&Cell::Empty)),
                    };
                    self.row.overrides.push((name.clone(), entry));
                }
            }
        }
        self.evaluate_selected(tx, computed, None).await
    }

    pub async fn evaluate_selected(
        mut self,
        tx: &mut Transaction<'_, Postgres>,
        computed: ComputedValues,
        outputs: Option<&std::collections::BTreeSet<String>>,
    ) -> Result<EvaluatedRow<'a>, Status> {
        let schema = self.row.schema;
        if self.row.existing.is_some() && computed != ComputedValues::Refreshed && self.row.deferred.is_empty() {
            check_extensions(schema, &self.row.effective)?;
        }
        // Every entry point checks inherited requirements against the same
        // effective row and uses this cache throughout the evaluation.
        let mut linked = std::mem::take(&mut self.linked);
        // A refresh that moves no result must not fail on a rule added later.
        if computed != ComputedValues::Refreshed && self.row.deferred.is_empty() {
            schema
                .derived
                .check_presence(
                    tx,
                    schema.id,
                    &schema.validations,
                    &self.row.effective,
                    &mut linked,
                )
                .await?;
        }
        let mut timings = ScriptTimings::default();
        let held = match self.row.existing {
            Some(stored) if !schema.scripts.is_empty() => {
                row_locks::held_columns(tx, schema.table.schema_id, schema.id, stored.id).await?
            }
            _ => HashSet::new(),
        };
        for script in &schema.scripts {
            if self.row.deferred.contains(&script.target_column)
                || outputs.is_some_and(|names| !names.contains(&script.target_column))
            {
                continue;
            }
            if held.contains(&script.target_column)
                && self.keeps_held_result(&script.target_column, computed)
            {
                continue;
            }
            self.evaluate_one(tx, script, computed, &mut linked, &mut timings)
                .await?;
        }
        Ok(EvaluatedRow {
            row: self.row,
            timings,
        })
    }

    /// A locked result may be behind the rows it reads. It stays that way until
    /// it is unlocked, unless this write asks for another one. Evaluating it
    /// then lets the lock refuse the write.
    fn keeps_held_result(&self, name: &str, computed: ComputedValues) -> bool {
        if computed == ComputedValues::Refreshed {
            return true;
        }
        let Some(stored) = self.row.existing else { return false };
        let same = |key: &str, new: &Cell| stored.data.get(key).is_some_and(|old| old.same_value(new));
        let pinned = |key: &str| {
            let version = link_version_column_name(key);
            self.row.links.versions.iter().any(|(column, _)| *column == version)
        };
        self.modes.get(name).is_none()
            && self.row.changes.get(name).is_none_or(|value| same(name, value))
            && self.row.schema.derived.own_row_inputs(name).into_iter().all(|key| {
                !pinned(key) && self.row.effective.get(key).is_none_or(|value| same(key, value))
            })
    }

    async fn evaluate_one(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        script: &Script,
        computed: ComputedValues,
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
        if script.enforcement.is_strict()
            && supplied.is_none()
            && current.is_none()
            && computed == ComputedValues::Supplied
        {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-15659259e089",
                &[("v0", label.to_owned())],
            ));
        }

        let decision = schema
            .derived
            .decision(tx, schema.id, name, &row.effective, linked)
            .await?;
        let (automatic, effects) = match decision {
            DerivationDecision::Empty => (Cell::Empty, ScriptLedgerEffects::default()),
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
                                &[("v0", label.to_owned()), ("detail1", error.to_string())],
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
        let effective = match script.enforcement {
            ScriptEnforcement::Strict => {
                match strict_result(computed, supplied, current, &automatic, mapping)? {
                    StrictResult::Store => {
                        row.changes.insert(name.clone(), automatic.clone());
                        self.changed.insert(name.clone());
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
                let mode = self.modes.get(name).copied();
                // Unrelated edits retain the stored result and its original evidence.
                if let Some(stored) = row.existing
                    && mode.is_none()
                    && computed != ComputedValues::Refreshed
                    && !schema.derived.own_row_inputs(name).iter().any(|key| {
                        self.changed.contains(*key)
                            || row
                                .effective
                                .get(*key)
                                .zip(stored.data.get(*key))
                                .is_some_and(|(new, old)| !old.same_value(new))
                    })
                {
                    return Ok(());
                }
                let previous = current.filter(|_| row.stored_manual.contains(name));
                if let Some(value) = value_overrides::resolve(mode, supplied, previous)? {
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
                    let same = computed == ComputedValues::Refreshed
                        && match current {
                            Some(value) => {
                                values_match(value, &automatic, mapping, ComparedValueSource::StoredRow)?
                            }
                            None => false,
                        };
                    if !same {
                        row.changes.insert(name.clone(), automatic.clone());
                        self.changed.insert(name.clone());
                    }
                    automatic
                }
            }
        };
        row.effective.insert(name.clone(), effective);
        if !schema.derived.is_calculated_link(schema.id, name) {
            return Ok(());
        }
        let empty = HashMap::new();
        let accepted = if row.existing.is_some() {
            self.accepted
        } else {
            &empty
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
        Ok(())
    }
}

impl RowWrite<'_> {
    pub(super) fn check_assertions(&self) -> Result<(), Status> {
        for (name, value) in &self.assertions {
            let mapping = self.schema.mappings.iter()
                .find(|mapping| &mapping.physical_name == name)
                .ok_or_else(|| internal("Missing script column"))?;
            let automatic = &self.effective[name];
            if !values_match(value, automatic, mapping, ComparedValueSource::Request)? {
                let script = self.schema.scripts.iter().find(|script| &script.target_column == name)
                    .ok_or_else(|| internal("Missing script"))?;
                return Err(mismatch(
                    self.schema.names.alias(name)?, value, ComparedValueSource::Request,
                    automatic, script.script.clone(), Vec::new(),
                ));
            }
        }
        Ok(())
    }
}

enum StrictResult<'a> {
    Store,
    Unchanged,
    Mismatch(&'a Cell, ComparedValueSource),
}

/// An explicit assertion is always binding, even for trusted internal writers.
/// A partial public edit may omit an unchanged strict result only.
fn strict_result<'a>(
    policy: ComputedValues,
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
        if policy == ComputedValues::Supplied {
            return Ok(StrictResult::Mismatch(value, source));
        }
    } else if policy == ComputedValues::Supplied {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-15659259e089",
            &[("v0", mapping.display_name.clone())],
        ));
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

pub(super) fn check_extensions(schema: &WriteSchema, effective: &PhysicalRow<Cell>) -> Result<(), Status> {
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
