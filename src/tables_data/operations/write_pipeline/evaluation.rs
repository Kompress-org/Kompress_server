use common::proto::kompress::tables_data::ImportRowProblem;
use common::steel::presence::DerivationDecision;

use super::super::computed_value::{ComparedValueSource, request_value, values_match};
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum Evaluation<'a> {
    Save,
    Output(&'a str),
}

impl<'a> ResolvedRow<'a> {
    pub async fn evaluate(
        mut self,
        tx: &mut Transaction<'_, Postgres>,
        actor: Option<Uuid>,
    ) -> Result<EvaluatedRow<'a>, Status> {
        let schema = self.row.schema;
        for name in &schema.deferred {
            if let Some(mode) = self.modes.get(name) {
                // Store the choice with this write. The ordered evaluation
                // replaces the baseline, retaining the user and timestamp.
                let entry = match mode {
                    OverrideWrite::Automatic => None,
                    OverrideWrite::Manual => Some(ManualOverride::script(&Cell::Empty)),
                };
                self.row.overrides.push((name.clone(), entry));
            }
        }
        self.evaluate_selected(tx, Evaluation::Save, actor).await
    }

    pub async fn evaluate_output(
        self,
        tx: &mut Transaction<'_, Postgres>,
        name: &str,
        actor: Option<Uuid>,
    ) -> Result<EvaluatedRow<'a>, Status> {
        self.evaluate_selected(tx, Evaluation::Output(name), actor).await
    }

    async fn evaluate_selected(
        mut self,
        tx: &mut Transaction<'_, Postgres>,
        evaluation: Evaluation<'_>,
        actor: Option<Uuid>,
    ) -> Result<EvaluatedRow<'a>, Status> {
        let schema = self.row.schema;
        if self.row.existing.is_some() && evaluation == Evaluation::Save && schema.deferred.is_empty() {
            check_extensions(schema, &self.row.effective)?;
        }
        // Every entry point checks inherited requirements against the same
        // effective row and uses this cache throughout the evaluation.
        let mut linked = std::mem::take(&mut self.linked);
        let held = match self.row.existing {
            Some(stored) if schema.rate.is_some() || !schema.scripts.is_empty() => {
                row_locks::held_for_save(tx, schema.table.schema_id, schema.id, stored.id, schema.pass.as_deref()).await?
            }
            _ => HashSet::new(),
        };
        if evaluation == Evaluation::Save && let Some(rate) = &schema.rate {
            let locked = held.contains(&rate.date) || held.contains(&rate.rate);
            self.fill_exchange_rate(tx, rate, RateInput::Unchanged, locked).await?;
        }
        // A refresh that moves no result must not fail on a rule added later.
        if evaluation == Evaluation::Save && schema.deferred.is_empty() {
            schema
                .derived
                .check_presence(
                    tx,
                    schema.id,
                    &schema.validations,
                    actor,
                    self.row.check_site,
                    &self.row.effective,
                    &mut linked,
                )
                .await?;
        }
        let mut timings = ScriptTimings::default();
        for script in &schema.scripts {
            if schema.deferred.contains(&script.target_column)
                || matches!(evaluation, Evaluation::Output(name) if name != script.target_column)
            {
                continue;
            }
            if (held.contains(&script.target_column)
                || (schema.pass.is_some() && evaluation == Evaluation::Save))
                && (evaluation != Evaluation::Save || self.keeps_held_result(&script.target_column))
            {
                continue;
            }
            self.evaluate_one(tx, script, evaluation, actor, &mut linked, &mut timings)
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
    fn keeps_held_result(&self, name: &str) -> bool {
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
        evaluation: Evaluation<'_>,
        actor: Option<Uuid>,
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
        let decision = schema
            .derived
            .decision(tx, schema.id, name, &row.effective, linked)
            .await?;
        let (automatic, effects) = match decision {
            DerivationDecision::Empty => (Cell::Empty, ScriptLedgerEffects::default()),
            DerivationDecision::Run => {
                let start = Instant::now();
                let failure = |detail| crate::i18n::status_args(
                    tonic::Code::InvalidArgument, "server-template-bd3109af328e",
                    &[("v0", label.to_owned()), ("detail1", detail)],
                );
                let context = match snapshot::prepare_script_context(
                    tx,
                    script.id,
                    &table.schema_name,
                    &table.table_name,
                    id,
                    &row.effective,
                    linked,
                ).await {
                    Err(status) if status.code() == tonic::Code::InvalidArgument => {
                        return row.reject_calculation(tx, actor, name, Reason::Formula, failure(status.message().to_owned())).await;
                    }
                    result => result?,
                };
                let currency = context.target_money_currency().map(str::to_owned);
                timings.context_ms += start.elapsed().as_millis();
                let engine_start = Instant::now();
                let result = match execution::execute_script_with_reused_engine(script.script.clone(), context).await {
                    Ok(result) => result,
                    Err(error) => {
                        let reason = match &error {
                            execution::ExecutionError::RuntimeError(_) => Reason::Formula,
                            execution::ExecutionError::TypeConversionError(_) => Reason::Type,
                        };
                        return row.reject_calculation(tx, actor, name, reason, failure(error.to_string())).await;
                    }
                };
                timings.engine_ms += engine_start.elapsed().as_millis();
                timings.execution_ms += start.elapsed().as_millis();
                let (mut output, effects) = result.into_values_and_ledger_effects();
                let Some(value) = output.pop() else {
                    return row.reject_calculation(tx, actor, name, Reason::Formula, internal("Script returned no values")).await;
                };
                // A whole decimal fits an integer column's type. Conversion can
                // still reject it when it exceeds that column's storage width.
                let integer = mapping.field_type.is_integer()
                    && matches!(&value, crate::steel::ScriptValue::Decimal(n) if n.is_integer());
                match request_value(storage, mapping, currency.as_deref(), value) {
                    Ok(cell) => (cell, effects),
                    Err(status) => {
                        let reason = if integer { Reason::Range } else { Reason::Type };
                        return row.reject_calculation(tx, actor, name, reason, status).await;
                    }
                }
            }
        };
        row.effects.push((script.id, effects));
        let stored_matches = || match current {
            Some(value) => values_match(value, &automatic, mapping, ComparedValueSource::StoredRow),
            None => Ok(false),
        };
        let effective = match script.enforcement {
            ScriptEnforcement::Strict => {
                if let Some(value) = supplied
                    && !values_match(value, &automatic, mapping, ComparedValueSource::Request)?
                {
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
                    return Err(mismatch(label, value, &automatic, script, inputs));
                }
                if supplied.is_some() || !stored_matches()? {
                    row.changes.insert(name.clone(), automatic.clone());
                    self.changed.insert(name.clone());
                }
                automatic
            }
            ScriptEnforcement::Overridable => {
                let mode = self.modes.get(name).copied();
                // Unrelated edits retain the stored result and its original evidence.
                if let Some(stored) = row.existing
                    && mode.is_none()
                    && evaluation == Evaluation::Save
                    && !mapping.row_currency.stored_currency_column().is_some_and(|key| self.changed.contains(key))
                    && !mapping.row_currency.amount_source().is_some_and(|source| self.changed.contains(&source.link_column))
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
                    if evaluation == Evaluation::Save || !stored_matches()? {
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
                    self.schema.names.alias(name)?, value, automatic, script.script.clone(), Vec::new(),
                ));
            }
        }
        Ok(())
    }
}

fn mismatch(
    label: &str,
    value: &Cell,
    automatic: &Cell,
    script: String,
    script_inputs: Vec<common::proto::kompress::tables_data::ImportScriptInput>,
) -> Status {
    let mismatch = computed_value_mismatch_status(
        "server-detail-03b9bf6b9b80",
        &[
            ("v0", label.to_owned()),
            ("v1", automatic.to_string()),
            ("v2", value.to_string()),
        ],
    );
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
