//! Shared record write stages. The adapters keep their own authorization,
//! transaction ownership and history policy. Only a validated row can bind
//! storage parameters, and only that bound write can persist its overrides.
mod evaluation;
mod storage;

pub(super) use storage::Proposal;

use std::collections::{BTreeSet, HashMap, HashSet};
use std::time::Instant;

use common::blueprint::ScriptEnforcement;
use common::field_type::FieldType;
use common::proto::kompress::table_definition::ColumnDefinition;
use common::proto::kompress::table_validation::FieldValidation;
use common::proto::kompress::tables_data::{AffectedRecord, FieldState, OverrideSource, ValueState};
use sqlx::{Postgres, Transaction};
use tonic::Status;
use uuid::Uuid;

use crate::capabilities::{
    self, ModuleRowOptions, RowContext, RowMutation, RowPhase, TableContext,
};
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::column_mapping::{
    CompanionColumns, TableColumnMapping, load_table_column_mappings,
};
use crate::catalog::shared::row_data::{ColumnNames, PhysicalRow, physical_column_definitions};
use crate::catalog::shared::system_table::validate_user_maintained_system_table_write;
use crate::catalog::shared::table_resolution::ResolvedTable;
use crate::catalog::shared::table_source::{self, TableSource};
use crate::column_types::storage::Storage;
use crate::column_types::{conversion, row_currency};
use crate::error::internal;
use crate::ledgers::posting::{self, LedgerPosting};
use crate::steel::builtins::functions::ScriptLedgerEffects;
use crate::table_definition::lifecycle_policy::{
    TableLifecyclePolicy, load_table_lifecycle_policy,
};
use crate::table_definition::models::{ColumnDeclaration, is_ledger_backed};
use crate::table_script::derived::DerivedModel;
use crate::table_script::waiting;
use crate::table_validation::runtime::{load_runtime_validations, validate_post_input};
use crate::tables_data::row_locks::{self, OwnerChain};

use super::link_projections::{self, LinkWrites, OverridableValue};
use super::value_overrides::{self, ManualOverride, OverrideWrite};
use super::{copied_fields, link_positions, record_duplicate};

struct Script {
    id: i64,
    target_column: String,
    script: String,
    enforcement: ScriptEnforcement,
}

/// Loaded under the table definition lock. Names, storage and the dependency
/// graph all describe the same schema generation.
pub(super) struct WriteSchema {
    pub id: i64,
    pub table: ResolvedTable,
    pub source: TableSource,
    pub lifecycle: TableLifecyclePolicy,
    pub columns: Vec<ColumnDeclaration>,
    pub names: ColumnNames,
    pub mappings: Vec<TableColumnMapping>,
    pub logical_types: HashMap<String, FieldType>,
    pub companions: CompanionColumns,
    pub conversions: Vec<conversion::ConversionColumn>,
    pub postings: Vec<LedgerPosting>,
    pub script_fetch_ms: u128,
    storage: HashMap<String, Storage>,
    validations: HashMap<String, FieldValidation>,
    scripts: Vec<Script>,
    steps: Vec<String>,
    pub derived: DerivedModel,
    copies: Vec<OverridableValue>,
}

impl WriteSchema {
    pub async fn load(
        tx: &mut Transaction<'_, Postgres>,
        table: &ResolvedTable,
    ) -> Result<Self, Status> {
        let definition = sqlx::query!(
            "SELECT id, columns FROM table_definitions WHERE id = $1 AND deleted = FALSE",
            table.table_definition_id,
        )
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| internal(format!("Table lookup error: {e}")))?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-b654319287ec"))?;
        let id = definition.id;
        let lifecycle = load_table_lifecycle_policy(&mut **tx, id).await?;
        let stored: Vec<ColumnDefinition> = serde_json::from_value(definition.columns)
            .map_err(|e| internal(format!("Column parsing error: {e}")))?;
        let mappings = load_table_column_mappings(&mut **tx, id, &stored)
            .await
            .map_err(|e| internal(format!("Column mapping lookup error: {e}")))?;
        let mut names = ColumnNames::from_mappings(&mappings)?;
        capabilities::registry()
            .value_bindings(&mut **tx, id)
            .await?
            .add_input_names(&mut names)?;
        let columns = physical_column_definitions(&stored, &mappings)?
            .into_iter()
            .map(ColumnDeclaration::from_request)
            .collect::<Result<Vec<_>, _>>()?;
        let mut storage = HashMap::new();
        let mut logical_types = HashMap::new();
        for column in &columns {
            let kind = Storage::of(&column.field_type).ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-d6c075c2ad9e",
                    &[
                        ("v0", column.name.clone()),
                        ("detail1", "Unsupported compound field type".to_string()),
                    ],
                )
            })?;
            storage.insert(column.name.clone(), kind);
            logical_types.insert(column.name.clone(), column.field_type.clone());
        }
        let companions = CompanionColumns::from_mappings(&mappings);
        let source = table_source::load(&mut **tx, id).await?;
        let conversions = conversion::load(&mut **tx, id, &mappings).await?;
        let validations = load_runtime_validations(&mut **tx, id).await?;
        let copies = link_projections::overridable_values(&mut **tx, id).await?;
        let postings = posting::load(&mut **tx, id).await?;
        let derived = DerivedModel::load(tx, id).await?;
        let start = Instant::now();
        let scripts = sqlx::query!(
            r#"SELECT script.id, target_column.physical_name AS target_column, script.script,
                  script.enforcement
           FROM table_scripts script
           JOIN table_definition_columns target_column
             ON target_column.table_definition_id = script.table_definitions_id
            AND target_column.physical_name = script.target_column
           WHERE script.table_definitions_id = $1"#,
            id,
        )
        .fetch_all(&mut **tx)
        .await
        .map_err(|e| internal(format!("Failed to fetch scripts: {e}")))?
        .into_iter()
        .map(|row| {
            Ok(Script {
                id: row.id,
                target_column: row.target_column,
                script: row.script,
                enforcement: ScriptEnforcement::try_from(row.enforcement).map_err(internal)?,
            })
        })
        .collect::<Result<Vec<_>, Status>>()?;
        let script_fetch_ms = start.elapsed().as_millis();
        let steps = derived.ordered_outputs()?;
        Ok(Self {
            id,
            table: table.clone(),
            source,
            lifecycle,
            columns,
            names,
            mappings,
            logical_types,
            companions,
            conversions,
            postings,
            script_fetch_ms,
            storage,
            validations,
            scripts,
            steps,
            derived,
            copies,
        })
    }

    fn target(&self, name: &str) -> Option<OverrideSource> {
        value_overrides::target(name, &self.copies, || {
            self.scripts
                .iter()
                .any(|script| script.target_column == name && !script.enforcement.is_strict())
        })
    }

    pub fn parse(
        &self,
        (data, modes): (PhysicalRow<Cell>, HashMap<String, OverrideWrite>),
    ) -> Result<ParsedWrite<'_>, Status> {
        value_overrides::validate_modes(&modes, &data, &self.names, |name| self.target(name))?;
        Ok(ParsedWrite {
            schema: self,
            data,
            modes,
        })
    }

    /// The mapping decides which fields are supplied. Absent fields keep the
    /// ordinary automatic default. Explicit empty inputs are manual too.
    pub fn mapped_inputs(&self, data: PhysicalRow<Cell>) -> Result<ParsedWrite<'_>, Status> {
        let modes = data
            .keys()
            .filter(|name| self.target(name).is_some())
            .map(|name| (name.clone(), OverrideWrite::Manual))
            .collect();
        self.parse((data, modes))
    }

    pub fn read_columns(&self) -> HashSet<String> {
        let mut columns = HashSet::from([
            "id".to_string(),
            "deleted".to_string(),
            "row_revision".to_string(),
        ]);
        columns.extend(self.logical_types.keys().cloned());
        columns.extend(self.derived.row_columns().map(str::to_owned));
        columns.extend(self.validations.keys().cloned());
        columns.extend(
            self.scripts
                .iter()
                .map(|script| script.target_column.clone()),
        );
        for posting in &self.postings {
            columns.extend(posting.row_columns().map(str::to_owned));
        }
        columns
    }
}

pub(super) struct ParsedWrite<'a> {
    schema: &'a WriteSchema,
    pub data: PhysicalRow<Cell>,
    modes: HashMap<String, OverrideWrite>,
}

#[derive(Clone, Copy)]
pub(super) struct ExistingRow<'a> {
    pub id: i64,
    pub revision: i64,
    pub data: &'a PhysicalRow<Cell>,
}

pub(super) enum WriteTarget<'a> {
    Insert,
    Duplicate(Option<&'a record_duplicate::OriginalTerms>),
    Update(ExistingRow<'a>),
}

impl<'a> ParsedWrite<'a> {
    pub async fn normalize(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        insert: bool,
        phone_country: Option<&str>,
    ) -> Result<(), Status> {
        let schema = self.schema;
        let data = &mut self.data;
        validate_user_maintained_system_table_write(
            &schema.table.table_name,
            data.keys().map(String::as_str),
            insert,
        )?;
        if let Some(column) = schema
            .columns
            .iter()
            .find(|column| is_ledger_backed(column) && data.contains_key(&column.name))
        {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-698d671d164a",
                &[("v0", schema.names.alias(&column.name)?.to_owned())],
            ));
        }
        link_projections::reject_user_writes(&mut **tx, schema.id, data).await?;
        conversion::prepare_modes(
            &schema.mappings, data,
            |name| insert && !schema.scripts.iter().any(|script| script.target_column == name),
            &schema.names,
        )?;
        conversion::reject_user_writes(&schema.mappings, data, &schema.names)?;
        crate::column_types::phone_number::enrich_phone_values(
            data,
            &schema.logical_types,
            &schema.companions,
            phone_country,
            insert,
        )?;
        crate::column_types::iban::enrich_iban_values(
            data,
            &schema.logical_types,
            &schema.companions,
        )?;
        crate::column_types::credit_card::validate_credit_card_values(data, &schema.logical_types)?;
        crate::column_types::email_address::validate_email_address_values(
            data,
            &schema.logical_types,
        )?;
        crate::column_types::gtin::validate_gtin_values(data, &schema.logical_types)?;
        crate::catalog::shared::option_aliases::resolve_option_alias_inputs(
            &mut **tx, schema.id, data,
        )
        .await?;
        crate::column_types::money::validate_money_input(data, &schema.mappings)?;
        schema.source.validate_input(data, &schema.names)
    }

    pub fn explicit_links(&self) -> Vec<String> {
        self.schema
            .logical_types
            .iter()
            .filter(|(name, kind)| {
                matches!(kind, FieldType::Link(_))
                    && (self.data.contains_key(*name) || self.modes.contains_key(*name))
            })
            .map(|(name, _)| name.clone())
            .collect()
    }

    pub fn require_known_columns(&self) -> Result<(), Status> {
        for key in self.data.keys() {
            if !self.schema.storage.contains_key(key) {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-9d4241e07afd",
                    &[("v0", key.clone())],
                ));
            }
        }
        Ok(())
    }

    pub async fn resolve(
        mut self,
        tx: &mut Transaction<'_, Postgres>,
        target: WriteTarget<'a>,
        accepted: &'a HashMap<String, i64>,
        terms: Option<&'a copied_fields::Plan>,
    ) -> Result<ResolvedRow<'a>, Status> {
        let schema = self.schema;
        let existing = match target {
            WriteTarget::Update(row) => Some(row),
            _ => None,
        };
        let previous = existing.map(|row| row.data);
        let mut links = link_projections::resolve_writes_with_versions(
            tx, schema.id, &self.data, previous, accepted,
        )
        .await?;
        if let Some(plan) = terms {
            plan.prepare(&mut links, &self.data, previous.unwrap_or(&self.data))?;
            plan.supply_overrides(&mut self.data, &mut self.modes);
        }
        // A calculated link must not refresh unrelated pins of the duplicate.
        let duplicate_inputs = if let WriteTarget::Duplicate(original) = target {
            if let Some(original) = original {
                original.apply(&self.data, &mut links);
            }
            Some(self.data.clone())
        } else {
            None
        };
        let mut stored_manual = HashSet::new();
        let mut stored_copies = None;
        if let Some(row) = existing {
            if !schema.copies.is_empty()
                || schema
                    .scripts
                    .iter()
                    .any(|script| !script.enforcement.is_strict())
            {
                stored_manual.extend(
                    value_overrides::overridden_columns(&mut **tx, schema.id, row.id).await?,
                );
            }
            stored_copies =
                link_projections::stored_copies(&mut **tx, schema.id, &schema.copies, &[row.id])
                    .await?
                    .remove(&row.id);
        }
        let mut overrides = Vec::new();
        let (copies, manual_copies) = link_projections::settle_overrides(
            &schema.copies,
            &links.projections,
            stored_copies.as_ref(),
            &mut self.data,
            &self.modes,
            &mut overrides,
        )?;
        // Every calculation sees the same scale that the SQL binder stores.
        for mapping in schema.mappings.iter().filter(|mapping| mapping.field_type.is_money()) {
            if let Some(value) = self.data.get_mut(&mapping.physical_name) {
                *value = crate::column_types::money::column_money(value, mapping)?.map_or(Cell::Empty, Cell::Money);
            }
        }
        let mut effective = previous
            .cloned()
            .unwrap_or_else(|| PhysicalRow::from_storage(HashMap::new()));
        effective.extend(
            self.data
                .iter()
                .map(|(key, value)| (key.clone(), value.clone())),
        );
        for projection in &links.projections {
            effective.insert(
                projection.output_physical_name.clone(),
                projection.cell.clone(),
            );
        }
        for (name, value) in copies {
            effective.insert(name, value);
        }
        expose_link_versions(&mut effective, &links.versions);
        let previous_waiting = match existing {
            Some(stored) => waiting::load(tx, schema.id, stored.id).await?,
            None => HashMap::new(),
        };
        let row = RowWrite {
            waiting: previous_waiting.clone(),
            previous_waiting,
            schema,
            existing,
            changes: self.data,
            effective,
            links,
            overrides,
            stored_manual,
            effects: Vec::new(),
            settlement: Default::default(),
        };
        Ok(ResolvedRow {
            row,
            modes: self.modes,
            accepted,
            terms,
            duplicate_inputs,
            manual_copies,
        })
    }
}

/// The RPC's link selection has already been stripped from the input cell.
/// Steel must see the exact version we will store, even if the linked id
/// did not change or a duplicate retained its original terms.
fn expose_link_versions(effective: &mut PhysicalRow<Cell>, versions: &[(String, Option<i64>)]) {
    for (column, version) in versions {
        effective.insert(column.clone(), version.map_or(Cell::Empty, Cell::Integer));
    }
}

/// Physical mutations and the row's effective values differ for copied fields.
/// Only the latter may be used for validation, dependent formulas and ledgers.
struct RowWrite<'a> {
    schema: &'a WriteSchema,
    existing: Option<ExistingRow<'a>>,
    changes: PhysicalRow<Cell>,
    effective: PhysicalRow<Cell>,
    links: LinkWrites,
    overrides: Vec<(String, Option<ManualOverride>)>,
    stored_manual: HashSet<String>,
    effects: Vec<(i64, ScriptLedgerEffects)>,
    settlement: conversion::SettlementPlan<'a>,
    previous_waiting: HashMap<String, FieldState>,
    waiting: HashMap<String, FieldState>,
}

impl RowWrite<'_> {
    fn validations(&self) -> std::borrow::Cow<'_, HashMap<String, FieldValidation>> {
        let rules = &self.schema.validations;
        let deferred = |name: &str| self.waiting.contains_key(name) || self.schema.derived.is_live(name);
        if !rules.keys().any(|name| deferred(name)) {
            return std::borrow::Cow::Borrowed(rules);
        }
        let mut current = rules.clone();
        current.retain(|name, _| !deferred(name));
        std::borrow::Cow::Owned(current)
    }
}

pub(super) struct ResolvedRow<'a> {
    row: RowWrite<'a>,
    modes: HashMap<String, OverrideWrite>,
    accepted: &'a HashMap<String, i64>,
    terms: Option<&'a copied_fields::Plan>,
    duplicate_inputs: Option<PhysicalRow<Cell>>,
    manual_copies: HashSet<String>,
}

pub(super) struct EvaluatedRow<'a> {
    row: RowWrite<'a>,
    pub timings: evaluation::ScriptTimings,
}

impl<'a> EvaluatedRow<'a> {
    pub fn changes(&self) -> &PhysicalRow<Cell> {
        &self.row.changes
    }

    pub async fn verify_import_assertions(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        assertions: link_projections::ImportAssertions,
    ) -> Result<(), Status> {
        link_projections::verify_import_assertions(tx, &self.row.links.projections, assertions)
            .await
    }

    pub async fn review_duplicate(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        review: record_duplicate::LedgerReview<'_>,
    ) -> Result<bool, Status> {
        let row = &self.row;
        let declared = posting::effects(&row.effective, &row.schema.postings, &row.waiting)?;
        let effects = row
            .effects
            .iter()
            .map(|(_, effects)| effects)
            .chain(std::iter::once(&declared));
        review
            .inspect(tx, row.schema.id, &row.effective, effects)
            .await
    }

    pub async fn validate(
        self,
        tx: &mut Transaction<'_, Postgres>,
        table: TableContext<'_>,
        actor: Option<Uuid>,
        options: Option<&ModuleRowOptions>,
    ) -> Result<(ValidatedRow<'a>, Option<OwnerChain>), Status> {
        let row = self.row;
        let schema = row.schema;
        let previous = row.existing.map(|stored| stored.data);
        if row.existing.is_none() {
            let validation_types = schema
                .storage
                .iter()
                .map(|(name, storage)| {
                    let kind = schema
                        .logical_types
                        .get(name)
                        .and_then(|kind| capabilities::registry().validation_type(kind))
                        .unwrap_or(*storage);
                    (name.clone(), kind)
                })
                .collect();
            validate_post_input(&row.validations(), &validation_types, &row.effective)?;
            row_currency::hold_locked_sources(tx, schema.id, &schema.mappings, &row.changes, None)
                .await?;
        } else {
            validate_post_input(&row.validations(), &schema.storage, &row.effective)?;
        }

        crate::modules::company_directory::check_company_sources(
            tx,
            schema.id,
            schema.table.schema_id,
            &schema.logical_types,
            &schema.companions,
            &row.changes,
            previous,
        )
        .await?;
        capabilities::registry()
            .row(
                tx,
                RowPhase::BeforeWrite,
                &RowContext {
                    table,
                    mutation: if previous.is_some() {
                        RowMutation::Update
                    } else {
                        RowMutation::Insert
                    },
                    record_id: row.existing.map(|stored| stored.id),
                    revision: row.existing.map_or(0, |stored| stored.revision),
                    actor_id: actor,
                    previous,
                    changes: Some(&row.changes),
                    options,
                },
            )
            .await?;
        if let Some(stored) = row.existing {
            row_currency::hold_locked_sources(
                tx,
                schema.id,
                &schema.mappings,
                &row.changes,
                previous,
            )
            .await?;
            row_currency::guard_source_currency_change(
                tx,
                schema.id,
                stored.id,
                &schema.mappings,
                stored.data,
                &row.changes,
            )
            .await?;
        }

        let owners =
            row_locks::guard_write_owners(tx, schema.id, &schema.lifecycle, previous, &row.changes)
                .await?;
        let owner_version = link_positions::owner_version(
            tx,
            schema.id,
            schema.lifecycle.owner_link_column.as_deref(),
            owners.as_ref(),
            &row.changes,
            previous,
        )
        .await?;
        Ok((
            ValidatedRow {
                row,
                actor,
                owner_version,
            },
            owners,
        ))
    }
}

pub(super) struct ValidatedRow<'a> {
    row: RowWrite<'a>,
    actor: Option<Uuid>,
    owner_version: Option<link_positions::OwnerVersion>,
}

impl ValidatedRow<'_> {
    pub fn changes(&self) -> &PhysicalRow<Cell> {
        &self.row.changes
    }

    /// Both direct writes and script recalculations check the settled selections,
    /// never individual amount proofs. The owner locks deduplicate shared ancestors.
    pub(super) fn guard_confirmation(
        &self,
        saved: &[conversion::SavedConversion],
        rates_reviewed: bool,
        unreviewed_owners: Option<&OwnerChain>,
    ) -> Result<(), Status> {
        use super::record_change::Confirmation;
        if self.moves_owner() && unreviewed_owners.and_then(|owners| owners.levels.last())
            .is_some_and(|root| root.rows.len() > 1)
        {
            return Err(Confirmation::MoveDocument.required());
        }
        if !rates_reviewed {
            let changed = self.row.settlement.changed_columns();
            for (column, old) in self.row.schema.conversions.iter().zip(saved) {
                if old.accepted.is_some() && changed.contains(&column.accepted) {
                    return Err(Confirmation::ReplaceRate(self.row.schema.names.alias(&column.accepted)?).required());
                }
            }
        }
        Ok(())
    }

    pub fn moves_owner(&self) -> bool {
        self.owner_version.is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evaluation_uses_resolved_versions_even_when_the_link_id_is_unchanged() {
        let mut row = PhysicalRow::from_storage(HashMap::from([
            (
                "product".to_string(),
                Cell::Link {
                    id: 7,
                    version: None,
                },
            ),
            ("product_version".to_string(), Cell::Integer(1)),
        ]));
        expose_link_versions(&mut row, &[("product_version".to_string(), Some(2))]);
        assert_eq!(row.get("product_version"), Some(&Cell::Integer(2)));
        assert_eq!(row.get("product").and_then(Cell::link_id), Some(7));
        expose_link_versions(&mut row, &[("product_version".to_string(), None)]);
        assert_eq!(row.get("product_version"), Some(&Cell::Empty));
    }
}

impl RowWrite<'_> {
    /// A ledger may have several unresolved contributors. Resolve the visible
    /// source deterministically and only clear it after the last one settles.
    async fn refresh_balance_states(&mut self, tx: &mut Transaction<'_, Postgres>) -> Result<(), Status> {
        let Some(existing) = self.existing else { return Ok(()) };
        if !self.schema.columns.iter().any(is_ledger_backed) {
            return Ok(());
        }
        for column in self.schema.columns.iter().filter(|column| is_ledger_backed(column)) {
            self.waiting.remove(&column.name);
        }
        let rows = sqlx::query_as::<_, (String, String, String, i64, String, Option<jiff_sqlx::Date>)>(
            "SELECT DISTINCT ON (p.target_column) p.target_column, w.reason, w.source_table, w.source_id, w.source_column, w.basis_date
             FROM pending_ledger_inputs p
             JOIN table_row_waiting w ON w.table_definition_id = p.source_table_id
                 AND w.row_id = p.source_row_id AND w.target_column = p.source_column
             WHERE p.target_table_id = $1 AND p.target_row_id = $2
             ORDER BY p.target_column, w.basis_date NULLS FIRST, p.source_table_id, p.source_row_id, p.source_column",
        ).bind(self.schema.id).bind(existing.id).fetch_all(&mut **tx).await.map_err(internal)?;
        for (name, reason, source_table, source_id, source_column, date) in rows {
            self.effective.insert(name.clone(), Cell::Empty);
            self.waiting.insert(name, FieldState {
                state: ValueState::Waiting.into(), reason, source_table, source_id, source_column,
                basis_date: date.map(|d| d.to_jiff().to_string()),
            });
        }
        Ok(())
    }
}

pub(super) async fn clear_pending(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    id: i64,
    touched: &mut std::collections::BTreeSet<crate::ledgers::TouchedTarget>,
) -> Result<(), Status> {
    touched.extend(sqlx::query_as::<_, (i64, i64)>(
        "DELETE FROM pending_ledger_inputs WHERE source_table_id = $1 AND source_row_id = $2
         RETURNING target_table_id, target_row_id",
    ).bind(table).bind(id).fetch_all(&mut **tx).await.map_err(internal)?);
    Ok(())
}


/// What a recalculated row passes on to the rows depending on it.
pub(super) struct Recalculated {
    pub affected: Option<AffectedRecord>,
    pub proposal: Option<Proposal>,
    pub changed: BTreeSet<String>,
    /// Columns only a ledger writes. They never appear in `changed`.
    pub balances: Vec<String>,
    pub owners: Option<OwnerChain>,
}

/// No client cells enter a dependent recalculation. The caller collects its
/// proposal and reconciles it after its owned inputs and balances are final.
pub(super) async fn recalculate(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    table_id: i64,
    id: i64,
    actor: Option<Uuid>,
    review: Option<&mut super::ledger_review::Effects>,
) -> Result<Recalculated, Status> {
    use crate::catalog::shared::row_data::{read_stored_row, stored_row_select};
    use crate::catalog::shared::table_resolution::resolve_visible_table;
    use sqlx::Row;

    crate::catalog::repo::tables::lock_for_share(&mut **tx, table_id).await.map_err(internal)?;
    let table_name = crate::catalog::repo::tables::name_by_id(&mut **tx, table_id)
        .await.and_then(crate::catalog::repo::required).map_err(internal)?;
    let table = resolve_visible_table(&mut **tx, profile, &table_name).await?;
    if table.table_definition_id != table_id {
        return Err(super::record_change::stale());
    }
    let schema = WriteSchema::load(tx, &table).await?;
    let required = schema.read_columns();
    let (fields, sources) = stored_row_select(
        tx, table_id, &required, &schema.logical_types, &schema.mappings, "current_source.",
    ).await?;
    let relation = schema.source.read_sql();
    // A read source can include joins for projected columns. Only the
    // mutable physical record is a lock target.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {} WHERE id = $1 AND NOT deleted AND ({}) FOR UPDATE",
        schema.source.physical_relation(), schema.source.scope_predicate(),
    ))).bind(id).fetch_one(&mut **tx).await.map_err(internal)?;
    let version = match schema.source.history() {
        crate::catalog::module_tables::table_spec::HistoryPolicy::CurrentOnly => "1::bigint",
        _ => "version",
    };
    let stored = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {fields}, {version} AS __version FROM {relation} current_source
         WHERE id = $1 AND NOT deleted",
    ))).bind(id).fetch_optional(&mut **tx).await.map_err(internal)?.ok_or_else(super::record_change::stale)?;
    let revision = stored.try_get("row_revision").map_err(internal)?;
    let version = stored.try_get("__version").map_err(internal)?;
    let data = read_stored_row(&stored, &required, &schema.logical_types, &schema.mappings)?;
    let saved = conversion::read_saved(tx, &schema.conversions, &sources, &schema.source, id).await?;
    let parsed = schema.parse((PhysicalRow::from_storage(HashMap::new()), HashMap::new()))?;
    let target = WriteTarget::Update(ExistingRow { id, revision, data: &data });
    let accepted = HashMap::new();
    let resolved = parsed.resolve(tx, target, &accepted, None).await?;
    let rates = conversion::RateReview { inherited: true, ..Default::default() };
    let evaluated = resolved.evaluate(tx, profile, actor, &saved, Some(&rates)).await?;
    let table_context = TableContext {
        schema_id: table.schema_id, profile_name: profile, table_definition_id: table_id,
        table_name: &table_name, qualified_table: &relation,
    };
    let (validated, owners) = evaluated.validate(tx, table_context, actor, None).await?;
    if validated.moves_owner() {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-owner-refresh"));
    }
    // A selector formula can replace a local rate just as an owner can
    // replace an inherited rate. Only a first acceptance may skip review.
    let settlement = validated.row.settlement.changed_columns();
    if schema.conversions.iter().any(|column| settlement.contains(&column.accepted)) {
        super::rate_cascade::authorize(tx, table_id, actor, review.as_deref()).await?;
        validated.guard_confirmation(&saved, review.is_some(), None)?;
    }
    let bound = validated.bind("UTC", None)?;
    let changed = bound.differences(tx).await?;
    let rate_change = schema.conversions.iter().any(|column| {
        changed.contains(&column.accepted)
            || column.member.as_ref().is_some_and(|member| changed.contains(&member.link))
    });
    let before_rates = if rate_change && let Some(review) = review.as_deref() {
        let reader = super::ledger_correction::Table::for_review(tx, &review.role, profile, &table_name).await?;
        let before = reader.read(tx, id).await?;
        Some((reader, before))
    } else { None };
    let written = if changed.is_empty() {
        bound.unchanged()?
    } else {
        row_locks::guard_row_mutation(
            tx, table.schema_id, table_id, id, &changed, row_locks::RowMutationKind::Update,
        ).await?;
        super::owned_history::guard_projection(tx, table_id, id).await?;
        if schema.source.history() == crate::catalog::module_tables::table_spec::HistoryPolicy::ManagedVersions
            && super::row_versioning::needs_snapshot_before_change(
                tx, table_id, id, version, None, false, changed.iter().cloned().collect(),
            ).await?
        {
            super::row_versioning::save_before_edit(
                tx, &table, &schema.source, id, actor.unwrap_or_else(Uuid::nil), None,
            ).await?;
        }
        let written = bound.persist(tx, &[], profile).await?;
        if written.writes_links() {
            link_positions::after_write(tx, table_id, &schema.source, id, Some(&changed)).await?;
        }
        written.save_temporal_inputs(tx).await?;
        written
    };
    let proposal = written.proposal();
    let affected = if changed.is_empty() {
        written.affected(tx, revision).await?
    } else {
        written.finish(tx, profile).await?.affected
    };
    if let (Some((reader, before)), Some(review)) = (before_rates, review) {
        let after = reader.read(tx, id).await?;
        review.capture_conversions(tx, &reader, id, &before, &after).await?;
    }
    Ok(Recalculated {
        affected, proposal, owners,
        changed: changed.into_iter().collect(),
        balances: schema.columns.iter().filter(|column| is_ledger_backed(column)).map(|column| column.name.clone()).collect(),
    })
}
