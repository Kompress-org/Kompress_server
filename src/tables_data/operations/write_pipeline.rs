//! Shared record write stages. The adapters keep their own authorization,
//! transaction ownership and history policy. Followed outputs are staged in
//! the transaction and validated together once the row is complete.
mod evaluation;
mod exchange_rate;
mod link_conditions;
mod storage;

pub(super) use evaluation::ScriptTimings;
pub(super) use exchange_rate::RateInput;
pub(crate) use storage::ImportChanges;
pub(super) use storage::PendingFinish;

use std::collections::{BTreeSet, HashMap, HashSet};
use std::time::Instant;

use common::blueprint::ScriptEnforcement;
use common::field_type::FieldType;
use common::proto::kompress::table_definition::ColumnDefinition;
use common::proto::kompress::table_validation::FieldValidation;
use common::proto::kompress::tables_data::OverrideSource;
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
use crate::column_types::row_currency;
use crate::error::internal;
use crate::ledgers::posting::{self, LedgerPosting};
use crate::steel::builtins::functions::ScriptLedgerEffects;
use crate::table_definition::lifecycle_policy::{
    TableLifecyclePolicy, load_table_lifecycle_policy,
};
use crate::table_definition::models::{ColumnDeclaration, companion_role, is_ledger_backed};
use crate::table_script::derived::DerivedModel;
use crate::table_validation::calculated::{self, CheckSite, Reason};
use crate::table_validation::runtime::{load_runtime_validations, validate_post_input};
use crate::tables_data::row_locks::{self, OwnerChain};

use super::link_projections::{self, LinkWrites, OverridableValue};
use super::value_overrides::{self, ManualOverride, OverrideWrite};
use super::{copied_fields, record_duplicate};

/// Says which record failed when a write other than the person's own is refused.
pub(super) async fn refused<'a>(
    tx: &mut Transaction<'_, Postgres>,
    actor: Option<Uuid>,
    profile: &str,
    table: &str,
    site: impl FnOnce(i64) -> CheckSite<'a>,
    status: Status,
) -> Status {
    let found = crate::catalog::repo::tables::find_visible(&mut **tx, profile, table).await;
    let Ok(Some(table)) = found else { return status };
    let id = table.table_definition_id;
    calculated::related(tx, actor, id, &table.table_name, site(id), status).await
}

struct Script {
    id: i64,
    target_column: String,
    script: String,
    enforcement: ScriptEnforcement,
}

/// Loaded under the table definition lock. Names, storage and the dependency
/// graph all describe the same schema generation.
pub(super) struct WriteSchema {
    pub pass: Option<std::sync::Arc<crate::tables_data::protection::Pass>>,
    pub id: i64,
    pub table: ResolvedTable,
    pub source: TableSource,
    pub lifecycle: TableLifecyclePolicy,
    pub columns: Vec<ColumnDeclaration>,
    pub names: ColumnNames,
    pub mappings: Vec<TableColumnMapping>,
    pub unique_groups: Vec<common::proto::kompress::table_definition::UniqueGroup>,
    pub logical_types: HashMap<String, FieldType>,
    pub companions: CompanionColumns,
    pub company_inputs: HashMap<String, FieldType>,
    pub(super) rate: Option<crate::column_types::exchange_rate::RateColumns>,
    pub postings: Vec<LedgerPosting>,
    pub readers: super::live_results::Readers,
    pub deferred: BTreeSet<String>,
    pub script_fetch_ms: u128,
    storage: HashMap<String, Storage>,
    validations: HashMap<String, FieldValidation>,
    scripts: Vec<Script>,
    derived: DerivedModel,
    copies: Vec<OverridableValue>,
    conditions: Vec<link_conditions::Condition>,
}

impl WriteSchema {
    pub async fn load(
        tx: &mut Transaction<'_, Postgres>,
        table: &ResolvedTable,
    ) -> Result<Self, Status> {
        let mut schema = Self::load_for_refresh(tx, table).await?;
        let order = schema.derived.ordered_outputs(schema.id)?;
        schema.scripts.sort_by_key(|script| {
            order.iter().position(|output| output == &script.target_column)
        });
        if !schema.scripts.is_empty() {
            let columns = schema.read_columns().into_iter().collect();
            let later = schema.readers.deferred(tx, schema.id, columns).await?;
            schema.deferred = schema.scripts.iter().map(|script| &script.target_column)
                .filter(|name| later.contains(*name)).cloned().collect();
        }
        Ok(schema)
    }

    /// The live graph orders individual outputs, including cycles broken
    /// by a held or manually supplied value.
    pub async fn load_for_refresh(
        tx: &mut Transaction<'_, Postgres>,
        table: &ResolvedTable,
    ) -> Result<Self, Status> {
        let definition = sqlx::query!(
            "SELECT id, columns, unique_groups FROM table_definitions WHERE id = $1 AND deleted = FALSE",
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
        let validations = load_runtime_validations(&mut **tx, id).await?;
        let copies = link_projections::overridable_values(&mut **tx, id).await?;
        let postings = posting::load(&mut **tx, id).await?;
        let derived = DerivedModel::load(tx, id).await?;
        // A read-only projection gets its company from the original link's directory.
        let company_inputs = logical_types.iter()
            .filter(|(name, ty)| crate::modules::company_directory::is_company_link(ty)
                && (!derived.projection_outputs().contains(*name) || copies.iter().any(|c| &c.output == *name)))
            .map(|(name, ty)| (name.clone(), ty.clone()))
            .collect();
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
        Ok(Self {
            pass: None,
            id,
            table: table.clone(),
            source,
            lifecycle,
            columns,
            unique_groups: serde_json::from_value(definition.unique_groups).map_err(internal)?,
            names,
            rate: crate::column_types::exchange_rate::RateColumns::from_mappings(&mappings)?,
            mappings,
            logical_types,
            companions,
            company_inputs,
            postings,
            readers: Default::default(),
            deferred: BTreeSet::new(),
            script_fetch_ms,
            storage,
            validations,
            scripts,
            derived,
            copies,
            conditions: link_conditions::load(&mut **tx, id).await?,
        })
    }

    pub async fn settled<'a>(
        &'a self,
        tx: &mut Transaction<'_, Postgres>,
        original: ExistingRow<'a>,
        actor: Option<Uuid>,
        effective: PhysicalRow<Cell>,
        changes: PhysicalRow<Cell>,
    ) -> Result<EvaluatedRow<'a>, Status> {
        evaluation::check_extensions(self, &effective)?;
        let check_site = CheckSite::Dependent(original.id);
        self.derived.check_presence(
            tx, self.id, &self.validations, actor, check_site, &effective, &mut Default::default(),
        ).await?;
        Ok(EvaluatedRow {
            row: RowWrite {
                check_site,
                schema: self,
                existing: Some(original),
                changes,
                effective,
                links: LinkWrites { versions: Vec::new(), projections: Vec::new() },
                overrides: Vec::new(),
                stored_manual: HashSet::new(),
                effects: Vec::new(),
                assertions: HashMap::new(),
            },
            timings: Default::default(),
        })
    }

    fn target(&self, name: &str) -> Option<OverrideSource> {
        if self.rate.as_ref().is_some_and(|columns| name == columns.rate || name == columns.date) {
            return Some(OverrideSource::ExchangeRate);
        }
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

    pub fn mapped_changes(&self, data: PhysicalRow<Cell>, keep_empty: &[String]) -> Result<ParsedWrite<'_>, Status> {
        let mut parsed = self.mapped_inputs(data)?;
        // Cleared suggestions release the override. An explicitly followed blank stays blank.
        for (name, mode) in &mut parsed.modes {
            if parsed.data[name].is_empty() && !keep_empty.contains(name) {
                parsed.data.remove(name);
                *mode = OverrideWrite::Automatic;
            }
        }
        Ok(parsed)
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
    Duplicate(Option<&'a (i64, record_duplicate::OriginalTerms)>),
    Update(ExistingRow<'a>),
}

impl<'a> ParsedWrite<'a> {
    async fn check_supplied_columns(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        insert: bool,
    ) -> Result<(), Status> {
        let schema = self.schema;
        let data = &self.data;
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
        if let Some(link) = schema.mappings.iter().find(|column| {
            column.generated_role.as_deref() == Some(companion_role::CONVERSION)
                && data.contains_key(&column.physical_name)
        }) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-conversion-generated",
                &[("v0", link.display_name.clone())],
            ));
        }
        Ok(())
    }

    /// Resolved links are explicit mapping inputs too, including the usual
    /// write restrictions and manual overrides. Their IDs need no parsing.
    pub async fn add_mapped_links(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        links: Vec<(String, i64)>,
    ) -> Result<(), Status> {
        if links.is_empty() {
            return Ok(());
        }
        let cells = links.into_iter()
            .map(|(name, id)| (name, Cell::Link { id, version: None }))
            .collect();
        let supplied = self.schema.mapped_inputs(PhysicalRow::from_storage(cells))?;
        supplied.check_supplied_columns(tx, true).await?;
        self.data.extend(supplied.data.into_inner());
        self.modes.extend(supplied.modes);
        Ok(())
    }

    pub async fn normalize(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        insert: bool,
        phone_country: Option<&str>,
    ) -> Result<(), Status> {
        self.check_supplied_columns(tx, insert).await?;
        let schema = self.schema;
        let data = &mut self.data;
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
            &mut **tx, schema.id, &schema.logical_types, data,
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
        terms: Option<&copied_fields::Plan>,
        check_site: CheckSite<'a>,
    ) -> Result<ResolvedRow<'a>, Status> {
        let schema = self.schema;
        let existing = match target {
            WriteTarget::Update(row) => Some(row),
            _ => None,
        };
        let previous = existing.map(|row| row.data);
        let mut linked = crate::steel::snapshot::LinkedInputs::default();
        if existing.is_some() {
            linked.refreshed.extend(accepted.keys().cloned());
        }
        // A strict value is an assertion, even when it is a link. Do not
        // pin it or expose its projections before its formula runs.
        let mut assertions = HashMap::new();
        for script in &schema.scripts {
            let name = &script.target_column;
            if schema.deferred.contains(name) && script.enforcement.is_strict()
                && let Some(value) = self.data.remove(name)
            {
                assertions.insert(name.clone(), value);
            }
        }
        let mut links = link_projections::resolve_writes_with_versions(
            tx, schema.id, &self.data, previous, accepted,
        )
        .await?;
        if let Some(plan) = terms {
            plan.prepare(&mut links);
            plan.supply_overrides(&mut self.data, &mut self.modes);
        }
        // A calculated link must not refresh unrelated pins of the duplicate.
        let duplicate_inputs = if let WriteTarget::Duplicate(original) = target {
            if let Some((id, original)) = original {
                linked.original = Some(*id);
                original.apply(&self.data, &mut links);
            }
            Some(self.data.clone())
        } else {
            None
        };
        let mut stored_manual = HashSet::new();
        let mut stored_copies = None;
        if let Some(row) = existing {
            if schema.rate.is_some() || !schema.copies.is_empty()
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
        let mut effective = previous
            .cloned()
            .unwrap_or_else(|| PhysicalRow::from_storage(HashMap::new()));
        if previous.is_none() {
            // Formulas run before the database supplies the first ledger letter.
            for (name, kind) in &schema.logical_types {
                if !schema.derived.projection_outputs().contains(name)
                    && let Some(letter) = kind.enum_ledger_options().and_then(|options| options.default_option())
                {
                    effective.insert(name.clone(), Cell::Text(letter.to_owned()));
                }
            }
        }
        effective.extend(
            self.data
                .iter()
                .map(|(key, value)| (key.clone(), value.clone())),
        );
        for projection in &links.projections {
            if projection.overridable && let Cell::Money(money) = &projection.cell
                && let Some(mapping) = schema.mappings.iter().find(|column| {
                    column.physical_name == projection.output_physical_name && column.row_currency.is_row_money()
                })
            {
                let code = row_currency::currency_for_write(tx, schema.id, &effective, &mapping.row_currency).await?;
                if code.as_deref() != Some(money.currency().iso_alpha_code) {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument, "server-cell-money-currency",
                        &[("v0", mapping.display_name.clone()), ("v1", code.unwrap_or_default()),
                          ("v2", money.currency().iso_alpha_code.to_string())],
                    ));
                }
            }
            effective.insert(
                projection.output_physical_name.clone(),
                projection.cell.clone(),
            );
        }
        let mut changed = self.data.keys().cloned().collect::<HashSet<_>>();
        for (name, value) in copies {
            if previous
                .and_then(|row| row.get(&name))
                .is_some_and(|old| old.same_value(&value))
            {
                changed.remove(&name);
            } else {
                changed.insert(name.clone());
            }
            effective.insert(name, value);
        }
        if let (Some(plan), Some(previous)) = (terms, previous) {
            changed.extend(
                plan.changed
                    .iter()
                    .filter(|name| {
                        effective
                            .get(*name)
                            .zip(previous.get(*name))
                            .is_some_and(|(new, old)| !old.same_value(new))
                    })
                    .cloned(),
            );
        }
        expose_link_versions(&mut effective, &links.versions);
        let row = RowWrite {
            check_site,
            schema,
            existing,
            changes: self.data,
            effective,
            links,
            overrides,
            stored_manual,
            effects: Vec::new(),
            assertions,
        };
        Ok(ResolvedRow {
            row,
            linked,
            modes: self.modes,
            accepted,
            duplicate_inputs,
            manual_copies,
            changed,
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
    check_site: CheckSite<'a>,
    schema: &'a WriteSchema,
    existing: Option<ExistingRow<'a>>,
    changes: PhysicalRow<Cell>,
    effective: PhysicalRow<Cell>,
    links: LinkWrites,
    overrides: Vec<(String, Option<ManualOverride>)>,
    stored_manual: HashSet<String>,
    effects: Vec<(i64, ScriptLedgerEffects)>,
    assertions: HashMap<String, Cell>,
}

pub(super) struct ResolvedRow<'a> {
    linked: crate::steel::snapshot::LinkedInputs,
    row: RowWrite<'a>,
    modes: HashMap<String, OverrideWrite>,
    accepted: &'a HashMap<String, i64>,
    duplicate_inputs: Option<PhysicalRow<Cell>>,
    manual_copies: HashSet<String>,
    changed: HashSet<String>,
}

pub(super) struct EvaluatedRow<'a> {
    row: RowWrite<'a>,
    pub timings: evaluation::ScriptTimings,
}

impl<'a> EvaluatedRow<'a> {
    pub fn changes(&self) -> &PhysicalRow<Cell> {
        &self.row.changes
    }

    pub async fn review_duplicate(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        review: record_duplicate::LedgerReview<'_>,
    ) -> Result<bool, Status> {
        self.row.review_duplicate(tx, review).await
    }

    pub async fn validate(
        self,
        tx: &mut Transaction<'_, Postgres>,
        table: TableContext<'_>,
        actor: Option<Uuid>,
        options: Option<&ModuleRowOptions>,
        connected: Option<&crate::tables_data::protection::Pass>,
    ) -> Result<(ValidatedRow<'a>, Option<OwnerChain>), Status> {
        let row = self.row;
        let schema = row.schema;
        let previous = row.existing.map(|stored| stored.data);
        if schema.deferred.is_empty() {
            row.validate_rules(tx, table, actor, options).await?;
        } else {
            // A module rule compares with the stored row, so it runs before the write.
            row.module_rules(tx, table, actor, options).await?;
        }
        let owners =
            match row_locks::guard_write_owners(
                tx, schema.id, &schema.lifecycle, previous, &row.changes, schema.pass.as_deref(), connected,
            ).await {
                Err(status) if common::grpc_error::protected_record(&status).is_some() => {
                    if let Some(stored) = row.existing {
                        return Err(crate::tables_data::protection::refusal(status, &schema.source, stored.id));
                    }
                    return Err(status);
                }
                result => result?,
            };
        let moves_owner = schema.lifecycle.owner_link_column.as_deref().is_some_and(|column| {
            let id = row.changes.get(column).and_then(row_locks::linked_row_id);
            id.is_some() && id != previous.and_then(|row| row.get(column)).and_then(row_locks::linked_row_id)
        });
        Ok((
            ValidatedRow {
                row,
                actor,
                moves_owner,
            },
            owners,
        ))
    }
}

impl RowWrite<'_> {
    async fn review_duplicate(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        review: record_duplicate::LedgerReview<'_>,
    ) -> Result<bool, Status> {
        let row = self;
        let declared = posting::effects(&row.effective, &row.schema.postings)?;
        let effects = row
            .effects
            .iter()
            .map(|(_, effects)| effects)
            .chain(std::iter::once(&declared));
        review
            .inspect(tx, row.schema.id, &row.effective, effects)
            .await
    }

    async fn module_rules(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table: TableContext<'_>,
        actor: Option<Uuid>,
        options: Option<&ModuleRowOptions>,
    ) -> Result<(), Status> {
        let previous = self.existing.map(|stored| stored.data);
        capabilities::registry()
            .row(
                tx,
                RowPhase::BeforeWrite,
                &RowContext {
                    pass: self.schema.pass.as_deref(),
                    table,
                    mutation: if previous.is_some() {
                        RowMutation::Update
                    } else {
                        RowMutation::Insert
                    },
                    result_refresh: false,
                    record_id: self.existing.map(|stored| stored.id),
                    revision: self.existing.map_or(0, |stored| stored.revision),
                    actor_id: actor,
                    previous,
                    changes: Some(&self.changes),
                    options,
                },
            )
            .await?;
        Ok(())
    }

    async fn manually_entered(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        column: &str,
    ) -> Result<bool, Status> {
        if self.schema.target(column) != Some(OverrideSource::Script) {
            return Ok(false);
        }
        if let Some((_, value)) = self.overrides.iter().find(|(name, _)| name == column) {
            return Ok(value.is_some());
        }
        // An import or a refresh can validate a reloaded row after its overrides were saved.
        if let Some(Cell::Integer(id)) = self.effective.get("id") {
            return Ok(value_overrides::overridden_columns(&mut **tx, self.schema.id, *id)
                .await?.iter().any(|name| name == column));
        }
        Ok(self.stored_manual.contains(column))
    }

    async fn reject_calculation<T>(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        actor: Option<Uuid>,
        name: &str,
        reason: Reason,
        original: Status,
    ) -> Result<T, Status> {
        let schema = self.schema;
        let Some(check) = schema.derived.script(name) else { return Err(original) };
        if !matches!(reason, Reason::Formula) && self.manually_entered(tx, name).await? {
            return Err(original);
        }
        calculated::reject(
            tx, actor, schema.id, self.check_site, reason, original, &schema.derived, check,
            &self.effective, &mut Default::default(),
        ).await
    }

    async fn validate_rules(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table: TableContext<'_>,
        actor: Option<Uuid>,
        options: Option<&ModuleRowOptions>,
    ) -> Result<(), Status> {
        let row = self;
        let schema = row.schema;
        let previous = row.existing.map(|stored| stored.data);
        link_conditions::validate(tx, schema, &row.effective, previous).await?;
        let insert_types;
        let validation_types = if row.existing.is_none() {
            insert_types = schema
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
            &insert_types
        } else {
            &schema.storage
        };
        if let Err(failure) = validate_post_input(&schema.validations, validation_types, &row.effective) {
            if failure.status.code() == tonic::Code::InvalidArgument && let Some(reason) = failure.reason {
                return row.reject_calculation(tx, actor, failure.column, reason, failure.status).await;
            }
            return Err(failure.status);
        }
        if row.existing.is_none() {
            row_currency::hold_locked_sources(tx, schema.id, &schema.mappings, &row.changes, None)
                .await?;
        }

        crate::modules::company_directory::check_company_sources(
            tx,
            schema.id,
            schema.table.schema_id,
            &schema.company_inputs,
            &schema.companions,
            &row.changes,
            previous,
        )
        .await?;
        // An update runs them again, now that its later results are known.
        if schema.deferred.is_empty() || row.existing.is_some() {
            row.module_rules(tx, table, actor, options).await?;
        }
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

        Ok(())
    }
}

pub(super) struct ValidatedRow<'a> {
    row: RowWrite<'a>,
    actor: Option<Uuid>,
    moves_owner: bool,
}

impl ValidatedRow<'_> {
    pub fn changes(&self) -> &PhysicalRow<Cell> {
        &self.row.changes
    }

    pub fn moves_owner(&self) -> bool {
        self.moves_owner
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
