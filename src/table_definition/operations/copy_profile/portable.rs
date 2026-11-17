use super::*;
use crate::capabilities::contracts::{BlueprintActionKind, BlueprintOperation, BlueprintStep};
use crate::capabilities::runtime::ModuleImportPlan;
use crate::capabilities::{
    CapabilityRegistry, ColumnContract, ColumnFold, ConversionContract, LinkContract,
    ProjectionContract, ScriptContract, TableContract, ValidationContract,
};
use crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME;
use crate::digest::sha256_hex;
use crate::script_support::naming::ScriptNaming;
use crate::table_definition::managed_table::ManagedTableKind;
use crate::table_definition::models;
use crate::table_definition::operations::post_table_definition::TableIdentifierKind;
use crate::table_definition::operations::post_table_definition::validate_column_alias;
use common::alias::{canonical_alias, canonical_table_name};
use common::blueprint::{
    Blueprint, BooleanLedger, ColumnDeclaration, ConversionDeclaration, CurrencyFillDeclaration,
    ExpandedColumn, LedgerPostingDeclaration, LinkedValueDeclaration, ModuleTableCustomization,
    OptionAliasContract, ParseError, ProfileContract, RowCurrencyDeclaration, ScriptDeclaration,
    TableDeclaration, ValidationDeclaration, FORMAT, VERSION,
};
use common::proto::komp_ac::table_definition::{
    AddTableColumnsRequest, BlueprintColumnDifference, BlueprintTableDifferences,
    BlueprintTablePart, BlueprintTableRef, ExportProfileBlueprintRequest,
    ExportProfileBlueprintResponse, ImportProfileBlueprintRequest, ImportProfileBlueprintResponse,
    LinkMode, LinkedValueDefinition, PlanProfileBlueprintImportRequest,
    PlanProfileBlueprintImportResponse, PostTableDefinitionRequest, ProfileBlueprintImportAction,
    RowCurrencyDefinition, SetColumnFormVisibilityRequest,
};
use common::row_currency::{CurrencySource, FillRule, RowCurrency};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};

fn is_provisioned_profile_system_table(global: bool, name: &str) -> bool {
    crate::capabilities::registry().is_provisioned_blueprint_table(global, name)
}

use crate::capabilities::BlueprintAction as ActionRecord;

#[derive(Serialize)]
enum TableImportOperation {
    Create,
    Reuse {
        id: i64,
        validations: Vec<ValidationDeclaration>,
        scripts: Vec<ScriptDeclaration>,
    },
    Conflict {
        detail: String,
        differences: Option<BlueprintTableDifferences>,
    },
}

struct Plan {
    enable_modules: Vec<EnableModuleOperation>,
    modules: Vec<ModuleImportPlan>,
    module_tables: Vec<BlueprintStep<ModuleTableOperation>>,
    tables: Vec<TableImportOperation>,
    kept_tables: Vec<bool>,
    actions: Vec<ActionRecord>,
    can_import: bool,
    hash: String,
}

#[derive(Serialize)]
struct EnableModuleOperation {
    module: String,
}

impl EnableModuleOperation {
    fn action(&self, target: &str) -> ActionRecord {
        action(
            BlueprintActionKind::Enable,
            format!("profile/{target}/module/{}", self.module),
            "enable imported profile module",
        )
    }

    async fn execute(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        target: &str,
    ) -> Result<(), Status> {
        sqlx::query("INSERT INTO profile_modules (scope_name, module_id) VALUES ($1, $2) ON CONFLICT DO NOTHING")
            .bind(target).bind(&self.module).execute(&mut **tx).await.map_err(internal("Failed to import module selection"))?;
        Ok(())
    }
}

#[derive(Serialize)]
struct ModuleTableOperation {
    customization: ModuleTableCustomization,
}

impl BlueprintOperation for ModuleTableOperation {
    /// Before the blueprint's own tables, whose linked values may read a
    /// module column by the name the customization gives it. Its scripts
    /// wait for those tables; see `store_customization_scripts`.
    fn phase(&self) -> crate::capabilities::BlueprintImportPhase {
        crate::capabilities::BlueprintImportPhase::BeforeTables
    }

    fn action(&self) -> ActionRecord {
        action(
            BlueprintActionKind::Create,
            format!(
                "module-table/{}/{}",
                self.customization.module, self.customization.table
            ),
            "apply module table customization",
        )
    }

    async fn execute(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &crate::capabilities::BlueprintImportContext<'_>,
    ) -> Result<crate::capabilities::BlueprintApplyResult, Status> {
        crate::catalog::module_tables::processing::apply_customization(
            tx,
            context.target_profile_name,
            context.target_schema_id,
            &self.customization,
        )
        .await?;
        Ok(crate::capabilities::BlueprintApplyResult::default())
    }
}

struct ApplyStats {
    tables_created: i32,
    globals_created: i32,
    globals_reused: i32,
    templates_created: i32,
    templates_reused: i32,
}

pub async fn export_profile_blueprint(
    db: &DatabaseContext,
    request: ExportProfileBlueprintRequest,
) -> Result<ExportProfileBlueprintResponse, Status> {
    let profile_name = validate_exact_identifier(&request.profile_name, "Profile name")?;
    let selected_names = validate_selected_table_names(request.table_names)?;
    let mut tx = db
        .begin()
        .await
        .map_err(internal("Failed to start blueprint export"))?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await
        .map_err(internal("Failed to make blueprint export read-only"))?;
    let blueprint = build_blueprint(&mut tx, &profile_name, &selected_names).await?;
    tx.commit()
        .await
        .map_err(internal("Failed to finish blueprint export"))?;
    let json = serde_json::to_string_pretty(&blueprint).map_err(|error| {
        crate::error::internal(format!("Failed to serialize blueprint: {error}"))
    })?;
    let required_local_tables = blueprint
        .tables
        .iter()
        .filter(|table| !table.global && !table.create)
        .count() as i32;
    let required_global_tables =
        blueprint.tables.iter().filter(|table| table.global).count() as i32;
    let tables = blueprint
        .tables
        .iter()
        .filter(|table| !table.global && table.create)
        .count() as i32;
    Ok(ExportProfileBlueprintResponse {
        blueprint_sha256: sha256_hex(json.as_bytes()),
        blueprint_json: json,
        tables,
        required_local_tables,
        required_global_tables,
        templates: crate::capabilities::registry()
            .blueprint_template_count(&blueprint.profile.settings)? as i32,
    })
}

pub async fn plan_profile_blueprint_import(
    db: &DatabaseContext,
    request: PlanProfileBlueprintImportRequest,
) -> Result<PlanProfileBlueprintImportResponse, Status> {
    let target = crate::table_definition::operations::post_table_definition::validate_user_profile(
        &request.target_profile_name,
    )?;
    let blueprint = parse_blueprint(&request.blueprint_json)?;
    let mut tx = db
        .begin()
        .await
        .map_err(internal("Failed to start blueprint preflight"))?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await
        .map_err(internal("Failed to make blueprint preflight read-only"))?;
    let plan = plan_in_tx(&mut tx, &target, &blueprint, &request.keep_existing_tables).await?;
    tx.commit()
        .await
        .map_err(internal("Failed to finish blueprint preflight"))?;
    Ok(plan_response(plan))
}

pub async fn import_profile_blueprint(
    db: &DatabaseContext,
    request: ImportProfileBlueprintRequest,
    actor: uuid::Uuid,
) -> Result<ImportProfileBlueprintResponse, Status> {
    let target = crate::table_definition::operations::post_table_definition::validate_user_profile(
        &request.target_profile_name,
    )?;
    let blueprint = parse_blueprint(&request.blueprint_json)?;
    crate::db::migrate_modules(db.pool(), &blueprint.modules)
        .await
        .map_err(|error| crate::error::internal(error.to_string()))?;
    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db).await;
    let mut tx = db
        .begin()
        .await
        .map_err(internal("Failed to start blueprint import"))?;
    crate::capabilities::runtime::configuration::lock_configuration(&mut tx).await?;
    sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
        .bind(20_260_903_i32)
        .bind(&target)
        .execute(&mut *tx)
        .await
        .map_err(internal("Failed to lock blueprint destination"))?;
    lock_import_resources(&mut tx, &blueprint).await?;
    lock_existing_destination_profile(&mut tx, &target).await?;
    let names = blueprint
        .tables
        .iter()
        .map(|table| canonical_table_name(&table.name))
        .chain(
            blueprint
                .module_tables
                .iter()
                .map(|table| canonical_table_name(&table.table)),
        )
        .collect::<Vec<_>>();
    sqlx::query_scalar::<_, i64>(
        "SELECT definition.id FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id
         WHERE definition.canonical_table_name = ANY($1) AND (profile.name = $2 OR definition.is_global = TRUE)
         ORDER BY definition.id FOR UPDATE OF definition",
    ).bind(names).bind(&target).fetch_all(&mut *tx).await.map_err(internal("Failed to lock imported table definitions"))?;
    crate::reporting::blueprint::lock(&mut tx, &target, &blueprint.reports).await?;
    let plan = plan_in_tx(&mut tx, &target, &blueprint, &request.keep_existing_tables).await?;
    if !plan.can_import {
        return Err(Status::failed_precondition(crate::i18n::text(
            "server-extra-b3b1ed9d7874",
        )));
    }
    if request.expected_plan_sha256.is_empty() || request.expected_plan_sha256 != plan.hash {
        return Err(Status::failed_precondition(crate::i18n::text(
            "server-extra-cddd5dd58d2d",
        )));
    }
    let stats = apply_blueprint(&mut tx, &target, &blueprint, &plan, actor).await?;
    verify_applied_tables(&mut tx, &target, &blueprint, &plan).await?;
    schema_change
        .commit(tx)
        .await
        .map_err(internal("Failed to commit blueprint import"))?;
    Ok(ImportProfileBlueprintResponse {
        success: true,
        message: crate::i18n::text_args(
            "server-final-cecb87d8b517",
            &[("v0", format!("{}", target))],
        ),
        tables_created: stats.tables_created,
        globals_created: stats.globals_created,
        globals_reused: stats.globals_reused,
        templates_created: stats.templates_created,
        templates_reused: stats.templates_reused,
    })
}

fn parse_blueprint(json: &str) -> Result<Blueprint, Status> {
    let mut blueprint = common::blueprint::parse(json).map_err(|error| match error {
        ParseError::TooLarge => {
            Status::invalid_argument(crate::i18n::text("server-extra-b13f349f3673"))
        }
        ParseError::Invalid(detail) => crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-extra-7e2b69d8aa69",
            &[("detail0", detail)],
        ),
        ParseError::Unsupported { format, version } => crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-extra-f36070edab95",
            &[
                ("v0", format),
                ("v1", format!("{}", version)),
                ("v2", format!("{}", VERSION)),
            ],
        ),
    })?;
    if blueprint.format != FORMAT {
        return Err(crate::error::internal("Blueprint parser accepted another format"));
    }
    validate_exact_identifier(&blueprint.source_profile, "Blueprint source profile")?;
    crate::capabilities::registry().normalize_profile_blueprint(&mut blueprint.profile.settings)?;
    let modules = crate::capabilities::registry().selected(&blueprint.modules)?;
    // Linked values may read generated columns, so every table first holds
    // the columns its own columns generate.
    for table in &mut blueprint.tables {
        table.expanded = generated_columns(table, &modules);
    }
    let mut expanded = Vec::with_capacity(blueprint.tables.len());
    for table in &blueprint.tables {
        validate_declaration_columns(&blueprint.tables, table)?;
        expanded.push(expand_declaration(table, &modules, &|column| {
            linked_source(&blueprint.tables, table, &column.name)
        })?);
    }
    for (table, expanded) in blueprint.tables.iter_mut().zip(expanded) {
        table.expanded = expanded;
    }
    validate_contract(&blueprint)?;
    Ok(blueprint)
}

/// What a linked value becomes when created: the type, currency and
/// per-row currency of the column it reads.
#[derive(Clone, Debug)]
struct LinkedSource {
    field_type: FieldType,
    currency: Option<String>,
    row_money: bool,
}

/// The order creation adds linked values in: each after any linked value
/// it reads through. A ring keeps its order, and creation reports it.
fn order_linked<'a>(columns: &'a [ColumnDeclaration]) -> Vec<&'a ColumnDeclaration> {
    let mut pending = columns
        .iter()
        .filter(|column| column.linked_value.is_some())
        .collect::<Vec<_>>();
    let mut ordered = Vec::with_capacity(pending.len());
    while !pending.is_empty() {
        let ready = pending
            .iter()
            .position(|column| {
                let link = column.linked_value.as_ref().map(|linked| &linked.link_column);
                !pending.iter().any(|candidate| {
                    link.is_some_and(|link| canonical_alias(&candidate.name) == canonical_alias(link))
                })
            })
            .unwrap_or(0);
        ordered.push(pending.remove(ready));
    }
    ordered
}

/// The columns creating `columns` of `table` hands to expansion, in creation
/// order: the table's own columns, then each linked value whose source is
/// known, typed as creation types it. Linked values with unknown sources are
/// returned apart.
fn creation_columns<'a>(
    columns: &'a [ColumnDeclaration],
    linked: &dyn Fn(&ColumnDeclaration) -> Option<LinkedSource>,
) -> Result<(Vec<models::ColumnDeclaration>, Vec<&'a ColumnDeclaration>), Status> {
    let mut made = columns
        .iter()
        .filter(|column| column.linked_value.is_none())
        .map(|column| models::ColumnDeclaration::from_request(column.to_definition()))
        .collect::<Result<Vec<_>, _>>()?;
    let mut untyped = Vec::new();
    for column in order_linked(columns) {
        let (Some(source), Some(value)) = (linked(column), &column.linked_value) else {
            untyped.push(column);
            continue;
        };
        made.push(models::ColumnDeclaration {
            name: column.name.clone(),
            field_type: source.field_type,
            link_mode: column.link_mode,
            rounding: common::money::MoneyRounding::None.into(),
            quantity_ledger: false,
            currency: source.currency.unwrap_or_default(),
            required: column.required,
            unique: false,
            boolean_ledger: 0,
            linked_value: Some(LinkedValueDefinition {
                link_column: value.link_column.clone(),
                source_column: value.source_column.clone(),
                mode: value.mode as i32,
            }),
            row_currency: source.row_money.then(|| RowCurrencyDefinition {
                column: format!("{}_currency", column.name),
                fill: common::proto::komp_ac::common::CurrencyFill::Manual as i32,
                ..Default::default()
            }),
            conversion: None,
            ledger_postings: Vec::new(),
        });
    }
    Ok((made, untyped))
}

/// Expands `columns` of `table` as creation does, under the table's
/// generated-column aliases. While a linked value's source is unknown, the
/// aliases of what it generates are left out.
fn expand_creation(
    table: &TableDeclaration,
    columns: &[ColumnDeclaration],
    modules: &CapabilityRegistry,
    linked: &dyn Fn(&ColumnDeclaration) -> Option<LinkedSource>,
) -> Result<(Vec<models::ExpandedColumn>, Vec<ColumnDeclaration>), Status> {
    let (made, untyped) = creation_columns(columns, linked)?;
    let aliases = creation_aliases(table, &made, !untyped.is_empty(), modules)?;
    let aliases = models::GeneratedAliases::new(&aliases)?;
    let expanded = models::expand_generated_columns_with_modules(made, &aliases, modules)?;
    Ok((expanded, untyped.into_iter().cloned().collect()))
}

/// The table's generated-column aliases creating `made` hands over. While
/// some linked value's source is unknown, those of what it would generate
/// are left out.
fn creation_aliases(
    table: &TableDeclaration,
    made: &[models::ColumnDeclaration],
    untyped: bool,
    modules: &CapabilityRegistry,
) -> Result<Vec<common::proto::komp_ac::table_definition::GeneratedColumnAlias>, Status> {
    let mut aliases = table.to_request("").generated_aliases;
    if untyped {
        let generated = models::expand_generated_columns_with_modules(
            made.to_vec(),
            &Default::default(),
            modules,
        )?
        .into_iter()
        .map(|column| canonical_alias(&column.definition.name))
        .collect::<HashSet<_>>();
        aliases.retain(|alias| generated.contains(&canonical_alias(&alias.generated_name)));
    }
    Ok(aliases)
}

/// The columns creating `table` makes on this server, in creation order.
/// Linked values come after the table's own columns; one whose source is
/// unknown carries no type.
fn expand_declaration(
    table: &TableDeclaration,
    modules: &CapabilityRegistry,
    linked: &dyn Fn(&ColumnDeclaration) -> Option<LinkedSource>,
) -> Result<Vec<ExpandedColumn>, Status> {
    let declared_names = table
        .columns
        .iter()
        .map(|column| canonical_alias(&column.name))
        .collect::<HashSet<_>>();
    let (expanded, untyped) = expand_creation(table, &table.columns, modules, linked)?;
    let mut columns = expanded
        .into_iter()
        .map(|column| {
            let declared = column.definition.linked_value.is_none()
                && column.generated_from.is_none()
                && declared_names.contains(&canonical_alias(&column.definition.name));
            let is_linked = column.definition.linked_value.is_some() && column.generated_from.is_none();
            expanded_column(table, column.definition, !declared && !is_linked)
        })
        .collect::<Vec<_>>();
    columns.extend(untyped.into_iter().map(|column| ExpandedColumn {
        name: column.name,
        field_type: None,
        required: column.required,
        generated: false,
        currency: None,
        row_money: false,
    }));
    Ok(columns)
}

fn expanded_column(
    table: &TableDeclaration,
    definition: models::ColumnDeclaration,
    generated: bool,
) -> ExpandedColumn {
    let row_money = definition.has_row_currency();
    let currency = (definition.field_type.is_money() && !row_money)
        .then(|| {
            Some(definition.currency.clone())
                .filter(|currency| !currency.is_empty())
                .or_else(|| table.default_currency.clone())
        })
        .flatten();
    ExpandedColumn {
        name: definition.name,
        field_type: Some(definition.field_type),
        required: definition.required,
        generated,
        currency,
        row_money,
    }
}

/// The columns a table's own columns generate, under the names the
/// superadmin gave them. Empty when their names collide, which expanding the
/// whole table reports.
fn generated_columns(table: &TableDeclaration, modules: &CapabilityRegistry) -> Vec<ExpandedColumn> {
    let Ok((made, _)) = creation_columns(&table.columns, &|_| None) else {
        return Vec::new();
    };
    let names = made
        .iter()
        .map(|column| canonical_alias(&column.name))
        .collect::<HashSet<_>>();
    models::expand_generated_columns_with_modules(made, &Default::default(), modules)
        .map(|expanded| {
            expanded
                .into_iter()
                .filter(|column| !names.contains(&canonical_alias(&column.definition.name)))
                .map(|mut column| {
                    column.definition.name =
                        table.generated_name(&column.definition.name).to_owned();
                    expanded_column(table, column.definition, true)
                })
                .collect()
        })
        .unwrap_or_default()
}

/// The column a blueprint table's column takes its type and currency from
/// once created: itself, or for a linked value the column it reads, followed
/// through the linked values the blueprint declares. What it reads may be a
/// link, which further linked values read through, or a generated column.
enum SourceColumn<'a> {
    Declared(&'a TableDeclaration, &'a ColumnDeclaration),
    Generated(&'a ExpandedColumn),
}

impl SourceColumn<'_> {
    fn linked_source(&self) -> Option<LinkedSource> {
        match self {
            Self::Declared(table, column) => {
                let field_type = column.field_type.clone()?;
                let row_money = field_type.is_money() && column.row_currency.is_some();
                Some(LinkedSource {
                    currency: (field_type.is_money() && !row_money)
                        .then(|| column.currency.clone().or_else(|| table.default_currency.clone()))
                        .flatten(),
                    field_type,
                    row_money,
                })
            }
            Self::Generated(column) => Some(LinkedSource {
                field_type: column.field_type.clone()?,
                currency: column.currency.clone(),
                row_money: column.row_money,
            }),
        }
    }
}

/// None when the column lies outside the blueprint, or linked values read
/// each other in a ring.
fn source_column<'a>(
    tables: &'a [TableDeclaration],
    table: &'a TableDeclaration,
    name: &str,
) -> Option<SourceColumn<'a>> {
    source_column_within(tables, table, name, &mut HashSet::new())
}

fn source_column_within<'a>(
    tables: &'a [TableDeclaration],
    table: &'a TableDeclaration,
    name: &str,
    resolving: &mut HashSet<(TableKey, String)>,
) -> Option<SourceColumn<'a>> {
    let name = canonical_alias(name);
    let Some(column) = table
        .columns
        .iter()
        .find(|column| canonical_alias(&column.name) == name)
    else {
        return table
            .column(&name)
            .filter(|column| column.generated)
            .map(SourceColumn::Generated);
    };
    let Some(linked) = &column.linked_value else {
        return Some(SourceColumn::Declared(table, column));
    };
    let key = (table_key(table), name);
    if !resolving.insert(key.clone()) {
        return None;
    }
    let source = source_column_within(tables, table, &linked.link_column, resolving)
        .and_then(|link| link.linked_source())
        .and_then(|link| link.field_type.link_target().map(str::to_owned))
        .and_then(|target| find_declaration(tables, table.global, &target))
        .and_then(|target| source_column_within(tables, target, &linked.source_column, resolving));
    resolving.remove(&key);
    source
}

/// What a blueprint table's linked value becomes once created, when the
/// column it reads is in the blueprint.
fn linked_source(
    tables: &[TableDeclaration],
    table: &TableDeclaration,
    name: &str,
) -> Option<LinkedSource> {
    source_column(tables, table, name).and_then(|source| source.linked_source())
}

/// The table a column of `table` links to: a link column, or a linked value
/// reading one.
fn column_link_target(
    tables: &[TableDeclaration],
    table: &TableDeclaration,
    name: &str,
) -> Option<String> {
    let column = table
        .columns
        .iter()
        .find(|column| canonical_alias(&column.name) == canonical_alias(name));
    match column.and_then(|column| column.field_type.as_ref()) {
        Some(field_type) => field_type.link_target().map(str::to_owned),
        None => linked_source(tables, table, name)
            .and_then(|source| source.field_type.link_target().map(str::to_owned)),
    }
}

/// The blueprint table a link from a table in the given scope reaches. Links
/// resolve to a profile table first and to a global one after it; a global
/// table only ever links to global tables.
fn find_declaration<'a>(
    tables: &'a [TableDeclaration],
    from_global: bool,
    name: &str,
) -> Option<&'a TableDeclaration> {
    let name = canonical_table_name(name);
    let find = |global: bool| {
        tables
            .iter()
            .find(|table| table.global == global && canonical_table_name(&table.name) == name)
    };
    if from_global {
        find(true)
    } else {
        find(false).or_else(|| find(true))
    }
}

/// The table a linked value's link column points at; that column is a link,
/// or a linked value reading one.
fn linked_value_target(
    tables: &[TableDeclaration],
    table: &TableDeclaration,
    linked: &LinkedValueDeclaration,
) -> Option<String> {
    column_link_target(tables, table, &linked.link_column)
}

/// What can be checked about a declaration's own columns before expanding it.
fn validate_declaration_columns(
    tables: &[TableDeclaration],
    table: &TableDeclaration,
) -> Result<(), Status> {
    if let Some(currency) = &table.default_currency {
        crate::column_types::money::normalize_currency_code(currency)?;
    }
    let mut names = HashSet::new();
    for column in &table.columns {
        validate_column_alias(&column.name)?;
        if !names.insert(canonical_alias(&column.name)) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-extra-bc9748510a2e",
                &[("v0", format!("{}", table.name))],
            ));
        }
        match &column.linked_value {
            Some(linked) => {
                validate_column_alias(&linked.source_column)?;
                if linked_value_target(tables, table, linked).is_none() {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-extra-40479ad8e538",
                        &[("v0", format!("{}", table.name))],
                    ));
                }
            }
            None => {
                let declared = models::ColumnDeclaration::from_request(column.to_definition())?;
                models::validate_ledger_configuration(&declared)?;
                models::validate_unique_configuration(&declared)?;
            }
        }
    }
    Ok(())
}

/// What a declaration names after creation must be among the columns it
/// expands into.
fn validate_declaration_references(table: &TableDeclaration) -> Result<(), Status> {
    let unknown = |list: &str, name: &str| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-extra-3c5e0a91b7d2",
            &[
                ("v0", format!("{}", table.name)),
                ("v1", format!("{}", name)),
                ("v2", format!("{}", list)),
            ],
        )
    };
    if table
        .indexes
        .iter()
        .any(|index| table.column(index).is_none())
    {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-extra-1df6aade8415",
            &[("v0", format!("{}", table.name))],
        ));
    }
    let mut hidden = HashSet::new();
    for name in &table.hidden_from_forms {
        if table.column(name).is_none() || !hidden.insert(canonical_alias(name)) {
            return Err(unknown("hidden_from_forms", name));
        }
    }
    let mut row_display = HashSet::new();
    for name in &table.row_display_columns {
        if table.column(name).is_none()
            || !row_display.insert(canonical_alias(name))
            || hidden.contains(&canonical_alias(name))
        {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-extra-8a50ee2fc8e1",
                &[
                    ("v0", format!("{}", table.name)),
                    ("v1", format!("{}", name)),
                ],
            ));
        }
    }
    let mut aliased = HashSet::new();
    for (name, aliases) in &table.option_aliases {
        if table.column(name).is_none() || !aliased.insert(canonical_alias(name)) {
            return Err(unknown("option_aliases", name));
        }
        let mut values = HashSet::new();
        let mut displays = HashSet::new();
        for alias in aliases {
            if alias.canonical_value.trim().is_empty()
                || alias.display_alias.trim().is_empty()
                || !values.insert(alias.canonical_value.clone())
                || !displays.insert(canonical_alias(&alias.display_alias))
            {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-extra-73aaf223edda",
                    &[
                        ("v0", format!("{}", table.name)),
                        ("v1", format!("{}", name)),
                    ],
                ));
            }
        }
    }
    let mut validated = HashSet::new();
    for validation in &table.validations {
        if table.column(&validation.column).is_none() {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-extra-73f931da61c9",
                &[
                    ("v0", format!("{}", table.name)),
                    ("v1", format!("{}", validation.column)),
                ],
            ));
        }
        if !validated.insert(canonical_alias(&validation.column)) {
            return Err(unknown("validations", &validation.column));
        }
        let config = crate::table_validation::config::apply_field_validation_changes(
            &crate::table_validation::config::empty_field_validation(String::new()),
            &validation.changes,
        )?;
        crate::table_validation::config::deserialize_field_validation(String::new(), config)
            .map_err(|error| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-extra-7e2b69d8aa69",
                    &[("detail0", format!("{}", error))],
                )
            })?;
    }
    let mut targets = HashSet::new();
    for script in &table.scripts {
        let target = table.column(&script.column);
        if target.is_none() || !targets.insert(canonical_alias(&script.column)) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-extra-fbf046de987f",
                &[
                    ("v0", format!("{}", table.name)),
                    ("v1", format!("{}", script.column)),
                ],
            ));
        }
        if let Some(field_type) = target.and_then(|target| target.field_type.as_ref()) {
            crate::table_script::validation::refuse_prohibited_target(&script.column, field_type)
                .map_err(Status::invalid_argument)?;
        }
    }
    Ok(())
}

/// Checks each conversion a table declares against the columns it expands
/// into. Without the destination's accounting currency, only the date and
/// the target currency itself are checked.
fn validate_conversions(
    table: &TableDeclaration,
    accounting_currency: Option<Option<&str>>,
) -> Result<(), Status> {
    let columns = table
        .expanded
        .iter()
        .filter_map(|column| {
            let mut declared = models::ColumnDeclaration::new(&column.name, column.field_type.clone()?);
            declared.required = column.required;
            declared.currency = column.currency.clone().unwrap_or_default();
            declared.row_currency = column.row_money.then(RowCurrencyDefinition::default);
            Some(declared)
        })
        .collect::<Vec<_>>();
    for column in &table.columns {
        let Some(conversion) = &column.conversion else {
            continue;
        };
        let target_currency =
            crate::column_types::money::require_iso_currency_code(&conversion.target_currency)
                .map_err(Status::invalid_argument)?;
        crate::column_types::conversion::validate_declared(
            &crate::column_types::conversion::DeclaredConversion {
                amount_column: column.name.clone(),
                target_currency,
                date_column: conversion.date_column.clone(),
            },
            &columns,
            accounting_currency.unwrap_or(Some(target_currency.iso_alpha_code)),
        )?;
    }
    Ok(())
}

fn validate_contract(blueprint: &Blueprint) -> Result<(), Status> {
    crate::reporting::blueprint::validate(&blueprint.reports)?;
    let selected = crate::capabilities::registry().selected(&blueprint.modules)?;
    let mut module_tables = HashSet::new();
    for table in &blueprint.module_tables {
        let owner = crate::capabilities::runtime::TableOwner::try_from(table.module.as_str())?;
        if !selected.permits_table_owner(owner)
            || !module_tables.insert((&table.module, &table.table))
        {
            return Err(Status::invalid_argument(crate::i18n::text(
                "server-extra-c71f14bf7d53",
            )));
        }
        crate::catalog::module_tables::processing::validate_customization(table)?;
    }
    selected.validate_profile_blueprint(&blueprint.profile.settings)?;
    let mut identities = HashSet::new();
    for table in &blueprint.tables {
        validate_table_identifier(
            &table.name,
            TableIdentifierKind::Reference {
                label: "Blueprint table name",
            },
        )?;
        if !identities.insert(table_key(table)) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-extra-62a64350ce0d",
                &[("v0", format!("{}", table.name))],
            ));
        }
        validate_declaration_references(table)?;
        if let Some(root) = &table.root_table {
            validate_table_identifier(
                root,
                TableIdentifierKind::Reference {
                    label: "Blueprint family root",
                },
            )?;
        }
        // A global table's modules are the global scope's, not this profile's.
        if !table.global
            && (table.has_column_type(&FieldType::CompanySource)
                || table.columns.iter().any(|column| {
                    column
                        .field_type
                        .as_ref()
                        .is_some_and(crate::modules::company_directory::is_company_link)
                }))
        {
            selected.require_modules(&[common::company_registry::DIRECTORY_MODULE])?;
        }
        if table.columns.iter().any(|column| column.conversion.is_some()) {
            selected.require_modules(&["exchange_rates"])?;
        }
        validate_conversions(table, None)?;
    }
    for table in &blueprint.tables {
        if let Some(root) = &table.root_table {
            if !identities.contains(&(table.global, canonical_table_name(root))) {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-extra-8e868005d36f",
                    &[
                        ("v0", format!("{}", table.name)),
                        ("v1", format!("{}", root)),
                    ],
                ));
            }
        }
        for target in table.link_targets() {
            if find_declaration(&blueprint.tables, table.global, target).is_some() {
                continue;
            }
            if table.global && find_declaration(&blueprint.tables, false, target).is_some() {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-extra-31f547c2764e",
                    &[
                        ("v0", format!("{}", table.name)),
                        ("v1", format!("{}", target)),
                    ],
                ));
            }
            // Outside the blueprint, a link reaches a table every profile
            // gets: a customized module table, or a provisioned system table,
            // which for a global table must be a global one.
            let module_table = !table.global
                && blueprint.module_tables.iter().any(|module_table| {
                    canonical_table_name(&module_table.table) == canonical_table_name(target)
                });
            let provisioned = is_provisioned_profile_system_table(true, target)
                || (!table.global && is_provisioned_profile_system_table(false, target));
            if !module_table && !provisioned {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-extra-ca56fc175d47",
                    &[
                        ("v0", format!("{}", table.name)),
                        ("v1", format!("{}", target)),
                    ],
                ));
            }
        }
        for linked in table.columns.iter().filter_map(|column| column.linked_value.as_ref()) {
            let Some(target) = linked_value_target(&blueprint.tables, table, linked)
                .and_then(|target| find_declaration(&blueprint.tables, table.global, &target))
            else {
                continue;
            };
            if target.column(&linked.source_column).is_none() {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-extra-28dd8f47f34d",
                    &[
                        ("v0", format!("{}", table.name)),
                        ("v1", format!("{}", target.name)),
                        ("v2", format!("{}", linked.source_column)),
                    ],
                ));
            }
        }
    }
    validate_blueprint_script_paths(blueprint)?;
    crate::capabilities::registry()
        .validate_blueprint_tables(&blueprint.profile.settings, &blueprint.tables)?;
    Ok(())
}

fn validate_blueprint_script_paths(blueprint: &Blueprint) -> Result<(), Status> {
    use crate::table_script::dependencies::DependencyType;
    let analyzer = DependencyAnalyzer::new(0);
    for table in blueprint
        .tables
        .iter()
        .filter(|table| !table.scripts.is_empty())
    {
        let links = blueprint
            .tables
            .iter()
            .filter(|candidate| candidate.global == table.global)
            .flat_map(|candidate| {
                candidate.columns.iter().filter_map(move |column| {
                    let target = column.field_type.as_ref()?.link_target()?;
                    // A link into the other scope is no step of a path here;
                    // a link to a module table is.
                    find_declaration(&blueprint.tables, candidate.global, target)
                        .map_or(!table.global, |linked| linked.global == table.global)
                        .then(|| common::relationship::RelationshipLink {
                            source_table: canonical_table_name(&candidate.name),
                            target_table: canonical_table_name(target),
                            fk_column: column.name.clone(),
                        })
                })
            })
            .collect::<Vec<_>>();
        for script in &table.scripts {
            for dependency in analyzer
                .analyze_script_dependencies(&script.script)
                .map_err(Status::from)?
            {
                if let DependencyType::RelatedAggregate { via_table, .. } =
                    dependency.dependency_type
                {
                    common::relationship::resolve_anchored_relationship_path(
                        &canonical_table_name(&table.name),
                        &canonical_table_name(&dependency.name_in_script),
                        &canonical_table_name(&via_table),
                        &links,
                    )
                    .map_err(|error| {
                        crate::i18n::status_args(
                            tonic::Code::InvalidArgument,
                            "server-extra-f9c444d1d453",
                            &[
                                ("v0", format!("{}", table.name)),
                                ("v1", format!("{}", script.column)),
                                ("detail2", format!("{}", error)),
                            ],
                        )
                    })?;
                }
            }
        }
    }
    Ok(())
}

fn expand_families(all: &HashMap<i64, SourceTable>, selected: &mut HashSet<i64>) {
    loop {
        let before = selected.len();
        let roots = selected
            .iter()
            .filter_map(|id| all.get(id))
            .map(|table| table.root_table_definition_id.unwrap_or(table.id))
            .collect::<HashSet<_>>();
        for table in all.values() {
            let root = table.root_table_definition_id.unwrap_or(table.id);
            if roots.contains(&root) {
                selected.insert(table.id);
                selected.insert(root);
            }
        }
        if selected.len() == before {
            break;
        }
    }
}

async fn outgoing_dependencies(
    tx: &mut Transaction<'_, Postgres>,
    source_id: i64,
) -> Result<Vec<(i64, String)>, Status> {
    sqlx::query_as(
        r#"SELECT linked_table_id, 'table link'::text FROM table_definition_links WHERE source_table_id = $1
           UNION
           SELECT target_table_id, 'script dependency'::text FROM script_dependencies WHERE source_table_id = $1"#,
    )
    .bind(source_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal("Failed to load blueprint dependencies"))
}

async fn family_ids(
    tx: &mut Transaction<'_, Postgres>,
    table: &SourceTable,
) -> Result<Vec<i64>, Status> {
    let root = table.root_table_definition_id.unwrap_or(table.id);
    sqlx::query_scalar(
        "SELECT id FROM table_definitions WHERE id = $1 OR root_table_definition_id = $1",
    )
    .bind(root)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal("Failed to load table family"))
}

async fn load_source_table_by_id(
    tx: &mut Transaction<'_, Postgres>,
    id: i64,
) -> Result<SourceTable, Status> {
    let row = sqlx::query(
        r#"SELECT definition.id, definition.table_name, definition.columns, definition.indexes,
                  definition.deleted, definition.row_display_columns, definition.default_currency, definition.root_table_definition_id,
                  definition.is_global
           FROM table_definitions definition WHERE definition.id = $1 AND definition.table_kind = 'dynamic'"#,
    )
    .bind(id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(internal("Failed to load blueprint table"))?
    .ok_or_else(|| crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-extra-f56ef00fd88b", &[("v0", format!("{}", id))]))?;
    Ok(SourceTable {
        id: row.get("id"),
        table_name: row.get("table_name"),
        global: row.get("is_global"),
        root_table_definition_id: row.get("root_table_definition_id"),
        columns: row.get("columns"),
        indexes: row.get("indexes"),
        deleted: row.get("deleted"),
        row_display_columns: row.get("row_display_columns"),
        default_currency: row.get("default_currency"),
    })
}


async fn build_blueprint(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    selected_names: &[String],
) -> Result<Blueprint, Status> {
    let schema_id = get_schema_id(tx, profile_name).await?.ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-extra-e21753aa2e06",
            &[("v0", format!("{}", profile_name))],
        )
    })?;
    let source_tables = load_source_tables(tx, schema_id).await?;
    let initially_selected = select_source_tables(source_tables.clone(), selected_names)?;
    let all_local = source_tables
        .into_iter()
        .map(|table| (table.id, table))
        .collect::<HashMap<_, _>>();
    let mut create_ids = initially_selected
        .iter()
        .map(|table| table.id)
        .collect::<HashSet<_>>();
    expand_families(&all_local, &mut create_ids);

    let mut required_local = HashSet::new();
    let mut globals = HashSet::new();
    let module_tables =
        crate::catalog::module_tables::processing::export_customizations(tx, schema_id).await?;
    let module_ids = sqlx::query_as::<_, (i64, String)>(
        "SELECT definition.id, definition.table_name FROM table_definitions definition
         JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
         WHERE definition.schema_id = $1 AND definition.deleted = FALSE",
    )
    .bind(schema_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?
    .into_iter()
    .collect::<HashMap<_, _>>();
    let mut queue = create_ids.iter().copied().collect::<Vec<_>>();
    queue.extend(module_ids.keys().copied());
    let mut visited = HashSet::new();
    while let Some(source_id) = queue.pop() {
        if !visited.insert(source_id) {
            continue;
        }
        let source = if module_ids.contains_key(&source_id) {
            None
        } else {
            Some(load_table_contract(tx, source_id, false).await?)
        };
        let (source_name, source_global, scripts) = match (&source, module_ids.get(&source_id)) {
            (Some(source), _) => (
                source.name.as_str(),
                source.global,
                source
                    .scripts
                    .iter()
                    .map(|script| script.script.as_str())
                    .collect::<Vec<_>>(),
            ),
            (_, Some(name)) => (
                name.as_str(),
                false,
                module_tables
                    .iter()
                    .filter(|table| &table.table == name)
                    .flat_map(|table| table.scripts.iter().map(|script| script.script.as_str()))
                    .collect(),
            ),
            _ => {
                return Err(crate::error::internal(
                    "Module table export configuration is missing",
                ));
            }
        };
        let mut dependencies = outgoing_dependencies(tx, source_id).await?;
        if !scripts.is_empty() {
            let source_schema_id = if source_global {
                get_schema_id(tx, GLOBAL_SCHEMA_NAME)
                    .await?
                    .ok_or_else(|| crate::error::internal("Source global schema is missing"))?
            } else {
                schema_id
            };
            let analyzer = DependencyAnalyzer::new(source_schema_id);
            for script in scripts {
                let mut script_dependencies = analyzer
                    .analyze_script_dependencies(script)
                    .map_err(Status::from)?;
                analyzer
                    .resolve_related_aggregate_paths(tx, source_id, &mut script_dependencies)
                    .await
                    .map_err(Status::from)?;
                for dependency in script_dependencies {
                    if let crate::table_script::dependencies::DependencyType::RelatedAggregate {
                        path,
                        ..
                    } = dependency.dependency_type
                    {
                        for hop in path {
                            let id = if source_global {
                                find_global_table(tx, &hop.to_table).await?
                            } else {
                                find_local_table(tx, schema_id, &hop.to_table).await?
                            }
                            .ok_or_else(|| {
                                crate::i18n::status_args(
                                    tonic::Code::FailedPrecondition,
                                    "server-extra-e09f3eb22489",
                                    &[
                                        ("v0", format!("{}", source_name)),
                                        ("v1", format!("{}", hop.to_table)),
                                    ],
                                )
                            })?;
                            dependencies.push((id, "related script path".to_string()));
                        }
                    }
                }
            }
        }
        if let Some(source) = &source {
            dependencies.extend(
                crate::capabilities::registry()
                    .blueprint_table_dependencies(tx, schema_id, source)
                    .await?,
            );
        }
        for (target_id, dependency_kind) in dependencies {
            let target_metadata = sqlx::query_as::<_, (String, ManagedTableKind, String)>(
                r#"SELECT definition.table_name, definition.table_kind, schema.name
                   FROM table_definitions definition
                   JOIN schemas schema ON schema.id = definition.schema_id
                   WHERE definition.id = $1"#,
            )
            .bind(target_id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(internal("Failed to inspect blueprint dependency"))?;
            let Some((target_name, target_kind, target_schema)) = target_metadata else {
                return Err(crate::i18n::status_args(
                    tonic::Code::FailedPrecondition,
                    "server-extra-e5a802d367c2",
                    &[
                        ("v0", format!("{}", source_name)),
                        ("v1", format!("{}", dependency_kind)),
                        ("v2", format!("{}", target_id)),
                    ],
                ));
            };
            if target_kind.is_system()
                && ((target_schema == profile_name
                    && (module_ids.contains_key(&target_id)
                        || is_provisioned_profile_system_table(false, &target_name)))
                    || (target_schema == GLOBAL_SCHEMA_NAME
                        && is_provisioned_profile_system_table(true, &target_name)))
            {
                continue;
            }
            if target_kind != ManagedTableKind::Dynamic {
                return Err(crate::i18n::status_args(
                    tonic::Code::FailedPrecondition,
                    "server-extra-e6373eb30201",
                    &[
                        ("v0", format!("{}", source_name)),
                        ("v1", format!("{}", dependency_kind)),
                        ("v2", format!("{}", target_kind.as_str())),
                        ("v3", format!("{}", target_schema)),
                        ("v4", format!("{}", target_name)),
                    ],
                ));
            }
            let target = load_source_table_by_id(tx, target_id).await?;
            if target_schema == profile_name {
                if !create_ids.contains(&target_id) && required_local.insert(target_id) {
                    queue.push(target_id);
                }
            } else if target.global && target_schema == GLOBAL_SCHEMA_NAME {
                if globals.insert(target_id) {
                    queue.push(target_id);
                    for family_id in family_ids(tx, &target).await? {
                        if globals.insert(family_id) {
                            queue.push(family_id);
                        }
                    }
                }
            } else {
                return Err(crate::i18n::status_args(
                    tonic::Code::FailedPrecondition,
                    "server-extra-79fedffbca12",
                    &[
                        ("v0", format!("{}", source_name)),
                        ("v1", format!("{}", target_schema)),
                        ("v2", format!("{}", target.table_name)),
                    ],
                ));
            }
        }
    }

    let mut tables = Vec::new();
    let mut local_ids = create_ids
        .iter()
        .chain(required_local.iter())
        .copied()
        .collect::<Vec<_>>();
    local_ids.sort_unstable();
    for id in local_ids {
        tables.push(declare_table(tx, id, create_ids.contains(&id)).await?);
    }
    let mut global_ids = globals.into_iter().collect::<Vec<_>>();
    global_ids.sort_unstable();
    for id in global_ids {
        tables.push(declare_table(tx, id, false).await?);
    }
    tables.sort_by(|left, right| (left.global, &left.name).cmp(&(right.global, &right.name)));

    let profile = load_profile_contract(
        tx,
        schema_id,
        &create_ids.iter().copied().collect::<Vec<_>>(),
    )
    .await?;
    let modules = crate::capabilities::for_schema_on(&mut **tx, schema_id)
        .await?
        .ids()
        .into_iter()
        .map(str::to_string)
        .collect();
    Ok(Blueprint {
        format: FORMAT.to_string(),
        version: VERSION,
        source_profile: profile_name.to_string(),
        profile,
        tables,
        reports: crate::reporting::blueprint::export(tx, schema_id).await?,
        modules,
        module_tables,
    })
}


/// Reads a catalog table back as the declaration that creates it, under the
/// modules of the scope it lives in.
async fn declare_table(
    tx: &mut Transaction<'_, Postgres>,
    id: i64,
    create: bool,
) -> Result<TableDeclaration, Status> {
    let contract = load_table_contract(tx, id, create).await?;
    let schema_id: i64 = sqlx::query_scalar("SELECT schema_id FROM table_definitions WHERE id = $1")
        .bind(id)
        .fetch_one(&mut **tx)
        .await
        .map_err(internal("Failed to read table scope"))?;
    let modules = if contract.global {
        crate::capabilities::for_profile_on(&mut **tx, GLOBAL_SCHEMA_NAME).await?
    } else {
        crate::capabilities::for_schema_on(&mut **tx, schema_id).await?
    };
    let linked_values = sqlx::query(
        r#"SELECT output.physical_name, link_column.display_name AS link_display,
                  source_column.display_name AS source_display, projection.mode
           FROM table_definition_link_projections projection
           JOIN table_definition_columns output ON output.id = projection.output_column_id
           JOIN table_definition_columns link_column ON link_column.id = projection.link_column_id
           JOIN table_definition_columns source_column ON source_column.id = projection.source_column_id
           WHERE output.table_definition_id = $1"#,
    )
    .bind(id)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal("Failed to load blueprint linked values"))?
    .into_iter()
    .map(|row| {
        Ok((
            row.get::<String, _>("physical_name"),
            LinkedValueDeclaration {
                link_column: row.get("link_display"),
                source_column: row.get("source_display"),
                mode: models::read_link_mode(&row)?,
            },
        ))
    })
    .collect::<Result<HashMap<_, _>, Status>>()?;
    // Currency sources are stored by physical names, the source column's in
    // the table its link reaches; a declaration names both by display name.
    let mut currency_sources = HashMap::new();
    for source in contract
        .columns
        .iter()
        .filter_map(|column| column.row_currency.source())
    {
        let named = sqlx::query_as::<_, (String, String)>(
            "SELECT link_column.display_name, source_column.display_name
             FROM table_definition_columns link_column
             JOIN table_definition_links link ON link.column_id = link_column.id
             JOIN table_definition_columns source_column
               ON source_column.table_definition_id = link.linked_table_id AND source_column.physical_name = $3
             WHERE link_column.table_definition_id = $1 AND link_column.physical_name = $2",
        )
        .bind(id)
        .bind(&source.link_column)
        .bind(&source.source_column)
        .fetch_optional(&mut **tx)
        .await
        .map_err(internal("Failed to load blueprint currency sources"))?
        .ok_or_else(|| export_error(&contract.name, "a currency source is missing"))?;
        currency_sources.insert(
            source.clone(),
            CurrencySource {
                link_column: named.0,
                source_column: named.1,
            },
        );
    }
    let mut table = fold_table(
        &contract,
        &modules.fold_blueprint_columns(&contract)?,
        linked_values,
        &currency_sources,
        &modules,
    )?;
    check_fold(&contract, &table, &modules)?;
    if !contract.scripts.is_empty() {
        let naming = ScriptNaming::load(tx, schema_id, id).await?;
        for script in &contract.scripts {
            table.scripts.push(ScriptDeclaration {
                column: naming.own_column_to_alias(&script.target_column)?,
                script: naming.to_alias(&script.script)?,
                description: script.description.clone(),
            });
        }
    }
    Ok(table)
}

fn export_error(table: &str, detail: impl std::fmt::Display) -> Status {
    crate::i18n::status_args(
        tonic::Code::FailedPrecondition,
        "server-extra-9f41c6d2e8a7",
        &[
            ("v0", format!("{}", table)),
            ("detail1", format!("{}", detail)),
        ],
    )
}

/// What a catalog linked value became: the type, currency and per-row
/// currency the catalog records for it.
fn catalog_linked_source(contract: &TableContract, name: &str) -> Option<LinkedSource> {
    let column = contract
        .columns
        .iter()
        .find(|column| canonical_alias(&column.display_name) == canonical_alias(name))?;
    Some(LinkedSource {
        field_type: column.field_type.clone(),
        currency: column.currency.clone(),
        row_money: column.row_currency.is_row_money(),
    })
}

/// Folds a catalog table back into what the superadmin declared: the columns
/// they asked for, the names they gave generated columns, and what they
/// changed afterwards. Physical names, companions and default validation are
/// left for the importing server to derive again. Scripts are added by the
/// caller, which can read the profile's names.
fn fold_table(
    contract: &TableContract,
    folds: &[ColumnFold],
    mut linked_values: HashMap<String, LinkedValueDeclaration>,
    currency_sources: &HashMap<CurrencySource, CurrencySource>,
    modules: &CapabilityRegistry,
) -> Result<TableDeclaration, Status> {
    let stored: Vec<models::ColumnDeclaration> =
        serde_json::from_value(contract.columns_json.clone())
            .map_err(|error| export_error(&contract.name, error))?;
    let stored_column = |name: &str| stored.iter().find(|column| column.name == name);
    let created_required = |name: &str| stored_column(name).is_some_and(|column| column.required);
    let by_physical = contract
        .columns
        .iter()
        .map(|column| (column.physical_name.as_str(), column))
        .collect::<HashMap<_, _>>();
    let display = |physical: &str| {
        by_physical
            .get(physical)
            .map(|column| column.display_name.clone())
            .ok_or_else(|| export_error(&contract.name, format!("unknown column {physical}")))
    };
    let link_mode = |physical: &str| {
        contract
            .links
            .iter()
            .find(|link| link.physical_column == physical)
            .map_or(LinkMode::Lookup, |link| link.mode)
    };
    let source = |source: &CurrencySource| {
        currency_sources
            .get(source)
            .cloned()
            .ok_or_else(|| export_error(&contract.name, "a currency source is missing"))
    };
    // A per-row amount generates the column its currency is kept in.
    let currency_columns = contract
        .columns
        .iter()
        .filter_map(|column| match &column.row_currency {
            RowCurrency::Amount { currency_column } => Some(currency_column.as_str()),
            _ => None,
        })
        .collect::<HashSet<_>>();

    let mut generated_aliases = BTreeMap::new();
    let mut folded = HashSet::new();
    let mut anchored: HashMap<&str, Vec<ColumnDeclaration>> = HashMap::new();
    for fold in folds {
        for (generated, physical) in &fold.generated {
            let name = display(physical)?;
            if name != *generated {
                generated_aliases.insert(generated.clone(), name);
            }
            folded.insert(physical.as_str());
        }
        if let Some(declaration) = &fold.declaration {
            anchored
                .entry(fold.anchor.as_str())
                .or_default()
                .push(declaration.clone());
        }
    }

    let mut columns = Vec::new();
    let mut linked = Vec::new();
    let mut companions = Vec::new();
    for column in &contract.columns {
        if let Some(declarations) = anchored.remove(column.physical_name.as_str()) {
            columns.extend(declarations);
        }
        if folded.contains(column.physical_name.as_str()) {
            continue;
        }
        if let Some(parent) = &column.generated_from_physical_column {
            let role = column.generated_role.as_deref().ok_or_else(|| {
                export_error(&contract.name, format!("{} has no companion role", column.display_name))
            })?;
            companions.push((column, display(parent)?, role));
            continue;
        }
        if currency_columns.contains(column.physical_name.as_str()) {
            continue;
        }
        if let Some(linked_value) = linked_values.remove(&column.physical_name) {
            linked.push(ColumnDeclaration {
                name: column.display_name.clone(),
                field_type: None,
                link_mode: link_mode(&column.physical_name),
                linked_value: Some(linked_value),
                required: created_required(&column.display_name),
                unique: false,
                rounding: common::money::MoneyRounding::None,
                currency: None,
                row_currency: None,
                conversion: None,
                quantity_ledger: false,
                boolean_ledger: None,
                ledger_postings: Vec::new(),
            });
            continue;
        }
        let row_currency = match &column.row_currency {
            RowCurrency::None => None,
            RowCurrency::Amount { currency_column } => {
                let currency = by_physical.get(currency_column.as_str()).ok_or_else(|| {
                    export_error(&contract.name, format!("unknown column {currency_column}"))
                })?;
                Some(RowCurrencyDeclaration {
                    column: chosen_currency_column(&currency.display_name),
                    fill: match &currency.row_currency {
                        RowCurrency::Currency {
                            fill: FillRule::DefaultFromSource { source: from },
                        } => CurrencyFillDeclaration::DefaultFromSource {
                            source: source(from)?,
                        },
                        _ => CurrencyFillDeclaration::Manual,
                    },
                })
            }
            RowCurrency::SourceAmount { field, source: from } => Some(RowCurrencyDeclaration {
                column: chosen_currency_column(field),
                fill: CurrencyFillDeclaration::LockedToSource {
                    source: source(from)?,
                },
            }),
            // A currency column the superadmin declared fills itself as
            // they chose; one filled by hand is the default.
            RowCurrency::Currency {
                fill: FillRule::DefaultFromSource { source: from },
            } => Some(RowCurrencyDeclaration {
                column: String::new(),
                fill: CurrencyFillDeclaration::DefaultFromSource {
                    source: source(from)?,
                },
            }),
            RowCurrency::Currency { .. } => None,
        };
        let conversion = contract
            .conversions
            .iter()
            .find(|conversion| conversion.amount_physical_column == column.physical_name)
            .map(|conversion| {
                let converted = by_physical
                    .get(conversion.converted_physical_column.as_str())
                    .ok_or_else(|| export_error(&contract.name, "a converted column is missing"))?;
                Ok::<_, Status>(ConversionDeclaration {
                    column: String::new(),
                    target_currency: converted.currency.clone().unwrap_or_default(),
                    date_column: display(&conversion.date_physical_column)?,
                })
            })
            .transpose()?;
        columns.push(ColumnDeclaration {
            name: column.display_name.clone(),
            field_type: Some(column.field_type.clone()),
            link_mode: link_mode(&column.physical_name),
            linked_value: None,
            required: created_required(&column.display_name),
            unique: stored_column(&column.display_name).is_some_and(|stored| stored.unique),
            rounding: column.rounding,
            currency: if row_currency.is_some() {
                None
            } else {
                column.currency.clone()
            },
            row_currency,
            conversion,
            quantity_ledger: column.quantity_ledger,
            boolean_ledger: BooleanLedger::from_proto(column.boolean_ledger),
            ledger_postings: contract
                .ledger_postings
                .iter()
                .filter(|posting| posting.source_column == column.display_name)
                .map(|posting| LedgerPostingDeclaration {
                    link_column: posting.link_column.clone(),
                    target_column: posting.target_column.clone(),
                    date_column: posting.date_column.clone(),
                })
                .collect(),
        });
    }
    if !anchored.is_empty() {
        return Err(crate::error::internal(format!(
            "A module folded '{}' around a column it does not have",
            contract.name
        )));
    }
    // Creation adds linked values after the table's own columns, so that is
    // where every server puts them.
    columns.extend(linked);

    let mut table = TableDeclaration {
        name: contract.name.clone(),
        global: contract.global,
        create: contract.create,
        root_table: contract.root_table.clone(),
        default_currency: contract.default_currency.clone(),
        columns,
        generated_aliases: BTreeMap::new(),
        indexes: serde_json::from_value(contract.indexes_json.clone())
            .map_err(|error| export_error(&contract.name, error))?,
        row_display_columns: contract.row_display_columns.clone(),
        hidden_from_forms: contract
            .columns
            .iter()
            .filter(|column| column.hidden_from_forms)
            .map(|column| column.display_name.clone())
            .collect(),
        option_aliases: contract
            .columns
            .iter()
            .filter(|column| !column.option_aliases.is_empty())
            .map(|column| (column.display_name.clone(), column.option_aliases.clone()))
            .collect(),
        validations: Vec::new(),
        scripts: Vec::new(),
        expanded: Vec::new(),
    };

    // A companion is named after its parent unless the superadmin renamed
    // it; creating the folded columns without aliases gives each default
    // name, found by the parent and the role the companion plays for it.
    let (defaults, _) = expand_creation(&table, &table.columns, modules, &|column| {
        catalog_linked_source(contract, &column.name)
    })
    .map_err(|error| export_error(&contract.name, error.message()))?;
    for (column, parent, role) in companions {
        let generated = defaults
            .iter()
            .find(|expanded| {
                expanded.generated_role == Some(role)
                    && expanded
                        .generated_from
                        .as_deref()
                        .is_some_and(|from| canonical_alias(from) == canonical_alias(&parent))
            })
            .ok_or_else(|| {
                export_error(
                    &contract.name,
                    format!("no builder column generates {}", column.display_name),
                )
            })?;
        if generated.definition.name != column.display_name {
            generated_aliases.insert(generated.definition.name.clone(), column.display_name.clone());
        }
    }
    table.generated_aliases = generated_aliases;

    for validation in &contract.validations {
        let column = by_physical
            .get(validation.data_key.as_str())
            .ok_or_else(|| export_error(&contract.name, format!("unknown column {}", validation.data_key)))?;
        let stored_validation = crate::table_validation::config::deserialize_field_validation(
            validation.data_key.clone(),
            validation.config.clone(),
        )
        .map_err(crate::error::internal)?;
        // Creation makes the default for the requirement it was given; a
        // later requirement change brings its own empty-value rule along, so
        // only `required` itself is recorded for it.
        let mut base = crate::table_validation::config::default_field_validation(
            validation.data_key.clone(),
            &column.field_type,
            stored_validation.required,
        );
        base.required = created_required(&column.display_name);
        let changes =
            crate::table_validation::config::field_validation_changes(&base, &stored_validation)?;
        if !changes.is_empty() || validation.locked {
            table.validations.push(ValidationDeclaration {
                column: column.display_name.clone(),
                changes,
                locked: validation.locked,
            });
        }
    }
    Ok(table)
}

/// The currency column a per-row amount names: empty for the server's.
fn chosen_currency_column(name: &str) -> String {
    if canonical_alias(name) == canonical_alias(models::DEFAULT_CURRENCY_COLUMN) {
        String::new()
    } else {
        name.to_owned()
    }
}

/// A column type as two tables agree on it: a link by the table it reaches.
fn comparable_type(field_type: &FieldType) -> String {
    match field_type.link_target() {
        Some(target) => format!("link({})", canonical_table_name(target)),
        None => field_type.to_string().to_ascii_lowercase(),
    }
}

/// Expanding a folded table must give back the columns the catalog has, or it
/// is not something the builder could have made and no server could rebuild it.
fn check_fold(
    contract: &TableContract,
    table: &TableDeclaration,
    modules: &CapabilityRegistry,
) -> Result<(), Status> {
    let expected = expand_declaration(table, modules, &|column| {
        catalog_linked_source(contract, &column.name)
    })
    .map_err(|error| export_error(&contract.name, error.message()))?
    .into_iter()
    .map(|column| {
        (
            canonical_alias(&column.name),
            column.field_type.as_ref().map(comparable_type).unwrap_or_default(),
        )
    })
    .collect::<BTreeSet<_>>();
    let actual = contract
        .columns
        .iter()
        .map(|column| {
            (
                canonical_alias(&column.display_name),
                comparable_type(&column.field_type),
            )
        })
        .collect::<BTreeSet<_>>();
    if expected == actual {
        return Ok(());
    }
    let render = |columns: Vec<&(String, String)>| {
        columns
            .into_iter()
            .map(|(name, field_type)| format!("{name} ({field_type})"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    Err(export_error(
        &contract.name,
        format!(
            "rebuilding it would create [{}] and leave out [{}]",
            render(expected.difference(&actual).collect()),
            render(actual.difference(&expected).collect()),
        ),
    ))
}

async fn load_table_contract(
    tx: &mut Transaction<'_, Postgres>,
    id: i64,
    create: bool,
) -> Result<TableContract, Status> {
    let table = load_source_table_by_id(tx, id).await?;
    if table.deleted {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-extra-ad627e9f4680",
            &[("v0", format!("{}", table.table_name))],
        ));
    }
    let global: bool = sqlx::query_scalar("SELECT is_global FROM table_definitions WHERE id = $1")
        .bind(id)
        .fetch_one(&mut **tx)
        .await
        .map_err(internal("Failed to read table scope"))?;
    let root_table = match table.root_table_definition_id {
        Some(root) => Some(
            sqlx::query_scalar("SELECT table_name FROM table_definitions WHERE id = $1")
                .bind(root)
                .fetch_one(&mut **tx)
                .await
                .map_err(internal("Failed to read family root"))?,
        ),
        None => None,
    };
    let mappings = load_column_mappings(tx, id).await?;
    let mut columns = Vec::new();
    for mapping in mappings {
        let mut option_aliases = sqlx::query_as::<_, (String, String)>(
            r#"SELECT alias.canonical_value, alias.display_alias
               FROM column_option_value_aliases alias
               JOIN table_definition_columns column_meta ON column_meta.id = alias.column_id
               WHERE column_meta.table_definition_id = $1 AND column_meta.physical_name = $2
               ORDER BY alias.canonical_value"#,
        )
        .bind(id)
        .bind(&mapping.physical_name)
        .fetch_all(&mut **tx)
        .await
        .map_err(internal("Failed to load option aliases"))?
        .into_iter()
        .map(|row| OptionAliasContract {
            canonical_value: row.0,
            display_alias: row.1,
        })
        .collect::<Vec<_>>();
        option_aliases.sort();
        columns.push(ColumnContract {
            ordinal: mapping.ordinal,
            physical_name: mapping.physical_name,
            display_name: mapping.display_name,
            field_type: mapping.field_type,
            rounding: mapping.rounding,
            currency: mapping.currency,
            row_currency: mapping.row_currency,
            generated_from_physical_column: mapping.generated_from_physical_column,
            generated_role: mapping.generated_role,
            hidden_from_forms: mapping.hidden_from_forms,
            invoice_template_managed: mapping.invoice_template_managed,
            quantity_ledger: mapping.quantity_ledger,
            boolean_ledger: mapping.boolean_ledger,
            option_aliases,
        });
    }
    let mut links = sqlx::query(
        r#"SELECT source_column.physical_name, target.table_name, target.is_global, link.mode
           FROM table_definition_links link
           JOIN table_definition_columns source_column ON source_column.id = link.column_id
           JOIN table_definitions target ON target.id = link.linked_table_id
           WHERE link.source_table_id = $1 ORDER BY source_column.physical_name"#,
    )
    .bind(id)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal("Failed to load blueprint links"))?
    .into_iter()
    .map(|row| Ok(LinkContract {
        mode: crate::table_definition::models::read_link_mode(&row)?,
        physical_column: row.get("physical_name"),
        target_table: row.get("table_name"),
        target_global: row.get("is_global"),
    }))
    .collect::<Result<Vec<_>, Status>>()?;
    links.sort();
    let mut projections = sqlx::query(
        r#"SELECT output.physical_name AS output_physical, link_column.physical_name AS link_physical,
                  source_column.physical_name AS source_physical, projection.mode
           FROM table_definition_link_projections projection
           JOIN table_definition_columns output ON output.id = projection.output_column_id
           JOIN table_definition_columns link_column ON link_column.id = projection.link_column_id
           JOIN table_definition_columns source_column ON source_column.id = projection.source_column_id
           WHERE output.table_definition_id = $1 ORDER BY output.physical_name"#,
    ).bind(id).fetch_all(&mut **tx).await.map_err(internal("Failed to load blueprint projections"))?
        .into_iter().map(|row| Ok(ProjectionContract {
            output_physical_column: row.get("output_physical"), link_physical_column: row.get("link_physical"),
            source_physical_column: row.get("source_physical"),
            mode: crate::table_definition::models::read_link_mode(&row)?,
        })).collect::<Result<Vec<_>, Status>>()?;
    projections.sort();
    let mut conversions = sqlx::query(
        "SELECT amount.physical_name AS amount, converted.physical_name AS converted,
                link.physical_name AS link, date_column.physical_name AS date
         FROM table_definition_conversions conversion
         JOIN table_definition_columns amount ON amount.id = conversion.amount_column_id
         JOIN table_definition_columns converted ON converted.id = conversion.converted_column_id
         JOIN table_definition_columns link ON link.id = conversion.link_column_id
         JOIN table_definition_columns date_column ON date_column.id = conversion.date_column_id
         WHERE amount.table_definition_id = $1",
    ).bind(id).fetch_all(&mut **tx).await.map_err(internal("Failed to load blueprint conversions"))?
        .into_iter().map(|row| ConversionContract {
            amount_physical_column: row.get("amount"),
            converted_physical_column: row.get("converted"),
            link_physical_column: row.get("link"),
            date_physical_column: row.get("date"),
        }).collect::<Vec<_>>();
    conversions.sort();
    let validations = sqlx::query("SELECT data_key, config, locked FROM table_validation_rules WHERE table_def_id = $1 ORDER BY data_key")
        .bind(id).fetch_all(&mut **tx).await.map_err(internal("Failed to load blueprint validations"))?
        .into_iter().map(|row| ValidationContract { data_key: row.get("data_key"), config: row.get("config"), locked: row.get("locked") }).collect();
    let scripts = sqlx::query(
        "SELECT target_column, target_column_type, script, description FROM table_scripts WHERE table_definitions_id = $1 ORDER BY target_column",
    ).bind(id).fetch_all(&mut **tx).await.map_err(internal("Failed to load blueprint scripts"))?
        .into_iter().map(|row| Ok(ScriptContract {
            target_column: row.get("target_column"),
            target_column_type: crate::table_definition::models::read_field_type(&row, "target_column_type")
                .map_err(crate::error::internal)?,
            script: row.get("script"), description: row.get("description"),
        })).collect::<Result<Vec<_>, Status>>()?;
    let settings = crate::capabilities::registry()
        .export_table_blueprint(tx, id)
        .await?;
    Ok(TableContract {
        name: table.table_name,
        global,
        create,
        root_table,
        columns_json: table.columns,
        indexes_json: table.indexes,
        row_display_columns: table.row_display_columns,
        default_currency: table.default_currency,
        columns,
        links,
        projections,
        conversions,
        ledger_postings: crate::ledgers::posting::export(tx, id).await?,
        validations,
        scripts,
        settings,
    })
}

async fn load_profile_contract(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table_ids: &[i64],
) -> Result<ProfileContract, Status> {
    let row = sqlx::query(
        "SELECT description, is_active
        FROM schemas
        WHERE id = $1",
    )
    .bind(schema_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(internal("Failed to load profile settings"))?;
    Ok(ProfileContract {
        description: row.get("description"),
        is_active: row.get::<Option<bool>, _>("is_active").unwrap_or(true),
        settings: crate::capabilities::registry()
            .export_profile_blueprint(tx, schema_id, table_ids)
            .await?,
    })
}

/// Whether anything in the blueprint besides plain row links depends on the
/// columns of `kept`. Deliberately conservative: scripts, reports and module
/// tables that mention the table, or a link column pointing to it, count as
/// reading it.
fn blueprint_reads_table_columns(
    blueprint: &Blueprint,
    kept: &TableDeclaration,
) -> Result<bool, Status> {
    let is_kept = |table: &TableDeclaration| table_key(table) == table_key(kept);
    let mut names = vec![canonical_alias(&kept.name)];
    let mut mentions = Vec::new();
    for table in &blueprint.tables {
        if is_kept(table) {
            continue;
        }
        let links = table
            .columns
            .iter()
            .filter(|column| {
                column_link_target(&blueprint.tables, table, &column.name)
                    .and_then(|target| find_declaration(&blueprint.tables, table.global, &target))
                    .is_some_and(is_kept)
            })
            .map(|column| canonical_alias(&column.name))
            .collect::<HashSet<_>>();
        let through = |name: &str| links.contains(&canonical_alias(name));
        let reads_through_link = table.columns.iter().any(|column| {
            column
                .linked_value
                .as_ref()
                .is_some_and(|linked| through(&linked.link_column))
                || column
                    .ledger_postings
                    .iter()
                    .any(|posting| through(&posting.link_column))
                || column
                    .row_currency
                    .as_ref()
                    .is_some_and(|row_currency| match &row_currency.fill {
                        CurrencyFillDeclaration::Manual => false,
                        CurrencyFillDeclaration::DefaultFromSource { source }
                        | CurrencyFillDeclaration::LockedToSource { source } => {
                            through(&source.link_column)
                        }
                    })
        });
        if reads_through_link {
            return Ok(true);
        }
        names.extend(links);
        mentions.push(serde_json::to_value(&table.scripts));
    }
    mentions.push(serde_json::to_value((
        &blueprint.profile,
        &blueprint.reports,
        &blueprint.module_tables,
    )));
    for value in mentions {
        let text = canonical_alias(&value.map_err(crate::error::internal)?.to_string());
        if names.iter().any(|name| text.contains(name.as_str())) {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn plan_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    target: &str,
    blueprint: &Blueprint,
    keep_existing_tables: &[BlueprintTableRef],
) -> Result<Plan, Status> {
    let target_schema_id = get_schema_id(tx, target).await?;
    let current = crate::capabilities::for_profile_on(&mut **tx, target).await?;
    let mut module_ids = current
        .ids()
        .into_iter()
        .map(str::to_string)
        .collect::<Vec<_>>();
    for module in &blueprint.modules {
        if !module_ids.contains(module) {
            module_ids.push(module.clone());
        }
    }
    let prospective = crate::capabilities::registry().selected(&module_ids)?;
    prospective.validate_data_dependencies()?;
    let mut actions = Vec::new();
    let enable_modules = blueprint
        .modules
        .iter()
        .filter(|module| !current.contains(module))
        .map(|module| EnableModuleOperation {
            module: module.clone(),
        })
        .collect::<Vec<_>>();
    actions.extend(
        enable_modules
            .iter()
            .map(|operation| operation.action(target)),
    );
    match target_schema_id {
        Some(_) => {
            actions.push(action(
                BlueprintActionKind::Reuse,
                format!("profile/{target}"),
                "destination profile exists",
            ));
        }
        None => actions.push(action(
            BlueprintActionKind::Create,
            format!("profile/{target}"),
            "new empty profile",
        )),
    }

    let mut table_operations = Vec::new();
    let mut kept_tables = Vec::new();
    for table in &blueprint.tables {
        let modules = if table.global {
            crate::capabilities::for_profile_on(&mut **tx, GLOBAL_SCHEMA_NAME).await?
        } else {
            crate::capabilities::registry().selected(&module_ids)?
        };
        modules.validate_field_types(
            table
                .columns
                .iter()
                .filter_map(|column| column.field_type.as_ref()),
        )?;

        let existing = if table.global {
            find_global_table(tx, &table.name).await?
        } else if let Some(id) = target_schema_id {
            find_local_table(tx, id, &table.name).await?
        } else {
            None
        };
        let keep_requested = keep_existing_tables.iter().any(|entry| {
            entry.global == table.global
                && canonical_table_name(&entry.name) == canonical_table_name(&table.name)
        });
        let mut kept = false;
        let operation = if let Some(id) = existing {
            let (completion, detail, differences) = match declare_table(tx, id, table.create).await
            {
                Ok(actual) => {
                    let expected = with_resolved_currencies(table, &actual);
                    match reuse_completion(&expected, &actual) {
                        Some(completion) => (Some(completion), String::new(), None),
                        None => (
                            None,
                            declaration_difference(&expected, &actual),
                            Some(table_differences(&expected, &actual)),
                        ),
                    }
                }
                Err(error) => (None, error.message().to_string(), None),
            };
            if let Some((validations, scripts)) = completion {
                TableImportOperation::Reuse {
                    id,
                    validations,
                    scripts,
                }
            } else if keep_requested {
                if blueprint_reads_table_columns(blueprint, table)? {
                    TableImportOperation::Conflict {
                        detail: "other tables in the blueprint read columns of this table, so it must match the blueprint".into(),
                        differences: None,
                    }
                } else {
                    kept = true;
                    TableImportOperation::Reuse {
                        id,
                        validations: Vec::new(),
                        scripts: Vec::new(),
                    }
                }
            } else {
                TableImportOperation::Conflict {
                    detail,
                    differences,
                }
            }
        } else if table.global {
            let local_conflict = sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS (SELECT 1 FROM table_definitions WHERE canonical_table_name = $1 AND is_global = FALSE AND deleted = FALSE)",
            ).bind(canonical_table_name(&table.name)).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            if local_conflict {
                TableImportOperation::Conflict {
                    detail: "a local table already uses this globally reserved name".into(),
                    differences: None,
                }
            } else {
                rehearse_creation(&blueprint.tables, table, target, &modules)?;
                TableImportOperation::Create
            }
        } else if !table.create {
            TableImportOperation::Conflict {
                detail: "required unselected local dependency is missing".into(),
                differences: None,
            }
        } else if find_global_table(tx, &table.name).await?.is_some() {
            TableImportOperation::Conflict {
                detail: "a global table already uses this name".into(),
                differences: None,
            }
        } else {
            rehearse_creation(&blueprint.tables, table, target, &modules)?;
            TableImportOperation::Create
        };
        let (kind, detail) = match &operation {
            TableImportOperation::Create => (BlueprintActionKind::Create, "table is missing"),
            TableImportOperation::Reuse {
                validations,
                scripts,
                ..
            } if !validations.is_empty() || !scripts.is_empty() => (
                BlueprintActionKind::Reuse,
                "table definition matches; missing scripts and validations will be imported",
            ),
            TableImportOperation::Reuse { .. } if kept => (
                BlueprintActionKind::Reuse,
                "existing table kept; the blueprint's version of it is not imported",
            ),
            TableImportOperation::Reuse { .. } => {
                (BlueprintActionKind::Reuse, "declaration is identical")
            }
            TableImportOperation::Conflict { detail, .. } => {
                (BlueprintActionKind::Conflict, detail.as_str())
            }
        };
        let mut table_action = action(
            kind,
            if table.global {
                format!("global/{}", table.name)
            } else {
                format!("profile/{target}/{}", table.name)
            },
            detail,
        );
        if let TableImportOperation::Conflict { differences, .. } = &operation {
            table_action.differences = differences.clone();
        }
        actions.push(table_action);
        table_operations.push(operation);
        kept_tables.push(kept);
    }

    let created_tables = blueprint
        .tables
        .iter()
        .zip(&table_operations)
        .filter_map(|(table, operation)| {
            matches!(operation, TableImportOperation::Create).then_some(table)
        })
        .collect::<Vec<_>>();
    let accounting_currency = prospective
        .plan_accounting_currency(tx, target_schema_id, &blueprint.profile.settings)
        .await?;
    for table in &created_tables {
        validate_conversions(
            table,
            Some(accounting_currency.map(|currency| currency.iso_alpha_code)),
        )?;
    }
    let modules = prospective
        .plan_profile_blueprint(
            tx,
            &crate::capabilities::BlueprintPlanContext {
                target_schema_id,
                target_profile_name: target,
                tables: &blueprint.tables,
                created_tables: &created_tables,
                accounting_currency,
            },
            &blueprint.profile.settings,
        )
        .await?;
    actions.extend(modules.iter().flat_map(ModuleImportPlan::actions));
    let installed = match target_schema_id {
        Some(id) => {
            crate::catalog::module_tables::processing::export_customizations(tx, id).await?
        }
        None => Vec::new(),
    };
    let module_tables = blueprint
        .module_tables
        .iter()
        .map(|expected| {
            let resource = format!(
                "profile/{target}/module-table/{}/{}",
                expected.module, expected.table
            );
            match installed
                .iter()
                .find(|table| table.module == expected.module && table.table == expected.table)
            {
                Some(actual) if actual == expected => BlueprintStep::Reuse {
                    resource,
                    detail: "module table customization is identical".into(),
                },
                Some(_) => BlueprintStep::Conflict {
                    resource,
                    detail: "module table is customized differently".into(),
                },
                None => BlueprintStep::Execute(ModuleTableOperation {
                    customization: expected.clone(),
                }),
            }
        })
        .collect::<Vec<_>>();
    actions.extend(module_tables.iter().map(BlueprintStep::action));
    actions.extend(crate::reporting::blueprint::plan(tx, target, &blueprint.reports).await?);
    let can_import = actions
        .iter()
        .all(|item| item.action != BlueprintActionKind::Conflict);
    let action_hash = plan_hash(blueprint, target, &actions)?;
    let operations = serde_json::to_vec(&(
        action_hash,
        &table_operations,
        &enable_modules,
        &modules,
        &module_tables,
    ))
    .map_err(crate::error::internal)?;
    let hash = sha256_hex(&operations);
    Ok(Plan {
        tables: table_operations,
        kept_tables,
        enable_modules,
        modules,
        module_tables,
        actions,
        can_import,
        hash,
    })
}

/// Runs the creation request through the same preparation the builder's
/// request goes through, so a declaration this server cannot build shows up
/// in preflight. A link to the table itself is made once it exists, and a
/// linked value whose source lies outside the blueprint has no type yet, so
/// the rehearsal leaves both out.
fn rehearse_creation(
    tables: &[TableDeclaration],
    table: &TableDeclaration,
    target: &str,
    modules: &CapabilityRegistry,
) -> Result<(), Status> {
    let own_name = canonical_table_name(&table.name);
    let columns = table
        .columns
        .iter()
        .filter(|column| {
            column
                .field_type
                .as_ref()
                .and_then(FieldType::link_target)
                .is_none_or(|target| canonical_table_name(target) != own_name)
        })
        .cloned()
        .collect::<Vec<_>>();
    let linked = |column: &ColumnDeclaration| linked_source(tables, table, &column.name);
    let (made, untyped) = creation_columns(&columns, &linked)?;
    let aliases = creation_aliases(table, &made, !untyped.is_empty(), modules)?;
    let kept = made
        .iter()
        .map(|column| canonical_alias(&column.name))
        .collect::<HashSet<_>>();
    // What is not a declared column is a generated one, and stays.
    let made_name = |name: &String| {
        let name = canonical_alias(name);
        kept.contains(&name)
            || table
                .columns
                .iter()
                .all(|column| canonical_alias(&column.name) != name)
    };
    let mut request = models::TableDefinitionRequest::try_from(PostTableDefinitionRequest {
        columns: Vec::new(),
        ..table.to_request(target)
    })?;
    request.columns = made;
    request.generated_aliases = aliases;
    request.indexes.retain(made_name);
    request.row_display_columns.retain(made_name);
    crate::capabilities::registry().validate_public_definition(&request)?;
    crate::table_definition::operations::post_table_definition::prepare_table_definition(
        request, modules,
    )?;
    Ok(())
}

/// A declaration with the currencies it leaves to creation filled in as the
/// existing table resolved them. Creation stores the profile's currency as an
/// omitted table default, and gives that default to every column declared
/// without one, so an omitted currency matches the resolved one.
fn with_resolved_currencies(
    expected: &TableDeclaration,
    actual: &TableDeclaration,
) -> TableDeclaration {
    let normalized = |currency: &Option<String>| {
        currency.as_ref().map(|code| {
            crate::column_types::money::normalize_currency_code(code).unwrap_or(code.clone())
        })
    };
    let mut resolved = expected.clone();
    resolved.default_currency = normalized(&expected.default_currency)
        .or_else(|| normalized(&actual.default_currency));
    for column in &mut resolved.columns {
        column.currency = normalized(&column.currency);
        if column.currency.is_some() {
            continue;
        }
        let name = canonical_alias(&column.name);
        let filled = actual
            .columns
            .iter()
            .find(|existing| canonical_alias(&existing.name) == name)
            .and_then(|existing| normalized(&existing.currency))
            .filter(|currency| resolved.default_currency.as_ref() == Some(currency));
        column.currency = filled;
    }
    resolved
}

/// The validations and scripts an existing table lacks, when everything else
/// about it is what the blueprint declares. A table the blueprint creates may
/// gain validations and scripts; one it only depends on must match exactly.
fn reuse_completion(
    expected: &TableDeclaration,
    actual: &TableDeclaration,
) -> Option<(Vec<ValidationDeclaration>, Vec<ScriptDeclaration>)> {
    let mut completed = actual.clone();
    completed.create = expected.create;
    completed.expanded = expected.expanded.clone();
    if expected.global || !expected.create {
        return (completed == *expected).then(Default::default);
    }
    if actual
        .scripts
        .iter()
        .any(|script| !expected.scripts.contains(script))
        || actual
            .validations
            .iter()
            .any(|validation| !expected.validations.contains(validation))
    {
        return None;
    }
    completed.scripts = expected.scripts.clone();
    completed.validations = expected.validations.clone();
    (completed == *expected).then(|| {
        (
            expected
                .validations
                .iter()
                .filter(|item| !actual.validations.contains(item))
                .cloned()
                .collect(),
            expected
                .scripts
                .iter()
                .filter(|item| !actual.scripts.contains(item))
                .cloned()
                .collect(),
        )
    })
}

fn plan_hash(
    blueprint: &Blueprint,
    target: &str,
    actions: &[ActionRecord],
) -> Result<String, Status> {
    let action_json = serde_json::to_vec(actions).map_err(|error| {
        crate::error::internal(format!("Failed to serialize import plan: {error}"))
    })?;
    let canonical_blueprint = serde_json::to_vec(blueprint).map_err(|error| {
        crate::error::internal(format!("Failed to canonicalize blueprint: {error}"))
    })?;
    let mut hash_input =
        Vec::with_capacity(canonical_blueprint.len() + target.len() + action_json.len());
    hash_input.extend_from_slice(&canonical_blueprint);
    hash_input.extend_from_slice(target.as_bytes());
    hash_input.extend_from_slice(&action_json);
    Ok(sha256_hex(&hash_input))
}

async fn lock_import_resources(
    tx: &mut Transaction<'_, Postgres>,
    blueprint: &Blueprint,
) -> Result<(), Status> {
    let mut table_names = blueprint
        .tables
        .iter()
        .map(|table| canonical_table_name(&table.name))
        .collect::<Vec<_>>();
    table_names.sort();
    table_names.dedup();
    for table_name in table_names {
        sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
            .bind(crate::table_definition::operations::post_table_definition::TABLE_SCOPE_LOCK_NAMESPACE)
            .bind(table_name)
            .execute(&mut **tx)
            .await
            .map_err(internal("Failed to lock imported table name"))?;
    }
    Ok(())
}

async fn lock_existing_destination_profile(
    tx: &mut Transaction<'_, Postgres>,
    target: &str,
) -> Result<(), Status> {
    sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1 FOR UPDATE")
        .bind(target)
        .fetch_optional(&mut **tx)
        .await
        .map_err(internal("Failed to lock destination profile"))?;
    Ok(())
}

/// How an existing table differs from the blueprint's, column by column,
/// for the client to show.
fn table_differences(
    expected: &TableDeclaration,
    actual: &TableDeclaration,
) -> BlueprintTableDifferences {
    let position = |table: &TableDeclaration, name: &str| {
        table
            .columns
            .iter()
            .position(|column| canonical_alias(&column.name) == canonical_alias(name))
    };
    let options = |table: &TableDeclaration, name: &str| {
        table
            .option_aliases
            .iter()
            .find(|(column, _)| canonical_alias(column) == canonical_alias(name))
            .map(|(_, aliases)| aliases.clone())
            .unwrap_or_default()
    };
    let other_settings = |column: &ColumnDeclaration| ColumnDeclaration {
        name: String::new(),
        field_type: None,
        ..column.clone()
    };
    let render = |field_type: &Option<FieldType>| {
        field_type
            .as_ref()
            .map(ToString::to_string)
            .unwrap_or_default()
    };
    let mut differences = BlueprintTableDifferences::default();
    let common = expected
        .columns
        .iter()
        .filter(|column| position(actual, &column.name).is_some())
        .map(|column| canonical_alias(&column.name))
        .collect::<Vec<_>>();
    let stored_order = actual
        .columns
        .iter()
        .map(|column| canonical_alias(&column.name))
        .filter(|name| common.contains(name))
        .collect::<Vec<_>>();
    differences.column_order_differs = common != stored_order;
    for column in &expected.columns {
        let Some(stored) = position(actual, &column.name).map(|index| &actual.columns[index])
        else {
            differences.only_in_blueprint.push(column.name.clone());
            continue;
        };
        let type_differs = column.field_type != stored.field_type;
        let options_differ = options(expected, &column.name) != options(actual, &column.name);
        let other_settings_differ = other_settings(column) != other_settings(stored);
        if type_differs || options_differ || other_settings_differ {
            differences.changed_columns.push(BlueprintColumnDifference {
                column: column.name.clone(),
                blueprint_type: type_differs.then(|| render(&column.field_type)),
                stored_type: type_differs.then(|| render(&stored.field_type)),
                options_differ,
                other_settings_differ,
            });
        }
    }
    for column in &actual.columns {
        if position(expected, &column.name).is_none() {
            differences.only_stored.push(column.name.clone());
        }
    }
    for (differs, part) in [
        (expected.validations != actual.validations, BlueprintTablePart::Validations),
        (expected.scripts != actual.scripts, BlueprintTablePart::Scripts),
        (expected.indexes != actual.indexes, BlueprintTablePart::Indexes),
        (
            expected.root_table != actual.root_table
                || expected.row_display_columns != actual.row_display_columns
                || expected.default_currency != actual.default_currency
                || expected.hidden_from_forms != actual.hidden_from_forms
                || expected.generated_aliases != actual.generated_aliases,
            BlueprintTablePart::Presentation,
        ),
    ] {
        if differs {
            differences.other_parts.push(part as i32);
        }
    }
    differences
}

fn declaration_difference(expected: &TableDeclaration, actual: &TableDeclaration) -> String {
    let category = if expected.columns != actual.columns
        || expected.generated_aliases != actual.generated_aliases
    {
        "column definitions differ"
    } else if expected.option_aliases != actual.option_aliases
        || expected.hidden_from_forms != actual.hidden_from_forms
    {
        "column presentation or option aliases differ"
    } else if expected.validations != actual.validations {
        "field validations differ"
    } else if expected.scripts != actual.scripts {
        "Steel scripts differ"
    } else if expected.indexes != actual.indexes {
        "indexes differ"
    } else if expected.root_table != actual.root_table
        || expected.row_display_columns != actual.row_display_columns
        || expected.default_currency != actual.default_currency
    {
        "table family or presentation differs"
    } else {
        "table scope or another structural property differs"
    };
    let expected = serde_json::to_value(expected).expect("table declaration is serializable");
    let actual = serde_json::to_value(actual).expect("table declaration is serializable");
    let mut differences = Vec::new();
    collect_declaration_differences("", Some(&expected), Some(&actual), &mut differences);
    format!("{category}: {}", differences.join("; "))
}

fn collect_declaration_differences(
    path: &str,
    expected: Option<&Value>,
    actual: Option<&Value>,
    differences: &mut Vec<String>,
) {
    const LIMIT: usize = 12;
    if expected == actual || differences.len() > LIMIT {
        return;
    }
    match (expected, actual) {
        (Some(Value::Object(left)), Some(Value::Object(right))) => {
            let keys = left.keys().chain(right.keys()).collect::<BTreeSet<_>>();
            for key in keys {
                let child = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                collect_declaration_differences(
                    &child,
                    left.get(key),
                    right.get(key),
                    differences,
                );
            }
        }
        (Some(Value::Array(left)), Some(Value::Array(right))) => {
            for index in 0..left.len().max(right.len()) {
                let identity = left
                    .get(index)
                    .or_else(|| right.get(index))
                    .and_then(|item| {
                        item.get("name")
                            .or_else(|| item.get("column"))
                            .or_else(|| item.get("canonical_value"))
                    })
                    .map(|name| format!(", {name}"))
                    .unwrap_or_default();
                collect_declaration_differences(
                    &format!("{path}[{index}{identity}]"),
                    left.get(index),
                    right.get(index),
                    differences,
                );
                if differences.len() > LIMIT {
                    break;
                }
            }
        }
        _ => {
            if differences.len() == LIMIT {
                differences.push("additional differences omitted".to_string());
                return;
            }
            let render = |value: Option<&Value>| {
                let text = value
                    .map(Value::to_string)
                    .unwrap_or_else(|| "<missing>".to_string());
                if text.chars().count() > 240 {
                    format!(
                        "{}… (truncated)",
                        text.chars().take(240).collect::<String>()
                    )
                } else {
                    text
                }
            };
            differences.push(crate::i18n::text_args(
                "server-detail-f660ca008261",
                &[
                    ("v0", format!("{}", path)),
                    ("v1", format!("{}", render(expected))),
                    ("v2", format!("{}", render(actual))),
                ],
            ));
        }
    }
}

async fn find_global_table(
    tx: &mut Transaction<'_, Postgres>,
    name: &str,
) -> Result<Option<i64>, Status> {
    sqlx::query_scalar(
        "SELECT id FROM table_definitions WHERE canonical_table_name = $1 AND is_global = TRUE AND deleted = FALSE",
    ).bind(canonical_table_name(name)).fetch_optional(&mut **tx).await
        .map_err(internal("Failed to inspect destination global table"))
}

async fn find_local_table(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    name: &str,
) -> Result<Option<i64>, Status> {
    sqlx::query_scalar(
        "SELECT id FROM table_definitions WHERE schema_id = $1 AND canonical_table_name = $2 AND is_global = FALSE AND deleted = FALSE",
    ).bind(schema_id).bind(canonical_table_name(name)).fetch_optional(&mut **tx).await
        .map_err(internal("Failed to inspect destination profile table"))
}

fn action(
    action: BlueprintActionKind,
    resource: impl Into<String>,
    detail: impl Into<String>,
) -> ActionRecord {
    ActionRecord {
        action,
        resource: resource.into(),
        detail: detail.into(),
        differences: None,
    }
}

fn plan_response(plan: Plan) -> PlanProfileBlueprintImportResponse {
    PlanProfileBlueprintImportResponse {
        can_import: plan.can_import,
        plan_sha256: plan.hash,
        actions: plan
            .actions
            .into_iter()
            .map(|item| ProfileBlueprintImportAction {
                action: item.action.as_str().to_owned(),
                resource: item.resource,
                detail: item.detail,
                differences: item.differences,
            })
            .collect(),
    }
}

async fn apply_blueprint(
    tx: &mut Transaction<'_, Postgres>,
    target: &str,
    blueprint: &Blueprint,
    plan: &Plan,
    actor: uuid::Uuid,
) -> Result<ApplyStats, Status> {
    let (target_schema_id, target_is_new) =
        ensure_destination_profile(tx, target, &blueprint.profile).await?;
    for operation in &plan.enable_modules {
        operation.execute(tx, target).await?;
    }
    let initial = crate::capabilities::registry()
        .execute_profile_blueprint(
            tx,
            crate::capabilities::BlueprintImportPhase::BeforeTables,
            &crate::capabilities::BlueprintImportContext {
                target_schema_id,
                target_profile_name: target,
                actor,
                tables: &blueprint.tables,
                table_ids: &HashMap::new(),
            },
            &plan.modules,
        )
        .await?;
    let mut ids = initial.table_ids;
    crate::capabilities::runtime::configuration::activate_profile(tx, target_schema_id, target)
        .await?;
    let enabled = plan
        .enable_modules
        .iter()
        .map(|operation| operation.module.as_str())
        .collect::<Vec<_>>();
    crate::capabilities::runtime::configuration::enable_modules(
        tx,
        target_schema_id,
        target,
        &enabled,
    )
    .await?;

    let module_tables = sqlx::query_as::<_, (String, i64)>(
        "SELECT definition.table_name, definition.id FROM table_definitions definition
         JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
         WHERE definition.schema_id = $1 AND definition.deleted = FALSE",
    )
    .bind(target_schema_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    ids.extend(
        module_tables
            .into_iter()
            .map(|(name, id)| ((false, canonical_table_name(&name)), id)),
    );
    // Global tables may link to global module tables such as company_directory.
    let global_module_tables = sqlx::query_as::<_, (String, i64)>(
        "SELECT definition.table_name, definition.id FROM table_definitions definition
         JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
         WHERE definition.is_global = TRUE AND definition.deleted = FALSE",
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    ids.extend(
        global_module_tables
            .into_iter()
            .map(|(name, id)| ((true, canonical_table_name(&name)), id)),
    );

    let copies_quantity_ledger = blueprint.tables.iter().any(|table| {
        !table.global
            && table.create
            && table.columns.iter().any(|column| column.quantity_ledger)
    });
    if target_is_new || copies_quantity_ledger {
        provision_quantity_ledger_system_table(tx, target_schema_id, target).await?;
    }
    for operation in &plan.module_tables {
        operation
            .execute(
                tx,
                crate::capabilities::BlueprintImportPhase::BeforeTables,
                &crate::capabilities::BlueprintImportContext {
                    target_schema_id,
                    target_profile_name: target,
                    actor,
                    tables: &blueprint.tables,
                    table_ids: &ids,
                },
            )
            .await?;
    }

    let mut globals_created = 0;
    let mut globals_reused = 0;
    let mut tables_created = 0;
    let mut created = Vec::new();
    for (table, operation) in blueprint.tables.iter().zip(&plan.tables) {
        match operation {
            TableImportOperation::Create => {
                created.push(table);
                if table.global {
                    globals_created += 1;
                } else {
                    tables_created += 1;
                }
            }
            TableImportOperation::Reuse { id, .. } => {
                if table.global {
                    globals_reused += 1;
                }
                ids.insert((table.global, canonical_table_name(&table.name)), *id);
            }
            TableImportOperation::Conflict { .. } => {
                return Err(Status::failed_precondition(crate::i18n::text(
                    "server-extra-08960aa58ac6",
                )));
            }
        }
    }
    create_tables(
        tx,
        target,
        target_schema_id,
        &blueprint.tables,
        &created,
        &mut ids,
    )
    .await?;
    crate::capabilities::registry()
        .execute_profile_blueprint(
            tx,
            crate::capabilities::BlueprintImportPhase::TablesCreated,
            &crate::capabilities::BlueprintImportContext {
                target_schema_id,
                target_profile_name: target,
                actor,
                tables: &blueprint.tables,
                table_ids: &ids,
            },
            &plan.modules,
        )
        .await?;

    for table in &created {
        let id = table_id(&ids, table.global, &table.name)?;
        if let Some(root) = &table.root_table {
            let root_id = table_id(&ids, table.global, root)?;
            sqlx::query("UPDATE table_definitions SET root_table_definition_id = $2 WHERE id = $1")
                .bind(id)
                .bind(root_id)
                .execute(&mut **tx)
                .await
                .map_err(internal("Failed to restore table family"))?;
        }
        restore_declared_settings(tx, target, id, table).await?;
    }

    let completed = crate::capabilities::registry()
        .execute_profile_blueprint(
            tx,
            crate::capabilities::BlueprintImportPhase::AfterTables,
            &crate::capabilities::BlueprintImportContext {
                target_schema_id,
                target_profile_name: target,
                actor,
                tables: &blueprint.tables,
                table_ids: &ids,
            },
            &plan.modules,
        )
        .await?;

    for table in &created {
        let id = table_id(&ids, table.global, &table.name)?;
        store_scripts(tx, id, &table.scripts).await?;
    }

    for operation in &plan.tables {
        if let TableImportOperation::Reuse {
            id,
            validations,
            scripts,
        } = operation
        {
            for validation in validations {
                let physical = physical_column(tx, *id, &validation.column).await?.1;
                crate::catalog::module_tables::processing::restore_validation_changes(
                    tx, *id, &physical, validation,
                )
                .await?;
            }
            store_scripts(tx, *id, scripts).await?;
        }
    }

    for operation in &plan.module_tables {
        if let BlueprintStep::Execute(operation) = operation {
            crate::catalog::module_tables::processing::store_customization_scripts(
                tx,
                target_schema_id,
                &operation.customization,
            )
            .await?;
        }
    }

    let after_scripts = crate::capabilities::registry()
        .execute_profile_blueprint(
            tx,
            crate::capabilities::BlueprintImportPhase::AfterScripts,
            &crate::capabilities::BlueprintImportContext {
                target_schema_id,
                target_profile_name: target,
                actor,
                tables: &blueprint.tables,
                table_ids: &ids,
            },
            &plan.modules,
        )
        .await?;
    crate::reporting::blueprint::import(tx, target_schema_id, target, &blueprint.reports, actor)
        .await?;
    Ok(ApplyStats {
        tables_created,
        globals_created,
        globals_reused,
        templates_created: completed.templates_created + after_scripts.templates_created,
        templates_reused: completed.templates_reused + after_scripts.templates_reused,
    })
}

/// Reads every table the import made or completed back as a declaration and
/// checks it is the one the blueprint declares. A kept table is the
/// destination's own and is left out.
async fn verify_applied_tables(
    tx: &mut Transaction<'_, Postgres>,
    target: &str,
    blueprint: &Blueprint,
    plan: &Plan,
) -> Result<(), Status> {
    let target_schema_id = get_schema_id(tx, target)
        .await?
        .ok_or_else(|| crate::error::internal("Imported destination profile is missing"))?;
    let customizations =
        crate::catalog::module_tables::processing::export_customizations(tx, target_schema_id)
            .await?;
    for expected in &blueprint.module_tables {
        if !customizations.contains(expected) {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-extra-0682bbfa9713",
                &[("v0", format!("{}", expected.table))],
            ));
        }
    }
    for (expected, kept) in blueprint.tables.iter().zip(&plan.kept_tables) {
        if *kept {
            continue;
        }
        let actual_id = if expected.global {
            find_global_table(tx, &expected.name).await?
        } else {
            find_local_table(tx, target_schema_id, &expected.name).await?
        }
        .ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-extra-7e9de8600512",
                &[("v0", format!("{}", expected.name))],
            )
        })?;
        crate::column_types::row_currency::validate_table(&mut **tx, actual_id).await?;
        let actual = declare_table(tx, actual_id, false).await?;
        let mut expected = with_resolved_currencies(expected, &actual);
        expected.create = false;
        expected.expanded = Vec::new();
        if actual != expected {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-extra-473af730449a",
                &[
                    ("v0", format!("{}", expected.name)),
                    ("v1", declaration_difference(&expected, &actual)),
                ],
            ));
        }
    }
    Ok(())
}

type TableKey = (bool, String);

fn table_key(table: &TableDeclaration) -> TableKey {
    (table.global, canonical_table_name(&table.name))
}

/// Whether a link from `table` to `target` can be made: the table it reaches
/// is none of those still `missing`.
fn link_ready(
    tables: &[TableDeclaration],
    table: &TableDeclaration,
    target: &str,
    missing: &HashSet<TableKey>,
) -> bool {
    find_declaration(tables, table.global, target)
        .is_none_or(|linked| !missing.contains(&table_key(linked)))
}

/// Whether `column` can be created now. A link needs its table to exist; a
/// linked value needs that table complete, since its source may be a column
/// added late.
fn column_ready(
    tables: &[TableDeclaration],
    table: &TableDeclaration,
    column: &ColumnDeclaration,
    waiting: &HashSet<TableKey>,
    incomplete: &HashSet<TableKey>,
) -> bool {
    match &column.linked_value {
        Some(linked) => linked_value_target(tables, table, linked)
            .is_some_and(|target| link_ready(tables, table, &target, incomplete)),
        None => column
            .field_type
            .as_ref()
            .and_then(FieldType::link_target)
            .is_none_or(|target| link_ready(tables, table, target, waiting)),
    }
}

/// Creates the blueprint's new tables through the builder's own creation
/// path, each after the tables it links to and those its modules need first.
/// Tables linking to each other are created with the columns that can be made
/// so far and completed once every table exists.
async fn create_tables(
    tx: &mut Transaction<'_, Postgres>,
    target: &str,
    target_schema_id: i64,
    tables: &[TableDeclaration],
    created: &[&TableDeclaration],
    ids: &mut crate::capabilities::BlueprintTableIds,
) -> Result<(), Status> {
    let registry = crate::capabilities::registry();
    let mut pending = created.to_vec();
    let mut partial: Vec<(&TableDeclaration, Vec<ColumnDeclaration>)> = Vec::new();
    while !pending.is_empty() {
        let waiting = pending.iter().map(|table| table_key(table)).collect::<HashSet<_>>();
        let incomplete = waiting
            .iter()
            .cloned()
            .chain(partial.iter().map(|(table, _)| table_key(table)))
            .collect::<HashSet<_>>();
        let unblocked = |table: &TableDeclaration| {
            pending.iter().all(|earlier| {
                std::ptr::eq(*earlier, table) || !registry.blueprint_creates_before(earlier, table)
            })
        };
        if let Some(index) = pending.iter().position(|table| {
            unblocked(table)
                && table
                    .columns
                    .iter()
                    .all(|column| column_ready(tables, table, column, &waiting, &incomplete))
        }) {
            let table = pending.remove(index);
            create_table(tx, target, target_schema_id, table, &table.columns, ids).await?;
            continue;
        }
        let index = pending
            .iter()
            .position(|table| unblocked(table))
            .unwrap_or(0);
        let table = pending.remove(index);
        let ready = |column: &ColumnDeclaration| {
            column_ready(tables, table, column, &waiting, &incomplete)
        };
        let mut prefix = table
            .columns
            .iter()
            .filter(|column| column.linked_value.is_none())
            .take_while(|column| ready(column))
            .cloned()
            .collect::<Vec<_>>();
        if prefix.is_empty() {
            prefix = table
                .columns
                .iter()
                .filter(|column| column.linked_value.is_none() && ready(column))
                .cloned()
                .collect();
        }
        let links = prefix
            .iter()
            .map(|column| canonical_alias(&column.name))
            .collect::<HashSet<_>>();
        prefix.extend(
            table
                .columns
                .iter()
                .filter(|column| {
                    column.linked_value.as_ref().is_some_and(|linked| {
                        links.contains(&canonical_alias(&linked.link_column))
                    }) && ready(column)
                })
                .cloned(),
        );
        let deferred = table
            .columns
            .iter()
            .filter(|column| !prefix.contains(column))
            .cloned()
            .collect::<Vec<_>>();
        create_table(tx, target, target_schema_id, table, &prefix, ids).await?;
        partial.push((table, deferred));
    }
    for (table, deferred) in &partial {
        let columns = deferred
            .iter()
            .filter(|column| column.linked_value.is_none())
            .cloned()
            .collect::<Vec<_>>();
        if !columns.is_empty() {
            add_columns(tx, target, table, &columns).await?;
        }
    }
    // A linked value can read another one still waiting, so each is added
    // once the column it reads exists.
    let mut waiting = partial
        .iter()
        .map(|(table, deferred)| {
            let linked = deferred
                .iter()
                .filter(|column| column.linked_value.is_some())
                .cloned()
                .collect::<Vec<_>>();
            (*table, linked)
        })
        .filter(|(_, linked)| !linked.is_empty())
        .collect::<Vec<_>>();
    let mut missing = HashSet::new();
    for (table, linked) in &waiting {
        let modules = crate::capabilities::runtime::configuration::selection_for_creation_on(
            &mut **tx,
            scope_name(table, target),
        )
        .await?;
        for column in linked {
            let made = PartialColumns::of(table, std::slice::from_ref(column), &modules)?.names;
            missing.extend(made.into_iter().map(|name| (table_key(table), name)));
        }
    }
    while !waiting.is_empty() {
        let mut added_any = false;
        for (table, linked) in &mut waiting {
            let ready = linked
                .extract_if(.., |column| !reads_missing(tables, table, column, &missing))
                .collect::<Vec<_>>();
            if ready.is_empty() {
                continue;
            }
            added_any = true;
            for name in add_columns(tx, target, table, &ready).await? {
                missing.remove(&(table_key(table), name));
            }
        }
        waiting.retain(|(_, linked)| !linked.is_empty());
        if !added_any {
            // Linked values reading each other in a ring; creation says so.
            for (table, linked) in &waiting {
                add_columns(tx, target, table, linked).await?;
            }
            break;
        }
    }
    for (table, _) in &partial {
        if table.row_display_columns.is_empty() {
            continue;
        }
        let id = table_id(ids, table.global, &table.name)?;
        let mut physical = Vec::with_capacity(table.row_display_columns.len());
        for name in &table.row_display_columns {
            physical.push(physical_column(tx, id, name).await?.1);
        }
        crate::table_definition::operations::set_row_display_columns::store_row_display_columns(
            tx, id, physical, false,
        )
        .await?;
    }
    for table in created.iter().filter(|table| !table.indexes.is_empty()) {
        let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
            &mut **tx,
            scope_name(table, target),
            &table.name,
        )
        .await?;
        crate::table_definition::operations::set_table_indexes::store_table_indexes(
            tx,
            &resolved,
            table.indexes.clone(),
        )
        .await?;
    }
    Ok(())
}

/// Whether a linked value reads a column in `missing`, which is still to be
/// added, or reads through one.
fn reads_missing(
    tables: &[TableDeclaration],
    table: &TableDeclaration,
    column: &ColumnDeclaration,
    missing: &HashSet<(TableKey, String)>,
) -> bool {
    let Some(linked) = &column.linked_value else {
        return false;
    };
    missing.contains(&(table_key(table), canonical_alias(&linked.link_column)))
        || linked_value_target(tables, table, linked)
            .and_then(|target| find_declaration(tables, table.global, &target))
            .is_some_and(|source| {
                missing.contains(&(table_key(source), canonical_alias(&linked.source_column)))
            })
}

/// Adds columns a table was created without, returning the canonical names
/// of every column that made.
async fn add_columns(
    tx: &mut Transaction<'_, Postgres>,
    target: &str,
    table: &TableDeclaration,
    columns: &[ColumnDeclaration],
) -> Result<HashSet<String>, Status> {
    let scope = scope_name(table, target);
    let modules =
        crate::capabilities::runtime::configuration::selection_for_creation_on(&mut **tx, scope)
            .await?;
    let added = PartialColumns::of(table, columns, &modules)?;
    crate::table_definition::operations::link_column_projection::execute_add_table_columns_with_projections(
        tx,
        AddTableColumnsRequest {
            profile_name: scope.to_owned(),
            table_name: table.name.clone(),
            columns: columns.iter().map(ColumnDeclaration::to_definition).collect(),
            indexes: Vec::new(),
            generated_aliases: added.aliases,
        },
    )
    .await?;
    Ok(added.names)
}

fn scope_name<'a>(table: &TableDeclaration, target: &'a str) -> &'a str {
    if table.global {
        GLOBAL_SCHEMA_NAME
    } else {
        target
    }
}

/// The part of a declaration made in one step when a cycle splits it: the
/// generated-column aliases its columns claim and the names they produce.
struct PartialColumns {
    aliases: Vec<common::proto::komp_ac::table_definition::GeneratedColumnAlias>,
    names: HashSet<String>,
}

impl PartialColumns {
    fn of(
        table: &TableDeclaration,
        columns: &[ColumnDeclaration],
        modules: &CapabilityRegistry,
    ) -> Result<Self, Status> {
        let request = table.to_request("");
        // Linked values are made as parsing typed them.
        let (declared, _) = creation_columns(columns, &|column| {
            let expanded = table.column(&column.name)?;
            Some(LinkedSource {
                field_type: expanded.field_type.clone()?,
                currency: expanded.currency.clone(),
                row_money: expanded.row_money,
            })
        })?;
        let declared_names = declared
            .iter()
            .map(|column| canonical_alias(&column.name))
            .collect::<HashSet<_>>();
        // A column that generates others claims their aliases. When the
        // defaults collide, the expansion cannot tell, and every alias goes
        // along for creation to judge.
        let aliases = match models::expand_generated_columns_with_modules(
            declared.clone(),
            &Default::default(),
            modules,
        ) {
            Ok(expanded) => {
                let generated = expanded
                    .iter()
                    .map(|column| canonical_alias(&column.definition.name))
                    .filter(|name| !declared_names.contains(name))
                    .collect::<HashSet<_>>();
                request
                    .generated_aliases
                    .into_iter()
                    .filter(|alias| generated.contains(&canonical_alias(&alias.generated_name)))
                    .collect()
            }
            Err(_) => request.generated_aliases,
        };
        let mut names = models::GeneratedAliases::new(&aliases)
            .and_then(|parsed| {
                models::expand_generated_columns_with_modules(
                    declared, &parsed, modules,
                )
            })
            .map(|expanded| {
                expanded
                    .into_iter()
                    .map(|column| canonical_alias(&column.definition.name))
                    .collect::<HashSet<_>>()
            })
            .unwrap_or(declared_names);
        names.extend(columns.iter().map(|column| canonical_alias(&column.name)));
        Ok(Self { aliases, names })
    }

    /// The entries of a list of column names that name these columns.
    fn retain_named(&self, list: &[String]) -> Vec<String> {
        list.iter()
            .filter(|name| self.names.contains(&canonical_alias(name)))
            .cloned()
            .collect()
    }
}

async fn create_table(
    tx: &mut Transaction<'_, Postgres>,
    target: &str,
    target_schema_id: i64,
    table: &TableDeclaration,
    columns: &[ColumnDeclaration],
    ids: &mut crate::capabilities::BlueprintTableIds,
) -> Result<(), Status> {
    let mut request: PostTableDefinitionRequest = table.to_request(target);
    // A table split around a cycle cannot index the columns it lacks, so
    // indexes are set once every column exists.
    request.indexes = Vec::new();
    if columns.len() < table.columns.len() {
        let modules = crate::capabilities::runtime::configuration::selection_for_creation_on(
            &mut **tx,
            scope_name(table, target),
        )
        .await?;
        let part = PartialColumns::of(table, columns, &modules)?;
        request.columns = columns.iter().map(ColumnDeclaration::to_definition).collect();
        request.row_display_columns = part.retain_named(&table.row_display_columns);
        request.generated_aliases = part.aliases;
    }
    crate::table_definition::operations::link_column_projection::execute_post_table_definition_with_projections(
        tx, request,
    )
    .await?;
    let id = if table.global {
        find_global_table(tx, &table.name).await?
    } else {
        find_local_table(tx, target_schema_id, &table.name).await?
    }
    .ok_or_else(|| crate::error::internal(format!("Created table '{}' is missing", table.name)))?;
    ids.insert(table_key(table), id);
    Ok(())
}

/// A column of a table by its display name: its id and physical name.
async fn physical_column(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    name: &str,
) -> Result<(i64, String), Status> {
    let name = canonical_alias(name);
    sqlx::query_as::<_, (i64, String, String)>(
        "SELECT id, physical_name, display_name FROM table_definition_columns WHERE table_definition_id = $1",
    )
    .bind(table_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal("Failed to load imported columns"))?
    .into_iter()
    .find(|(_, _, display_name)| canonical_alias(display_name) == name)
    .map(|(id, physical, _)| (id, physical))
    .ok_or_else(|| {
        crate::error::internal(format!(
            "Imported table {table_id} has no column '{name}'"
        ))
    })
}

/// Lays what the superadmin changed after creating a table over the table
/// this server just created from the same declaration.
async fn restore_declared_settings(
    tx: &mut Transaction<'_, Postgres>,
    target: &str,
    table_id: i64,
    table: &TableDeclaration,
) -> Result<(), Status> {
    for name in &table.hidden_from_forms {
        let (column_id, _) = physical_column(tx, table_id, name).await?;
        let expected_row_version =
            sqlx::query_scalar::<_, i64>("SELECT row_revision FROM table_definitions WHERE id = $1")
                .bind(table_id)
                .fetch_one(&mut **tx)
                .await
                .map_err(internal("Failed to read table revision"))?;
        crate::table_definition::operations::set_column_form_visibility::execute_set_column_form_visibility(
            tx,
            SetColumnFormVisibilityRequest {
                profile_name: scope_name(table, target).to_owned(),
                table_name: table.name.clone(),
                column_id,
                expected_row_version,
                hidden_from_forms: true,
            },
        )
        .await?;
    }
    for (name, aliases) in &table.option_aliases {
        let (_, physical) = physical_column(tx, table_id, name).await?;
        crate::table_definition::operations::set_column_option_aliases::restore_option_aliases(
            tx, table_id, &physical, aliases,
        )
        .await?;
    }
    for validation in &table.validations {
        let (_, physical) = physical_column(tx, table_id, &validation.column).await?;
        crate::catalog::module_tables::processing::restore_validation_changes(
            tx, table_id, &physical, validation,
        )
        .await?;
    }
    Ok(())
}

/// Stores scripts written in a table's display names under the names the
/// columns have here.
async fn store_scripts(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    scripts: &[ScriptDeclaration],
) -> Result<(), Status> {
    if scripts.is_empty() {
        return Ok(());
    }
    let schema_id: i64 = sqlx::query_scalar("SELECT schema_id FROM table_definitions WHERE id = $1")
        .bind(table_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(internal("Failed to read table scope"))?;
    let naming = ScriptNaming::load(tx, schema_id, table_id).await?;
    for script in scripts {
        crate::table_script::operations::post::store_table_script(
            tx,
            crate::table_script::operations::post::ScriptDefinition {
                table_definition_id: table_id,
                target_column: naming.own_column_to_stored(&script.column)?,
                script: naming.to_stored(&script.script)?,
                description: script.description.clone(),
            },
            crate::table_script::operations::post::ScriptWritePolicy::RestoreMissing,
        )
        .await?;
    }
    Ok(())
}

async fn ensure_destination_profile(
    tx: &mut Transaction<'_, Postgres>,
    target: &str,
    source: &ProfileContract,
) -> Result<(i64, bool), Status> {
    if let Some(id) = get_schema_id(tx, target).await? {
        ensure_physical_schema(tx, target).await?;
        return Ok((id, false));
    }
    let id = sqlx::query(
        "INSERT INTO schemas (name, description, is_active)
        VALUES ($1, $2, $3)
        ON CONFLICT (name) DO NOTHING
        RETURNING id",
    )
    .bind(target)
    .bind(&source.description)
    .bind(source.is_active)
    .fetch_optional(&mut **tx)
    .await
    .map_err(internal("Failed to create destination profile metadata"))?
    .ok_or_else(|| Status::failed_precondition(crate::i18n::text("server-extra-b9fc838666cc")))?
    .get("id");
    ensure_physical_schema(tx, target).await?;
    Ok((id, true))
}

fn table_id(ids: &HashMap<(bool, String), i64>, global: bool, name: &str) -> Result<i64, Status> {
    ids.get(&(global, canonical_table_name(name)))
        .copied()
        .ok_or_else(|| {
            crate::error::internal(format!(
                "Blueprint reference to unresolved {} table '{}'",
                if global { "global" } else { "profile" },
                name
            ))
        })
}

fn internal(prefix: &'static str) -> impl FnOnce(sqlx::Error) -> Status {
    move |error| crate::error::internal(format!("{prefix}: {error}"))
}


#[cfg(test)]
mod tests {
    use super::*;
    use crate::capabilities::{ColumnContract, LinkContract, ValidationContract};
    use common::money::MoneyRounding;

    fn blueprint(tables: Vec<TableDeclaration>) -> Blueprint {
        Blueprint {
            module_tables: Vec::new(),
            reports: Vec::new(),
            format: FORMAT.into(), version: VERSION, source_profile: "dev".into(),
            profile: ProfileContract {
                description: None, is_active: true,
                settings: serde_json::from_value(serde_json::json!({
                    "accounting_currency": "EUR", "enabled_rate_sources": [], "foreign_currency_sources": [], "foreign_currency_defaults": [],
                })).unwrap(),
            },
            tables, modules: vec!["accounting".into(), "exchange_rates".into()],
        }
    }

    fn core_modules() -> CapabilityRegistry {
        crate::capabilities::registry().selected(&[]).unwrap()
    }

    fn declaration(value: serde_json::Value) -> TableDeclaration {
        let mut table: TableDeclaration = serde_json::from_value(value).unwrap();
        table.expanded = expand_declaration(&table, &core_modules(), &|_| None).unwrap();
        table
    }

    fn table(name: &str, create: bool) -> TableDeclaration {
        declaration(serde_json::json!({
            "name": name, "create": create, "columns": [{ "name": "Note", "field_type": "text" }],
        }))
    }

    fn parse(blueprint: &Blueprint) -> Result<Blueprint, Status> {
        parse_blueprint(&serde_json::to_string(blueprint).unwrap())
    }

    fn field_type(name: &str) -> FieldType {
        name.parse().unwrap()
    }

    fn catalog_column(ordinal: i32, display_name: &str, field_type: FieldType) -> ColumnContract {
        ColumnContract {
            ordinal,
            physical_name: ordinal.to_string(),
            display_name: display_name.into(),
            field_type,
            rounding: MoneyRounding::None,
            currency: None,
            row_currency: RowCurrency::None,
            generated_from_physical_column: None,
            generated_role: None,
            hidden_from_forms: false,
            invoice_template_managed: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            option_aliases: Vec::new(),
        }
    }

    fn catalog_table(name: &str, columns: Vec<ColumnContract>, required: &[&str]) -> TableContract {
        TableContract {
            name: name.into(),
            global: false,
            create: true,
            root_table: None,
            columns_json: serde_json::to_value(
                columns
                    .iter()
                    .map(|column| {
                        let mut stored =
                            models::ColumnDeclaration::new(&column.display_name, column.field_type.clone());
                        stored.required = required.contains(&column.display_name.as_str());
                        stored
                    })
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
            indexes_json: serde_json::json!([]),
            row_display_columns: Vec::new(),
            default_currency: None,
            columns,
            links: Vec::new(),
            projections: Vec::new(),
            conversions: Vec::new(),
            ledger_postings: Vec::new(),
            validations: Vec::new(),
            scripts: Vec::new(),
            settings: Default::default(),
        }
    }

    fn fold(contract: &TableContract, linked: HashMap<String, LinkedValueDeclaration>) -> TableDeclaration {
        fold_table(contract, &[], linked, &HashMap::new(), &core_modules()).unwrap()
    }

    fn linked_source_type(tables: &[TableDeclaration], table: &TableDeclaration, name: &str) -> Option<FieldType> {
        linked_source(tables, table, name).map(|source| source.field_type)
    }

    #[test]
    fn core_module_tables_do_not_require_optional_module_selection() {
        let mut original = blueprint(Vec::new());
        original.module_tables.push(ModuleTableCustomization {
            module: "core".into(),
            table: crate::ledgers::numeric::QUANTITY_LEDGER_TABLE_NAME.into(),
            columns: BTreeMap::new(),
            row_display_columns: None,
            validations: Vec::new(),
            scripts: Vec::new(),
        });
        assert_eq!(parse(&original).unwrap(), original);

        original
            .module_tables
            .push(original.module_tables[0].clone());
        assert_eq!(
            validate_contract(&original).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
        original.module_tables.pop();
        original.module_tables[0].module = "documents_text".into();
        assert_eq!(
            validate_contract(&original).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
        original.module_tables[0].module = "unknown_module".into();
        assert_eq!(
            validate_contract(&original).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }

    #[test]
    fn only_the_current_version_is_read() {
        for version in [VERSION - 1, VERSION + 1] {
            let error = parse_blueprint(
                &serde_json::json!({ "format": FORMAT, "version": version }).to_string(),
            )
            .unwrap_err();
            assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        }
    }

    #[test]
    fn profile_settings_keep_the_flat_contract_and_reject_unknown_fields() {
        let original = blueprint(Vec::new());
        let mut serialized = serde_json::to_value(&original).unwrap();
        assert!(serialized["profile"].get("settings").is_none());
        assert_eq!(
            serialized["profile"]["enabled_rate_sources"],
            serde_json::json!([])
        );
        assert_eq!(parse_blueprint(&serialized.to_string()).unwrap(), original);
        serialized["profile"]["unknown_setting"] = true.into();
        assert_eq!(
            parse_blueprint(&serialized.to_string()).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }

    #[test]
    fn declarations_omit_defaults_and_reject_unknown_fields() {
        let table = table("orders", true);
        assert_eq!(
            serde_json::to_value(&table).unwrap(),
            serde_json::json!({ "name": "orders", "columns": [{ "name": "Note", "field_type": "text" }] })
        );
        assert!(
            serde_json::from_value::<TableDeclaration>(serde_json::json!({
                "name": "orders", "columns": [], "columns_json": [],
            }))
            .is_err()
        );
        assert!(
            serde_json::from_value::<TableDeclaration>(serde_json::json!({
                "name": "orders", "columns": [{ "name": "Note", "field_type": "text", "physical_name": "1" }],
            }))
            .is_err()
        );
    }

    #[test]
    fn parsing_expands_generated_columns_under_their_aliases() {
        let parsed = parse(&blueprint(vec![declaration(serde_json::json!({
            "name": "contacts",
            "columns": [{ "name": "Phone", "field_type": "phone" }],
            "generated_aliases": { "Phone_ext": "Extension" },
            "hidden_from_forms": ["Phone_type"],
            "validations": [{ "column": "Extension", "changes": { "required": true } }],
        }))]))
        .unwrap();
        let expanded = &parsed.tables[0].expanded;
        assert_eq!(expanded[0].name, "Phone");
        assert!(!expanded[0].generated);
        assert!(expanded.iter().any(|column| column.name == "Extension" && column.generated));
        assert!(parsed.tables[0].column("phone_type").is_some());
        assert!(parsed.tables[0].column("Phone_ext").is_none());

        let mut misnamed = parsed.clone();
        misnamed.tables[0].validations[0].column = "Phone_ext".into();
        assert!(parse(&misnamed).is_err());
        let mut unclaimed = parsed.clone();
        unclaimed.tables[0]
            .generated_aliases
            .insert("Fax_ext".into(), "Fax".into());
        assert!(parse(&unclaimed).is_err());
        let mut unknown_change = parsed;
        unknown_change.tables[0].validations[0]
            .changes
            .insert("data_key".into(), "1".into());
        assert!(parse(&unknown_change).is_err());
    }

    #[test]
    fn hidden_columns_cannot_display_rows() {
        let mut orders = table("orders", true);
        orders.hidden_from_forms = vec!["Note".into()];
        assert!(validate_contract(&blueprint(vec![orders.clone()])).is_ok());
        orders.row_display_columns = vec!["note".into()];
        assert!(validate_contract(&blueprint(vec![orders.clone()])).is_err());
        orders.row_display_columns.clear();
        orders.hidden_from_forms.push("NOTE".into());
        assert!(validate_contract(&blueprint(vec![orders])).is_err());
    }

    #[test]
    fn linked_values_need_a_link_column_and_a_known_source() {
        let customers = declaration(serde_json::json!({
            "name": "customers", "columns": [{ "name": "Name", "field_type": "text" }],
        }));
        let orders = |source: &str, link_type: &str| {
            declaration(serde_json::json!({
                "name": "orders",
                "columns": [
                    { "name": "Customer", "field_type": link_type },
                    { "name": "Customer name", "linked_value": { "link_column": "Customer", "source_column": source } },
                ],
            }))
        };
        let valid = blueprint(vec![customers.clone(), orders("name", "link(customers)")]);
        assert!(parse(&valid).is_ok());
        assert!(parse(&blueprint(vec![customers.clone(), orders("Email", "link(customers)")])).is_err());
        let mut typed = valid.clone();
        typed.tables[1].columns[1].field_type = Some(FieldType::Text);
        assert!(parse(&typed).is_err());
        let unlinked = serde_json::json!({
            "name": "orders",
            "columns": [
                { "name": "Customer", "field_type": "text" },
                { "name": "Customer name", "linked_value": { "link_column": "Customer", "source_column": "Name" } },
            ],
        });
        let mut unlinked_blueprint = serde_json::to_value(&valid).unwrap();
        unlinked_blueprint["tables"][1] = unlinked;
        assert!(parse_blueprint(&unlinked_blueprint.to_string()).is_err());
    }

    #[test]
    fn existing_selected_table_can_receive_only_missing_configuration() {
        let mut expected = table("orders", true);
        expected.scripts.push(ScriptDeclaration {
            column: "Note".into(),
            script: "\"imported\"".into(),
            description: None,
        });
        expected.validations.push(ValidationDeclaration {
            column: "Note".into(),
            changes: serde_json::from_value(serde_json::json!({ "required": true })).unwrap(),
            locked: false,
        });
        let mut actual = table("orders", false);
        actual.expanded.clear();
        assert_eq!(
            reuse_completion(&expected, &actual),
            Some((expected.validations.clone(), expected.scripts.clone()))
        );
        actual.scripts = expected.scripts.clone();
        assert_eq!(
            reuse_completion(&expected, &actual),
            Some((expected.validations.clone(), Vec::new()))
        );
        actual.validations = expected.validations.clone();
        assert_eq!(reuse_completion(&expected, &actual), Some(Default::default()));
        actual.scripts[0].script = "\"user edit\"".into();
        assert!(reuse_completion(&expected, &actual).is_none());
        actual.scripts = expected.scripts.clone();
        actual.validations[0].locked = true;
        assert!(reuse_completion(&expected, &actual).is_none());
        actual.validations = expected.validations.clone();
        actual.row_display_columns.push("Note".into());
        assert!(reuse_completion(&expected, &actual).is_none());
        expected.create = false;
        assert!(reuse_completion(&expected, &table("orders", false)).is_none());
        expected.create = true;
        expected.global = true;
        let mut global = table("orders", false);
        global.global = true;
        assert!(reuse_completion(&expected, &global).is_none());
    }

    #[test]
    fn blueprint_reads_table_columns_allows_plain_links() {
        let mut kept = table("Directory", false);
        kept.global = true;
        let orders = declaration(serde_json::json!({
            "name": "orders", "columns": [{ "name": "Supplier", "field_type": "link(directory)" }],
        }));
        assert!(!blueprint_reads_table_columns(&blueprint(vec![kept.clone(), orders]), &kept).unwrap());
    }

    #[test]
    fn blueprint_reads_table_columns_refuses_linked_values() {
        let mut kept = table("Directory", false);
        kept.global = true;
        let orders = declaration(serde_json::json!({
            "name": "orders",
            "columns": [
                { "name": "Supplier", "field_type": "link(directory)" },
                { "name": "Supplier note", "linked_value": { "link_column": "Supplier", "source_column": "Note" } },
            ],
        }));
        assert!(blueprint_reads_table_columns(&blueprint(vec![kept.clone(), orders]), &kept).unwrap());
    }

    #[test]
    fn blueprint_reads_table_columns_refuses_scripts_naming_the_link() {
        let mut kept = table("Directory", false);
        kept.global = true;
        let mut orders = declaration(serde_json::json!({
            "name": "orders",
            "columns": [
                { "name": "Supplier", "field_type": "link(directory)" },
                { "name": "Total", "field_type": "text" },
            ],
        }));
        orders.scripts.push(ScriptDeclaration {
            column: "Total".into(),
            script: "(get-column \"supplier\" \"name\")".into(),
            description: None,
        });
        assert!(blueprint_reads_table_columns(&blueprint(vec![kept.clone(), orders]), &kept).unwrap());
    }

    #[test]
    fn table_differences_match_columns_by_name_after_insertion() {
        let expected = declaration(serde_json::json!({
            "name": "companies",
            "columns": [
                { "name": "Firma", "field_type": "text" }, { "name": "KZ", "field_type": "text" },
                { "name": "DRC", "field_type": "text" }, { "name": "Ulica", "field_type": "text" },
            ],
        }));
        let actual = declaration(serde_json::json!({
            "name": "companies",
            "columns": [
                { "name": "Firma", "field_type": "link(company_directory)" }, { "name": "Banka", "field_type": "text" },
                { "name": "KZ", "field_type": "text" }, { "name": "DRC", "field_type": "text" },
            ],
        }));

        let differences = table_differences(&expected, &actual);
        assert_eq!(differences.only_in_blueprint, vec!["Ulica"]);
        assert_eq!(differences.only_stored, vec!["Banka"]);
        assert_eq!(differences.changed_columns, vec![BlueprintColumnDifference {
            column: "Firma".into(),
            blueprint_type: Some("text".into()),
            stored_type: Some("link(company_directory)".into()),
            options_differ: false,
            other_settings_differ: false,
        }]);
        assert!(!differences.column_order_differs);
        assert!(differences.other_parts.is_empty());

        let mut reordered = expected.clone();
        reordered.columns.swap(1, 2);
        reordered.hidden_from_forms.push("KZ".into());
        let differences = table_differences(&expected, &reordered);
        assert!(differences.column_order_differs);
        assert_eq!(differences.other_parts, vec![BlueprintTablePart::Presentation as i32]);
    }

    #[test]
    fn declaration_difference_reports_scripts() {
        let expected = table("orders", false);
        let mut actual = expected.clone();
        actual.scripts.push(ScriptDeclaration {
            column: "Total".into(),
            script: "(+ 1 1)".into(),
            description: None,
        });
        let detail = declaration_difference(&expected, &actual);
        assert!(detail.starts_with(
            "Steel scripts differ: scripts: blueprint expected <missing>, stored actual"
        ));
        assert!(detail.contains("Total"));
    }

    #[test]
    fn declaration_difference_identifies_columns_by_name() {
        let expected = serde_json::json!({"columns": [{"name": "Account", "field_type": "text"}], "option_aliases": {"Kind": [{"canonical_value": "a", "display_alias": "Asset"}]}});
        let actual = serde_json::json!({"columns": [{"name": "Account", "field_type": "int"}], "option_aliases": {"Kind": [{"canonical_value": "a", "display_alias": "Assets"}]}});
        let mut differences = Vec::new();
        collect_declaration_differences("", Some(&expected), Some(&actual), &mut differences);
        assert_eq!(
            differences,
            vec![
                "columns[0, \"Account\"].field_type: blueprint expected \"text\", stored actual \"int\"",
                "option_aliases.Kind[0, \"a\"].display_alias: blueprint expected \"Asset\", stored actual \"Assets\"",
            ]
        );
    }

    #[test]
    fn declaration_difference_distinguishes_missing_from_null_and_limits_output() {
        let expected = serde_json::json!([null]);
        let actual = serde_json::json!([]);
        let mut differences = Vec::new();
        collect_declaration_differences("columns", Some(&expected), Some(&actual), &mut differences);
        assert_eq!(
            differences,
            vec!["columns[0]: blueprint expected null, stored actual <missing>"]
        );
        let expected = serde_json::json!(vec!["x".repeat(300); 20]);
        differences.clear();
        collect_declaration_differences("columns", Some(&expected), Some(&actual), &mut differences);
        assert_eq!(differences.len(), 13);
        assert!(differences[0].contains("(truncated)"));
        assert_eq!(differences[12], "additional differences omitted");
    }

    #[test]
    fn blueprint_rejects_duplicate_table_identity() {
        let blueprint = blueprint(vec![table("orders", true), table("orders", false)]);
        assert!(validate_contract(&blueprint).is_err());
    }

    #[test]
    fn blueprint_script_paths_require_unnamed_intermediate_tables() {
        let mut source = declaration(serde_json::json!({
            "name": "source",
            "columns": [{ "name": "Anchor", "field_type": "link(anchor)" }, { "name": "Count", "field_type": "int" }],
        }));
        source.scripts.push(ScriptDeclaration {
            column: "Count".into(),
            script: "(steel_related_count_rows \"end\" \"anchor\")".into(),
            description: None,
        });
        let bridge = declaration(serde_json::json!({
            "name": "bridge",
            "columns": [{ "name": "Anchor", "field_type": "link(anchor)" }, { "name": "End", "field_type": "link(end)" }],
        }));
        let mut blueprint = blueprint(vec![
            source,
            table("anchor", true),
            bridge,
            table("end", true),
        ]);
        assert!(validate_blueprint_script_paths(&blueprint).is_ok());
        blueprint.tables.retain(|table| table.name != "bridge");
        let error = validate_blueprint_script_paths(&blueprint).unwrap_err();
        assert!(error.message().contains("source.Count"));
        assert!(error.message().contains("No FK path"));
    }

    #[test]
    fn plan_hash_uses_canonical_blueprint_not_input_whitespace() {
        let compact = serde_json::to_string(&blueprint(vec![table("orders", true)])).unwrap();
        let pretty =
            serde_json::to_string_pretty(&serde_json::from_str::<Blueprint>(&compact).unwrap())
                .unwrap();
        let compact_blueprint: Blueprint = serde_json::from_str(&compact).unwrap();
        let pretty_blueprint: Blueprint = serde_json::from_str(&pretty).unwrap();
        let actions = vec![action(
            BlueprintActionKind::Create,
            "profile/prod/orders",
            "selected blueprint table",
        )];
        assert_eq!(
            plan_hash(&compact_blueprint, "prod", &actions).unwrap(),
            plan_hash(&pretty_blueprint, "prod", &actions).unwrap()
        );
    }

    #[test]
    fn blueprint_rejects_missing_link_target() {
        let source = declaration(serde_json::json!({
            "name": "orders", "columns": [{ "name": "Tax", "field_type": "link(tax_codes)" }],
        }));
        assert!(validate_contract(&blueprint(vec![source])).is_err());
    }

    #[test]
    fn global_tables_link_only_to_global_tables() {
        let mut source = declaration(serde_json::json!({
            "name": "countries", "columns": [{ "name": "Region", "field_type": "link(regions)" }],
        }));
        source.global = true;
        let mut regions = table("regions", true);
        assert!(validate_contract(&blueprint(vec![source.clone(), regions.clone()])).is_err());
        regions.global = true;
        assert!(validate_contract(&blueprint(vec![source, regions])).is_ok());
    }

    #[test]
    fn blueprint_accepts_provisioned_ledger_accounts_link() {
        let source = declaration(serde_json::json!({
            "name": "postings",
            "columns": [{
                "name": "Account",
                "field_type": format!("link({})", crate::modules::accounting::LEDGER_ACCOUNTS_TABLE_NAME),
            }],
        }));
        assert!(validate_contract(&blueprint(vec![source])).is_ok());
    }

    #[test]
    fn blueprint_rejects_malformed_typst_contract_even_with_valid_checksum() {
        let source = "#let something_else = (\"number\",)";
        let mut blueprint = blueprint(Vec::new());
        blueprint.modules.push("documents_typst".into());
        blueprint.profile.settings.insert("documents_typst".into(), serde_json::json!({
            "templates": [{"name": "invoice", "input_table_name": "invoices", "source_code": source,
                "source_sha256": sha256_hex(source.as_bytes()), "renderer_version": "test"}],
            "enabled_templates": [], "invoice_bindings": [],
        }));
        assert!(validate_contract(&blueprint).is_err());
    }

    #[test]
    fn folding_keeps_declared_input_and_drops_what_creation_derives() {
        let mut columns = vec![
            catalog_column(1, "Customer", field_type("link(customers)")),
            catalog_column(2, "Phone", FieldType::Phone),
            catalog_column(3, "Extension", FieldType::PhoneExtension),
            catalog_column(4, "Phone_type", FieldType::PhoneType),
            catalog_column(5, "Phone_country", FieldType::PhoneCountry),
            catalog_column(6, "Phone_calling_code", FieldType::PhoneCallingCode),
            catalog_column(7, "Customer name", FieldType::Text),
            catalog_column(8, "Note", FieldType::Text),
        ];
        for (column, role) in columns[2..6].iter_mut().zip(["extension", "type", "country", "calling_code"]) {
            column.generated_from_physical_column = Some("2".into());
            column.generated_role = Some(role.into());
        }
        columns[7].hidden_from_forms = true;
        let mut contract = catalog_table("orders", columns, &["Note"]);
        contract.links.push(LinkContract {
            mode: LinkMode::Lookup,
            physical_column: "1".into(),
            target_global: false,
            target_table: "customers".into(),
        });
        let mut changed = crate::table_validation::config::default_field_validation(
            "8".into(),
            &FieldType::Text,
            true,
        );
        changed.external_validation_enabled = true;
        contract.validations = vec![
            ValidationContract {
                data_key: "2".into(),
                config: crate::table_validation::config::serialize_field_validation(
                    &crate::table_validation::config::default_field_validation(
                        "2".into(),
                        &FieldType::Phone,
                        false,
                    ),
                )
                .unwrap(),
                locked: false,
            },
            ValidationContract {
                data_key: "8".into(),
                config: crate::table_validation::config::serialize_field_validation(&changed)
                    .unwrap(),
                locked: false,
            },
        ];
        let linked = HashMap::from([(
            "7".to_string(),
            LinkedValueDeclaration {
                link_column: "Customer".into(),
                source_column: "Name".into(),
                mode: LinkMode::Lookup,
            },
        )]);
        let table = fold(&contract, linked);
        assert_eq!(
            serde_json::to_value(&table).unwrap(),
            serde_json::json!({
                "name": "orders",
                "columns": [
                    { "name": "Customer", "field_type": "link(customers)" },
                    { "name": "Phone", "field_type": "phone" },
                    { "name": "Note", "field_type": "text", "required": true },
                    { "name": "Customer name", "linked_value": { "link_column": "Customer", "source_column": "Name" } },
                ],
                "generated_aliases": { "Phone_ext": "Extension" },
                "hidden_from_forms": ["Note"],
                "validations": [{ "column": "Note", "changes": { "external_validation_enabled": true } }],
            })
        );
        assert!(check_fold(&contract, &table, &core_modules()).is_ok());
    }

    #[test]
    fn folding_records_a_later_requirement_change_alone() {
        let mut contract = catalog_table("orders", vec![catalog_column(1, "Note", FieldType::Text)], &[]);
        contract.validations.push(ValidationContract {
            data_key: "1".into(),
            config: crate::table_validation::config::serialize_field_validation(
                &crate::table_validation::config::default_field_validation(
                    "1".into(),
                    &FieldType::Text,
                    true,
                ),
            )
            .unwrap(),
            locked: true,
        });
        let table = fold(&contract, HashMap::new());
        assert_eq!(
            serde_json::to_value(&table.validations).unwrap(),
            serde_json::json!([{ "column": "Note", "changes": { "required": true }, "locked": true }])
        );
    }

    #[test]
    fn folding_keeps_a_per_row_currency_column_inside_its_amount() {
        let mut columns = vec![
            catalog_column(1, "Amount", FieldType::Money),
            catalog_column(2, "currency", FieldType::Currency),
        ];
        columns[0].row_currency = RowCurrency::Amount {
            currency_column: "2".into(),
        };
        columns[1].row_currency = RowCurrency::Currency {
            fill: FillRule::Manual,
        };
        let contract = catalog_table("payments", columns, &[]);
        let table = fold(&contract, HashMap::new());
        assert_eq!(
            serde_json::to_value(&table.columns).unwrap(),
            serde_json::json!([{ "name": "Amount", "field_type": "money", "row_currency": { "fill": { "kind": "manual" } } }])
        );
        assert!(check_fold(&contract, &table, &core_modules()).is_ok());
    }

    #[test]
    fn a_table_the_builder_could_not_make_is_not_exported() {
        let contract = catalog_table(
            "orders",
            vec![catalog_column(1, "Phone", FieldType::Phone), catalog_column(2, "Note", FieldType::Text)],
            &[],
        );
        let table = fold(&contract, HashMap::new());
        let error = check_fold(&contract, &table, &core_modules()).unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert!(error.message().contains("phone_ext"));
    }

    #[test]
    fn creation_order_waits_for_link_targets_and_complete_sources() {
        let customers = table("customers", true);
        let orders = declaration(serde_json::json!({
            "name": "orders",
            "columns": [
                { "name": "Customer", "field_type": "link(customers)" },
                { "name": "Parent", "field_type": "link(orders)" },
                { "name": "Customer note", "linked_value": { "link_column": "Customer", "source_column": "Note" } },
            ],
        }));
        let tables = vec![customers.clone(), orders.clone()];
        let both = HashSet::from([table_key(&customers), table_key(&orders)]);
        let only_orders = HashSet::from([table_key(&orders)]);
        let ready = |column: usize, waiting: &HashSet<TableKey>, incomplete: &HashSet<TableKey>| {
            column_ready(&tables, &orders, &orders.columns[column], waiting, incomplete)
        };
        assert!(!ready(0, &both, &both));
        assert!(ready(0, &only_orders, &only_orders));
        assert!(!ready(1, &only_orders, &only_orders));
        assert!(!ready(2, &only_orders, &both));
        assert!(ready(2, &only_orders, &only_orders));
    }

    #[test]
    fn a_split_table_claims_only_its_own_generated_aliases() {
        let contacts = declaration(serde_json::json!({
            "name": "contacts",
            "columns": [{ "name": "Phone", "field_type": "phone" }, { "name": "Fax", "field_type": "phone" }],
            "generated_aliases": { "Phone_ext": "Extension", "Fax_ext": "Fax extension" },
            "indexes": ["Extension", "Fax extension"],
        }));
        let part = PartialColumns::of(&contacts, &contacts.columns[..1], &core_modules()).unwrap();
        assert_eq!(
            part.aliases
                .iter()
                .map(|alias| alias.generated_name.as_str())
                .collect::<Vec<_>>(),
            vec!["Phone_ext"]
        );
        assert_eq!(part.retain_named(&contacts.indexes), vec!["Extension"]);
    }

    #[test]
    fn linked_phone_values_bring_their_companions() {
        let customers = declaration(serde_json::json!({
            "name": "customers", "columns": [{ "name": "Phone", "field_type": "phone" }],
        }));
        // Only parsing knows what the linked value reads, so the fixture
        // is left unexpanded.
        let orders: TableDeclaration = serde_json::from_value(serde_json::json!({
            "name": "orders",
            "columns": [
                { "name": "Customer", "field_type": "link(customers)" },
                { "name": "Customer phone", "linked_value": { "link_column": "Customer", "source_column": "Phone" } },
            ],
            "generated_aliases": { "Customer phone_ext": "Extension" },
        }))
        .unwrap();
        let parsed = parse(&blueprint(vec![customers, orders])).unwrap();
        let expanded = &parsed.tables[1].expanded;
        let phone = expanded.iter().find(|column| column.name == "Customer phone").unwrap();
        assert_eq!(phone.field_type, Some(FieldType::Phone));
        assert!(!phone.generated);
        assert!(expanded.iter().any(|column| column.name == "Extension" && column.generated));
        assert!(expanded.iter().any(|column| column.name == "Customer phone_type"));
    }

    #[test]
    fn a_self_referencing_table_rehearses() {
        let tree = declaration(serde_json::json!({
            "name": "nodes",
            "columns": [{ "name": "Name", "field_type": "text" }, { "name": "Parent", "field_type": "link(nodes)" }],
            "indexes": ["Parent"],
        }));
        rehearse_creation(std::slice::from_ref(&tree), &tree, "target", &core_modules()).unwrap();
    }

    #[test]
    fn a_linked_value_waits_for_the_linked_value_it_reads() {
        let customers = table("customers", true);
        let orders = declaration(serde_json::json!({
            "name": "orders",
            "columns": [
                { "name": "Customer", "field_type": "link(customers)" },
                { "name": "Customer note", "linked_value": { "link_column": "Customer", "source_column": "Note" } },
            ],
        }));
        let invoices = declaration(serde_json::json!({
            "name": "invoices",
            "columns": [
                { "name": "Order", "field_type": "link(orders)" },
                { "name": "Order note", "linked_value": { "link_column": "Order", "source_column": "Customer note" } },
            ],
        }));
        let tables = vec![customers, orders.clone(), invoices.clone()];
        let missing = HashSet::from([(table_key(&orders), canonical_alias("Customer note"))]);
        assert!(reads_missing(&tables, &invoices, &invoices.columns[1], &missing));
        assert!(!reads_missing(&tables, &invoices, &invoices.columns[1], &HashSet::new()));
        assert!(!reads_missing(&tables, &orders, &orders.columns[1], &missing));
        assert_eq!(
            linked_source_type(&tables, &invoices, "Order note"),
            Some(FieldType::Text)
        );
    }

    #[test]
    fn omitted_currencies_match_the_ones_creation_resolved() {
        let expected = declaration(serde_json::json!({
            "name": "prices", "columns": [{ "name": "Price", "field_type": "money" }],
        }));
        let mut actual = expected.clone();
        actual.default_currency = Some("EUR".into());
        actual.columns[0].currency = Some("EUR".into());
        assert!(reuse_completion(&expected, &actual).is_none());
        assert!(reuse_completion(&with_resolved_currencies(&expected, &actual), &actual).is_some());

        actual.columns[0].currency = Some("USD".into());
        assert!(reuse_completion(&with_resolved_currencies(&expected, &actual), &actual).is_none());
    }

    #[test]
    fn a_linked_value_chain_may_revisit_tables() {
        let linked = |name: &str, link: &str, source: &str| {
            serde_json::json!({ "name": name, "linked_value": { "link_column": link, "source_column": source } })
        };
        let a = declaration(serde_json::json!({
            "name": "a",
            "columns": [
                { "name": "B", "field_type": "link(b)" },
                linked("X1", "B", "Y1"), linked("X2", "B", "Y2"), { "name": "X3", "field_type": "phone" },
                linked("Ring", "B", "Ring"),
            ],
        }));
        let b = declaration(serde_json::json!({
            "name": "b",
            "columns": [
                { "name": "A", "field_type": "link(a)" },
                linked("Y1", "A", "X2"), linked("Y2", "A", "X3"), linked("Ring", "A", "Ring"),
            ],
        }));
        let tables = vec![a.clone(), b];
        assert_eq!(linked_source_type(&tables, &a, "X1"), Some(FieldType::Phone));
        assert_eq!(linked_source_type(&tables, &a, "Ring"), None);
    }

    #[test]
    fn a_linked_value_can_read_through_a_projected_link() {
        let customers = declaration(serde_json::json!({
            "name": "customers", "columns": [{ "name": "Name", "field_type": "text" }],
        }));
        let orders = declaration(serde_json::json!({
            "name": "orders", "columns": [{ "name": "Customer", "field_type": "link(customers)" }],
        }));
        let invoices: TableDeclaration = serde_json::from_value(serde_json::json!({
            "name": "invoices",
            "columns": [
                { "name": "Order", "field_type": "link(orders)" },
                { "name": "Customer", "linked_value": { "link_column": "Order", "source_column": "Customer" } },
                { "name": "Customer name", "linked_value": { "link_column": "Customer", "source_column": "Name" } },
            ],
        }))
        .unwrap();
        let parsed = parse(&blueprint(vec![customers, orders, invoices])).unwrap();
        let invoices = &parsed.tables[2];
        assert_eq!(
            invoices.column("Customer").unwrap().field_type,
            Some(field_type("link(customers)"))
        );
        assert_eq!(invoices.column("Customer name").unwrap().field_type, Some(FieldType::Text));
    }

    #[test]
    fn indexes_on_generated_columns_are_left_to_after_creation() {
        let contacts = declaration(serde_json::json!({
            "name": "contacts",
            "columns": [{ "name": "Phone", "field_type": "phone" }],
            "indexes": ["Phone", "Phone_ext"],
        }));
        rehearse_creation(std::slice::from_ref(&contacts), &contacts, "target", &core_modules())
            .unwrap();
    }

    #[test]
    fn linked_values_read_generated_columns_and_money_currencies() {
        let customers = declaration(serde_json::json!({
            "name": "customers",
            "default_currency": "EUR",
            "columns": [
                { "name": "Phone", "field_type": "phone" },
                { "name": "Credit", "field_type": "money" },
                { "name": "Limit", "field_type": "money", "currency": "USD" },
                { "name": "Balance", "field_type": "money", "row_currency": { "fill": { "kind": "manual" } } },
            ],
            "generated_aliases": { "Phone_ext": "Extension" },
        }));
        let orders: TableDeclaration = serde_json::from_value(serde_json::json!({
            "name": "orders",
            "columns": [
                { "name": "Customer", "field_type": "link(customers)" },
                { "name": "Customer extension", "linked_value": { "link_column": "Customer", "source_column": "Extension" } },
                { "name": "Customer credit", "linked_value": { "link_column": "Customer", "source_column": "Credit" } },
                { "name": "Customer limit", "linked_value": { "link_column": "Customer", "source_column": "Limit" } },
                { "name": "Customer balance", "linked_value": { "link_column": "Customer", "source_column": "Balance" } },
            ],
        }))
        .unwrap();
        let parsed = parse(&blueprint(vec![customers, orders])).unwrap();
        let orders = &parsed.tables[1];
        assert_eq!(
            orders.column("Customer extension").unwrap().field_type,
            Some(FieldType::PhoneExtension)
        );
        assert_eq!(orders.column("Customer credit").unwrap().currency.as_deref(), Some("EUR"));
        assert_eq!(orders.column("Customer limit").unwrap().currency.as_deref(), Some("USD"));
        let balance = orders.column("Customer balance").unwrap();
        assert!(balance.row_money);
        assert!(balance.currency.is_none());
        assert!(orders.column("Customer balance_currency").is_some_and(|column| column.generated));
    }
}
