use super::*;
use crate::capabilities::contracts::{BlueprintActionKind, BlueprintOperation, BlueprintStep};
use crate::capabilities::runtime::ModuleImportPlan;
use crate::capabilities::{
    CapabilityRegistry, ColumnContract, CreatedColumn, CreatedTables,
    LinkContract, ProjectionContract, ScriptContract, TableContract, ValidationContract,
};
use crate::catalog::shared::table_data_state::table_column_has_data_in_tx;
use crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME;
use crate::digest::sha256_hex;
use crate::script_support::naming::ScriptNaming;
use crate::table_definition::managed_table::ManagedTableKind;
use crate::table_definition::child_references;
use crate::table_definition::models;
use crate::table_definition::operations::add_table_columns::ChildReferenceCreation;
use crate::table_definition::operations::post_table_definition::TableIdentifierKind;
use crate::table_definition::operations::post_table_definition::validate_column_alias;
use crate::table_definition::recipe::{self, LinkedSource, TableRecipe};
use common::alias::{canonical_alias, canonical_table_name};
use common::blueprint::{
    Blueprint, ColumnDeclaration, CurrencyFillDeclaration, ModuleTableCustomization,
    OptionAliasContract, ParseError, ProfileContract, ScriptDeclaration, TableDeclaration,
    ValidationDeclaration, FORMAT, VERSION,
};
use common::proto::kompress::table_definition::{
    AddTableColumnsRequest, BlueprintColumnDifference, BlueprintCopySuggestion, BlueprintTableDifferences,
    BlueprintTablePart, BlueprintTableRef, ExportProfileBlueprintRequest,
    ExportProfileBlueprintResponse, ImportProfileBlueprintRequest, ImportProfileBlueprintResponse,
    LinkMode, LinkedValueDefinition, PlanProfileBlueprintImportRequest,
    PlanProfileBlueprintImportResponse, ProfileBlueprintImportAction,
    RowCurrencyDefinition, SetColumnFormVisibilityRequest,
};
use common::row_currency::RowCurrency;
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
        interactions: Vec<common::interaction::TableInteractionRule>,
    },
    Conflict {
        detail: String,
        differences: Option<BlueprintTableDifferences>,
    },
}

impl TableImportOperation {
    fn needs_completion(&self) -> bool {
        matches!(self, Self::Reuse { validations, scripts, interactions, .. }
            if !validations.is_empty() || !scripts.is_empty() || !interactions.is_empty())
    }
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
        crate::catalog::repo::profile_modules::insert_if_missing(&mut **tx, target, &self.module)
            .await
            .map_err(internal("Failed to import module selection"))?;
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

fn import_target(name: &str, blueprint: &Blueprint) -> Result<String, Status> {
    // A profile-local declaration cannot be promoted to shared storage implicitly.
    if name == GLOBAL_SCHEMA_NAME && blueprint.tables.iter().all(|table| table.global) {
        return Ok(name.to_owned());
    }
    crate::table_definition::operations::post_table_definition::validate_user_profile(name)
}

pub async fn plan_profile_blueprint_import(
    db: &DatabaseContext,
    request: PlanProfileBlueprintImportRequest,
) -> Result<PlanProfileBlueprintImportResponse, Status> {
    let blueprint = parse_blueprint(&request.blueprint_json)?;
    let target = import_target(&request.target_profile_name, &blueprint)?;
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
    Ok(plan_response(plan, &blueprint))
}

pub async fn import_profile_blueprint(
    db: &DatabaseContext,
    request: ImportProfileBlueprintRequest,
    actor: uuid::Uuid,
) -> Result<ImportProfileBlueprintResponse, Status> {
    let blueprint = parse_blueprint(&request.blueprint_json)?;
    let target = import_target(&request.target_profile_name, &blueprint)?;
    crate::db::migrate_modules(db.pool(), &blueprint.modules)
        .await
        .map_err(|error| crate::error::internal(error.to_string()))?;
    write_transaction::retry(|| import_attempt(db, &request, actor, &target, &blueprint)).await
}

async fn import_attempt(
    db: &DatabaseContext,
    request: &ImportProfileBlueprintRequest,
    actor: uuid::Uuid,
    target: &str,
    blueprint: &Blueprint,
) -> Result<ImportProfileBlueprintResponse, Status> {
    let setup = crate::catalog::shared::read_plan_cache::begin_setup(db).await;
    let mut tx = write_transaction::begin(db).await?;
    crate::capabilities::runtime::configuration::lock_configuration(&mut tx).await?;
    sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
        .bind(20_260_903_i32)
        .bind(target)
        .execute(&mut *tx)
        .await
        .map_err(internal("Failed to lock blueprint destination"))?;
    lock_import_resources(&mut tx, blueprint).await?;
    lock_existing_destination_profile(&mut tx, target).await?;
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
    sqlx::query_scalar!(
        "SELECT definition.id FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id
         WHERE definition.canonical_table_name = ANY($1) AND (profile.name = $2 OR definition.is_global = TRUE)
         ORDER BY definition.id FOR UPDATE OF definition",
        &names, target,
    ).fetch_all(&mut *tx).await.map_err(internal("Failed to lock imported table definitions"))?;
    crate::reporting::blueprint::lock(&mut tx, target, &blueprint.reports).await?;
    let plan = plan_in_tx(&mut tx, target, blueprint, &request.keep_existing_tables).await?;
    if !plan.can_import {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-extra-b3b1ed9d7874",
        ));
    }
    if request.expected_plan_sha256.is_empty() || request.expected_plan_sha256 != plan.hash {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-extra-cddd5dd58d2d",
        ));
    }
    let stats = apply_blueprint(&mut tx, target, blueprint, &plan, actor).await?;
    verify_applied_tables(&mut tx, target, blueprint, &plan).await?;
    write_transaction::commit_schema(tx, Some(actor), setup.finish().await?).await?;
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
            crate::i18n::status(tonic::Code::InvalidArgument, "server-extra-b13f349f3673")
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
    // A rule without a change or a lock says nothing, and export leaves it
    // out. One left over from editing the file must not count as a difference.
    for validations in blueprint.tables.iter_mut().map(|table| &mut table.validations)
        .chain(blueprint.module_tables.iter_mut().map(|table| &mut table.validations))
    {
        validations.retain(|rule| rule.locked || !rule.changes.is_empty());
    }
    for table in &mut blueprint.tables {
        validate_declaration_columns(table)?;
        table.validations.sort_by_key(|rule| canonical_alias(&rule.column));
        // Scripts in the order export gives them, so a file listing them
        // in another order still matches the imported table.
        table
            .scripts
            .sort_by_key(|script| canonical_alias(&script.column));
        // The names of options are stored without an order of their own.
        table.option_aliases.values_mut().for_each(|aliases| aliases.sort());
        table.qr_input_config = table.qr_input_config.normalized();
        table.ui_helper = table.ui_helper.normalized();
    }
    validate_contract(&blueprint)?;
    Ok(blueprint)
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
/// order: the table's own columns, then each linked value typed from its source.
fn creation_columns(
    columns: &[ColumnDeclaration],
    linked: &dyn Fn(&ColumnDeclaration) -> Option<LinkedSource>,
) -> Result<Vec<models::ColumnDeclaration>, Status> {
    let mut made = columns
        .iter()
        .filter(|column| column.linked_value.is_none())
        .map(|column| models::ColumnDeclaration::from_request(column.to_definition()))
        .collect::<Result<Vec<_>, _>>()?;
    for column in order_linked(columns) {
        let source = linked(column).ok_or_else(|| {
            crate::error::internal(format!("Linked value '{}' has no source", column.name))
        })?;
        made.push(recipe::typed_linked_value(column, source));
    }
    Ok(made)
}

/// Expands `columns` of `table` as creation does, under the table's
/// generated-column aliases.
fn expand_creation(
    table: &TableDeclaration,
    columns: &[ColumnDeclaration],
    modules: &CapabilityRegistry,
    linked: &dyn Fn(&ColumnDeclaration) -> Option<LinkedSource>,
) -> Result<Vec<models::ExpandedColumn>, Status> {
    let made = creation_columns(columns, linked)?;
    let aliases = creation_aliases(table, &made, modules)?;
    let aliases = models::GeneratedAliases::new(&aliases)?;
    let expanded = models::expand_generated_columns_with_modules(made, &aliases, modules)?;
    Ok(expanded)
}

/// The table's generated-column aliases belonging to the columns in `made`.
fn creation_aliases(
    table: &TableDeclaration,
    made: &[models::ColumnDeclaration],
    modules: &CapabilityRegistry,
) -> Result<Vec<common::proto::kompress::table_definition::GeneratedColumnAlias>, Status> {
    let mut aliases = table.to_request("").generated_aliases;
    let generated = models::expand_generated_columns_with_modules(
        made.to_vec(),
        &Default::default(),
        modules,
    )?
    .into_iter()
    .map(|column| canonical_alias(&column.definition.name))
    .collect::<HashSet<_>>();
    aliases.retain(|alias| generated.contains(&canonical_alias(&alias.generated_name)));
    Ok(aliases)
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

/// A child reference column the blueprint's links make on a table.
struct ImpliedChild {
    /// The name the blueprint knows the column by.
    key: String,
    /// The name the column starts with when it is free.
    plain: String,
}

/// One child reference column for every link a blueprint table has to `parent`.
fn implied_children(tables: &[TableDeclaration], parent: &TableDeclaration) -> Vec<ImpliedChild> {
    let parent_key = table_key(parent);
    let parent_key = &parent_key;
    tables
        .iter()
        .flat_map(|child| {
            child.columns.iter().filter_map(move |column| {
                let target = column.field_type.as_ref()?.link_target()?;
                let reached = find_declaration(tables, child.global, target)?;
                (&table_key(reached) == parent_key).then(|| ImpliedChild {
                    key: child_references::blueprint_name(&child.name, &column.name),
                    plain: child_references::plain_name(&child.name),
                })
            })
        })
        .collect()
}

/// Every name a table's declaration may call its child reference columns.
fn child_presentation_names(table: &TableDeclaration, implied: &[ImpliedChild]) -> HashSet<String> {
    implied
        .iter()
        .flat_map(|child| {
            let alias = table
                .generated_aliases
                .iter()
                .find(|(generated, _)| canonical_alias(generated) == canonical_alias(&child.key))
                .map(|(_, alias)| canonical_alias(alias));
            [canonical_alias(&child.key), canonical_alias(&child.plain)]
                .into_iter()
                .chain(alias)
        })
        .collect()
}

/// A table's declaration without what it says about its child reference
/// columns, which exist only once every table linking to it does.
fn without_child_presentation(
    table: &TableDeclaration,
    tables: &[TableDeclaration],
) -> TableDeclaration {
    let implied = implied_children(tables, table);
    let keys = implied
        .iter()
        .map(|child| canonical_alias(&child.key))
        .collect::<HashSet<_>>();
    let names = child_presentation_names(table, &implied);
    let own = table
        .columns
        .iter()
        .map(|column| canonical_alias(&column.name))
        .collect::<HashSet<_>>();
    let mut stripped = table.clone();
    stripped
        .generated_aliases
        .retain(|generated, _| !keys.contains(&canonical_alias(generated)));
    stripped.hidden_from_forms.retain(|name| {
        let name = canonical_alias(name);
        own.contains(&name) || !names.contains(&name)
    });
    stripped
}

/// What can be checked about a declaration's own columns before expanding it.
fn validate_declaration_columns(table: &TableDeclaration) -> Result<(), Status> {
    if let Some(currency) = &table.default_currency {
        crate::column_types::money::normalize_currency_code(currency)?;
    }
    let mut names = HashSet::new();
    let mut has_rate = false;
    let mut declarations = Vec::new();
    for column in &table.columns {
        validate_column_alias(&column.name)?;
        if column.exchange_rate.is_some() {
            if table.global || has_rate || column.linked_value.is_some() {
                return Err(crate::column_types::exchange_rate::invalid_definition());
            }
            has_rate = true;
        }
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
                if !table.columns.iter().any(|candidate| {
                    canonical_alias(&candidate.name) == canonical_alias(&linked.link_column)
                        && canonical_alias(&candidate.name) != canonical_alias(&column.name)
                }) {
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
                declarations.push(declared);
            }
        }
    }
    super::super::unique_groups::validate(&table.unique_groups, &declarations)
}

fn validate_option_settings(table: &TableDeclaration, name: &str, field_type: &FieldType) -> Result<(), Status> {
    if crate::column_types::registry::program_options(field_type).is_none() {
        return Ok(());
    }
    let key = canonical_alias(name);
    if table.option_aliases.keys().any(|column| canonical_alias(column) == key)
        || table.validations.iter().any(|rule| {
            canonical_alias(&rule.column) == key && rule.changes.contains_key("allowed_values")
        })
    {
        crate::catalog::shared::option_aliases::require_declarable_options(field_type, &table.name, name)?;
    }
    Ok(())
}

fn has_option_settings(table: &TableDeclaration) -> bool {
    !table.option_aliases.is_empty()
        || table.validations.iter().any(|rule| rule.changes.contains_key("allowed_values"))
}

// A linked value may read a generated companion or another linked value.
// Resolve the known types in dependency order, independent of file order.
// Leave unresolved links and cycles to the normal link validation.
fn validate_declared_options(
    tables: &[TableDeclaration],
    mut types: HashMap<TableKey, HashMap<String, FieldType>>,
) -> Result<(), Status> {
    if !tables.iter().any(has_option_settings) {
        return Ok(());
    }
    let mut pending = tables.iter().flat_map(|table| {
        table.columns.iter().map(move |column| (table, column))
    }).collect::<Vec<_>>();
    while !pending.is_empty() {
        let count = pending.len();
        let mut waiting = Vec::new();
        for (table, column) in pending {
            let key = table_key(table);
            let field_type = column.field_type.clone().or_else(|| {
                let linked = column.linked_value.as_ref()?;
                let link = types.get(&key)?.get(&canonical_alias(&linked.link_column))?;
                let name = link.link_target()?;
                let target = find_declaration(tables, table.global, name)
                    .map(table_key).unwrap_or_else(|| (true, canonical_table_name(name)));
                types.get(&target)?.get(&canonical_alias(&linked.source_column)).cloned()
            });
            let Some(field_type) = field_type else {
                waiting.push((table, column));
                continue;
            };
            let known = types.entry(key).or_default();
            validate_option_settings(table, &column.name, &field_type)?;
            for (name, kind, _) in models::companion_fields(&field_type, &column.name) {
                let alias = table.generated_name(&name);
                validate_option_settings(table, alias, &kind)?;
                known.insert(canonical_alias(alias), kind);
            }
            known.insert(canonical_alias(&column.name), field_type);
        }
        if waiting.len() == count { break }
        pending = waiting;
    }
    Ok(())
}

/// What a declaration names after creation must be among the columns it
/// expands into.
fn validate_declaration_references(
    table: &TableDeclaration,
    tables: &[TableDeclaration],
    created: &CreatedTables,
) -> Result<(), Status> {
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
        .any(|index| created.column(table, index).is_none())
    {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-extra-1df6aade8415",
            &[("v0", format!("{}", table.name))],
        ));
    }
    let child_names = child_presentation_names(table, &implied_children(tables, table));
    let mut hidden = HashSet::new();
    for name in &table.hidden_from_forms {
        let known = created.column(table, name).is_some()
            || child_names.contains(&canonical_alias(name));
        if !known || !hidden.insert(canonical_alias(name)) {
            return Err(unknown("hidden_from_forms", name));
        }
    }
    let mut row_display = HashSet::new();
    for name in &table.row_display_columns {
        if created.column(table, name).is_none()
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
        if created.column(table, name).is_none() || !aliased.insert(canonical_alias(name)) {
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
        if created.column(table, &validation.column).is_none() {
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
        let target = created.column(table, &script.column);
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
        if let Some(target) = target {
            crate::table_script::validation::refuse_prohibited_target(&script.column, &target.field_type)
                .map_err(Status::invalid_argument)?;
        }
    }
    if let Err(detail) = table.lifecycle_policy.validate_invariants() {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-lifecycle-policy-invalid",
            &[("detail", detail.to_string())],
        ));
    }
    if let Err(detail) = table.qr_input_config.validate_invariants() {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-4eda860618c3",
            &[
                ("v0", format!("{}", table.name)),
                ("detail1", format!("{}", detail)),
            ],
        ));
    }
    for mapping in &table.qr_input_config.field_mappings {
        if created.column(table, &mapping.column_name).is_none() {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-3c409e95a5c4",
                &[
                    ("v0", format!("{}", table.name)),
                    ("v1", format!("{}", mapping.column_name)),
                ],
            ));
        }
    }
    if let Err(detail) = table.ui_helper.validate_invariants() {
        return Err(Status::invalid_argument(format!(
            "Table '{}' has invalid ui_helper: {detail}",
            table.name
        )));
    }
    for item in &table.ui_helper.data_menu {
        match item {
            common::ui_helper::UiHelperDataMenuItem::LinkedColumn {
                link_column,
                source_column,
                ..
            } => {
                let target_name = created
                    .column(table, link_column)
                    .and_then(|column| column.field_type.link_target())
                    .ok_or_else(|| {
                        Status::invalid_argument(format!(
                            "Table '{}' ui_helper references non-link column '{}'",
                            table.name, link_column
                        ))
                    })?;
                if let Some(target_table) = find_declaration(tables, table.global, target_name)
                    && created.column(target_table, source_column).is_none()
                {
                    return Err(Status::invalid_argument(format!(
                        "Table '{}' ui_helper references unknown column '{}.{}'",
                        table.name, target_table.name, source_column
                    )));
                }
            }
            common::ui_helper::UiHelperDataMenuItem::Column { column, .. } => {
                if created.column(table, column).is_none() {
                    return Err(Status::invalid_argument(format!(
                        "Table '{}' ui_helper references unknown column '{}'",
                        table.name, column
                    )));
                }
            }
        }
    }
    Ok(())
}

fn validate_contract(blueprint: &Blueprint) -> Result<(), Status> {
    crate::reporting::blueprint::validate(&blueprint.reports)?;
    let selected = crate::capabilities::registry().selected(&blueprint.modules)?;
    let mut module_tables = HashSet::new();
    for table in &blueprint.module_tables {
        if table.module == crate::modules::einvoicing::ID
            && table.table != crate::modules::einvoicing::RECEIVED_TABLE
        {
            return Err(Status::invalid_argument(format!(
                "module_tables.{} contains settings for a former built-in received table. Move its aliases, display settings and validations to the corresponding ordinary table in a copy of the blueprint.",
                table.table
            )));
        }
        let owner = crate::capabilities::runtime::TableOwner::try_from(table.module.as_str())?;
        if !selected.permits_table_owner(owner)
            || !module_tables.insert((&table.module, &table.table))
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-extra-c71f14bf7d53",
            ));
        }
        crate::catalog::module_tables::processing::validate_customization(table)?;
    }
    selected.validate_profile_blueprint(&blueprint.profile.settings)?;
    validate_declared_options(&blueprint.tables, HashMap::new())?;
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
        if let Some(alias) = &table.lifecycle_policy.closed_period_date_column {
            selected.period_guard()?;
            if table.global || !table.columns.iter().any(|column| {
                canonical_alias(&column.name) == canonical_alias(alias)
                    && column.field_type.as_ref() == Some(&FieldType::Date)
                    && column.linked_value.is_none()
            }) {
                return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-period-date-column"));
            }
        }
        if table.columns.iter().any(|column| column.exchange_rate.is_some()) {
            selected.require_modules(&["exchange_rates"])?;
        }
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
            // A global table's link outside the blueprint reaches a provisioned
            // global system table. Where a local table's link leads is up to the
            // destination, see `missing_link_targets`.
            if table.global && !is_provisioned_profile_system_table(true, target) {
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
    }
    let mut owners = HashMap::new();
    for table in &blueprint.tables {
        let Some(alias) = &table.lifecycle_policy.owner_link_column else { continue };
        let parent = table.columns.iter()
            .find(|column| canonical_alias(&column.name) == canonical_alias(alias))
            .filter(|column| column.linked_value.is_none())
            .and_then(|column| column.field_type.as_ref()?.link_target())
            .and_then(|target| find_declaration(&blueprint.tables, table.global, target))
            .filter(|parent| parent.global == table.global)
            .ok_or_else(crate::table_definition::lifecycle_policy::invalid_owner)?;
        owners.insert(table_key(table), table_key(parent));
    }
    crate::table_definition::lifecycle_policy::validate_ownership_graph(&owners)?;
    validate_blueprint_script_paths(blueprint)?;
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

fn expand_families(all: &HashMap<i64, SourceTable>, selected: &mut HashSet<i64>, companions: &[(i64, i64)]) {
    loop {
        let before = selected.len();
        for &(source, companion) in companions {
            if selected.contains(&source) && all.contains_key(&companion) {
                selected.insert(companion);
            }
        }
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
    let rows = sqlx::query!(
        r#"SELECT linked_table_id AS "id!", 'table link'::text AS "kind!" FROM table_definition_links WHERE source_table_id = $1
           UNION
           SELECT target_table_id, 'script dependency'::text FROM script_dependencies WHERE source_table_id = $1"#,
        source_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(internal("Failed to load blueprint dependencies"))?;
    Ok(rows.into_iter().map(|row| (row.id, row.kind)).collect())
}

async fn family_ids(
    tx: &mut Transaction<'_, Postgres>,
    table: &SourceTable,
) -> Result<Vec<i64>, Status> {
    let root = table.root_table_definition_id.unwrap_or(table.id);
    sqlx::query_scalar!(
        "SELECT id FROM table_definitions WHERE id = $1 OR root_table_definition_id = $1",
        root,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(internal("Failed to load table family"))
}

async fn load_source_table_by_id(
    tx: &mut Transaction<'_, Postgres>,
    id: i64,
) -> Result<SourceTable, Status> {
    let row = sqlx::query!(
        r#"SELECT definition.id, definition.table_name, definition.columns, definition.indexes,
                  definition.deleted, definition.row_display_columns, definition.default_currency, definition.root_table_definition_id,
                  definition.is_global,
                  definition.table_kind AS "table_kind: ManagedTableKind"
           FROM table_definitions definition
           WHERE definition.id = $1
             AND (
                 definition.table_kind = 'dynamic'
                 OR (
                     definition.table_kind = 'system_editable'
                     AND NOT EXISTS (
                         SELECT 1 FROM table_storage_bindings binding
                         WHERE binding.table_definition_id = definition.id
                     )
                 )
             )"#,
        id,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(internal("Failed to load blueprint table"))?
    .ok_or_else(|| crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-extra-f56ef00fd88b", &[("v0", format!("{}", id))]))?;
    Ok(SourceTable {
        id: row.id,
        table_name: row.table_name,
        global: row.is_global,
        root_table_definition_id: row.root_table_definition_id,
        columns: row.columns,
        indexes: row.indexes,
        deleted: row.deleted,
        row_display_columns: row.row_display_columns,
        default_currency: row.default_currency,
        table_kind: row.table_kind,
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
    let mut source_tables = load_source_tables(tx, schema_id).await?;
    let all_local = source_tables.iter().cloned()
        .map(|table| (table.id, table))
        .collect::<HashMap<_, _>>();
    // A single shared table is exported in the initiating workspace so its
    // profile-specific actions travel with its global declaration.
    if profile_name != GLOBAL_SCHEMA_NAME {
        for name in selected_names {
            if source_tables.iter().any(|t| canonical_table_name(&t.table_name) == canonical_table_name(name)) {
                continue;
            }
            if let Some(id) = find_global_table(tx, name).await? {
                source_tables.push(load_source_table_by_id(tx, id).await?);
            }
        }
    }
    let mut globals = HashSet::new();
    let mut create_ids = HashSet::new();
    for table in select_source_tables(source_tables, selected_names)? {
        if table.global && profile_name != GLOBAL_SCHEMA_NAME {
            globals.extend(family_ids(tx, &table).await?);
        } else {
            create_ids.insert(table.id);
        }
    }
    let selected = crate::capabilities::for_schema_on(&mut **tx, schema_id).await?;
    let companions = if selected_names.is_empty() {
        Vec::new()
    } else {
        selected.blueprint_export_companions(tx, schema_id).await?
    };
    expand_families(&all_local, &mut create_ids, &companions);

    let mut required_local = HashSet::new();
    let module_tables =
        crate::catalog::module_tables::processing::export_customizations(tx, schema_id).await?;
    let module_ids = sqlx::query!(
        "SELECT definition.id, definition.table_name FROM table_definitions definition
         JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
         WHERE definition.schema_id = $1 AND definition.deleted = FALSE",
        schema_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?
    .into_iter()
    .map(|row| (row.id, row.table_name))
    .collect::<HashMap<_, _>>();
    let mut queue = create_ids.iter().copied().collect::<Vec<_>>();
    queue.extend(module_ids.keys().copied());
    if selected_names.is_empty() && profile_name != GLOBAL_SCHEMA_NAME {
        // A shared root may own a profile-specific action even when no
        // local table has a foreign key to it.
        let roots = sqlx::query_scalar::<_, i64>(
            "SELECT d.id FROM record_version_hooks h JOIN active_table_definitions d ON d.id = h.table_id
             WHERE h.schema_id = $1 AND d.is_global AND (h.manual OR cardinality(h.buttons) > 0 OR h.script <> '')
               AND NOT EXISTS (SELECT 1 FROM table_storage_bindings WHERE table_definition_id = d.id)",
        ).bind(schema_id).fetch_all(&mut **tx).await.map_err(crate::error::database)?;
        for root in roots {
            let table = load_source_table_by_id(tx, root).await?;
            globals.insert(root);
            globals.extend(family_ids(tx, &table).await?);
        }
    }
    queue.extend(globals.iter().copied());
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
            let target_metadata = sqlx::query!(
                r#"SELECT definition.table_name, definition.table_kind AS "table_kind: ManagedTableKind", schema.name,
                          EXISTS (
                              SELECT 1 FROM table_storage_bindings binding
                              WHERE binding.table_definition_id = definition.id
                          ) AS "has_storage_binding!"
                   FROM table_definitions definition
                   JOIN schemas schema ON schema.id = definition.schema_id
                   WHERE definition.id = $1"#,
                target_id,
            )
            .fetch_optional(&mut **tx)
            .await
            .map_err(internal("Failed to inspect blueprint dependency"))?
            .map(|row| (row.table_name, row.table_kind, row.name, row.has_storage_binding));
            let Some((target_name, target_kind, target_schema, has_storage_binding)) = target_metadata else {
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
            if target_kind != ManagedTableKind::Dynamic
                && !(target_kind == ManagedTableKind::SystemEditable && !has_storage_binding)
            {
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
        tables.push((id, declare_table(tx, id, create_ids.contains(&id)).await?));
    }
    let mut global_ids = globals.into_iter().collect::<Vec<_>>();
    global_ids.sort_unstable();
    for id in global_ids {
        tables.push((id, declare_table(tx, id, false).await?));
    }
    tables.sort_by(|(_, left), (_, right)| {
        (left.global, &left.name).cmp(&(right.global, &right.name))
    });
    let declarations = tables
        .iter()
        .map(|(_, table)| table.clone())
        .collect::<Vec<_>>();
    for (id, table) in &mut tables {
        declare_child_presentation(tx, schema_id, *id, table, &declarations).await?;
    }
    let included = tables.iter().map(|(id, _)| *id).collect::<Vec<_>>();
    let version_actions = sqlx::query_as::<_, (String, bool, bool, Vec<String>, String)>(
        "SELECT d.table_name, d.is_global, h.manual, h.buttons, h.script
         FROM record_version_hooks h JOIN active_table_definitions d ON d.id = h.table_id
         WHERE h.schema_id = $1 AND (h.manual OR cardinality(h.buttons) > 0 OR h.script <> '')
           AND (d.id = ANY($2) OR ($3 AND EXISTS (SELECT 1 FROM table_storage_bindings WHERE table_definition_id = d.id)))
         ORDER BY d.is_global, d.table_name",
    ).bind(schema_id).bind(&included).bind(selected_names.is_empty())
        .fetch_all(&mut **tx).await.map_err(crate::error::database)?
        .into_iter().map(|(table, global, manual, buttons, script)| {
            common::blueprint::VersionActions { table, global, manual, buttons, script }
        }).collect();
    let mut tables = tables
        .into_iter()
        .map(|(_, table)| table)
        .collect::<Vec<_>>();
    // A child rule opens a record in a table of its own; when the blueprint
    // leaves that table out, the rule has nothing to open and stays behind.
    let names = tables
        .iter()
        .map(|table| canonical_table_name(&table.name))
        .collect::<HashSet<_>>();
    for table in &mut tables {
        table.carry.retain(|transfer| match &transfer.destination {
            common::carry::CarryDestination::Child { table, .. } => {
                names.contains(&canonical_table_name(table))
            }
            _ => true,
        });
    }

    let profile = load_profile_contract(
        tx,
        schema_id,
        &create_ids.iter().copied().collect::<Vec<_>>(),
    )
    .await?;
    let modules = selected.ids()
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
        version_actions,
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
    let schema_id: i64 = crate::catalog::repo::tables::schema_id_by_id(&mut **tx, id)
        .await
        .and_then(crate::catalog::repo::required)
        .map_err(internal("Failed to read table scope"))?;
    let modules = if contract.global {
        crate::capabilities::for_profile_on(&mut **tx, GLOBAL_SCHEMA_NAME).await?
    } else {
        crate::capabilities::for_schema_on(&mut **tx, schema_id).await?
    };
    let recipe = recipe::load(tx, id)
        .await?
        .ok_or_else(|| export_error(&contract.name, "it has no saved recipe"))?;
    let mut table = declare_from_recipe(&contract, recipe, &modules)?;
    table.carry = crate::table_definition::carry_rules::load(&mut **tx, &[id], None)
        .await?
        .remove(&id)
        .unwrap_or_default();
    table.interactions = crate::table_interaction::repo::load_for_table(&mut **tx, id).await?;
    if !contract.scripts.is_empty() {
        let naming = ScriptNaming::load(tx, schema_id, id).await?;
        for script in &contract.scripts {
            let source = naming.to_alias(&script.script)?;
            table.scripts.push(ScriptDeclaration {
                column: naming.own_column_to_alias(&script.target_column)?,
                display_equation: ScriptDeclaration::declared_equation(
                    script.display_equation.as_deref(),
                    &source,
                ),
                script: source,
                description: script.description.clone(),
                enforcement: script.enforcement,
            });
        }
        // By the name people see: the stored order follows internal names,
        // which differ between a table and its imported copy.
        table
            .scripts
            .sort_by_key(|script| canonical_alias(&script.column));
    }
    check_recipe(&contract, &table, &modules)?;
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

/// The columns a created table has, as the catalog holds them.
fn catalog_columns(contract: &TableContract) -> Result<Vec<CreatedColumn>, Status> {
    let stored: Vec<models::ColumnDeclaration> =
        serde_json::from_value(contract.columns_json.clone())
            .map_err(|error| export_error(&contract.name, error))?;
    Ok(contract
        .columns
        .iter()
        .map(|column| CreatedColumn {
            name: column.display_name.clone(),
            field_type: column.field_type.clone(),
            required: stored.iter().any(|stored| {
                canonical_alias(&stored.name) == canonical_alias(&column.display_name)
                    && stored.required
            }),
            currency: column.currency.clone(),
        })
        .collect())
}

/// Declares the saved creation inputs with the catalog's current settings.
/// Scripts are added by the caller, which can read the profile's names.
fn declare_from_recipe(
    contract: &TableContract,
    recipe: TableRecipe,
    modules: &CapabilityRegistry,
) -> Result<TableDeclaration, Status> {
    let by_physical = contract
        .columns
        .iter()
        .map(|column| (column.physical_name.as_str(), column))
        .collect::<HashMap<_, _>>();
    let mut lifecycle_policy = contract.lifecycle_policy.clone();
    if let Some(physical) = &mut lifecycle_policy.owner_link_column {
        let column = by_physical.get(physical.as_str()).ok_or_else(|| {
            export_error(&contract.name, format!("unknown lifecycle link column {physical}"))
        })?;
        *physical = column.display_name.clone();
    }
    if let Some(physical) = &mut lifecycle_policy.closed_period_date_column {
        let column = by_physical.get(physical.as_str()).ok_or_else(|| {
            export_error(&contract.name, format!("unknown period date column {physical}"))
        })?;
        *physical = column.display_name.clone();
    }
    for physical in std::mem::take(&mut lifecycle_policy.nonnegative_ledger_columns) {
        let column = by_physical.get(physical.as_str()).ok_or_else(|| {
            export_error(&contract.name, format!("unknown restricted ledger column {physical}"))
        })?;
        lifecycle_policy.nonnegative_ledger_columns.insert(column.display_name.clone());
    }
    let mut qr_input_config = contract.qr_input_config.clone();
    for mapping in &mut qr_input_config.field_mappings {
        let column = by_physical.get(mapping.column_name.as_str()).ok_or_else(|| {
            export_error(
                &contract.name,
                format!("unknown QR mapping column {}", mapping.column_name),
            )
        })?;
        mapping.column_name = column.display_name.clone();
    }
    qr_input_config = qr_input_config.normalized();
    let mut table = TableDeclaration {
        name: contract.name.clone(),
        global: contract.global,
        create: contract.create,
        root_table: contract.root_table.clone(),
        default_currency: contract.default_currency.clone(),
        columns: recipe.columns,
        generated_aliases: recipe.generated_aliases,
        unique_groups: contract.unique_groups.clone(),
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
            .filter(|column| !column.option_aliases.is_empty()
                && crate::column_types::registry::program_options(&column.field_type).is_none())
            .map(|column| (column.display_name.clone(), column.option_aliases.clone()))
            .collect(),
        validations: Vec::new(),
        scripts: Vec::new(),
        carry: Vec::new(),
        interactions: Vec::new(),
        lifecycle_policy,
        qr_input_config,
        ui_helper: contract.ui_helper.normalized(),
    };

    let expanded = expand_creation(&table, &table.columns, modules, &|column| {
        catalog_linked_source(contract, &column.name)
    })
    .map_err(|error| export_error(&contract.name, error.message()))?;
    let created_required = |name: &str| {
        expanded.iter().any(|column| {
            canonical_alias(&column.definition.name) == canonical_alias(name)
                && column.definition.required
        })
    };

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
            crate::table_validation::config::field_validation_changes(&column.field_type, &base, &stored_validation)?;
        if !changes.is_empty() || validation.locked {
            table.validations.push(ValidationDeclaration {
                column: column.display_name.clone(),
                changes,
                locked: validation.locked,
            });
        }
    }
    table.validations.sort_by_key(|rule| canonical_alias(&rule.column));
    Ok(table)
}

/// A column type as two tables agree on it: a link by the table it reaches.
fn comparable_type(field_type: &FieldType) -> String {
    match field_type.link_target() {
        Some(target) => format!("link({})", canonical_table_name(target)),
        None => field_type.to_string().to_ascii_lowercase(),
    }
}

/// Expanding the saved recipe must give back the columns the catalog has.
fn check_recipe(
    contract: &TableContract,
    table: &TableDeclaration,
    modules: &CapabilityRegistry,
) -> Result<(), Status> {
    let expected = expand_creation(table, &table.columns, modules, &|column| {
        catalog_linked_source(contract, &column.name)
    })
    .map_err(|error| export_error(&contract.name, error.message()))?
    .into_iter()
    .map(|column| {
        (
            canonical_alias(&column.definition.name),
            comparable_type(&column.definition.field_type),
        )
    })
    .collect::<BTreeSet<_>>();
    // A generated column no recipe column made was added later by a module,
    // which makes it again on import.
    let actual = contract
        .columns
        .iter()
        .map(|column| {
            (
                column.generated_role.is_some(),
                (
                    canonical_alias(&column.display_name),
                    comparable_type(&column.field_type),
                ),
            )
        })
        .filter(|(generated, column)| !generated || expected.contains(column))
        .map(|(_, column)| column)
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
            "the saved recipe would create [{}] and leave out [{}]",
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
    let global: bool = sqlx::query_scalar!("SELECT is_global FROM table_definitions WHERE id = $1 AND deleted = FALSE", id)
        .fetch_one(&mut **tx)
        .await
        .map_err(internal("Failed to read table scope"))?;
    let root_table = match table.root_table_definition_id {
        Some(root) => Some(
            sqlx::query_scalar!("SELECT table_name FROM table_definitions WHERE id = $1", root)
                .fetch_one(&mut **tx)
                .await
                .map_err(internal("Failed to read family root"))?,
        ),
        None => None,
    };
    let mappings = load_column_mappings(tx, id).await?;
    let mut columns = Vec::new();
    for mapping in mappings {
        let mut option_aliases = sqlx::query!(
            r#"SELECT alias.canonical_value, alias.display_alias
               FROM column_option_value_aliases alias
               JOIN table_definition_columns column_meta ON column_meta.id = alias.column_id
               WHERE column_meta.table_definition_id = $1 AND column_meta.physical_name = $2
               ORDER BY alias.canonical_value"#,
            id,
            mapping.physical_name,
        )
        .fetch_all(&mut **tx)
        .await
        .map_err(internal("Failed to load option aliases"))?
        .into_iter()
        .map(|row| OptionAliasContract {
            canonical_value: row.canonical_value,
            display_alias: row.display_alias,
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
    let mut links = sqlx::query!(
        r#"SELECT source_column.physical_name, target.table_name, target.is_global, link.mode
           FROM table_definition_links link
           JOIN table_definition_columns source_column ON source_column.id = link.column_id
           JOIN table_definitions target ON target.id = link.linked_table_id
           WHERE link.source_table_id = $1 ORDER BY source_column.physical_name"#,
        id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(internal("Failed to load blueprint links"))?
    .into_iter()
    .map(|row| Ok(LinkContract {
        mode: LinkMode::try_from(i32::from(row.mode)).map_err(crate::error::internal)?,
        physical_column: row.physical_name,
        target_table: row.table_name,
        target_global: row.is_global,
    }))
    .collect::<Result<Vec<_>, Status>>()?;
    links.sort();
    let mut projections = sqlx::query!(
        r#"SELECT output.physical_name AS output_physical, link_column.physical_name AS link_physical,
                  source_column.physical_name AS source_physical, projection.mode, projection.overridable
           FROM table_definition_link_projections projection
           JOIN table_definition_columns output ON output.id = projection.output_column_id
           JOIN table_definition_columns link_column ON link_column.id = projection.link_column_id
           JOIN table_definition_columns source_column ON source_column.id = projection.source_column_id
           WHERE output.table_definition_id = $1 ORDER BY output.physical_name"#,
        id,
    ).fetch_all(&mut **tx).await.map_err(internal("Failed to load blueprint projections"))?
        .into_iter().map(|row| Ok(ProjectionContract {
            output_physical_column: row.output_physical, link_physical_column: row.link_physical,
            source_physical_column: row.source_physical,
            mode: LinkMode::try_from(i32::from(row.mode)).map_err(crate::error::internal)?,
            overridable: row.overridable,
        })).collect::<Result<Vec<_>, Status>>()?;
    projections.sort();
    let validations = sqlx::query!("SELECT data_key, config, locked FROM table_validation_rules WHERE table_def_id = $1 ORDER BY data_key", id)
        .fetch_all(&mut **tx).await.map_err(internal("Failed to load blueprint validations"))?
        .into_iter().map(|row| ValidationContract { data_key: row.data_key, config: row.config, locked: row.locked }).collect();
    let scripts = sqlx::query!(
        "SELECT target_column, target_column_type, script, description, display_equation, enforcement FROM table_scripts WHERE table_definitions_id = $1 ORDER BY target_column",
        id,
    ).fetch_all(&mut **tx).await.map_err(internal("Failed to load blueprint scripts"))?
        .into_iter().map(|row| Ok(ScriptContract {
            target_column: row.target_column,
            target_column_type: FieldType::parse(&row.target_column_type)
                .map_err(crate::error::internal)?,
            script: row.script, description: row.description,
            display_equation: row.display_equation,
            enforcement: common::blueprint::ScriptEnforcement::try_from(row.enforcement)
                .map_err(crate::error::internal)?,
        })).collect::<Result<Vec<_>, Status>>()?;
    let lifecycle_policy =
        crate::table_definition::lifecycle_policy::load_table_lifecycle_policy(&mut **tx, id)
            .await?;
    let qr_input_config =
        crate::table_definition::qr_input_config::load_table_qr_input_config(&mut **tx, id)
            .await?;
    let ui_helper =
        crate::table_definition::ui_helper::load_table_ui_helper_public_in_tx(tx, id).await?;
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
        unique_groups: super::super::unique_groups::load(tx, id).await?,
        row_display_columns: table.row_display_columns,
        default_currency: table.default_currency,
        columns,
        links,
        projections,
        ledger_postings: crate::ledgers::posting::export(tx, id).await?,
        validations,
        scripts,
        lifecycle_policy,
        qr_input_config,
        ui_helper,
        settings,
    })
}

async fn load_profile_contract(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table_ids: &[i64],
) -> Result<ProfileContract, Status> {
    let row = sqlx::query!(
        "SELECT description, is_active
        FROM schemas
        WHERE id = $1",
        schema_id,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(internal("Failed to load profile settings"))?;
    Ok(ProfileContract {
        description: row.description,
        is_active: row.is_active.unwrap_or(true),
        settings: crate::capabilities::registry()
            .export_profile_blueprint(tx, schema_id, table_ids)
            .await?,
    })
}

/// Whether anything in the blueprint besides plain row links depends on the
/// columns of `kept`. Deliberately conservative: scripts, reports and module
/// tables that mention the table, or a link column pointing to it, count as
/// reading it.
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
    prospective.validate_dependencies()?;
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
        let modules = if table.global && target != GLOBAL_SCHEMA_NAME {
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
            if has_option_settings(table) {
                for column in crate::catalog::repo::columns::by_table(&mut **tx, id).await? {
                    validate_option_settings(table, &column.display_name, &column.field_type)?;
                }
            }
            let (completion, detail, differences) = match declare_table(tx, id, table.create).await
            {
                Ok(actual) => {
                    let actual = without_child_presentation(&actual, &blueprint.tables);
                    let expected = with_resolved_currencies(
                        &without_child_presentation(table, &blueprint.tables),
                        &actual,
                    );
                    match reuse_completion(&expected, &actual) {
                        Some(completion) => match filled_script_column(tx, id, &completion.1).await? {
                            Some(column) => (
                                None,
                                format!("column {column} already has values and cannot accept a formula"),
                                None,
                            ),
                            None => (Some(completion), String::new(), None),
                        },
                        None => (
                            None,
                            declaration_difference(&expected, &actual),
                            Some(table_differences(&expected, &actual)),
                        ),
                    }
                }
                Err(error) => (None, error.message().to_string(), None),
            };
            if let Some((validations, scripts, interactions)) = completion {
                TableImportOperation::Reuse {
                    id,
                    validations,
                    scripts,
                    interactions,
                }
            } else if keep_requested {
                kept = true;
                TableImportOperation::Reuse {
                    id,
                    validations: Vec::new(),
                    scripts: Vec::new(),
                    interactions: Vec::new(),
                }
            } else {
                TableImportOperation::Conflict {
                    detail,
                    differences,
                }
            }
        } else if table.global {
            let local_conflict = sqlx::query_scalar!(
                r#"SELECT EXISTS (SELECT 1 FROM table_definitions WHERE canonical_table_name = $1 AND is_global = FALSE AND deleted = FALSE) AS "exists!""#,
                canonical_table_name(&table.name),
            ).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            if local_conflict {
                TableImportOperation::Conflict {
                    detail: "a local table already uses this globally reserved name".into(),
                    differences: None,
                }
            } else {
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
            TableImportOperation::Create
        };
        let (kind, detail) = match &operation {
            TableImportOperation::Create => (BlueprintActionKind::Create, "table is missing"),
            TableImportOperation::Reuse { .. } if operation.needs_completion() => (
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

    actions.extend(missing_link_targets(tx, blueprint).await?);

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

/// Outside the blueprint, a local table's link reaches a table every profile
/// gets, which is a customized module table or a provisioned system table, or
/// a shared table the destination already has.
async fn missing_link_targets(
    tx: &mut Transaction<'_, Postgres>,
    blueprint: &Blueprint,
) -> Result<Vec<ActionRecord>, Status> {
    let mut missing = Vec::new();
    let mut external = HashMap::new();
    let need_types = blueprint.tables.iter().any(has_option_settings);
    for table in blueprint.tables.iter().filter(|table| !table.global) {
        for target in table.link_targets() {
            let provided = find_declaration(&blueprint.tables, false, target).is_some()
                || blueprint.module_tables.iter().any(|module_table| {
                    canonical_table_name(&module_table.table) == canonical_table_name(target)
                })
                || is_provisioned_profile_system_table(true, target)
                || is_provisioned_profile_system_table(false, target);
            if provided { continue }
            let key = (true, canonical_table_name(target));
            if external.contains_key(&key) { continue }
            if let Some(id) = find_global_table(tx, target).await? {
                if !need_types { continue }
                let columns = crate::catalog::repo::columns::by_table(&mut **tx, id).await?;
                external.insert(key, columns.into_iter()
                    .map(|column| (canonical_alias(&column.display_name), column.field_type)).collect());
            } else {
                missing.push(action(
                    BlueprintActionKind::Conflict,
                    format!("global/{target}"),
                    crate::i18n::text_args(
                        "server-extra-ca56fc175d47",
                        &[("v0", table.name.clone()), ("v1", target.to_owned())],
                    ),
                ));
            }
        }
    }
    if !external.is_empty() {
        validate_declared_options(&blueprint.tables, external)?;
    }
    Ok(missing)
}

/// A declaration with the currencies it leaves to creation filled in as the
/// existing table resolved them. Creation stores the profile's currency as an
/// omitted table default, and gives that default to every column declared
/// without one, so an omitted currency matches the resolved one. A script's
/// display equation is compared as a blueprint records it, so one spelling
/// out the suggested equation matches the stored suggestion. Interaction
/// rules are compared in the order they are checked, as they are stored.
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
    for script in &mut resolved.scripts {
        script.display_equation = ScriptDeclaration::declared_equation(
            script.display_equation.as_deref(),
            &script.script,
        );
    }
    crate::table_interaction::repo::sort_rules(&mut resolved.interactions);
    resolved
}

type ReuseCompletion = (
    Vec<ValidationDeclaration>,
    Vec<ScriptDeclaration>,
    Vec<common::interaction::TableInteractionRule>,
);

/// The validations, scripts, and interactions an existing table lacks, when
/// everything else about it is what the blueprint declares. A table the
/// blueprint creates may gain validations, scripts, and interactions; one it
/// only depends on must match exactly.
fn reuse_completion(
    expected: &TableDeclaration,
    actual: &TableDeclaration,
) -> Option<ReuseCompletion> {
    let mut completed = actual.clone();
    completed.create = expected.create;
    if completed.ui_helper.canonical_eq(&expected.ui_helper) {
        completed.ui_helper = expected.ui_helper.clone();
    }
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
        || actual
            .interactions
            .iter()
            .any(|rule| !expected.interactions.contains(rule))
    {
        return None;
    }
    completed.scripts = expected.scripts.clone();
    completed.validations = expected.validations.clone();
    completed.interactions = expected.interactions.clone();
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
            expected
                .interactions
                .iter()
                .filter(|item| !actual.interactions.contains(item))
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
    crate::catalog::repo::profiles::id_by_name_for_update(&mut **tx, target)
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
        (expected.indexes != actual.indexes || expected.unique_groups != actual.unique_groups, BlueprintTablePart::Indexes),
        (
            expected.lifecycle_policy != actual.lifecycle_policy
                || expected.qr_input_config != actual.qr_input_config
                || !expected.ui_helper.canonical_eq(&actual.ui_helper),
            BlueprintTablePart::Settings,
        ),
        (
            expected.root_table != actual.root_table
                || expected.row_display_columns != actual.row_display_columns
                || expected.default_currency != actual.default_currency
                || expected.hidden_from_forms != actual.hidden_from_forms
                || expected.carry != actual.carry
                || expected.interactions != actual.interactions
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
        || expected.carry != actual.carry
    {
        "column presentation or option aliases differ"
    } else if expected.interactions != actual.interactions {
        "interaction rules differ"
    } else if expected.validations != actual.validations {
        "field validations differ"
    } else if expected.scripts != actual.scripts {
        "Steel scripts differ"
    } else if expected.indexes != actual.indexes || expected.unique_groups != actual.unique_groups {
        "indexes differ"
    } else if expected.lifecycle_policy != actual.lifecycle_policy {
        "lifecycle policy differs"
    } else if expected.qr_input_config != actual.qr_input_config {
        "QR input configuration differs"
    } else if !expected.ui_helper.canonical_eq(&actual.ui_helper) {
        "UI helper configuration differs"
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
    sqlx::query_scalar!(
        "SELECT id FROM table_definitions WHERE canonical_table_name = $1 AND is_global = TRUE AND deleted = FALSE",
        canonical_table_name(name),
    ).fetch_optional(&mut **tx).await
        .map_err(internal("Failed to inspect destination global table"))
}

async fn find_local_table(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    name: &str,
) -> Result<Option<i64>, Status> {
    crate::catalog::repo::tables::local_id_in_schema(&mut **tx, schema_id, name)
        .await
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

fn copy_scalar(column: &ColumnDeclaration) -> Option<&FieldType> {
    use crate::column_types::registry::CORE_COLUMN_TYPES;

    let field = column.field_type.as_ref()?;
    // A copy inherits a single stored value, without domain behaviour or ledger effects.
    (column.linked_value.is_none()
        && column.row_currency.is_none()
        && column.accounting.is_none()
        && column.exchange_rate.is_none()
        && !column.quantity_ledger
        && column.boolean_ledger.is_none()
        && column.ledger_postings.is_empty()
        && field.enum_ledger_options().is_none()
        && CORE_COLUMN_TYPES.iter().any(|spec| {
            spec.declarable && spec.projection_atomic && spec.describes(field)
        }))
    .then_some(field)
}

fn copy_currency(table: &TableDeclaration, column: &ColumnDeclaration) -> Option<String> {
    let code = column.currency.as_deref().or(table.default_currency.as_deref())?;
    crate::column_types::money::normalize_currency_code(code).ok()
}

fn copy_suggestions(
    tables: &[TableDeclaration],
    operations: &[TableImportOperation],
    kept_tables: &[bool],
) -> Vec<BlueprintCopySuggestion> {
    use crate::table_script::validation::ScriptFieldTypePolicy;

    // Parsing has already rejected duplicate table identities and column aliases.
    // A kept conflict or a partial match is not an exact source declaration.
    let mut columns = HashMap::new();
    for ((table, operation), &kept) in tables.iter().zip(operations).zip(kept_tables) {
        let eligible = match operation {
            TableImportOperation::Create => true,
            TableImportOperation::Reuse { .. } => !kept && !operation.needs_completion(),
            TableImportOperation::Conflict { .. } => false,
        };
        if table.create && eligible {
            columns.insert(table_key(table), table.columns.iter()
                .map(|column| (canonical_alias(&column.name), column))
                .collect::<HashMap<_, _>>());
        }
    }

    let table_ref = |table: &TableDeclaration| Some(BlueprintTableRef {
        name: table.name.clone(),
        global: table.global,
    });
    let mut suggestions = Vec::new();
    for (table, operation) in tables.iter().zip(operations) {
        if !matches!(operation, TableImportOperation::Create) || table.scripts.is_empty() {
            continue;
        }
        let key = table_key(table);
        let Some(local) = columns.get(&key) else { continue };
        let indexed = table.indexes.iter().chain(table.unique_groups.iter().flat_map(|group| &group.columns))
            .map(|name| canonical_alias(name)).collect::<HashSet<_>>();
        let mut targets = HashSet::new();
        let duplicates = table.scripts.iter().map(|script| canonical_alias(&script.column))
            .filter(|target| !targets.insert(target.clone())).collect::<HashSet<_>>();
        suggestions.extend(table.scripts.iter().filter_map(|script| {
            let (link_name, source_name) = common::steel::formula::direct_linked_column(&script.script)?;
            let target = canonical_alias(&script.column);
            let output = local.get(&target)?;
            let field = copy_scalar(output)?;
            if duplicates.contains(&target) || output.unique || indexed.contains(&target)
                || field.prohibits_script_target()
            {
                return None;
            }

            let link = local.get(&canonical_alias(&link_name))?;
            let FieldType::Link(name) = link.field_type.as_ref()? else { return None };
            if link.link_mode != LinkMode::Copied || link.linked_value.is_some() {
                return None;
            }
            // Resolve scope before checking eligibility. A conflicting local declaration
            // must not redirect a read to a global table of the same name.
            let source_table = find_declaration(tables, table.global, name)?;
            let source_key = table_key(source_table);
            if key == source_key {
                return None;
            }
            let source = columns.get(&source_key)?.get(&canonical_alias(&source_name))?;
            let source_field = copy_scalar(source)?;
            if source_field.prohibits_script_reference() || source_field != field
                || source.rounding != output.rounding
            {
                return None;
            }
            if *field == FieldType::Money
                && copy_currency(table, output)? != copy_currency(source_table, source)?
            {
                return None;
            }
            Some(BlueprintCopySuggestion {
                table: table_ref(table),
                column: output.name.clone(),
                link_column: link.name.clone(),
                source_table: table_ref(source_table),
                source_column: source.name.clone(),
                overridable: !script.enforcement.is_strict(),
            })
        }));
    }
    suggestions
}

// Compute advice only for the review response, outside the hashed import plan.
fn plan_response(plan: Plan, blueprint: &Blueprint) -> PlanProfileBlueprintImportResponse {
    PlanProfileBlueprintImportResponse {
        copy_suggestions: copy_suggestions(&blueprint.tables, &plan.tables, &plan.kept_tables),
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

    let module_tables = sqlx::query!(
        "SELECT definition.table_name, definition.id FROM table_definitions definition
         JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
         WHERE definition.schema_id = $1 AND definition.deleted = FALSE",
        target_schema_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    ids.extend(
        module_tables
            .into_iter()
            .map(|row| ((false, canonical_table_name(&row.table_name)), row.id)),
    );
    // Global tables may link to global module tables such as company_directory.
    let global_module_tables = sqlx::query!(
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
            .map(|row| ((true, canonical_table_name(&row.table_name)), row.id)),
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
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-extra-08960aa58ac6",
                ));
            }
        }
    }
    create_tables(tx, target, target_schema_id, &created, &mut ids).await?;
    for table in &created {
        let id = table_id(&ids, table.global, &table.name)?;
        super::super::link_conditions::restore(tx, id, &table.name, &table.columns).await?;
        recipe::save(
            tx,
            id,
            &TableRecipe {
                columns: table.columns.clone(),
                generated_aliases: without_child_presentation(table, &blueprint.tables)
                    .generated_aliases,
            },
        )
        .await?;
    }
    // What the tables really have now is what the declarations and the
    // modules' settings are checked against.
    let mut columns = CreatedTables::default();
    for (table, operation) in blueprint.tables.iter().zip(&plan.tables) {
        if let Some(id) = ids.get(&table_key(table)) {
            let contract =
                load_table_contract(tx, *id, matches!(operation, TableImportOperation::Create))
                    .await?;
            for column in &contract.columns {
                validate_option_settings(table, &column.display_name, &column.field_type)?;
            }
            columns.insert(table, catalog_columns(&contract)?);
        }
    }
    for table in &created {
        validate_declaration_references(table, &blueprint.tables, &columns)?;
    }
    crate::capabilities::registry().validate_blueprint_tables(
        &blueprint.profile.settings,
        &blueprint.tables,
        &columns,
    )?;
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
        restore_declared_settings(tx, target, id, &without_child_presentation(table, &blueprint.tables))
            .await?;
    }
    // Child reference columns exist once every table linking to theirs does.
    for (table, kept) in blueprint.tables.iter().zip(&plan.kept_tables) {
        if *kept {
            continue;
        }
        if let Some(id) = ids.get(&table_key(table)) {
            restore_child_presentation(tx, target, target_schema_id, *id, table, &blueprint.tables)
                .await?;
        }
    }
    for table in &created {
        let id = table_id(&ids, table.global, &table.name)?;
        let profile = if table.global { GLOBAL_SCHEMA_NAME } else { target };
        crate::table_definition::carry_rules::replace(tx, id, profile, &table.carry).await?;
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

    let mut script_changes = crate::table_script::operations::post::ScriptChanges::default();
    for table in &created {
        let id = table_id(&ids, table.global, &table.name)?;
        store_scripts(tx, id, &table.scripts, &mut script_changes).await?;
        if !table.lifecycle_policy.is_default() {
            crate::table_definition::lifecycle_policy::restore_lifecycle_policy_in_tx(
                tx, id, &table.lifecycle_policy,
            ).await?;
        }
    }
    // Rules name columns, so they are checked once every column exists.
    for table in &created {
        let id = table_id(&ids, table.global, &table.name)?;
        crate::table_interaction::repo::validate_rules_for_table(
            &mut **tx, id, &table.name, &table.interactions,
        )
        .await?;
        crate::table_interaction::repo::replace_for_table(tx, id, &table.interactions).await?;
    }

    let mut global_ledger_inputs_changed = globals_created > 0;
    for (table, operation) in blueprint.tables.iter().zip(&plan.tables) {
        if let TableImportOperation::Reuse {
            id,
            validations,
            scripts,
            interactions,
        } = operation
        {
            for validation in validations {
                let physical = physical_column(tx, *id, &validation.column).await?.1;
                crate::catalog::module_tables::processing::restore_validation_changes(
                    tx, *id, &physical, validation,
                )
                .await?;
            }
            store_scripts(tx, *id, scripts, &mut script_changes).await?;
            global_ledger_inputs_changed |= table.global && !scripts.is_empty();
            if !interactions.is_empty() {
                let mut merged =
                    crate::table_interaction::repo::load_for_table(&mut **tx, *id).await?;
                merged.extend(interactions.iter().cloned());
                crate::table_interaction::repo::validate_rules_for_table(
                    &mut **tx, *id, &table.name, &merged,
                )
                .await?;
                crate::table_interaction::repo::replace_for_table(tx, *id, &merged).await?;
            }
        }
    }

    for operation in &plan.module_tables {
        if let BlueprintStep::Execute(operation) = operation {
            crate::catalog::module_tables::processing::store_customization_scripts(
                tx,
                target_schema_id,
                &operation.customization,
                &mut script_changes,
            )
            .await?;
        }
    }

    crate::table_script::ledger_sources::validate(tx, target_schema_id).await?;
    if target != GLOBAL_SCHEMA_NAME && global_ledger_inputs_changed {
        let global = get_schema_id(tx, GLOBAL_SCHEMA_NAME).await?
            .ok_or_else(|| crate::error::internal("Global schema is missing"))?;
        crate::table_script::ledger_sources::validate(tx, global).await?;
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
    for rule in &blueprint.version_actions {
        let table = crate::catalog::shared::table_resolution::resolve_visible_table(
            &mut **tx, target, &rule.table,
        ).await?;
        if table.is_global != rule.global {
            return Err(export_error(&rule.table, "version actions refer to a different table scope"));
        }
        let existing = sqlx::query_as::<_, (bool, Vec<String>, String)>(
            "SELECT manual, buttons, script FROM record_version_hooks WHERE schema_id = $1 AND table_id = $2",
        ).bind(target_schema_id).bind(table.table_definition_id).fetch_optional(&mut **tx)
            .await.map_err(crate::error::database)?;
        if let Some((manual, buttons, script)) = existing {
            if manual != rule.manual || buttons != rule.buttons || script != rule.script {
                return Err(export_error(&rule.table, "existing version actions differ"));
            }
            continue;
        }
        let mut input = common::proto::kompress::tables_data::VersionHook {
            manual: rule.manual, buttons: rule.buttons.clone(), script: rule.script.clone(),
            ..Default::default()
        };
        crate::tables_data::operations::record_versions::store_hook(
            tx, target_schema_id, table.table_definition_id, &mut input,
        ).await?;
    }
    script_changes.follow(tx, Some(actor)).await?;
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
        let actual = without_child_presentation(
            &declare_table(tx, actual_id, false).await?,
            &blueprint.tables,
        );
        let mut expected =
            with_resolved_currencies(&without_child_presentation(expected, &blueprint.tables), &actual);
        expected.create = false;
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

/// Creates independent columns first, then links and source-dependent columns,
/// and finally linked values once their catalog sources exist.
async fn create_tables(
    tx: &mut Transaction<'_, Postgres>,
    target: &str,
    target_schema_id: i64,
    created: &[&TableDeclaration],
    ids: &mut crate::capabilities::BlueprintTableIds,
) -> Result<(), Status> {
    // ACCOUNTING resolves its inputs at creation. Include a linked input
    // and its link in that request, after creating the source table.
    let mut bindings = HashSet::new();
    let mut sources = HashSet::new();
    let mut needed = Vec::new();
    for &table in created {
        for binding in table.columns.iter().filter_map(|column| column.accounting.as_ref()) {
            for name in [&binding.name_column, &binding.tax_point_date_column, &binding.accounting_amount_column]
                .into_iter().flatten()
            {
                needed.push((table, name));
            }
        }
    }
    while let Some((table, name)) = needed.pop() {
        let key = canonical_alias(name);
        if !bindings.insert((table_key(table), key.clone())) { continue }
        let Some(column) = table.columns.iter().find(|c| canonical_alias(&c.name) == key) else { continue };
        if let Some(linked) = &column.linked_value {
            needed.push((table, &linked.link_column));
            let target = table.columns.iter().find(|link| canonical_alias(&link.name) == canonical_alias(&linked.link_column))
                .and_then(|link| link.field_type.as_ref()?.link_target());
            if let Some(&source) = created.iter().find(|t| target.is_some_and(|name| canonical_table_name(name) == canonical_table_name(&t.name))) {
                needed.push((source, &linked.source_column));
            }
        }
        if let Some(target) = column.field_type.as_ref().and_then(FieldType::link_target) {
            sources.insert((table_key(table), canonical_table_name(target)));
        }
    }
    let initial = |table: &TableDeclaration, column: &ColumnDeclaration| {
        bindings.contains(&(table_key(table), canonical_alias(&column.name)))
            || (column.linked_value.is_none()
                && column.exchange_rate.is_none()
                && column.field_type.as_ref().and_then(FieldType::link_target).is_none()
                && column.ledger_postings.is_empty()
                && column.row_currency.as_ref().is_none_or(|currency| {
                    matches!(&currency.fill, CurrencyFillDeclaration::Manual)
                }))
    };
    let registry = crate::capabilities::registry();
    let mut pending = created.to_vec();
    while !pending.is_empty() {
        let index = pending
            .iter()
            .position(|table| {
                pending.iter().all(|earlier| {
                    std::ptr::eq(*earlier, *table)
                        || (!registry.blueprint_creates_before(earlier, table)
                            && !sources.contains(&(table_key(table), canonical_table_name(&earlier.name))))
                })
            })
            .unwrap_or(0);
        let table = pending.remove(index);
        let columns = table
            .columns
            .iter()
            .filter(|column| initial(table, column) && column.linked_value.is_none())
            .cloned()
            .collect::<Vec<_>>();
        let modules = crate::capabilities::runtime::configuration::selection_for_creation_on(
            &mut **tx,
            scope_name(table, target),
        )
        .await?;
        let made = creation_columns(&columns, &|_| None)?;
        let mut request = table.to_request(target);
        request.columns = table.columns.iter().filter(|column| initial(table, column)).map(|column| {
            let mut definition = column.to_definition();
            definition.ledger_postings.clear();
            definition.link_conditions.clear();
            definition
        }).collect();
        request.indexes = Vec::new();
        request.unique_groups.clear();
        request.row_display_columns = Vec::new();
        request.generated_aliases = creation_aliases(table, &made, &modules)?;
        crate::table_definition::operations::link_column_projection::execute_post_table_definition_with_projections(
            tx, request, None,
        )
        .await?;
        let id = if table.global {
            find_global_table(tx, &table.name).await?
        } else {
            find_local_table(tx, target_schema_id, &table.name).await?
        }
        .ok_or_else(|| crate::error::internal(format!("Created table '{}' is missing", table.name)))?;
        ids.insert(table_key(table), id);
    }

    // A linked currency may itself be generated when the source table's
    // amounts are added. Add those before their dependants.
    let mut pending = created.to_vec();
    while !pending.is_empty() {
        let ready = pending.iter().position(|table| {
            table.columns.iter().all(|column| {
                let source = match column.row_currency.as_ref().map(|currency| &currency.fill) {
                    Some(CurrencyFillDeclaration::DefaultFromSource { source }
                        | CurrencyFillDeclaration::LockedToSource { source }) => source,
                    _ => return true,
                };
                let target = table.columns.iter()
                    .find(|link| canonical_alias(&link.name) == canonical_alias(&source.link_column))
                    .and_then(|link| link.field_type.as_ref()?.link_target());
                !pending.iter().any(|other| target.is_some_and(|name| {
                    canonical_table_name(name) == canonical_table_name(&other.name)
                        && other.columns.iter().any(|amount| amount.row_currency.as_ref().is_some_and(|currency| {
                            canonical_alias(&currency.column) == canonical_alias(&source.source_column)
                        }))
                }))
            })
        }).unwrap_or(0);
        let table = pending.remove(ready);
        let columns = table
            .columns
            .iter()
            .filter(|column| column.linked_value.is_none() && column.exchange_rate.is_none() && !initial(table, column))
            .cloned()
            .collect::<Vec<_>>();
        if !columns.is_empty() {
            add_columns(tx, target, table, &columns, None).await?;
        }
    }

    let mut pending = created
        .iter()
        .flat_map(|table| {
            order_linked(&table.columns)
                .into_iter()
                .filter(move |column| !initial(table, column))
                .chain(table.columns.iter().filter(|column| column.exchange_rate.is_some()))
                .map(move |column| (*table, column))
        })
        .collect::<Vec<_>>();
    while !pending.is_empty() {
        let mut added_any = false;
        let mut waiting = Vec::new();
        for (table, column) in pending {
            let id = table_id(ids, table.global, &table.name)?;
            // Either binding may itself be generated by a linked value.
            if let Some(rate) = &column.exchange_rate {
                let stored = sqlx::query_scalar!("SELECT columns FROM table_definitions WHERE id = $1", id)
                    .fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
                let stored: Vec<models::ColumnDeclaration> = serde_json::from_value(stored).map_err(crate::error::internal)?;
                let Some((currency, basis)) = crate::column_types::exchange_rate::bound_columns(rate, &stored) else {
                    waiting.push((table, column));
                    continue;
                };
                let modules = crate::capabilities::for_profile_on(&mut **tx, target).await?;
                let made = creation_columns(std::slice::from_ref(column), &|_| None)?;
                let aliases = creation_aliases(table, &made, &modules)?;
                let expanded = models::expand_generated_columns_with_modules(
                    made, &models::GeneratedAliases::new(&aliases)?, &modules,
                )?;
                for mut output in expanded {
                    output.generated_from = Some(match output.generated_role {
                        Some(models::companion_role::EXCHANGE_RATE) => currency.to_owned(),
                        Some(models::companion_role::EXCHANGE_RATE_DATE) => basis.to_owned(),
                        _ => return Err(crate::column_types::exchange_rate::invalid_definition()),
                    });
                    crate::table_definition::operations::add_table_columns::add_generated_column(
                        tx, target, &table.name, output,
                    ).await?;
                }
                recipe::record_added(tx, id, &[column.to_definition()], &aliases).await?;
                added_any = true;
                continue;
            }
            let linked = column.linked_value.as_ref().unwrap();
            let source = catalog_source(tx, id, &linked.link_column, &linked.source_column).await?;
            if let Some(source) = source {
                add_columns(
                    tx,
                    target,
                    table,
                    std::slice::from_ref(column),
                    Some(source),
                )
                .await?;
                added_any = true;
            } else {
                waiting.push((table, column));
            }
        }
        pending = waiting;
        if !added_any {
            if pending.iter().any(|(_, column)| column.exchange_rate.is_some()) {
                return Err(crate::column_types::exchange_rate::invalid_definition());
            }
            let (table, column) = pending[0];
            // Let creation report the missing source or dependency cycle.
            add_columns(tx, target, table, std::slice::from_ref(column), None).await?;
            break;
        }
    }

    for table in created {
        let id = table_id(ids, table.global, &table.name)?;
        // A posting can use a projected target link or date created in the last batch.
        if table.columns.iter().any(|column| !column.ledger_postings.is_empty()) {
            let stored = crate::catalog::repo::tables::columns_by_id(&mut **tx, id)
                .await.and_then(crate::catalog::repo::required).map_err(crate::error::internal)?;
            let mut columns = crate::table_script::validation::read_columns(stored)?;
            for source in table.columns.iter().filter(|column| !column.ledger_postings.is_empty()) {
                let column = columns.iter_mut()
                    .find(|column| canonical_alias(&column.name) == canonical_alias(&source.name))
                    .ok_or_else(|| crate::error::internal("Missing blueprint posting source"))?;
                column.ledger_postings = source.to_definition().ledger_postings;
            }
            let postings = crate::ledgers::posting::declared(&columns, table.global)?;
            crate::ledgers::posting::record_declared(tx, id, &postings, &columns).await?;
        }
        restore_column_order(tx, target, table, id).await?;
        if let Some(root) = &table.root_table {
            let root_id = table_id(ids, table.global, root)?;
            sqlx::query!(
                "UPDATE table_definitions SET root_table_definition_id = $2 WHERE id = $1",
                id,
                root_id,
            )
            .execute(&mut **tx)
            .await
            .map_err(internal("Failed to restore table family"))?;
        }
        if !table.row_display_columns.is_empty() {
            let mut physical = Vec::with_capacity(table.row_display_columns.len());
            for name in &table.row_display_columns {
                physical.push(physical_column(tx, id, name).await?.1);
            }
            crate::table_definition::operations::set_row_display_columns::store_row_display_columns(
                tx, id, physical, false,
            )
            .await?;
        }
        if !table.unique_groups.is_empty() {
            super::super::unique_groups::replace(tx, id, scope_name(table, target),
                &table.name, table.unique_groups.clone()).await?;
        }
        if !table.indexes.is_empty() {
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
    }

    // Generate reverse links after declared columns have claimed their names and order.
    for table in created {
        let id = table_id(ids, table.global, &table.name)?;
        child_references::sync_for_child_table(tx, id).await?;
    }
    Ok(())
}

/// Reads a linked value's source only once both catalog columns and the link exist.
async fn catalog_source(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    link_column: &str,
    source_column: &str,
) -> Result<Option<LinkedSource>, Status> {
    let links = sqlx::query!(
        "SELECT column_meta.display_name, link.linked_table_id
         FROM table_definition_columns column_meta
         JOIN table_definition_links link ON link.column_id = column_meta.id
         WHERE column_meta.table_definition_id = $1",
        table_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(internal("Failed to load linked value link"))?;
    let Some(linked_table_id) = links
        .into_iter()
        .find(|link| canonical_alias(&link.display_name) == canonical_alias(link_column))
        .map(|link| link.linked_table_id)
    else {
        return Ok(None);
    };
    let columns = sqlx::query!(
        "SELECT display_name, field_type, currency,
                currency_column, currency_fill, currency_source_link, currency_source_column
         FROM table_definition_columns
         WHERE table_definition_id = $1 AND child_link_column_id IS NULL",
        linked_table_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(internal("Failed to load linked value source"))?;
    let Some(row) = columns.into_iter().find(|row| {
        canonical_alias(&row.display_name) == canonical_alias(source_column)
    }) else {
        return Ok(None);
    };
    Ok(Some(LinkedSource {
        field_type: models::decode_field_type(&row.field_type, "field_type").map_err(crate::error::internal)?,
        currency: row.currency,
        row_money: crate::column_types::row_currency::decode(
            row.currency_column,
            row.currency_fill,
            row.currency_source_link,
            row.currency_source_column,
        )
        .map_err(crate::error::internal)?
        .is_row_money(),
    }))
}

/// Puts the columns of a table made in steps in the order creating it at
/// once gives them, which is the order its declaration expands into.
async fn restore_column_order(
    tx: &mut Transaction<'_, Postgres>,
    target: &str,
    table: &TableDeclaration,
    id: i64,
) -> Result<(), Status> {
    let contract = load_table_contract(tx, id, true).await?;
    let modules = crate::capabilities::runtime::configuration::selection_for_creation_on(
        &mut **tx,
        scope_name(table, target),
    )
    .await?;
    let expanded = expand_creation(table, &table.columns, &modules, &|column| {
        catalog_linked_source(&contract, &column.name)
    })?;
    let position = |name: &str| {
        expanded
            .iter()
            .position(|column| canonical_alias(&column.definition.name) == canonical_alias(name))
            .unwrap_or(usize::MAX)
    };
    let stored = sqlx::query!(
        r#"SELECT id, display_name FROM table_definition_columns
           WHERE table_definition_id = $1
             AND (scope_schema_id IS NULL OR scope_schema_id = (SELECT id FROM schemas WHERE name = $2))
           ORDER BY scope_schema_id IS NOT NULL, ordinal"#,
        id,
        scope_name(table, target),
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(internal("Failed to load imported columns"))?
    .into_iter()
    .map(|row| (row.id, row.display_name))
    .collect::<Vec<_>>();
    let mut ordered = stored.clone();
    ordered.sort_by_key(|(_, name)| position(name));
    if ordered == stored {
        return Ok(());
    }
    let expected_row_version =
        crate::catalog::repo::tables::row_revision_by_id(&mut **tx, id)
            .await
            .and_then(crate::catalog::repo::required)
            .map_err(internal("Failed to read table revision"))?;
    crate::table_definition::operations::set_column_presentation::execute_set_column_presentation(
        tx,
        scope_name(table, target),
        &table.name,
        expected_row_version,
        ordered
            .into_iter()
            .map(|(column_id, alias)| {
                common::proto::kompress::table_definition::ColumnPresentation { column_id, alias }
            })
            .collect(),
        None,
    )
    .await?;
    Ok(())
}

/// Adds one batch with only the generated aliases belonging to that batch.
async fn add_columns(
    tx: &mut Transaction<'_, Postgres>,
    target: &str,
    table: &TableDeclaration,
    columns: &[ColumnDeclaration],
    source: Option<LinkedSource>,
) -> Result<(), Status> {
    let scope = scope_name(table, target);
    let modules =
        crate::capabilities::runtime::configuration::selection_for_creation_on(&mut **tx, scope)
            .await?;
    let generated_aliases = if columns.iter().any(|column| column.linked_value.is_some())
        && source.is_none()
    {
        Vec::new()
    } else {
        let made = creation_columns(columns, &|_| source.clone())?;
        creation_aliases(table, &made, &modules)?
    };
    crate::table_definition::operations::link_column_projection::execute_add_table_columns_with_projections(
        tx,
        AddTableColumnsRequest {
            nonnegative_ledger_columns: Vec::new(),
            profile_name: scope.to_owned(),
            table_name: table.name.clone(),
            columns: columns.iter().map(|column| {
                let mut definition = column.to_definition();
                definition.ledger_postings.clear();
                definition.link_conditions.clear();
                definition
            }).collect(),
            indexes: Vec::new(),
            generated_aliases,
        },
        ChildReferenceCreation::Deferred,
    )
    .await?;
    Ok(())
}

fn scope_name<'a>(table: &TableDeclaration, target: &'a str) -> &'a str {
    if table.global {
        GLOBAL_SCHEMA_NAME
    } else {
        target
    }
}

/// A column of a table by its display name: its id and physical name.
async fn physical_column(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    name: &str,
) -> Result<(i64, String), Status> {
    let name = canonical_alias(name);
    sqlx::query!(
        "SELECT id, physical_name, display_name FROM table_definition_columns WHERE table_definition_id = $1 AND child_link_column_id IS NULL",
        table_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(internal("Failed to load imported columns"))?
    .into_iter()
    .find(|column| canonical_alias(&column.display_name) == name)
    .map(|column| (column.id, column.physical_name))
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
            crate::catalog::repo::tables::row_revision_by_id(&mut **tx, table_id)
                .await
                .and_then(crate::catalog::repo::required)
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
    for validation in &table.validations {
        let (_, physical) = physical_column(tx, table_id, &validation.column).await?;
        crate::catalog::module_tables::processing::restore_validation_changes(
            tx, table_id, &physical, validation,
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
    if !table.qr_input_config.is_default() {
        crate::table_definition::qr_input_config::restore_qr_input_config_in_tx(
            tx,
            table_id,
            &table.qr_input_config,
        )
        .await?;
    }
    if !table.ui_helper.is_default() {
        crate::table_definition::ui_helper::restore_ui_helper_in_tx(
            tx,
            table_id,
            &table.ui_helper,
        )
        .await?;
    }
    Ok(())
}

/// Adds to a table's declaration how the profile sees the child reference
/// columns the blueprint's links make on it: their names when they were
/// renamed, and which are hidden from forms.
async fn declare_child_presentation(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table_id: i64,
    table: &mut TableDeclaration,
    tables: &[TableDeclaration],
) -> Result<(), Status> {
    let keys = implied_children(tables, table)
        .into_iter()
        .map(|child| canonical_alias(&child.key))
        .collect::<HashSet<_>>();
    if keys.is_empty() {
        return Ok(());
    }
    for column in child_references::load_in_scope(&mut **tx, &[table_id], schema_id).await? {
        let key =
            child_references::blueprint_name(&column.child_table_name, &column.child_link_column);
        if !keys.contains(&canonical_alias(&key)) {
            continue;
        }
        let renamed = column.display_name != child_references::plain_name(&column.child_table_name)
            && column.display_name != key;
        if renamed {
            table
                .generated_aliases
                .insert(key.clone(), column.display_name.clone());
        }
        if column.hidden_from_forms {
            table
                .hidden_from_forms
                .push(if renamed { column.display_name } else { key });
        }
    }
    Ok(())
}

/// Names and hides the child reference columns a table's declaration speaks
/// of, as the destination profile sees them.
async fn restore_child_presentation(
    tx: &mut Transaction<'_, Postgres>,
    target: &str,
    target_schema_id: i64,
    table_id: i64,
    table: &TableDeclaration,
    tables: &[TableDeclaration],
) -> Result<(), Status> {
    let implied = implied_children(tables, table);
    if implied.is_empty() {
        return Ok(());
    }
    let keys = implied
        .iter()
        .map(|child| canonical_alias(&child.key))
        .collect::<HashSet<_>>();
    let key_of = |column: &child_references::ChildReferenceColumn| {
        child_references::blueprint_name(&column.child_table_name, &column.child_link_column)
    };
    let columns = child_references::load_in_scope(&mut **tx, &[table_id], target_schema_id)
        .await?
        .into_iter()
        .filter(|column| keys.contains(&canonical_alias(&key_of(column))))
        .collect::<Vec<_>>();
    let renames = columns
        .iter()
        .filter_map(|column| {
            let key = canonical_alias(&key_of(column));
            table
                .generated_aliases
                .iter()
                .find(|(generated, _)| canonical_alias(generated) == key)
                .filter(|(_, alias)| **alias != column.display_name)
                .map(|(_, alias)| (column.column_id, alias.clone()))
        })
        .collect::<HashMap<_, _>>();
    if !renames.is_empty() {
        let stored = sqlx::query!(
            r#"SELECT id, display_name FROM table_definition_columns
               WHERE table_definition_id = $1
                 AND (scope_schema_id IS NULL OR scope_schema_id = $2)
               ORDER BY scope_schema_id IS NOT NULL, ordinal"#,
            table_id,
            target_schema_id,
        )
        .fetch_all(&mut **tx)
        .await
        .map_err(internal("Failed to load imported columns"))?
        .into_iter()
        .map(|row| (row.id, row.display_name))
        .collect::<Vec<_>>();
        let expected_row_version = row_revision(tx, table_id).await?;
        crate::table_definition::operations::set_column_presentation::execute_set_column_presentation(
            tx,
            target,
            &table.name,
            expected_row_version,
            stored
                .into_iter()
                .map(|(column_id, alias)| {
                    common::proto::kompress::table_definition::ColumnPresentation {
                        column_id,
                        alias: renames.get(&column_id).cloned().unwrap_or(alias),
                    }
                })
                .collect(),
            None,
        )
        .await?;
    }

    let own = table
        .columns
        .iter()
        .map(|column| canonical_alias(&column.name))
        .collect::<HashSet<_>>();
    let names = child_presentation_names(table, &implied);
    for name in &table.hidden_from_forms {
        let name = canonical_alias(name);
        if own.contains(&name) || !names.contains(&name) {
            continue;
        }
        let column = columns
            .iter()
            .find(|column| {
                let shown = renames.get(&column.column_id).unwrap_or(&column.display_name);
                canonical_alias(shown) == name || canonical_alias(&key_of(column)) == name
            })
            .ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-extra-3c5e0a91b7d2",
                    &[
                        ("v0", table.name.clone()),
                        ("v1", name.clone()),
                        ("v2", "hidden_from_forms".to_string()),
                    ],
                )
            })?;
        let expected_row_version = row_revision(tx, table_id).await?;
        crate::table_definition::operations::set_column_form_visibility::execute_set_column_form_visibility(
            tx,
            SetColumnFormVisibilityRequest {
                profile_name: target.to_owned(),
                table_name: table.name.clone(),
                column_id: column.column_id,
                expected_row_version,
                hidden_from_forms: true,
            },
        )
        .await?;
    }
    Ok(())
}

async fn row_revision(tx: &mut Transaction<'_, Postgres>, table_id: i64) -> Result<i64, Status> {
    crate::catalog::repo::tables::row_revision_by_id(&mut **tx, table_id)
        .await
        .and_then(crate::catalog::repo::required)
        .map_err(internal("Failed to read table revision"))
}

/// A missing formula can only be added to a column without values.
async fn filled_script_column<'a>(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    scripts: &'a [ScriptDeclaration],
) -> Result<Option<&'a str>, Status> {
    if scripts.is_empty() {
        return Ok(None);
    }
    let (schema_id, schema_name, table_name): (i64, String, String) = sqlx::query_as(
        "SELECT td.schema_id, s.name, td.table_name
         FROM table_definitions td JOIN schemas s ON s.id = td.schema_id WHERE td.id = $1",
    )
    .bind(table_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(internal("Failed to read table scope"))?;
    let naming = ScriptNaming::load(tx, schema_id, table_id).await?;
    for script in scripts {
        let column = naming.own_column_to_stored(&script.column)?;
        if table_column_has_data_in_tx(tx, &schema_name, &table_name, &column).await? {
            return Ok(Some(&script.column));
        }
    }
    Ok(None)
}

/// Stores scripts written in a table's display names under the names the
/// columns have here.
async fn store_scripts(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    scripts: &[ScriptDeclaration],
    changes: &mut crate::table_script::operations::post::ScriptChanges,
) -> Result<(), Status> {
    if scripts.is_empty() {
        return Ok(());
    }
    let schema_id: i64 = crate::catalog::repo::tables::schema_id_by_id(&mut **tx, table_id)
        .await
        .and_then(crate::catalog::repo::required)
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
                display_equation: script.display_equation.clone(),
                enforcement: script.enforcement,
            },
            crate::table_script::operations::post::ScriptWritePolicy::RestoreMissing,
            changes,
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
    let id = sqlx::query_scalar!(
        "INSERT INTO schemas (name, description, is_active)
        VALUES ($1, $2, $3)
        ON CONFLICT (name) DO NOTHING
        RETURNING id",
        target,
        source.description,
        source.is_active,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(internal("Failed to create destination profile metadata"))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-extra-b9fc838666cc"))?;
    ensure_physical_schema(tx, target).await?;
    crate::search::enqueue_shared_rows_for_new_profile(tx, target).await?;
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
            version_actions: Vec::new(),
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
        serde_json::from_value(value).unwrap()
    }

    fn table(name: &str, create: bool) -> TableDeclaration {
        declaration(serde_json::json!({
            "name": name, "create": create, "columns": [{ "name": "Note", "field_type": "text" }],
        }))
    }

    fn parse(blueprint: &Blueprint) -> Result<Blueprint, Status> {
        parse_blueprint(&serde_json::to_string(blueprint).unwrap())
    }

    #[test]
    fn unique_together_old_blueprint_omits_empty_groups() {
        let old = blueprint(vec![table("notes", true)]);
        let json = serde_json::to_string(&old).unwrap();
        assert!(!json.contains("unique_groups"));
        let restored = parse_blueprint(&json).unwrap();
        assert!(restored.tables[0].unique_groups.is_empty());
    }

    fn copy_tables() -> Vec<TableDeclaration> {
        vec![
            declaration(serde_json::json!({
                "name": "Issues", "columns": [
                    { "name": "Card", "field_type": "link(Cards)", "link_mode": "Copied" },
                    { "name": "Price", "field_type": "money", "currency": "EUR" }
                ],
                "scripts": [{ "column": "price", "script": "@card.pc" }]
            })),
            declaration(serde_json::json!({
                "name": "Cards", "default_currency": "EUR",
                "columns": [{ "name": "PC", "field_type": "money" }]
            })),
        ]
    }

    #[test]
    fn copy_suggestions_require_creation_and_an_exact_source_in_the_declaring_scope() {
        use TableImportOperation::{Create, Conflict, Reuse};

        let mut tables = copy_tables();
        let mut global = tables[1].clone();
        global.global = true;
        tables.push(global);
        let reuse = |scripts| Reuse {
            id: 1, validations: vec![], scripts, interactions: vec![],
        };
        let advice = |tables: &[TableDeclaration], target, source, kept| {
            copy_suggestions(tables, &[target, source, Create], &[false, kept, false])
        };

        let suggestions = advice(&tables, Create, reuse(vec![]), false);
        assert_eq!(suggestions, vec![BlueprintCopySuggestion {
            table: Some(BlueprintTableRef { name: "Issues".into(), global: false }),
            column: "Price".into(),
            link_column: "Card".into(),
            source_table: Some(BlueprintTableRef { name: "Cards".into(), global: false }),
            source_column: "PC".into(),
            overridable: false,
        }]);
        assert!(advice(&tables, reuse(vec![]), Create, false).is_empty());
        assert!(advice(&tables, Create, reuse(vec![]), true).is_empty());
        assert!(advice(&tables, Create, reuse(tables[0].scripts.clone()), false).is_empty());
        let conflict = Conflict { detail: String::new(), differences: None };
        assert!(advice(&tables, Create, conflict, false).is_empty());
        tables[1].create = false;
        assert!(advice(&tables, Create, reuse(vec![]), false).is_empty());
        tables[0].global = true;
        let global = advice(&tables, Create, Create, false);
        assert!(global[0].source_table.as_ref().unwrap().global);
        tables[0].global = false;
        tables.remove(1);
        let fallback = copy_suggestions(&tables, &[Create, Create], &[false; 2]);
        assert!(fallback[0].source_table.as_ref().unwrap().global);
    }

    #[test]
    fn copy_suggestions_require_one_unambiguous_direct_read_across_a_copied_link() {
        use TableImportOperation::Create;

        let mut tables = copy_tables();
        let skipped = |tables: &[TableDeclaration]| {
            copy_suggestions(tables, &[Create, Create], &[false; 2]).is_empty()
        };
        for script in ["@Price", "@Missing.PC", "@Card.Missing", "(money-mul @Card.PC 2)", "@Card.PC @Price"] {
            tables[0].scripts[0].script = script.into();
            assert!(skipped(&tables), "{script}");
        }
        tables[0].scripts[0].script = "@Card.PC".into();
        let mut duplicate = tables[0].scripts[0].clone();
        duplicate.column = "PRICE".into();
        tables[0].scripts.push(duplicate);
        assert!(skipped(&tables));
        tables[0].scripts.pop();
        assert!(!skipped(&tables));
        tables[0].columns[0].link_mode = LinkMode::Lookup;
        assert!(skipped(&tables));
        tables[0].columns[0].link_mode = LinkMode::Copied;
        tables[0].columns[0].field_type = Some(FieldType::Link("Issues".into()));
        tables[0].scripts[0].script = "@Card.Price".into();
        assert!(skipped(&tables));

        let mut tables = copy_tables();
        assert!(parse(&blueprint(tables.clone())).is_ok());
        tables[1].columns.push(ColumnDeclaration::new("pc", FieldType::Money));
        assert!(parse(&blueprint(tables.clone())).is_err());
        tables[1].columns.pop();
        tables.push(tables[1].clone());
        assert!(parse(&blueprint(tables)).is_err());
    }

    #[test]
    fn copy_suggestions_skip_unsupported_targets_and_incompatible_sources() {
        use TableImportOperation::Create;

        let skipped = |tables: &[TableDeclaration]| {
            copy_suggestions(tables, &[Create, Create], &[false; 2]).is_empty()
        };
        let mut tables = copy_tables();
        tables[0].indexes.push("pRIce".into());
        assert!(skipped(&tables));
        tables[0].indexes.clear();
        tables[0].columns[1].unique = true;
        assert!(skipped(&tables));
        tables[0].columns[1].unique = false;
        tables[1].columns[0].quantity_ledger = true;
        assert!(skipped(&tables));
        tables[1].columns[0].quantity_ledger = false;
        tables[1].columns[0].rounding = MoneyRounding::HalfUp;
        assert!(skipped(&tables));
        tables[1].columns[0].rounding = MoneyRounding::None;
        tables[1].default_currency = None;
        assert!(skipped(&tables));
        tables[1].default_currency = Some("USD".into());
        assert!(skipped(&tables));
        tables[1].columns[0].currency = Some("EUR".into());
        assert!(!skipped(&tables));
        tables[1].columns[0].field_type = Some(FieldType::Numeric);
        assert!(skipped(&tables));
        for field in [FieldType::Phone, FieldType::Date, FieldType::BigInt] {
            tables[0].columns[1].field_type = Some(field.clone());
            tables[1].columns[0].field_type = Some(field);
            assert!(skipped(&tables));
        }
    }

    #[test]
    fn only_direct_explicit_links_in_one_scope_form_the_ownership_graph() {
        let linked = |name: &str, target: &str| declaration(serde_json::json!({
            "name": name, "columns": [
                { "name": "parent", "field_type": format!("link({target})"), "required": true },
                { "name": "note", "field_type": "text" }
            ],
            "lifecycle_policy": { "owner_link_column": "parent" }
        }));
        let a = linked("alpha", "beta");
        let b = linked("beta", "gamma");
        let mut c = linked("gamma", "alpha");
        assert!(parse(&blueprint(vec![a.clone(), b.clone(), c.clone()])).is_err());
        assert!(parse(&blueprint(vec![linked("alpha", "alpha")])).is_err());
        c.lifecycle_policy.owner_link_column = None;
        assert!(parse(&blueprint(vec![a.clone(), b.clone(), c])).is_ok());
        let mut shared = table("gamma", true);
        shared.global = true;
        assert!(parse(&blueprint(vec![b, shared])).is_err());
        let mut invalid = a;
        invalid.lifecycle_policy.owner_link_column = Some("note".into());
        assert!(parse(&blueprint(vec![invalid, table("beta", true)])).is_err());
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
            unique_groups: Vec::new(),
            row_display_columns: Vec::new(),
            default_currency: None,
            columns,
            links: Vec::new(),
            projections: Vec::new(),
            ledger_postings: Vec::new(),
            validations: Vec::new(),
            scripts: Vec::new(),
            lifecycle_policy: Default::default(),
            qr_input_config: Default::default(),
            ui_helper: Default::default(),
            settings: Default::default(),
        }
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
        original.module_tables[0].module = "documents".into();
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
    fn existing_selected_table_can_receive_only_missing_configuration() {
        let mut expected = table("orders", true);
        expected.scripts.push(ScriptDeclaration {
            column: "Note".into(),
            script: "\"imported\"".into(),
            description: None,
            display_equation: None,
            enforcement: Default::default(),
        });
        expected.validations.push(ValidationDeclaration {
            column: "Note".into(),
            changes: serde_json::from_value(serde_json::json!({ "required": true })).unwrap(),
            locked: false,
        });
        expected.interactions.push(
            serde_json::from_value(serde_json::json!({
                "name": "empty note",
                "condition_script": "(blank? \"Note\")",
                "title": "Empty note",
                "tone": "warning",
            }))
            .unwrap(),
        );
        let mut actual = table("orders", false);
        assert_eq!(
            reuse_completion(&expected, &actual),
            Some((
                expected.validations.clone(),
                expected.scripts.clone(),
                expected.interactions.clone(),
            ))
        );
        actual.scripts = expected.scripts.clone();
        assert_eq!(
            reuse_completion(&expected, &actual),
            Some((
                expected.validations.clone(),
                Vec::new(),
                expected.interactions.clone(),
            ))
        );
        actual.validations = expected.validations.clone();
        assert_eq!(
            reuse_completion(&expected, &actual),
            Some((Vec::new(), Vec::new(), expected.interactions.clone()))
        );
        actual.interactions = expected.interactions.clone();
        assert_eq!(reuse_completion(&expected, &actual), Some(Default::default()));
        actual.interactions[0].title = "User edit".into();
        assert!(reuse_completion(&expected, &actual).is_none());
        actual.interactions = expected.interactions.clone();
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
            display_equation: None,
            enforcement: Default::default(),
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
            display_equation: None,
            enforcement: Default::default(),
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
        let mut source = declaration(serde_json::json!({
            "name": "orders", "columns": [{ "name": "Tax", "field_type": "link(tax_codes)" }],
        }));
        // A year's table may link to a shared table that the file leaves out.
        assert!(validate_contract(&blueprint(vec![source.clone()])).is_ok());
        source.global = true;
        assert!(validate_contract(&blueprint(vec![source])).is_err());
    }

    #[sqlx::test(migrations = false)]
    async fn yearly_import_checks_global_script_postings_without_declared_postings(pool: sqlx::PgPool) {
        crate::db::migrate(&pool).await.unwrap();
        let actor = sqlx::query_scalar(
            "INSERT INTO users (username, phone_country) VALUES ('ledger_import', 'SK') RETURNING id",
        ).fetch_one(&pool).await.unwrap();
        let db = DatabaseContext::uncached(pool);
        let mut source = blueprint(vec![
            table("orders", true),
            declaration(serde_json::json!({
                "name": "goods", "global": true, "default_currency": "EUR",
                "columns": [
                    {"name": "price", "field_type": "money"},
                    {"name": "balance", "field_type": "money", "quantity_ledger": true}
                ]
            })),
            declaration(serde_json::json!({
                "name": "moves", "global": true, "default_currency": "EUR",
                "columns": [
                    {"name": "item", "field_type": "link(goods)"},
                    {"name": "posted", "field_type": "money"}
                ],
                "scripts": [{"column": "posted", "script": r#"(quantity-add "item" "balance" (steel_get_column "item" "price"))"#}]
            })),
        ]);
        source.modules.clear();
        source.profile.settings.clear();
        let blueprint_json = serde_json::to_string(&source).unwrap();
        let plan = plan_profile_blueprint_import(&db, PlanProfileBlueprintImportRequest {
            target_profile_name: "year".into(), blueprint_json: blueprint_json.clone(), ..Default::default()
        }).await.unwrap();
        assert!(plan.can_import, "{:?}", plan.actions);
        let error = import_profile_blueprint(&db, ImportProfileBlueprintRequest {
            target_profile_name: "year".into(), blueprint_json, expected_plan_sha256: plan.plan_sha256,
            ..Default::default()
        }, actor).await.unwrap_err();
        assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-ledger-lookup-source");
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
        blueprint.modules.push("documents".into());
        blueprint.profile.settings.insert("documents".into(), serde_json::json!({
            "templates": [{"name": "invoice", "format": "typst", "input_table_name": "invoices", "source_code": source,
                "source_sha256": sha256_hex(source.as_bytes()), "renderer_version": "test"}],
            "enabled_templates": [], "invoice_bindings": [],
        }));
        assert!(validate_contract(&blueprint).is_err());
    }

    #[test]
    fn saved_recipe_preserves_declared_inputs_and_reads_catalog_settings() {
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
        contract.global = true;
        contract.create = false;
        contract.root_table = Some("customers".into());
        contract.default_currency = Some("EUR".into());
        contract.indexes_json = serde_json::json!(["Note"]);
        contract.row_display_columns = vec!["Note".into()];
        contract.columns[3].option_aliases = vec![OptionAliasContract {
            canonical_value: "mobile".into(),
            display_alias: "Mobile phone".into(),
        }];
        // Saved inputs retain creation order and the declared requirement,
        // even when the catalog's original column declarations disagree.
        contract.columns_json = serde_json::json!([]);
        let declared = declaration(serde_json::json!({
            "name": "orders",
            "columns": [
                { "name": "Customer", "field_type": "link(customers)" },
                { "name": "Phone", "field_type": "phone" },
                { "name": "Note", "field_type": "text", "required": true },
                { "name": "Customer name", "linked_value": { "link_column": "Customer", "source_column": "Name" } },
            ],
            "generated_aliases": { "Phone_ext": "Extension" },
        }));
        let recipe = TableRecipe {
            columns: declared.columns.clone(),
            generated_aliases: declared.generated_aliases.clone(),
        };
        let table = declare_from_recipe(&contract, recipe, &core_modules()).unwrap();
        assert_eq!(table.columns, declared.columns);
        assert_eq!(table.generated_aliases, declared.generated_aliases);
        assert_eq!(
            serde_json::to_value(&table).unwrap(),
            serde_json::json!({
                "name": "orders",
                "global": true,
                "create": false,
                "root_table": "customers",
                "default_currency": "EUR",
                "indexes": ["Note"],
                "row_display_columns": ["Note"],
                "option_aliases": { "Phone_type": [{ "canonical_value": "mobile", "display_alias": "Mobile phone" }] },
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
        assert!(check_recipe(&contract, &table, &core_modules()).is_ok());
    }

    #[test]
    fn saved_recipe_records_a_later_requirement_change_alone() {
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
        let declared = table("orders", true);
        let table = declare_from_recipe(
            &contract,
            TableRecipe {
                columns: declared.columns,
                generated_aliases: declared.generated_aliases,
            },
            &core_modules(),
        )
        .unwrap();
        assert_eq!(
            serde_json::to_value(&table.validations).unwrap(),
            serde_json::json!([{ "column": "Note", "changes": { "required": true }, "locked": true }])
        );
        assert!(check_recipe(&contract, &table, &core_modules()).is_ok());
    }

    #[test]
    fn saved_recipe_with_an_extra_catalog_column_is_not_exported() {
        let contract = catalog_table(
            "orders",
            vec![
                catalog_column(1, "Note", FieldType::Text),
                catalog_column(2, "Extra", FieldType::Text),
            ],
            &[],
        );
        let declared = table("orders", true);
        let table = declare_from_recipe(
            &contract,
            TableRecipe {
                columns: declared.columns,
                generated_aliases: declared.generated_aliases,
            },
            &core_modules(),
        )
        .unwrap();
        let error = check_recipe(&contract, &table, &core_modules()).unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert!(
            error.message().contains(
                "the saved recipe would create [] and leave out [extra (text)]"
            )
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
    fn blueprint_refuses_register_lists_even_on_renamed_and_linked_companions() {
        let directory = declaration(serde_json::json!({
            "name": "adresar", "global": true,
            "columns": [{ "name": "Firma", "field_type": "link(company_directory)" }],
            "generated_aliases": { "Firma source": "Origin" },
        }));
        let orders = declaration(serde_json::json!({
            "name": "Zakazka",
            "columns": [
                { "name": "Buyer", "field_type": "link(adresar)" },
                { "name": "Firma", "linked_value": { "link_column": "Buyer", "source_column": "Firma" } },
                { "name": "Direct", "linked_value": { "link_column": "Buyer", "source_column": "Origin" } },
            ],
        }));
        let invoices = declaration(serde_json::json!({
            "name": "Invoices",
            "columns": [
                { "name": "Order", "field_type": "link(Zakazka)" },
                { "name": "Company", "linked_value": { "link_column": "Order", "source_column": "Firma" } },
                { "name": "Twice", "linked_value": { "link_column": "Order", "source_column": "Direct" } },
            ],
        }));
        let clean = blueprint(vec![invoices, orders, directory]);
        let parsed = parse(&clean).unwrap();
        for (index, column) in [(2, "Origin"), (1, "Firma source"), (1, "Direct"), (0, "Company source"), (0, "Twice")] {
            let mut named = clean.clone();
            named.tables[index].option_aliases.insert(column.into(), vec![OptionAliasContract {
                canonical_value: "sk".into(), display_alias: "Local".into(),
            }]);
            let mut restricted = clean.clone();
            restricted.tables[index].validations.push(ValidationDeclaration {
                column: column.into(), locked: false,
                changes: serde_json::Map::from_iter([("allowed_values".into(), serde_json::json!({
                    "values": ["sk"], "allow_empty": true, "case_insensitive": false
                }))]),
            });
            for mut invalid in [named, restricted] {
                let error = parse(&invalid).unwrap_err();
                assert_eq!(error.code(), tonic::Code::InvalidArgument);
                assert!(error.message().contains(&format!("{}.{column}", invalid.tables[index].name)));
                assert!(error.message().contains("option_aliases"));
                assert!(error.message().contains("allowed_values"));
                // Doing exactly what the message says leaves nothing behind.
                invalid.tables[index].option_aliases.remove(column);
                for rule in &mut invalid.tables[index].validations {
                    rule.changes.remove("allowed_values");
                }
                assert_eq!(parse(&invalid).unwrap(), parsed);
            }
        }
        let mut locked = clean;
        locked.tables[2].validations.push(ValidationDeclaration {
            column: "Origin".into(), locked: true, changes: Default::default(),
        });
        assert_eq!(parse(&locked).unwrap().tables[2].validations, locked.tables[2].validations);
    }

    #[test]
    fn register_export_omits_old_lists_but_keeps_other_rules_and_user_choices() {
        let mut source = catalog_column(2, "Firma source", FieldType::CompanySource);
        source.generated_from_physical_column = Some("1".into());
        source.generated_role = Some(models::companion_role::SOURCE.into());
        source.option_aliases.push(OptionAliasContract {
            canonical_value: "sk".into(), display_alias: "SK/CZ (RPO / ARES)".into(),
        });
        let mut side = catalog_column(3, "Strana", FieldType::Text);
        side.option_aliases.push(OptionAliasContract {
            canonical_value: "debit".into(), display_alias: "Má dať".into(),
        });
        let mut contract = catalog_table("contacts", vec![
            catalog_column(1, "Firma", FieldType::Link("company_directory".into())), source, side,
        ], &[]);
        for (key, value) in [("2", "sk"), ("3", "debit")] {
            let mut rule = crate::table_validation::config::empty_field_validation(key.into());
            rule.external_validation_enabled = true;
            rule.allowed_values = Some(common::proto::kompress::table_validation::AllowedValues {
                values: vec![value.into()], allow_empty: true, case_insensitive: false,
            });
            contract.validations.push(ValidationContract {
                data_key: key.into(), locked: true,
                config: crate::table_validation::config::serialize_field_validation(&rule).unwrap(),
            });
        }
        let declared = declaration(serde_json::json!({
            "name": "contacts",
            "columns": [
                { "name": "Firma", "field_type": "link(company_directory)" },
                { "name": "Strana", "field_type": "text" },
            ],
        }));
        let recipe = TableRecipe { columns: declared.columns, ..Default::default() };
        let table = declare_from_recipe(&contract, recipe, &crate::capabilities::registry()).unwrap();
        assert_eq!(table.option_aliases.len(), 1);
        assert_eq!(table.option_aliases["Strana"][0].display_alias, "Má dať");
        assert_eq!(table.validations.len(), 2);
        let source = &table.validations[0];
        assert_eq!(source.column, "Firma source");
        assert!(source.locked);
        assert_eq!(source.changes["external_validation_enabled"], true);
        assert!(!source.changes.contains_key("allowed_values"));
        assert_eq!(table.validations[1].changes["allowed_values"]["values"][0], "debit");
    }

    #[test]
    fn linked_values_need_a_declared_link_column() {
        let mut orders = declaration(serde_json::json!({
            "name": "orders",
            "columns": [
                { "name": "Customer", "field_type": "text" },
                { "name": "Customer name", "linked_value": { "link_column": "missing", "source_column": "Name" } },
            ],
        }));
        assert!(parse(&blueprint(vec![orders.clone()])).is_err());
        orders.columns[1].linked_value.as_mut().unwrap().link_column = "customer".into();
        assert!(parse(&blueprint(vec![orders])).is_ok());
    }

    #[test]
    fn creation_aliases_keep_only_the_given_columns() {
        let contacts = declaration(serde_json::json!({
            "name": "contacts",
            "columns": [{ "name": "Phone", "field_type": "phone" }, { "name": "Fax", "field_type": "phone" }],
            "generated_aliases": { "Phone_ext": "Extension", "Fax_ext": "Fax extension" },
        }));
        let made = creation_columns(&contacts.columns[..1], &|_| None).unwrap();
        let aliases = creation_aliases(&contacts, &made, &core_modules()).unwrap();
        assert_eq!(aliases.len(), 1);
        assert_eq!(aliases[0].generated_name, "Phone_ext");
        assert_eq!(aliases[0].alias, "Extension");
    }

    #[test]
    fn catalog_columns_read_types_and_stored_requirements() {
        let phone = catalog_column(0, "Phone", FieldType::Phone);
        let mut extension = catalog_column(1, "Extension", FieldType::PhoneExtension);
        extension.generated_from_physical_column = Some(phone.physical_name.clone());
        let contract = catalog_table("contacts", vec![phone, extension], &["Extension"]);
        let columns = catalog_columns(&contract).unwrap();
        assert_eq!(columns.len(), 2);
        assert_eq!(columns[0].name, "Phone");
        assert_eq!(columns[0].field_type, FieldType::Phone);
        assert!(!columns[0].required);
        assert_eq!(columns[1].name, "Extension");
        assert_eq!(columns[1].field_type, FieldType::PhoneExtension);
        assert!(columns[1].required);
        assert_eq!(columns[1].currency, None);
    }

    #[test]
    fn qr_input_config_blueprint_validation_and_order_insensitive_reuse() {
        let expected = declaration(serde_json::json!({
            "name": "invoices",
            "columns": [
                { "name": "Total", "field_type": "money" },
                { "name": "Note", "field_type": "text" },
            ],
            "qr_input_config": {
                "enabled": true,
                "field_mappings": [
                    { "qr_field": "note", "column_name": "Note" },
                    { "qr_field": "amount", "column_name": "Total" },
                ],
            },
        }));
        assert!(parse(&blueprint(vec![expected.clone()])).is_ok());

        let reordered = declaration(serde_json::json!({
            "name": "invoices",
            "columns": [
                { "name": "Total", "field_type": "money" },
                { "name": "Note", "field_type": "text" },
            ],
            "qr_input_config": {
                "enabled": true,
                "field_mappings": [
                    { "qr_field": "amount", "column_name": "Total" },
                    { "qr_field": "note", "column_name": "Note" },
                ],
            },
        }));
        assert!(reuse_completion(&expected, &reordered).is_some());

        let mut disabled = reordered.clone();
        disabled.qr_input_config.enabled = false;
        assert!(reuse_completion(&expected, &disabled).is_none());
        let diff = table_differences(&expected, &disabled);
        assert!(diff.other_parts.contains(&(BlueprintTablePart::Settings as i32)));
        assert!(declaration_difference(&expected, &disabled).contains("QR input configuration differs"));

        let unknown_col = declaration(serde_json::json!({
            "name": "invoices",
            "columns": [{ "name": "Note", "field_type": "text" }],
            "qr_input_config": {
                "enabled": true,
                "field_mappings": [{ "qr_field": "note", "column_name": "Missing" }],
            },
        }));
        let mut created = CreatedTables::default();
        let contract = catalog_table(
            "invoices",
            vec![catalog_column(0, "Note", FieldType::Text)],
            &[],
        );
        created.insert(&unknown_col, catalog_columns(&contract).unwrap());
        assert!(validate_declaration_references(&unknown_col, &[unknown_col.clone()], &created).is_err());
    }

    #[test]
    fn ui_helper_blueprint_validation_and_reuse_diff() {
        let karta = declaration(serde_json::json!({
            "name": "Skladova_karta",
            "columns": [
                { "name": "Datum", "field_type": "date" },
                { "name": "Pocet_MJ", "field_type": "numeric" },
            ],
        }));
        let tovar = declaration(serde_json::json!({
            "name": "Tovar",
            "columns": [
                { "name": "C.Karty", "field_type": "link(Skladova_karta)" },
                { "name": "Nazov", "field_type": "text" },
            ],
            "ui_helper": {
                "data_menu": [
                    { "kind": "linked_column", "link_column": "C.Karty", "source_column": "Datum", "label": "Dátum karty" },
                    { "kind": "linked_column", "link_column": "C.Karty", "source_column": "Pocet_MJ", "label": "Na sklade" },
                    { "kind": "column", "column": "Nazov" },
                ],
            },
        }));
        assert!(parse(&blueprint(vec![karta.clone(), tovar.clone()])).is_ok());

        let mut created = CreatedTables::default();
        created.insert(
            &karta,
            catalog_columns(&catalog_table(
                "Skladova_karta",
                vec![
                    catalog_column(0, "Datum", FieldType::Date),
                    catalog_column(1, "Pocet_MJ", FieldType::Numeric),
                ],
                &[],
            ))
            .unwrap(),
        );
        created.insert(
            &tovar,
            catalog_columns(&catalog_table(
                "Tovar",
                vec![
                    catalog_column(0, "C.Karty", field_type("link(Skladova_karta)")),
                    catalog_column(1, "Nazov", FieldType::Text),
                ],
                &[],
            ))
            .unwrap(),
        );
        assert!(validate_declaration_references(&tovar, &[karta.clone(), tovar.clone()], &created).is_ok());

        let mut bad_source = tovar.clone();
        bad_source.ui_helper.data_menu.push(
            common::ui_helper::UiHelperDataMenuItem::LinkedColumn {
                link_column: "C.Karty".into(),
                source_column: "Missing".into(),
                label: None,
            },
        );
        assert!(validate_declaration_references(&bad_source, &[karta.clone(), bad_source.clone()], &created).is_err());

        let mut case_variant = tovar.clone();
        case_variant.ui_helper.data_menu[0] =
            common::ui_helper::UiHelperDataMenuItem::LinkedColumn {
                link_column: "c.karty".into(),
                source_column: "datum".into(),
                label: Some("Dátum karty".into()),
            };
        assert!(reuse_completion(&tovar, &case_variant).is_some());
        assert!(
            !table_differences(&tovar, &case_variant)
                .other_parts
                .contains(&(BlueprintTablePart::Settings as i32))
        );

        let mut dup_case = tovar.clone();
        dup_case.ui_helper.data_menu.push(
            common::ui_helper::UiHelperDataMenuItem::LinkedColumn {
                link_column: "c.karty".into(),
                source_column: "datum".into(),
                label: None,
            },
        );
        assert!(
            validate_declaration_references(&dup_case, &[karta.clone(), dup_case.clone()], &created)
                .is_err()
        );

        let mut changed = tovar.clone();
        changed.ui_helper.data_menu.pop();
        assert!(reuse_completion(&tovar, &changed).is_none());
        let diff = table_differences(&tovar, &changed);
        assert!(diff.other_parts.contains(&(BlueprintTablePart::Settings as i32)));
        assert!(declaration_difference(&tovar, &changed).contains("UI helper configuration differs"));
    }
}
