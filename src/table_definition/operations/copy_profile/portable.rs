#[cfg(test)]
use common::money::MoneyRounding;
use crate::table_definition::operations::post_table_definition::TableIdentifierKind;
use crate::table_definition::managed_table::ManagedTableKind;
use super::*;
use crate::catalog::table_resolution::GLOBAL_SCHEMA_NAME;
use crate::table_definition::operations::post_table_definition::validate_column_alias;
use common::proto::komp_ac::table_definition::{
    ExportProfileBlueprintRequest, ExportProfileBlueprintResponse,
    ImportProfileBlueprintRequest, ImportProfileBlueprintResponse,
    PlanProfileBlueprintImportRequest, PlanProfileBlueprintImportResponse,
    ProfileBlueprintImportAction,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const FORMAT: &str = "komp-ac-profile-blueprint";
const VERSION: u32 = 1;

fn is_provisioned_profile_system_table(global: bool, name: &str) -> bool {
    crate::capabilities::registry().is_provisioned_blueprint_table(global, name)
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Blueprint {
    format: String,
    version: u32,
    source_profile: String,
    profile: ProfileContract,
    tables: Vec<TableContract>,
    templates: Vec<TemplateContract>,
    enabled_templates: Vec<EnabledTemplateContract>,
    invoice_bindings: Vec<InvoiceBindingContract>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct ProfileContract {
    description: Option<String>,
    is_active: bool,
    #[serde(flatten, deserialize_with = "crate::capabilities::deserialize_blueprint_settings")]
    settings: crate::capabilities::BlueprintSettings,
}

use crate::capabilities::{TableContract, ColumnContract, OptionAliasContract, LinkContract, ProjectionContract, ValidationContract, ScriptContract};

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct TemplateContract {
    name: String,
    input_table_name: String,
    source_code: String,
    source_sha256: String,
    compiler_version: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct EnabledTemplateContract {
    template_name: String,
    template_source_sha256: String,
    root_table: String,
    input_table_name: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct InvoiceBindingContract {
    template_name: String,
    template_source_sha256: String,
    field_path: String,
    ordinal: i32,
    table: String,
    column: String,
    source_table: Option<String>,
    source_column: Option<String>,
    accounting_role: Option<String>,
}

use crate::capabilities::BlueprintAction as ActionRecord;

struct Plan {
    actions: Vec<ActionRecord>,
    can_import: bool,
    hash: String,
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
    let mut tx = db.begin().await.map_err(internal("Failed to start blueprint export"))?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await
        .map_err(internal("Failed to make blueprint export read-only"))?;
    let blueprint = build_blueprint(&mut tx, &profile_name, &selected_names).await?;
    tx.commit().await.map_err(internal("Failed to finish blueprint export"))?;
    let json = serde_json::to_string_pretty(&blueprint)
        .map_err(|error| crate::error::internal(format!("Failed to serialize blueprint: {error}")))?;
    let required_local_tables = blueprint.tables.iter().filter(|table| !table.global && !table.create).count() as i32;
    let required_global_tables = blueprint.tables.iter().filter(|table| table.global).count() as i32;
    let tables = blueprint.tables.iter().filter(|table| !table.global && table.create).count() as i32;
    Ok(ExportProfileBlueprintResponse {
        blueprint_sha256: digest(json.as_bytes()),
        blueprint_json: json,
        tables,
        required_local_tables,
        required_global_tables,
        templates: blueprint.templates.len() as i32,
    })
}

pub async fn plan_profile_blueprint_import(
    db: &DatabaseContext,
    request: PlanProfileBlueprintImportRequest,
) -> Result<PlanProfileBlueprintImportResponse, Status> {
    let target = crate::table_definition::operations::post_table_definition::validate_user_profile(&request.target_profile_name)?;
    let blueprint = parse_blueprint(&request.blueprint_json)?;
    let mut tx = db.begin().await.map_err(internal("Failed to start blueprint preflight"))?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await
        .map_err(internal("Failed to make blueprint preflight read-only"))?;
    let plan = plan_in_tx(&mut tx, &target, &blueprint).await?;
    tx.commit().await.map_err(internal("Failed to finish blueprint preflight"))?;
    Ok(plan_response(plan))
}

pub async fn import_profile_blueprint(
    db: &DatabaseContext,
    request: ImportProfileBlueprintRequest,
) -> Result<ImportProfileBlueprintResponse, Status> {
    let target = crate::table_definition::operations::post_table_definition::validate_user_profile(&request.target_profile_name)?;
    let blueprint = parse_blueprint(&request.blueprint_json)?;
    let schema_change = crate::catalog::read_plan_cache::begin_schema_change(db).await;
    let mut tx = db.begin().await.map_err(internal("Failed to start blueprint import"))?;
    sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
        .bind(20_260_903_i32)
        .bind(&target)
        .execute(&mut *tx)
        .await
        .map_err(internal("Failed to lock blueprint destination"))?;
    lock_import_resources(&mut tx, &blueprint).await?;
    lock_existing_destination_profile(&mut tx, &target).await?;
    let plan = plan_in_tx(&mut tx, &target, &blueprint).await?;
    if !plan.can_import {
        return Err(Status::failed_precondition("Blueprint has destination conflicts; run preflight and resolve them before importing"));
    }
    if request.expected_plan_sha256.is_empty() || request.expected_plan_sha256 != plan.hash {
        return Err(Status::failed_precondition("Blueprint import plan changed; review a new preflight before importing"));
    }
    let stats = apply_blueprint(&mut tx, &target, &blueprint).await?;
    verify_applied_tables(&mut tx, &target, &blueprint).await?;
    verify_applied_templates(&mut tx, &target, &blueprint).await?;
    schema_change.commit(tx).await.map_err(internal("Failed to commit blueprint import"))?;
    Ok(ImportProfileBlueprintResponse {
        success: true,
        message: format!("Imported structure into profile '{target}' without table rows"),
        tables_created: stats.tables_created,
        globals_created: stats.globals_created,
        globals_reused: stats.globals_reused,
        templates_created: stats.templates_created,
        templates_reused: stats.templates_reused,
    })
}

fn parse_blueprint(json: &str) -> Result<Blueprint, Status> {
    if json.len() > 16 * 1024 * 1024 {
        return Err(Status::invalid_argument("Blueprint exceeds the 16 MiB limit"));
    }
    let mut blueprint: Blueprint = serde_json::from_str(json)
        .map_err(|error| Status::invalid_argument(format!("Invalid profile blueprint: {error}")))?;
    if blueprint.format != FORMAT || blueprint.version != VERSION {
        return Err(Status::failed_precondition(format!(
            "Unsupported profile blueprint {} version {}; expected {} version {}",
            blueprint.format, blueprint.version, FORMAT, VERSION
        )));
    }
    validate_exact_identifier(&blueprint.source_profile, "Blueprint source profile")?;
    crate::capabilities::registry().normalize_profile_blueprint(&mut blueprint.profile.settings)?;
    for table in &mut blueprint.tables {
        crate::capabilities::registry().normalize_table_blueprint(table)?;
    }
    validate_contract(&blueprint)?;
    Ok(blueprint)
}

fn validate_contract(blueprint: &Blueprint) -> Result<(), Status> {
    crate::capabilities::registry().validate_profile_blueprint(&blueprint.profile.settings)?;
    let mut identities = HashSet::new();
    for table in &blueprint.tables {
        validate_table_identifier(&table.name, TableIdentifierKind::Reference { label: "Blueprint table name" })?;
        if !identities.insert((table.global, common::alias::canonical_table_name(&table.name))) {
            return Err(Status::invalid_argument(format!("Blueprint contains duplicate table '{}'", table.name)));
        }
        let stored: Vec<ColumnDefinition> = serde_json::from_value(table.columns_json.clone())
            .map_err(|error| Status::invalid_argument(format!("Invalid stored columns for '{}': {error}", table.name)))?;
        if stored.len() != table.columns.len() {
            return Err(Status::invalid_argument(format!("Blueprint column metadata for '{}' is incomplete", table.name)));
        }
        let mut ordinals = HashSet::new();
        let mut physical_names = HashSet::new();
        let mut display_names = HashSet::new();
        for (index, column) in table.columns.iter().enumerate() {
            validate_physical_identifier(&column.physical_name, "Blueprint physical column")?;
            validate_column_alias(&column.display_name)?;
            map_field_type(&column.field_type)?;
            if column.ordinal != i32::try_from(index + 1).map_err(|_| Status::invalid_argument("Blueprint has too many columns"))?
                || stored[index].name != column.display_name
                || !stored[index].field_type.eq_ignore_ascii_case(&column.field_type)
                || stored[index].quantity_ledger != column.quantity_ledger
                || stored[index].boolean_ledger != column.boolean_ledger {
                return Err(Status::invalid_argument(format!("Blueprint table '{}' has inconsistent stored and physical column metadata", table.name)));
            }
            crate::table_definition::models::validate_ledger_configuration(&stored[index])?;
            if !ordinals.insert(column.ordinal) || !physical_names.insert(column.physical_name.clone())
                || !display_names.insert(common::alias::canonical_alias(&column.display_name)) {
                return Err(Status::invalid_argument(format!("Blueprint table '{}' contains duplicate column metadata", table.name)));
            }
            if let Some(parent) = &column.generated_from_physical_column {
                validate_physical_identifier(parent, "Blueprint generated-column parent")?;
            }
            if column.generated_from_physical_column.is_some() != column.generated_role.is_some() {
                return Err(Status::invalid_argument(format!("Blueprint generated column '{}.{}' has incomplete provenance", table.name, column.physical_name)));
            }
            let mut option_values = HashSet::new();
            let mut option_aliases = HashSet::new();
            for alias in &column.option_aliases {
                if alias.canonical_value.trim().is_empty() || alias.display_alias.trim().is_empty()
                    || !option_values.insert(alias.canonical_value.clone())
                    || !option_aliases.insert(common::alias::canonical_alias(&alias.display_alias)) {
                    return Err(Status::invalid_argument(format!("Blueprint column '{}.{}' contains invalid or duplicate option aliases", table.name, column.display_name)));
                }
            }
        }
        let column_names = table.columns.iter().map(|column| column.physical_name.as_str()).collect::<HashSet<_>>();
        for column in &table.columns {
            if column.generated_from_physical_column.as_ref().is_some_and(|parent| !column_names.contains(parent.as_str())) {
                return Err(Status::invalid_argument(format!("Blueprint generated column '{}.{}' has a missing parent", table.name, column.physical_name)));
            }
        }
        let display_names = table.columns.iter().map(|column| column.display_name.as_str()).collect::<HashSet<_>>();
        let mut row_display = HashSet::new();
        for display_name in &table.row_display_columns {
            if !row_display.insert(display_name) || !display_names.contains(display_name.as_str())
                || table.columns.iter().any(|column| column.display_name == *display_name && column.hidden_from_forms) {
                return Err(Status::invalid_argument(format!("Blueprint table '{}' has an invalid row-display column '{}'", table.name, display_name)));
            }
        }
        let indexes: Vec<String> = serde_json::from_value(table.indexes_json.clone())
            .map_err(|error| Status::invalid_argument(format!("Invalid indexes for '{}': {error}", table.name)))?;
        if indexes.iter().any(|index| !display_names.contains(index.as_str())) {
            return Err(Status::invalid_argument(format!("Blueprint table '{}' indexes a missing column", table.name)));
        }
        let mut link_columns = HashSet::new();
        for link in &table.links {
            validate_physical_identifier(&link.physical_column, "Blueprint link column")?;
            validate_table_identifier(&link.target_table, TableIdentifierKind::Reference { label: "Blueprint linked table" })?;
            if !column_names.contains(link.physical_column.as_str()) || !link_columns.insert(link.physical_column.as_str()) {
                return Err(Status::invalid_argument(format!("Blueprint link on '{}' references missing column '{}'", table.name, link.physical_column)));
            }
        }
        let mut projection_outputs = HashSet::new();
        for projection in &table.projections {
            validate_physical_identifier(&projection.output_physical_column, "Blueprint projection output")?;
            validate_physical_identifier(&projection.link_physical_column, "Blueprint projection link")?;
            validate_physical_identifier(&projection.source_physical_column, "Blueprint projection source")?;
            if !column_names.contains(projection.output_physical_column.as_str())
                || !table.links.iter().any(|link| link.physical_column == projection.link_physical_column) {
                return Err(Status::invalid_argument(format!("Blueprint projection on '{}' has unresolved local columns", table.name)));
            }
            if !projection_outputs.insert(projection.output_physical_column.as_str()) {
                return Err(Status::invalid_argument(format!("Blueprint table '{}' projects into a column more than once", table.name)));
            }
        }
        for validation in &table.validations {
            validate_physical_identifier(&validation.data_key, "Blueprint validation column")?;
            if !column_names.contains(validation.data_key.as_str()) {
                return Err(Status::invalid_argument(format!("Blueprint validation on '{}' references missing column '{}'", table.name, validation.data_key)));
            }
        }
        let mut script_targets = HashSet::new();
        for script in &table.scripts {
            if !column_names.contains(script.target_column.as_str()) || !script_targets.insert(script.target_column.as_str()) {
                return Err(Status::invalid_argument(format!("Blueprint script on '{}' has an invalid or duplicate target column '{}'", table.name, script.target_column)));
            }
        }
        crate::capabilities::registry().validate_table_blueprint(table)?;
        if let Some(root) = &table.root_table {
            validate_table_identifier(root, TableIdentifierKind::Reference { label: "Blueprint family root" })?;
        }
    }
    for table in &blueprint.tables {
        if let Some(root) = &table.root_table {
            if !identities.contains(&(table.global, common::alias::canonical_table_name(root))) {
                return Err(Status::invalid_argument(format!("Blueprint table '{}' has missing family root '{}'", table.name, root)));
            }
        }
        for link in &table.links {
            let target_key = (link.target_global, common::alias::canonical_table_name(&link.target_table));
            if let Some(target) = blueprint.tables.iter().find(|candidate| (candidate.global, common::alias::canonical_table_name(&candidate.name)) == target_key) {
                if table.global && !target.global {
                    return Err(Status::invalid_argument(format!("Global table '{}' cannot depend on profile table '{}'", table.name, target.name)));
                }
                for projection in table.projections.iter().filter(|projection| projection.link_physical_column == link.physical_column) {
                    if !target.columns.iter().any(|column| column.physical_name == projection.source_physical_column) {
                        return Err(Status::invalid_argument(format!("Blueprint projection on '{}' references missing source column '{}.{}'", table.name, target.name, projection.source_physical_column)));
                    }
                }
            } else if table.global || !is_provisioned_profile_system_table(link.target_global, &link.target_table) {
                return Err(Status::invalid_argument(format!("Blueprint link on '{}' has missing target '{}'", table.name, link.target_table)));
            }
        }
    }
    validate_blueprint_script_paths(blueprint)?;
    let mut template_versions = HashSet::new();
    let mut template_fields = HashMap::new();
    for template in &blueprint.templates {
        if template.name.trim().is_empty() || template.name != template.name.trim() {
            return Err(Status::invalid_argument("Blueprint template name is empty or has surrounding whitespace"));
        }
        validate_table_identifier(&template.input_table_name, TableIdentifierKind::Reference { label: "Blueprint template input table" })?;
        if digest(template.source_code.as_bytes()) != template.source_sha256 {
            return Err(Status::invalid_argument(format!("Typst template '{}' has an invalid source checksum", template.name)));
        }
        let fields = crate::table_definition::operations::create_invoice_template_table::parse_contract(&template.source_code)?;
        if !template_versions.insert((common::alias::canonical_table_name(&template.name), template.source_sha256.clone())) {
            return Err(Status::invalid_argument(format!("Blueprint contains duplicate template version '{}'", template.name)));
        }
        template_fields.insert((common::alias::canonical_table_name(&template.name), template.source_sha256.clone()), fields.into_iter().collect::<HashSet<_>>());
    }
    let mut binding_paths = HashSet::new();
    let mut binding_ordinals = HashSet::new();
    for binding in &blueprint.invoice_bindings {
        validate_table_identifier(&binding.table, TableIdentifierKind::Reference { label: "Blueprint binding table" })?;
        validate_physical_identifier(&binding.column, "Blueprint binding column")?;
        if binding.source_table.is_some() != binding.source_column.is_some() {
            return Err(Status::invalid_argument(format!("Blueprint binding '{}' has an incomplete linked source", binding.field_path)));
        }
        let template_key = (common::alias::canonical_table_name(&binding.template_name), binding.template_source_sha256.clone());
        if !template_fields.get(&template_key).is_some_and(|fields| fields.contains(&binding.field_path)) {
            return Err(Status::invalid_argument(format!("Blueprint binding '{}' is not declared by its Typst template", binding.field_path)));
        }
        if !binding_paths.insert((template_key.clone(), binding.field_path.clone()))
            || !binding_ordinals.insert((template_key.clone(), binding.ordinal)) {
            return Err(Status::invalid_argument(format!("Blueprint contains duplicate invoice binding '{}'", binding.field_path)));
        }
        let table = blueprint.tables.iter().find(|table| !table.global && common::alias::canonical_table_name(&table.name) == common::alias::canonical_table_name(&binding.table))
            .ok_or_else(|| Status::invalid_argument(format!("Blueprint binding '{}' has missing table '{}'", binding.field_path, binding.table)))?;
        if !table.columns.iter().any(|column| column.physical_name == binding.column) {
            return Err(Status::invalid_argument(format!("Blueprint binding '{}' has missing column '{}.{}'", binding.field_path, binding.table, binding.column)));
        }
        if let (Some(source_table), Some(source_column)) = (&binding.source_table, &binding.source_column) {
            validate_table_identifier(source_table, TableIdentifierKind::Reference { label: "Blueprint binding source table" })?;
            validate_physical_identifier(source_column, "Blueprint binding source column")?;
            let source = blueprint.tables.iter().find(|table| !table.global && common::alias::canonical_table_name(&table.name) == common::alias::canonical_table_name(source_table))
                .ok_or_else(|| Status::invalid_argument(format!("Blueprint binding '{}' has missing source table '{}'", binding.field_path, source_table)))?;
            if !source.columns.iter().any(|column| column.physical_name == *source_column) {
                return Err(Status::invalid_argument(format!("Blueprint binding '{}' has missing source column '{}.{}'", binding.field_path, source_table, source_column)));
            }
            if !table.links.iter().any(|link| link.physical_column == binding.column
                && !link.target_global
                && common::alias::canonical_table_name(&link.target_table) == common::alias::canonical_table_name(source_table)) {
                return Err(Status::invalid_argument(format!("Blueprint binding '{}' source does not match its LINK column", binding.field_path)));
            }
        }
        if let Some(role) = binding.accounting_role.as_deref() {
            let expected_column = crate::capabilities::registry().blueprint_binding_column(table, role)?;
            if expected_column.as_deref() != Some(binding.column.as_str()) || binding.source_table.is_some() {
                return Err(Status::invalid_argument(format!("Blueprint binding '{}' has an invalid binding role", binding.field_path)));
            }
        }
    }
    let mut enabled_names = HashSet::new();
    for enabled in &blueprint.enabled_templates {
        validate_table_identifier(&enabled.root_table, TableIdentifierKind::Reference { label: "Blueprint enabled-template root" })?;
        validate_table_identifier(&enabled.input_table_name, TableIdentifierKind::Reference { label: "Blueprint enabled-template input" })?;
        let key = (common::alias::canonical_table_name(&enabled.template_name), enabled.template_source_sha256.clone());
        let template = blueprint.templates.iter().find(|template| {
            common::alias::canonical_table_name(&template.name) == key.0
                && template.source_sha256 == key.1
        }).ok_or_else(|| Status::invalid_argument(format!("Enabled template '{}' has no matching source version", enabled.template_name)))?;
        if template.input_table_name != enabled.input_table_name {
            return Err(Status::invalid_argument(format!("Enabled template '{}' has inconsistent input-table metadata", enabled.template_name)));
        }
        let root = blueprint.tables.iter().find(|table| !table.global
            && common::alias::canonical_table_name(&table.name) == common::alias::canonical_table_name(&enabled.root_table))
            .ok_or_else(|| Status::invalid_argument(format!("Enabled template '{}' has missing root table '{}'", enabled.template_name, enabled.root_table)))?;
        if !root.create || root.root_table.is_some() || common::alias::canonical_table_name(&root.name) != common::alias::canonical_table_name(&enabled.input_table_name) {
            return Err(Status::invalid_argument(format!("Enabled template '{}' does not identify its imported root table", enabled.template_name)));
        }
        if !enabled_names.insert(key.clone()) {
            return Err(Status::invalid_argument(format!("Blueprint enables template '{}' more than once", enabled.template_name)));
        }
        let declared = template_fields.get(&key).expect("validated template version");
        let bound = binding_paths.iter().filter_map(|(binding_key, path)| (binding_key == &key).then_some(path)).collect::<HashSet<_>>();
        if declared.len() != bound.len() || !declared.iter().all(|path| bound.contains(path)) {
            return Err(Status::invalid_argument(format!("Enabled template '{}' does not bind every declared field exactly once", enabled.template_name)));
        }
    }
    if binding_paths.iter().any(|(key, _)| !enabled_names.contains(key)) {
        return Err(Status::invalid_argument("Blueprint contains invoice bindings for a template that is not enabled"));
    }
    Ok(())
}

fn validate_physical_identifier(value: &str, kind: &str) -> Result<(), Status> {
    if value.is_empty() || value.len() > 63 || !value.bytes().all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_') {
        return Err(Status::invalid_argument(format!("{kind} '{value}' is not a safe PostgreSQL identifier")));
    }
    Ok(())
}

fn validate_blueprint_script_paths(blueprint: &Blueprint) -> Result<(), Status> {
    use crate::table_script::dependencies::DependencyType;
    let analyzer = DependencyAnalyzer::new(0);
    for table in blueprint.tables.iter().filter(|table| !table.scripts.is_empty()) {
        let links = blueprint.tables.iter().filter(|candidate| candidate.global == table.global).flat_map(|candidate| {
            candidate.links.iter().filter(move |link| link.target_global == table.global).map(move |link| common::relationship::RelationshipLink {
                source_table: common::alias::canonical_table_name(&candidate.name),
                target_table: common::alias::canonical_table_name(&link.target_table),
                fk_column: link.physical_column.clone(),
            })
        }).collect::<Vec<_>>();
        for script in &table.scripts {
            for dependency in analyzer.analyze_script_dependencies(&script.script).map_err(Status::from)? {
                if let DependencyType::RelatedAggregate { via_table, .. } = dependency.dependency_type {
                    common::relationship::resolve_anchored_relationship_path(
                        &common::alias::canonical_table_name(&table.name),
                        &common::alias::canonical_table_name(&dependency.name_in_script),
                        &common::alias::canonical_table_name(&via_table), &links,
                    ).map_err(|error| Status::invalid_argument(format!(
                        "Blueprint script on '{}.{}' requires its complete related-table FK path: {error}",
                        table.name, script.target_column,
                    )))?;
                }
            }
        }
    }
    Ok(())
}

async fn build_blueprint(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    selected_names: &[String],
) -> Result<Blueprint, Status> {
    let schema_id = get_schema_id(tx, profile_name).await?
        .ok_or_else(|| Status::not_found(format!("Profile '{profile_name}' was not found")))?;
    let source_tables = load_source_tables(tx, schema_id).await?;
    let initially_selected = select_source_tables(source_tables.clone(), selected_names)?;
    let all_local = source_tables.into_iter().map(|table| (table.id, table)).collect::<HashMap<_, _>>();
    let mut create_ids = initially_selected.iter().map(|table| table.id).collect::<HashSet<_>>();
    expand_families(&all_local, &mut create_ids);

    let mut required_local = HashSet::new();
    let mut globals = HashSet::new();
    let mut queue = create_ids.iter().copied().collect::<Vec<_>>();
    let mut visited = HashSet::new();
    while let Some(source_id) = queue.pop() {
        if !visited.insert(source_id) {
            continue;
        }
        let source = load_table_contract(tx, source_id, false).await?;
        let source_name = &source.name;
        let mut dependencies = outgoing_dependencies(tx, source_id).await?;
        if !source.scripts.is_empty() {
            let source_schema_id = if source.global {
                get_schema_id(tx, GLOBAL_SCHEMA_NAME).await?
                    .ok_or_else(|| crate::error::internal("Source global schema is missing"))?
            } else { schema_id };
            let analyzer = DependencyAnalyzer::new(source_schema_id);
            for script in &source.scripts {
                let mut script_dependencies = analyzer.analyze_script_dependencies(&script.script).map_err(Status::from)?;
                analyzer.resolve_related_aggregate_paths(tx, source_id, &mut script_dependencies).await.map_err(Status::from)?;
                for dependency in script_dependencies {
                    if let crate::table_script::dependencies::DependencyType::RelatedAggregate { path, .. } = dependency.dependency_type {
                        for hop in path {
                            let id = if source.global {
                                find_global_table(tx, &hop.to_table).await?
                            } else {
                                find_local_table(tx, schema_id, &hop.to_table).await?
                            }
                                .ok_or_else(|| Status::failed_precondition(format!(
                                    "Cannot export table '{source_name}': related script path table '{}' is missing", hop.to_table
                                )))?;
                            dependencies.push((id, "related script path".to_string()));
                        }
                    }
                }
            }
        }
        dependencies.extend(crate::capabilities::registry().blueprint_table_dependencies(tx, schema_id, &source).await?);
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
                return Err(Status::failed_precondition(format!(
                    "Cannot export table '{source_name}': its {dependency_kind} references missing table definition {target_id}. Repair or remove the stale dependency before exporting"
                )));
            };
            if target_kind == ManagedTableKind::System
                && dependency_kind == "table link"
                && target_schema == profile_name
                && is_provisioned_profile_system_table(false, &target_name)
            {
                continue;
            }
            if target_kind != ManagedTableKind::Dynamic {
                return Err(Status::failed_precondition(format!(
                    "Cannot export table '{source_name}': its {dependency_kind} references {} table '{target_schema}.{target_name}'. Portable profile exports currently support dependencies on dynamic tables only",
                    target_kind.as_str()
                )));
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
                return Err(Status::failed_precondition(format!(
                    "Table '{}' depends on unsupported table '{}.{}' outside its profile and global scope",
                    source_name,
                    target_schema,
                    target.table_name
                )));
            }
        }
    }

    let mut tables = Vec::new();
    let mut local_ids = create_ids.iter().chain(required_local.iter()).copied().collect::<Vec<_>>();
    local_ids.sort_unstable();
    for id in local_ids {
        tables.push(load_table_contract(tx, id, create_ids.contains(&id)).await?);
    }
    let mut global_ids = globals.into_iter().collect::<Vec<_>>();
    global_ids.sort_unstable();
    for id in global_ids {
        tables.push(load_table_contract(tx, id, false).await?);
    }
    tables.sort_by(|left, right| (left.global, &left.name).cmp(&(right.global, &right.name)));

    let profile = load_profile_contract(tx, schema_id).await?;
    let (templates, enabled_templates, invoice_bindings) =
        load_template_contracts(tx, profile_name, schema_id, &create_ids).await?;
    Ok(Blueprint {
        format: FORMAT.to_string(),
        version: VERSION,
        source_profile: profile_name.to_string(),
        profile,
        tables,
        templates,
        enabled_templates,
        invoice_bindings,
    })
}

fn expand_families(all: &HashMap<i64, SourceTable>, selected: &mut HashSet<i64>) {
    loop {
        let before = selected.len();
        let roots = selected.iter().filter_map(|id| all.get(id))
            .map(|table| table.root_table_definition_id.unwrap_or(table.id)).collect::<HashSet<_>>();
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

async fn outgoing_dependencies(tx: &mut Transaction<'_, Postgres>, source_id: i64) -> Result<Vec<(i64, String)>, Status> {
    sqlx::query_as(
        r#"SELECT linked_table_id, 'table link'::text FROM table_definition_links WHERE source_table_id = $1
           UNION
           SELECT target_table_id, 'script dependency'::text FROM script_dependencies WHERE source_table_id = $1
           UNION
           SELECT source_table_definition_id, 'invoice template binding'::text FROM invoice_template_field_bindings
           WHERE table_definition_id = $1 AND source_table_definition_id IS NOT NULL"#,
    )
    .bind(source_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal("Failed to load blueprint dependencies"))
}

async fn family_ids(tx: &mut Transaction<'_, Postgres>, table: &SourceTable) -> Result<Vec<i64>, Status> {
    let root = table.root_table_definition_id.unwrap_or(table.id);
    sqlx::query_scalar("SELECT id FROM table_definitions WHERE id = $1 OR root_table_definition_id = $1")
        .bind(root)
        .fetch_all(&mut **tx)
        .await
        .map_err(internal("Failed to load table family"))
}

async fn load_source_table_by_id(tx: &mut Transaction<'_, Postgres>, id: i64) -> Result<SourceTable, Status> {
    let row = sqlx::query(
        r#"SELECT definition.id, definition.table_name, definition.columns, definition.indexes,
                  definition.deleted, definition.row_display_columns, definition.root_table_definition_id,
                  definition.is_global
           FROM table_definitions definition WHERE definition.id = $1 AND definition.table_kind = 'dynamic'"#,
    )
    .bind(id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(internal("Failed to load blueprint table"))?
    .ok_or_else(|| Status::failed_precondition(format!("Dependency table definition {id} is missing or is not dynamic")))?;
    Ok(SourceTable {
        id: row.get("id"),
        table_name: row.get("table_name"),
        global: row.get("is_global"),
        root_table_definition_id: row.get("root_table_definition_id"),
        columns: row.get("columns"),
        indexes: row.get("indexes"),
        deleted: row.get("deleted"),
        row_display_columns: row.get("row_display_columns"),
    })
}

async fn load_table_contract(
    tx: &mut Transaction<'_, Postgres>,
    id: i64,
    create: bool,
) -> Result<TableContract, Status> {
    let table = load_source_table_by_id(tx, id).await?;
    if table.deleted {
        return Err(Status::failed_precondition(format!("Deleted table '{}' cannot be exported", table.table_name)));
    }
    let global: bool = sqlx::query_scalar("SELECT is_global FROM table_definitions WHERE id = $1")
        .bind(id).fetch_one(&mut **tx).await.map_err(internal("Failed to read table scope"))?;
    let root_table = match table.root_table_definition_id {
        Some(root) => Some(sqlx::query_scalar("SELECT table_name FROM table_definitions WHERE id = $1")
            .bind(root).fetch_one(&mut **tx).await.map_err(internal("Failed to read family root"))?),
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
        ).bind(id).bind(&mapping.physical_name).fetch_all(&mut **tx).await
            .map_err(internal("Failed to load option aliases"))?
            .into_iter().map(|row| OptionAliasContract { canonical_value: row.0, display_alias: row.1 }).collect::<Vec<_>>();
        option_aliases.sort();
        columns.push(ColumnContract {
            ordinal: mapping.ordinal,
            physical_name: mapping.physical_name,
            display_name: mapping.display_name,
            field_type: mapping.field_type,
            rounding: mapping.rounding,
            currency: mapping.currency,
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
        r#"SELECT source_column.physical_name, target.table_name, target.is_global
           FROM table_definition_links link
           JOIN table_definition_columns source_column ON source_column.id = link.column_id
           JOIN table_definitions target ON target.id = link.linked_table_id
           WHERE link.source_table_id = $1 ORDER BY source_column.physical_name"#,
    ).bind(id).fetch_all(&mut **tx).await.map_err(internal("Failed to load blueprint links"))?
        .into_iter().map(|row| LinkContract {
            physical_column: row.get("physical_name"), target_table: row.get("table_name"), target_global: row.get("is_global"),
        }).collect::<Vec<_>>();
    links.sort();
    let mut projections = sqlx::query(
        r#"SELECT output.physical_name AS output_physical, link_column.physical_name AS link_physical,
                  source_column.physical_name AS source_physical
           FROM table_definition_link_projections projection
           JOIN table_definition_columns output ON output.id = projection.output_column_id
           JOIN table_definition_columns link_column ON link_column.id = projection.link_column_id
           JOIN table_definition_columns source_column ON source_column.id = projection.source_column_id
           WHERE output.table_definition_id = $1 ORDER BY output.physical_name"#,
    ).bind(id).fetch_all(&mut **tx).await.map_err(internal("Failed to load blueprint projections"))?
        .into_iter().map(|row| ProjectionContract {
            output_physical_column: row.get("output_physical"), link_physical_column: row.get("link_physical"),
            source_physical_column: row.get("source_physical"),
        }).collect::<Vec<_>>();
    projections.sort();
    let validations = sqlx::query("SELECT data_key, config, locked FROM table_validation_rules WHERE table_def_id = $1 ORDER BY data_key")
        .bind(id).fetch_all(&mut **tx).await.map_err(internal("Failed to load blueprint validations"))?
        .into_iter().map(|row| ValidationContract { data_key: row.get("data_key"), config: row.get("config"), locked: row.get("locked") }).collect();
    let scripts = sqlx::query(
        "SELECT target_column, target_column_type, script, description FROM table_scripts WHERE table_definitions_id = $1 ORDER BY target_column",
    ).bind(id).fetch_all(&mut **tx).await.map_err(internal("Failed to load blueprint scripts"))?
        .into_iter().map(|row| ScriptContract {
            target_column: row.get("target_column"), target_column_type: row.get("target_column_type"),
            script: row.get("script"), description: row.get("description"),
        }).collect();
    let settings = crate::capabilities::registry().export_table_blueprint(tx, id).await?;
    Ok(TableContract {
        name: table.table_name, global, create, root_table, columns_json: table.columns,
        indexes_json: table.indexes, row_display_columns: table.row_display_columns,
        columns, links, projections, validations, scripts, settings,
    })
}

async fn load_profile_contract(tx: &mut Transaction<'_, Postgres>, schema_id: i64) -> Result<ProfileContract, Status> {
    let row = sqlx::query(
        "SELECT description, is_active
        FROM schemas
        WHERE id = $1",
    )
        .bind(schema_id).fetch_one(&mut **tx).await.map_err(internal("Failed to load profile settings"))?;
    Ok(ProfileContract {
        description: row.get("description"), is_active: row.get::<Option<bool>, _>("is_active").unwrap_or(true),
        settings: crate::capabilities::registry().export_profile_blueprint(tx, schema_id).await?,
    })
}

async fn load_template_contracts(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    schema_id: i64,
    create_ids: &HashSet<i64>,
) -> Result<(Vec<TemplateContract>, Vec<EnabledTemplateContract>, Vec<InvoiceBindingContract>), Status> {
    let has_enabled_table = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM table_definitions WHERE schema_id = $1 AND table_name = $2 AND table_kind = 'system')",
    ).bind(schema_id).bind(crate::document_data::ENABLED_INVOICE_TEMPLATES_TABLE_NAME)
        .fetch_one(&mut **tx).await.map_err(internal("Failed to inspect enabled templates"))?;
    if !has_enabled_table {
        return Ok((Vec::new(), Vec::new(), Vec::new()));
    }
    let enabled_table = format!("{}.{}", quote_identifier(profile_name), quote_identifier(crate::document_data::ENABLED_INVOICE_TEMPLATES_TABLE_NAME));
    let query = format!(
        r#"SELECT template.template_name, template.input_table_name, version.source_code,
                  version.source_sha256, version.typst_compiler_version, root.table_name
           FROM {enabled_table} enabled
           JOIN typst_templates template ON template.id = enabled.template_id
           JOIN typst_template_versions version ON version.id = enabled.applied_template_version_id
           JOIN table_definitions root ON root.id = enabled.root_table_definition_id
           WHERE enabled.root_table_definition_id = ANY($1) ORDER BY template.canonical_template_name"#,
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(query)).bind(&create_ids.iter().copied().collect::<Vec<_>>())
        .fetch_all(&mut **tx).await.map_err(internal("Failed to export enabled templates"))?;
    let mut templates = Vec::new();
    let mut enabled = Vec::new();
    for row in rows {
        let template = TemplateContract {
            name: row.get("template_name"), input_table_name: row.get("input_table_name"),
            source_code: row.get("source_code"), source_sha256: row.get("source_sha256"),
            compiler_version: row.get("typst_compiler_version"),
        };
        enabled.push(EnabledTemplateContract {
            template_name: template.name.clone(), template_source_sha256: template.source_sha256.clone(),
            root_table: row.get("table_name"), input_table_name: template.input_table_name.clone(),
        });
        if !templates.iter().any(|existing: &TemplateContract| existing.name == template.name && existing.source_sha256 == template.source_sha256) {
            templates.push(template);
        }
    }
    let bindings = sqlx::query(
        r#"SELECT template.template_name, version.source_sha256, binding.field_path, binding.ordinal,
                  target_table.table_name, target_column.physical_name,
                  source_table.table_name AS source_table, source_column.physical_name AS source_column,
                  binding.accounting_role
           FROM invoice_template_field_bindings binding
           JOIN typst_template_versions version ON version.id = binding.template_version_id
           JOIN typst_templates template ON template.id = version.template_id
           JOIN table_definitions target_table ON target_table.id = binding.table_definition_id
           JOIN table_definition_columns target_column ON target_column.id = binding.column_definition_id
           LEFT JOIN table_definitions source_table ON source_table.id = binding.source_table_definition_id
           LEFT JOIN table_definition_columns source_column ON source_column.id = binding.source_column_definition_id
           WHERE binding.schema_id = $1 AND binding.table_definition_id = ANY($2)
           ORDER BY template.canonical_template_name, binding.ordinal"#,
    ).bind(schema_id).bind(&create_ids.iter().copied().collect::<Vec<_>>())
        .fetch_all(&mut **tx).await.map_err(internal("Failed to export invoice bindings"))?
        .into_iter().map(|row| InvoiceBindingContract {
            template_name: row.get("template_name"), template_source_sha256: row.get("source_sha256"),
            field_path: row.get("field_path"), ordinal: row.get("ordinal"), table: row.get("table_name"),
            column: row.get("physical_name"), source_table: row.get("source_table"),
            source_column: row.get("source_column"), accounting_role: row.get("accounting_role"),
        }).collect();
    templates.sort_by(|left, right| (&left.name, &left.source_sha256).cmp(&(&right.name, &right.source_sha256)));
    Ok((templates, enabled, bindings))
}

async fn plan_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    target: &str,
    blueprint: &Blueprint,
) -> Result<Plan, Status> {
    let target_schema_id = get_schema_id(tx, target).await?;
    let mut actions = Vec::new();
    actions.extend(crate::capabilities::registry().plan_profile_blueprint(tx, &crate::capabilities::BlueprintPlanContext {
        target_schema_id, target_profile_name: target, tables: &blueprint.tables,
    }, &blueprint.profile.settings).await?);
    match target_schema_id {
        Some(_) => {
            actions.push(action("reuse", format!("profile/{target}"), "destination profile exists"));

        }
        None => actions.push(action("create", format!("profile/{target}"), "new empty profile")),
    }

    for table in &blueprint.tables {
        let scope_name = if table.global { crate::catalog::table_resolution::GLOBAL_SCHEMA_NAME } else { target };
        let modules = crate::capabilities::for_profile_on(&mut **tx, scope_name).await?;
        modules.validate_field_types(table.columns.iter().map(|column| column.field_type.as_str()))?;
        modules.validate_table_blueprint(table)?;

        if table.global {
            let existing = find_global_table(tx, &table.name).await?;
            match existing {
                Some(id) => compare_existing_table(tx, table, id, "global", &mut actions).await?,
                None => {
                    let local_conflict = sqlx::query_scalar::<_, bool>(
                        "SELECT EXISTS (SELECT 1 FROM table_definitions WHERE canonical_table_name = $1 AND is_global = FALSE AND deleted = FALSE)",
                    ).bind(common::alias::canonical_table_name(&table.name)).fetch_one(&mut **tx).await
                        .map_err(internal("Failed to inspect global name conflicts"))?;
                    if local_conflict {
                        actions.push(action("conflict", format!("global/{}", table.name), "a profile-local table already uses this globally reserved name"));
                    } else {
                        actions.push(action("create", format!("global/{}", table.name), "required global table is missing"));
                    }
                }
            }
        } else if table.create {
            let local = match target_schema_id {
                Some(schema_id) => find_local_table(tx, schema_id, &table.name).await?,
                None => None,
            };
            let global = find_global_table(tx, &table.name).await?;
            if let Some(id) = local {
                compare_existing_table(tx, table, id, &format!("profile/{target}"), &mut actions).await?;
            } else if global.is_some() {
                actions.push(action("conflict", format!("profile/{target}/{}", table.name), "selected table name already exists in the destination's visible scope"));
            } else {
                actions.push(action("create", format!("profile/{target}/{}", table.name), "selected blueprint table"));
            }
        } else {
            let existing = match target_schema_id {
                Some(schema_id) => find_local_table(tx, schema_id, &table.name).await?,
                None => None,
            };
            match existing {
                Some(id) => compare_existing_table(tx, table, id, &format!("profile/{target}"), &mut actions).await?,
                None => actions.push(action("conflict", format!("profile/{target}/{}", table.name), "required unselected local dependency is missing")),
            }
        }
    }

    plan_templates(tx, blueprint, &mut actions).await?;
    if let Some(schema_id) = target_schema_id {
        plan_enabled_templates(tx, schema_id, target, blueprint, &mut actions).await?;
    }
    let can_import = actions.iter().all(|item| item.action != "conflict");
    let hash = plan_hash(blueprint, target, &actions)?;
    Ok(Plan { actions, can_import, hash })
}

fn plan_hash(blueprint: &Blueprint, target: &str, actions: &[ActionRecord]) -> Result<String, Status> {
    let action_json = serde_json::to_vec(actions)
        .map_err(|error| crate::error::internal(format!("Failed to serialize import plan: {error}")))?;
    let canonical_blueprint = serde_json::to_vec(blueprint)
        .map_err(|error| crate::error::internal(format!("Failed to canonicalize blueprint: {error}")))?;
    let mut hash_input = Vec::with_capacity(canonical_blueprint.len() + target.len() + action_json.len());
    hash_input.extend_from_slice(&canonical_blueprint);
    hash_input.extend_from_slice(target.as_bytes());
    hash_input.extend_from_slice(&action_json);
    Ok(digest(&hash_input))
}

async fn lock_import_resources(
    tx: &mut Transaction<'_, Postgres>,
    blueprint: &Blueprint,
) -> Result<(), Status> {
    let mut template_names = blueprint.templates.iter()
        .map(|template| template.name.trim().to_lowercase())
        .collect::<Vec<_>>();
    template_names.sort();
    template_names.dedup();
    for template_name in template_names {
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended(lower(btrim($1)), 0))")
            .bind(template_name)
            .execute(&mut **tx)
            .await
            .map_err(internal("Failed to lock imported Typst template"))?;
    }
    let mut table_names = blueprint.tables.iter()
        .map(|table| common::alias::canonical_table_name(&table.name))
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

async fn compare_existing_table(
    tx: &mut Transaction<'_, Postgres>,
    expected: &TableContract,
    existing_id: i64,
    scope: &str,
    actions: &mut Vec<ActionRecord>,
) -> Result<(), Status> {
    let actual = load_table_contract(tx, existing_id, false).await?;
    let resource = format!("{scope}/{}", expected.name);
    let mut normalized = expected.clone();
    normalized.create = false;
    if can_complete_existing_table(expected, &actual) {
        let detail = if normalized == actual { "semantic contract is identical" }
            else { "table definition matches; missing scripts and validations will be imported" };
        actions.push(action("reuse", resource, detail));
    } else {
        actions.push(action("conflict", resource, contract_difference(&normalized, &actual)));
    }
    Ok(())
}

fn can_complete_existing_table(expected: &TableContract, actual: &TableContract) -> bool {
    let mut completed = actual.clone();
    completed.create = expected.create;
    if expected.global || !expected.create {
        return completed == *expected;
    }
    if actual.scripts.iter().any(|script| !expected.scripts.contains(script))
        || actual.validations.iter().any(|validation| !expected.validations.contains(validation)) {
        return false;
    }
    completed.scripts = expected.scripts.clone();
    completed.validations = expected.validations.clone();
    completed == *expected
}

fn contract_difference(expected: &TableContract, actual: &TableContract) -> String {
    let category = if expected.columns_json != actual.columns_json || expected.columns != actual.columns {
        "column definitions, aliases, or option aliases differ".to_string()
    } else if expected.links != actual.links {
        "table links differ".to_string()
    } else if expected.projections != actual.projections {
        "linked projections differ".to_string()
    } else if expected.validations != actual.validations {
        "field validations differ".to_string()
    } else if expected.scripts != actual.scripts {
        "Steel scripts differ".to_string()
    } else if expected.indexes_json != actual.indexes_json {
        "indexes differ".to_string()
    } else if expected.settings != actual.settings {
        "capability behaviour differs".to_string()
    } else if expected.root_table != actual.root_table || expected.row_display_columns != actual.row_display_columns {
        "table family or presentation contract differs".to_string()
    } else {
        "table scope or another structural property differs".to_string()
    };
    let expected = serde_json::to_value(expected).expect("table contract is serializable");
    let actual = serde_json::to_value(actual).expect("table contract is serializable");
    let mut differences = Vec::new();
    collect_contract_differences("", Some(&expected), Some(&actual), &mut differences);
    format!("{category}: {}", differences.join("; "))
}

fn collect_contract_differences(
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
            let keys = left.keys().chain(right.keys()).collect::<std::collections::BTreeSet<_>>();
            for key in keys {
                let child = if path.is_empty() { key.clone() } else { format!("{path}.{key}") };
                collect_contract_differences(&child, left.get(key), right.get(key), differences);
            }
        }
        (Some(Value::Array(left)), Some(Value::Array(right))) => {
            for index in 0..left.len().max(right.len()) {
                let identity = left.get(index).or_else(|| right.get(index))
                    .and_then(|item| item.get("physical_name").or_else(|| item.get("canonical_value")))
                    .map(|name| format!(", {name}"))
                    .unwrap_or_default();
                collect_contract_differences(
                    &format!("{path}[{index}{identity}]"), left.get(index), right.get(index), differences,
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
                let text = value.map(Value::to_string).unwrap_or_else(|| "<missing>".to_string());
                if text.chars().count() > 240 {
                    format!("{}… (truncated)", text.chars().take(240).collect::<String>())
                } else {
                    text
                }
            };
            differences.push(format!(
                "{path}: blueprint expected {}, stored actual {}", render(expected), render(actual),
            ));
        }
    }
}

async fn find_global_table(tx: &mut Transaction<'_, Postgres>, name: &str) -> Result<Option<i64>, Status> {
    sqlx::query_scalar(
        "SELECT id FROM table_definitions WHERE canonical_table_name = $1 AND is_global = TRUE AND deleted = FALSE",
    ).bind(common::alias::canonical_table_name(name)).fetch_optional(&mut **tx).await
        .map_err(internal("Failed to inspect destination global table"))
}

async fn find_local_table(tx: &mut Transaction<'_, Postgres>, schema_id: i64, name: &str) -> Result<Option<i64>, Status> {
    sqlx::query_scalar(
        "SELECT id FROM table_definitions WHERE schema_id = $1 AND canonical_table_name = $2 AND is_global = FALSE AND deleted = FALSE",
    ).bind(schema_id).bind(common::alias::canonical_table_name(name)).fetch_optional(&mut **tx).await
        .map_err(internal("Failed to inspect destination profile table"))
}

async fn plan_templates(
    tx: &mut Transaction<'_, Postgres>,
    blueprint: &Blueprint,
    actions: &mut Vec<ActionRecord>,
) -> Result<(), Status> {
    for template in &blueprint.templates {
        let existing = sqlx::query_as::<_, (i64, String)>(
            "SELECT id, input_table_name FROM typst_templates WHERE canonical_template_name = lower(btrim($1))",
        ).bind(&template.name).fetch_optional(&mut **tx).await.map_err(internal("Failed to inspect destination template"))?;
        let Some((template_id, input_table_name)) = existing else {
            actions.push(action("create", format!("template/{}", template.name), "template and tested source version are missing"));
            continue;
        };
        if input_table_name != template.input_table_name {
            actions.push(action("conflict", format!("template/{}", template.name), "input-table contract differs"));
            continue;
        }
        let same = sqlx::query_scalar::<_, bool>(
            r#"SELECT EXISTS (SELECT 1 FROM typst_template_versions
               WHERE template_id = $1 AND source_sha256 = $2 AND source_code = $3 AND typst_compiler_version = $4)"#,
        ).bind(template_id).bind(&template.source_sha256).bind(&template.source_code).bind(&template.compiler_version)
            .fetch_one(&mut **tx).await.map_err(internal("Failed to inspect destination template version"))?;
        actions.push(if same {
            action("reuse", format!("template/{}/{}", template.name, template.source_sha256), "identical immutable source exists")
        } else {
            action("conflict", format!("template/{}", template.name), "a template with this name exists but the tested source version differs")
        });
    }
    Ok(())
}

async fn plan_enabled_templates(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    target: &str,
    blueprint: &Blueprint,
    actions: &mut Vec<ActionRecord>,
) -> Result<(), Status> {
    if blueprint.enabled_templates.is_empty() {
        return Ok(());
    }
    let has_table = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM table_definitions WHERE schema_id = $1 AND table_name = $2 AND table_kind = 'system')",
    ).bind(schema_id).bind(crate::document_data::ENABLED_INVOICE_TEMPLATES_TABLE_NAME)
        .fetch_one(&mut **tx).await.map_err(internal("Failed to inspect destination enabled templates"))?;
    if !has_table {
        return Ok(());
    }
    let qualified = format!("{}.{}", quote_identifier(target), quote_identifier(crate::document_data::ENABLED_INVOICE_TEMPLATES_TABLE_NAME));
    for enabled in &blueprint.enabled_templates {
        let query = format!("SELECT root_table_definition_id FROM {qualified} WHERE lower(btrim(template_name)) = lower(btrim($1))");
        if sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(query)).bind(&enabled.template_name)
            .fetch_optional(&mut **tx).await.map_err(internal("Failed to inspect enabled template collision"))?.is_some() {
            actions.push(action("conflict", format!("profile/{target}/enabled-template/{}", enabled.template_name), "template is already enabled for another destination table family"));
        }
    }
    Ok(())
}

fn action(action: impl Into<String>, resource: impl Into<String>, detail: impl Into<String>) -> ActionRecord {
    ActionRecord { action: action.into(), resource: resource.into(), detail: detail.into() }
}

fn plan_response(plan: Plan) -> PlanProfileBlueprintImportResponse {
    PlanProfileBlueprintImportResponse {
        can_import: plan.can_import,
        plan_sha256: plan.hash,
        actions: plan.actions.into_iter().map(|item| ProfileBlueprintImportAction {
            action: item.action, resource: item.resource, detail: item.detail,
        }).collect(),
    }
}

async fn apply_blueprint(
    tx: &mut Transaction<'_, Postgres>,
    target: &str,
    blueprint: &Blueprint,
) -> Result<ApplyStats, Status> {
    let (target_schema_id, target_is_new) = ensure_destination_profile(tx, target, &blueprint.profile).await?;
    if target_is_new {
        crate::capabilities::selection::activate_profile(tx, target_schema_id, target).await?;
    }
    if target_is_new || !blueprint.enabled_templates.is_empty() {
        provision_enabled_invoice_templates_system_table(tx, target_schema_id, target).await?;
    }
    let mut ids = crate::capabilities::registry().apply_profile_blueprint(
        tx, crate::capabilities::BlueprintImportPhase::BeforeTables,
        &crate::capabilities::BlueprintImportContext {
            target_schema_id, target_profile_name: target, target_is_new,
            tables: &blueprint.tables, created_tables: &[], table_ids: &HashMap::new(),
        }, &blueprint.profile.settings,
    ).await?;

    let local_create = blueprint.tables.iter().filter(|table| !table.global && table.create).collect::<Vec<_>>();
    let copies_quantity_ledger = local_create.iter().any(|table| table.columns.iter().any(|column| column_quantity_ledger(&table.columns_json, &column.display_name)));
    if target_is_new || copies_quantity_ledger {
        provision_quantity_ledger_system_table(tx, target_schema_id, target).await?;
    }

    let global_schema_id = ensure_global_schema_if_needed(tx, blueprint.tables.iter().any(|table| table.global)).await?;
    let mut globals_created = 0;
    let mut globals_reused = 0;
    for table in blueprint.tables.iter().filter(|table| table.global) {
        let key = (true, common::alias::canonical_table_name(&table.name));
        if let Some(id) = find_global_table(tx, &table.name).await? {
            ids.insert(key, id);
            globals_reused += 1;
        } else {
            let id = insert_table_shell(tx, global_schema_id.expect("global schema exists"), table).await?;
            ids.insert(key, id);
            globals_created += 1;
        }
    }
    for table in blueprint.tables.iter().filter(|table| !table.global && !table.create) {
        let id = find_local_table(tx, target_schema_id, &table.name).await?
            .ok_or_else(|| Status::failed_precondition(format!("Required destination table '{}' disappeared after preflight", table.name)))?;
        ids.insert((false, common::alias::canonical_table_name(&table.name)), id);
    }
    let mut tables_created = 0;
    for table in &local_create {
        let id = match find_local_table(tx, target_schema_id, &table.name).await? {
            Some(id) => id,
            None => {
                tables_created += 1;
                insert_table_shell(tx, target_schema_id, table).await?
            }
        };
        ids.insert((false, common::alias::canonical_table_name(&table.name)), id);
    }

    let mut actually_created = Vec::new();
    for table in blueprint.tables.iter().filter(|table| table.create || table.global) {
        let id = table_id(&ids, table.global, &table.name)?;
        let has_columns = sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM table_definition_columns WHERE table_definition_id = $1)",
        ).bind(id).fetch_one(&mut **tx).await.map_err(internal("Failed to inspect imported table shell"))?;
        if !has_columns {
            actually_created.push(table);
        }
    }
    for table in &actually_created {
        let id = table_id(&ids, table.global, &table.name)?;
        insert_columns(tx, id, &table.columns).await?;
        let mappings = column_mappings(&table.columns)?;
        create_physical_table(tx, if table.global { GLOBAL_SCHEMA_NAME } else { target }, &table.name, &mappings, id).await?;
    }
    crate::capabilities::registry().apply_profile_blueprint(
        tx, crate::capabilities::BlueprintImportPhase::TablesCreated,
        &crate::capabilities::BlueprintImportContext {
            target_schema_id, target_profile_name: target, target_is_new,
            tables: &blueprint.tables, created_tables: &actually_created, table_ids: &ids,
        }, &blueprint.profile.settings,
    ).await?;

    for table in &actually_created {
        if let Some(root) = &table.root_table {
            let id = table_id(&ids, table.global, &table.name)?;
            let root_id = table_id(&ids, table.global, root)?;
            sqlx::query("UPDATE table_definitions SET root_table_definition_id = $2 WHERE id = $1")
                .bind(id).bind(root_id).execute(&mut **tx).await.map_err(internal("Failed to restore table family"))?;
        }
    }

    let mut links_by_table: HashMap<(bool, String), Vec<Link>> = HashMap::new();
    for table in &actually_created {
        let source_id = table_id(&ids, table.global, &table.name)?;
        let scope = if table.global { GLOBAL_SCHEMA_NAME } else { target };
        for link in &table.links {
            let target_id = table_id(&ids, link.target_global, &link.target_table)?;
            let column_id = sqlx::query_scalar::<_, i64>(
                "SELECT id FROM table_definition_columns WHERE table_definition_id = $1 AND physical_name = $2",
            ).bind(source_id).bind(&link.physical_column).fetch_one(&mut **tx).await
                .map_err(internal("Failed to resolve imported link column"))?;
            sqlx::query(
                "INSERT INTO table_definition_links (column_id, source_table_id, linked_table_id, version_column_name) VALUES ($1, $2, $3, $4)",
            ).bind(column_id).bind(source_id).bind(target_id).bind(link_version_column_name(&link.physical_column))
                .execute(&mut **tx).await.map_err(internal("Failed to restore table link"))?;
            let runtime_link = Link {
                source_table_id: source_id, source_table_name: table.name.clone(), linked_table_id: target_id,
                physical_name: link.physical_column.clone(), linked_table_name: link.target_table.clone(),
                linked_table_global: link.target_global,
            };
            add_link_version_column(tx, scope, &runtime_link).await?;
            add_foreign_key(tx, scope, &runtime_link).await?;
            links_by_table.entry((table.global, common::alias::canonical_table_name(&table.name))).or_default().push(runtime_link);
        }
    }

    for table in &actually_created {
        let id = table_id(&ids, table.global, &table.name)?;
        insert_projections(tx, id, table, &ids).await?;
        let mappings = column_mappings(&table.columns)?;
        let indexes = parse_indexes(&table.indexes_json, &table.name)?;
        let key = (table.global, common::alias::canonical_table_name(&table.name));
        create_indexes(
            tx, if table.global { GLOBAL_SCHEMA_NAME } else { target }, &table.name, &mappings,
            &indexes, links_by_table.get(&key).into_iter().flatten(),
        ).await?;
        insert_validations(tx, id, &table.validations).await?;
    }

    crate::capabilities::registry().apply_profile_blueprint(
        tx, crate::capabilities::BlueprintImportPhase::AfterTables,
        &crate::capabilities::BlueprintImportContext {
            target_schema_id, target_profile_name: target, target_is_new,
            tables: &blueprint.tables, created_tables: &actually_created, table_ids: &ids,
        }, &blueprint.profile.settings,
    ).await?;

    for table in &actually_created {
        let id = table_id(&ids, table.global, &table.name)?;
        let schema_id = if table.global { global_schema_id.expect("global schema exists") } else { target_schema_id };
        insert_scripts(tx, schema_id, id, &table.scripts).await?;
    }

    for table in blueprint.tables.iter().filter(|table| !actually_created.contains(table)) {
        let id = table_id(&ids, table.global, &table.name)?;
        let actual = load_table_contract(tx, id, false).await?;
        if !can_complete_existing_table(table, &actual) {
            return Err(Status::failed_precondition(format!("Destination table '{}' changed after preflight", table.name)));
        }
        let validations = table.validations.iter().filter(|item| !actual.validations.contains(item)).cloned().collect::<Vec<_>>();
        let scripts = table.scripts.iter().filter(|item| !actual.scripts.contains(item)).cloned().collect::<Vec<_>>();
        insert_validations(tx, id, &validations).await?;
        let schema_id = if table.global { global_schema_id.expect("global schema exists") } else { target_schema_id };
        insert_scripts(tx, schema_id, id, &scripts).await?;
    }

    let (template_ids, templates_created, templates_reused) = apply_templates(tx, &blueprint.templates).await?;
    apply_enabled_templates(tx, target_schema_id, target, blueprint, &ids, &template_ids).await?;
    apply_invoice_bindings(tx, target_schema_id, blueprint, &ids, &template_ids).await?;

    Ok(ApplyStats {
        tables_created,
        globals_created,
        globals_reused,
        templates_created,
        templates_reused,
    })
}

async fn verify_applied_tables(
    tx: &mut Transaction<'_, Postgres>,
    target: &str,
    blueprint: &Blueprint,
) -> Result<(), Status> {
    let target_schema_id = get_schema_id(tx, target).await?
        .ok_or_else(|| crate::error::internal("Imported destination profile is missing"))?;
    for expected in &blueprint.tables {
        let actual_id = if expected.global {
            find_global_table(tx, &expected.name).await?
        } else {
            find_local_table(tx, target_schema_id, &expected.name).await?
        }.ok_or_else(|| Status::failed_precondition(format!("Imported table '{}' is missing during final verification", expected.name)))?;
        let actual = load_table_contract(tx, actual_id, false).await?;
        let mut expected = expected.clone();
        expected.create = false;
        if actual != expected {
            return Err(Status::failed_precondition(format!(
                "Imported table '{}' failed final contract verification: {}",
                expected.name,
                contract_difference(&expected, &actual)
            )));
        }
    }
    Ok(())
}

async fn verify_applied_templates(
    tx: &mut Transaction<'_, Postgres>,
    target: &str,
    blueprint: &Blueprint,
) -> Result<(), Status> {
    if blueprint.templates.is_empty() && blueprint.enabled_templates.is_empty() && blueprint.invoice_bindings.is_empty() {
        return Ok(());
    }
    let schema_id = get_schema_id(tx, target).await?
        .ok_or_else(|| crate::error::internal("Imported destination profile is missing"))?;
    let mut table_ids = HashSet::new();
    for table in blueprint.tables.iter().filter(|table| !table.global && table.create) {
        table_ids.insert(find_local_table(tx, schema_id, &table.name).await?
            .ok_or_else(|| crate::error::internal("Imported template table is missing"))?);
    }
    let (actual_templates, mut actual_enabled, mut actual_bindings) =
        load_template_contracts(tx, target, schema_id, &table_ids).await?;
    let expected_templates = blueprint.templates.clone();
    let mut expected_enabled = blueprint.enabled_templates.clone();
    let mut expected_bindings = blueprint.invoice_bindings.clone();
    actual_enabled.sort_by(|left, right| (&left.template_name, &left.root_table).cmp(&(&right.template_name, &right.root_table)));
    expected_enabled.sort_by(|left, right| (&left.template_name, &left.root_table).cmp(&(&right.template_name, &right.root_table)));
    actual_bindings.sort_by(|left, right| (&left.template_name, left.ordinal, &left.field_path).cmp(&(&right.template_name, right.ordinal, &right.field_path)));
    expected_bindings.sort_by(|left, right| (&left.template_name, left.ordinal, &left.field_path).cmp(&(&right.template_name, right.ordinal, &right.field_path)));
    if actual_templates != expected_templates || actual_enabled != expected_enabled || actual_bindings != expected_bindings {
        return Err(Status::failed_precondition("Imported Typst templates or field bindings failed final contract verification"));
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
    ).bind(target).bind(&source.description).bind(source.is_active)
        .fetch_optional(&mut **tx).await.map_err(internal("Failed to create destination profile metadata"))?
        .ok_or_else(|| Status::failed_precondition("Destination profile was created concurrently; run preflight again"))?.get("id");
    ensure_physical_schema(tx, target).await?;
    Ok((id, true))
}

async fn ensure_global_schema_if_needed(
    tx: &mut Transaction<'_, Postgres>,
    needed: bool,
) -> Result<Option<i64>, Status> {
    if !needed {
        return Ok(None);
    }
    let id = if let Some(id) = get_schema_id(tx, GLOBAL_SCHEMA_NAME).await? {
        id
    } else {
        sqlx::query_scalar(
            "INSERT INTO schemas (name, is_active) VALUES ($1, TRUE) ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name RETURNING id",
        )
            .bind(GLOBAL_SCHEMA_NAME).fetch_one(&mut **tx).await.map_err(internal("Failed to create global metadata scope"))?
    };
    ensure_physical_schema(tx, GLOBAL_SCHEMA_NAME).await?;
    Ok(Some(id))
}

async fn insert_table_shell(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table: &TableContract,
) -> Result<i64, Status> {
    sqlx::query(
        r#"INSERT INTO table_definitions
           (deleted, table_name, columns, indexes, table_kind, is_global, schema_id, row_display_columns)
           VALUES (FALSE, $1, $2, $3, 'dynamic', $4, $5, $6) RETURNING id"#,
    ).bind(&table.name).bind(&table.columns_json).bind(&table.indexes_json).bind(table.global)
        .bind(schema_id).bind(&table.row_display_columns).fetch_one(&mut **tx).await
        .map_err(internal("Failed to create imported table metadata")).map(|row| row.get("id"))
}

async fn insert_columns(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    columns: &[ColumnContract],
) -> Result<(), Status> {
    for column in columns {
        let column_id: i64 = sqlx::query(
            r#"INSERT INTO table_definition_columns
               (table_definition_id, ordinal, physical_name, display_name, canonical_display_name,
                field_type, rounding, currency, generated_from_physical_column, generated_role,
                hidden_from_forms, invoice_template_managed)
               VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) RETURNING id"#,
        ).bind(table_id).bind(column.ordinal).bind(&column.physical_name).bind(&column.display_name)
            .bind(common::alias::canonical_alias(&column.display_name)).bind(&column.field_type)
            .bind(column.rounding.as_storage_str()).bind(&column.currency).bind(&column.generated_from_physical_column)
            .bind(&column.generated_role).bind(column.hidden_from_forms).bind(column.invoice_template_managed)
            .fetch_one(&mut **tx).await.map_err(internal("Failed to create imported column metadata"))?.get("id");
        for alias in &column.option_aliases {
            sqlx::query(
                "INSERT INTO column_option_value_aliases (column_id, canonical_value, display_alias, canonical_display_alias) VALUES ($1,$2,$3,$4)",
            ).bind(column_id).bind(&alias.canonical_value).bind(&alias.display_alias)
                .bind(common::alias::canonical_alias(&alias.display_alias)).execute(&mut **tx).await
                .map_err(internal("Failed to create imported option alias"))?;
        }
    }
    Ok(())
}

fn column_mappings(columns: &[ColumnContract]) -> Result<Vec<ColumnMapping>, Status> {
    columns.iter().map(|column| Ok(ColumnMapping {
        ordinal: column.ordinal,
        physical_name: column.physical_name.clone(),
        display_name: column.display_name.clone(),
        field_type: column.field_type.clone(),
        sql_type: map_field_type(&column.field_type)?,
        rounding: column.rounding,
        currency: column.currency.clone(),
        generated_from_physical_column: column.generated_from_physical_column.clone(),
        generated_role: column.generated_role.clone(),
        hidden_from_forms: column.hidden_from_forms,
        invoice_template_managed: column.invoice_template_managed,
        quantity_ledger: column.quantity_ledger,
        boolean_ledger: column.boolean_ledger,
    })).collect()
}

fn column_quantity_ledger(columns_json: &Value, display_name: &str) -> bool {
    serde_json::from_value::<Vec<ColumnDefinition>>(columns_json.clone()).ok().is_some_and(|columns| {
        columns.into_iter().any(|column| column.name == display_name && column.quantity_ledger)
    })
}

fn table_id(ids: &HashMap<(bool, String), i64>, global: bool, name: &str) -> Result<i64, Status> {
    ids.get(&(global, common::alias::canonical_table_name(name))).copied().ok_or_else(|| {
        crate::error::internal(format!("Blueprint reference to unresolved {} table '{}'", if global { "global" } else { "profile" }, name))
    })
}

async fn insert_projections(
    tx: &mut Transaction<'_, Postgres>,
    source_table_id: i64,
    table: &TableContract,
    ids: &HashMap<(bool, String), i64>,
) -> Result<(), Status> {
    for projection in &table.projections {
        let link = table.links.iter().find(|link| link.physical_column == projection.link_physical_column)
            .ok_or_else(|| Status::invalid_argument(format!("Projection on '{}' has no matching link", table.name)))?;
        let linked_id = table_id(ids, link.target_global, &link.target_table)?;
        let inserted = sqlx::query(
            r#"INSERT INTO table_definition_link_projections (output_column_id, link_column_id, source_column_id)
               SELECT output.id, link_column.id, source_column.id
               FROM table_definition_columns output, table_definition_columns link_column, table_definition_columns source_column
               WHERE output.table_definition_id = $1 AND output.physical_name = $2
                 AND link_column.table_definition_id = $1 AND link_column.physical_name = $3
                 AND source_column.table_definition_id = $4 AND source_column.physical_name = $5"#,
        ).bind(source_table_id).bind(&projection.output_physical_column).bind(&projection.link_physical_column)
            .bind(linked_id).bind(&projection.source_physical_column).execute(&mut **tx).await
            .map_err(internal("Failed to create imported projection"))?;
        if inserted.rows_affected() != 1 {
            return Err(Status::failed_precondition(format!("Projection on '{}' could not resolve its destination columns", table.name)));
        }
    }
    Ok(())
}

async fn insert_validations(tx: &mut Transaction<'_, Postgres>, table_id: i64, validations: &[ValidationContract]) -> Result<(), Status> {
    for validation in validations {
        sqlx::query(
            "INSERT INTO table_validation_rules (table_def_id, data_key, config, locked, updated_at) VALUES ($1,$2,$3,$4,now())",
        ).bind(table_id).bind(&validation.data_key).bind(&validation.config).bind(validation.locked)
            .execute(&mut **tx).await.map_err(internal("Failed to create imported validation"))?;
    }
    Ok(())
}

async fn insert_scripts(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table_id: i64,
    scripts: &[ScriptContract],
) -> Result<(), Status> {
    let analyzer = DependencyAnalyzer::new(schema_id);
    for script in scripts {
        let script_id: i64 = sqlx::query(
            r#"INSERT INTO table_scripts
               (table_definitions_id, target_table, target_column, target_column_type, script, description, schema_id)
               SELECT $1, table_name, $2, $3, $4, $5, $6 FROM table_definitions WHERE id = $1 RETURNING id"#,
        ).bind(table_id).bind(&script.target_column).bind(&script.target_column_type).bind(&script.script)
            .bind(&script.description).bind(schema_id).fetch_one(&mut **tx).await
            .map_err(internal("Failed to create imported Steel script"))?.get("id");
        let mut dependencies = analyzer.analyze_script_dependencies(&script.script).map_err(Status::from)?;
        analyzer.resolve_dependencies(tx, table_id, &mut dependencies).await.map_err(Status::from)?;
        analyzer.save_dependencies(tx, script_id, table_id, &dependencies).await.map_err(Status::from)?;
    }
    Ok(())
}

async fn apply_templates(
    tx: &mut Transaction<'_, Postgres>,
    templates: &[TemplateContract],
) -> Result<(HashMap<(String, String), (i64, i64)>, i32, i32), Status> {
    let mut ids = HashMap::new();
    let mut created = 0;
    let mut reused = 0;
    for template in templates {
        if digest(template.source_code.as_bytes()) != template.source_sha256 {
            return Err(Status::invalid_argument(format!("Typst template '{}' has an invalid source checksum", template.name)));
        }
        let existing = sqlx::query_as::<_, (i64, String)>(
            "SELECT id, input_table_name FROM typst_templates WHERE canonical_template_name = lower(btrim($1)) FOR UPDATE",
        ).bind(&template.name).fetch_optional(&mut **tx).await.map_err(internal("Failed to lock imported template"))?;
        let template_existed = existing.is_some();
        let template_id = match existing {
            Some((id, input)) if input == template.input_table_name => id,
            Some(_) => return Err(Status::failed_precondition(format!("Typst template '{}' changed after preflight", template.name))),
            None => {
                sqlx::query(
                    "INSERT INTO typst_templates (template_name, input_table_name, created_by) VALUES ($1, $2, NULL) RETURNING id",
                ).bind(&template.name).bind(&template.input_table_name).fetch_one(&mut **tx).await
                    .map_err(internal("Failed to create imported template"))?.get("id")
            }
        };
        let existing_version = sqlx::query_scalar::<_, i64>(
            r#"SELECT id FROM typst_template_versions
               WHERE template_id = $1 AND source_sha256 = $2 AND source_code = $3 AND typst_compiler_version = $4
               ORDER BY version LIMIT 1"#,
        ).bind(template_id).bind(&template.source_sha256).bind(&template.source_code).bind(&template.compiler_version)
            .fetch_optional(&mut **tx).await.map_err(internal("Failed to resolve imported template version"))?;
        let version_id = if let Some(id) = existing_version {
            reused += 1;
            id
        } else if template_existed {
            return Err(Status::failed_precondition(format!("Typst template '{}' changed after preflight", template.name)));
        } else {
            let next_version: i32 = sqlx::query_scalar(
                "SELECT COALESCE(MAX(version), 0)::INT + 1 FROM typst_template_versions WHERE template_id = $1",
            ).bind(template_id).fetch_one(&mut **tx).await.map_err(internal("Failed to allocate imported template version"))?;
            let id = sqlx::query(
                r#"INSERT INTO typst_template_versions
                   (template_id, version, source_code, source_sha256, typst_compiler_version, created_by)
                   VALUES ($1,$2,$3,$4,$5,NULL) RETURNING id"#,
            ).bind(template_id).bind(next_version).bind(&template.source_code).bind(&template.source_sha256)
                .bind(&template.compiler_version).fetch_one(&mut **tx).await
                .map_err(internal("Failed to create imported template version"))?.get("id");
            created += 1;
            id
        };
        ids.insert((common::alias::canonical_table_name(&template.name), template.source_sha256.clone()), (template_id, version_id));
    }
    Ok((ids, created, reused))
}

async fn apply_enabled_templates(
    tx: &mut Transaction<'_, Postgres>,
    _schema_id: i64,
    target: &str,
    blueprint: &Blueprint,
    table_ids: &HashMap<(bool, String), i64>,
    template_ids: &HashMap<(String, String), (i64, i64)>,
) -> Result<(), Status> {
    if blueprint.enabled_templates.is_empty() {
        return Ok(());
    }
    let qualified = format!("{}.{}", quote_identifier(target), quote_identifier(crate::document_data::ENABLED_INVOICE_TEMPLATES_TABLE_NAME));
    for enabled in &blueprint.enabled_templates {
        let (template_id, version_id) = template_ids.get(&(
            common::alias::canonical_table_name(&enabled.template_name), enabled.template_source_sha256.clone(),
        )).copied().ok_or_else(|| crate::error::internal(format!("Enabled template '{}' was not resolved", enabled.template_name)))?;
        let root_id = table_id(table_ids, false, &enabled.root_table)?;
        let query = format!(
            r#"INSERT INTO {qualified}
               (template_id, applied_template_version_id, template_name, input_table_name, root_table_definition_id)
               VALUES ($1,$2,$3,$4,$5)"#,
        );
        sqlx::query(sqlx::AssertSqlSafe(query)).bind(template_id).bind(version_id).bind(&enabled.template_name)
            .bind(&enabled.input_table_name).bind(root_id).execute(&mut **tx).await
            .map_err(internal("Failed to enable imported template"))?;
    }
    Ok(())
}

async fn apply_invoice_bindings(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    blueprint: &Blueprint,
    table_ids: &HashMap<(bool, String), i64>,
    template_ids: &HashMap<(String, String), (i64, i64)>,
) -> Result<(), Status> {
    for binding in &blueprint.invoice_bindings {
        let (_, version_id) = template_ids.get(&(
            common::alias::canonical_table_name(&binding.template_name), binding.template_source_sha256.clone(),
        )).copied().ok_or_else(|| crate::error::internal(format!("Invoice binding template '{}' was not resolved", binding.template_name)))?;
        let target_table_id = table_id(table_ids, false, &binding.table)?;
        let target_column_id = find_column_id(tx, target_table_id, &binding.column).await?;
        let (source_table_id, source_column_id) = match (&binding.source_table, &binding.source_column) {
            (Some(table), Some(column)) => {
                let table_id = table_id(table_ids, false, table)?;
                (Some(table_id), Some(find_column_id(tx, table_id, column).await?))
            }
            (None, None) => (None, None),
            _ => return Err(Status::invalid_argument(format!("Invoice binding '{}' has an incomplete source", binding.field_path))),
        };
        sqlx::query(
            r#"INSERT INTO invoice_template_field_bindings
               (schema_id, template_version_id, field_path, ordinal, table_definition_id,
                column_definition_id, source_table_definition_id, source_column_definition_id, accounting_role)
               VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)"#,
        ).bind(schema_id).bind(version_id).bind(&binding.field_path).bind(binding.ordinal)
            .bind(target_table_id).bind(target_column_id).bind(source_table_id).bind(source_column_id)
            .bind(&binding.accounting_role).execute(&mut **tx).await
            .map_err(internal("Failed to create imported invoice binding"))?;
    }
    Ok(())
}

async fn find_column_id(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    physical_name: &str,
) -> Result<i64, Status> {
    sqlx::query_scalar(
        "SELECT id FROM table_definition_columns WHERE table_definition_id = $1 AND physical_name = $2",
    ).bind(table_id).bind(physical_name).fetch_optional(&mut **tx).await
        .map_err(internal("Failed to resolve imported column"))?
        .ok_or_else(|| Status::failed_precondition(format!("Imported column '{physical_name}' was not found")))
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn internal(prefix: &'static str) -> impl FnOnce(sqlx::Error) -> Status {
    move |error| crate::error::internal(format!("{prefix}: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn blueprint(tables: Vec<TableContract>) -> Blueprint {
        Blueprint {
            format: FORMAT.into(), version: VERSION, source_profile: "dev".into(),
            profile: ProfileContract {
                description: None, is_active: true,
                settings: serde_json::from_value(serde_json::json!({
                    "accounting_currency": "EUR", "enabled_rate_sources": [], "foreign_currency_sources": [], "foreign_currency_defaults": [],
                })).unwrap(),
            },
            tables, templates: Vec::new(), enabled_templates: Vec::new(),
            invoice_bindings: Vec::new(),
        }
    }

    fn table(name: &str, create: bool) -> TableContract {
        TableContract {
            name: name.to_string(), global: false, create, root_table: None,
            columns_json: serde_json::json!([]), indexes_json: serde_json::json!([]),
            row_display_columns: Vec::new(), columns: Vec::new(), links: Vec::new(),
            projections: Vec::new(), validations: Vec::new(), scripts: Vec::new(),
            settings: serde_json::from_value(serde_json::json!({ "accounting": null, "accounting_transfer": null })).unwrap(),
        }
    }

    #[test]
    fn profile_settings_keep_the_flat_contract_and_reject_unknown_fields() {
        let original = blueprint(Vec::new());
        let mut serialized = serde_json::to_value(&original).unwrap();
        assert!(serialized["profile"].get("settings").is_none());
        assert_eq!(serialized["profile"]["enabled_rate_sources"], serde_json::json!([]));
        assert_eq!(parse_blueprint(&serialized.to_string()).unwrap(), original);
        serialized["profile"]["unknown_setting"] = true.into();
        assert_eq!(parse_blueprint(&serialized.to_string()).unwrap_err().code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn table_settings_normalize_optional_fields_and_reject_unknown_or_duplicate_fields() {
        let original = blueprint(vec![table("orders", true)]);
        let mut serialized = serde_json::to_value(&original).unwrap();
        serialized["tables"][0].as_object_mut().unwrap().remove("accounting");
        serialized["tables"][0].as_object_mut().unwrap().remove("accounting_transfer");
        assert_eq!(parse_blueprint(&serialized.to_string()).unwrap(), original);
        serialized["tables"][0]["unknown_setting"] = true.into();
        assert!(parse_blueprint(&serialized.to_string()).is_err());
        let json = serde_json::to_string(&original).unwrap();
        let duplicate_table = json.replacen("\"accounting\":null", "\"accounting\":null,\"accounting\":null", 1);
        assert!(parse_blueprint(&duplicate_table).is_err());
        let duplicate_profile = json.replacen("\"enabled_rate_sources\":[]", "\"enabled_rate_sources\":[],\"enabled_rate_sources\":[]", 1);
        assert!(parse_blueprint(&duplicate_profile).is_err());
    }

    #[test]
    fn existing_selected_table_can_receive_only_missing_configuration() {
        let mut expected = table("orders", true);
        expected.scripts.push(ScriptContract {
            target_column: "1".into(), target_column_type: "TEXT".into(),
            script: "\"imported\"".into(), description: None,
        });
        expected.validations.push(ValidationContract {
            data_key: "1".into(), config: serde_json::json!({"allow_empty": false}), locked: false,
        });
        let mut actual = table("orders", false);
        assert!(can_complete_existing_table(&expected, &actual));
        actual.scripts = expected.scripts.clone();
        assert!(can_complete_existing_table(&expected, &actual));
        actual.validations = expected.validations.clone();
        assert!(can_complete_existing_table(&expected, &actual));
        actual.scripts[0].script = "\"user edit\"".into();
        assert!(!can_complete_existing_table(&expected, &actual));
        actual.scripts = expected.scripts.clone();
        actual.validations[0].locked = true;
        assert!(!can_complete_existing_table(&expected, &actual));
        actual.validations = expected.validations.clone();
        actual.row_display_columns.push("renamed".into());
        assert!(!can_complete_existing_table(&expected, &actual));
        expected.create = false;
        assert!(!can_complete_existing_table(&expected, &table("orders", false)));
        expected.create = true;
        expected.global = true;
        let mut global = table("orders", false);
        global.global = true;
        assert!(!can_complete_existing_table(&expected, &global));
    }

    #[test]
    fn contract_difference_reports_scripts() {
        let expected = table("orders", false);
        let mut actual = expected.clone();
        actual.scripts.push(ScriptContract {
            target_column: "total".into(), target_column_type: "MONEY".into(),
            script: "(+ 1 1)".into(), description: None,
        });
        let detail = contract_difference(&expected, &actual);
        assert!(detail.starts_with("Steel scripts differ: scripts[0]: blueprint expected <missing>, stored actual"));
        assert!(detail.contains("total"));
    }

    #[test]
    fn contract_difference_identifies_alias_and_option_changes() {
        let expected = serde_json::json!({"columns": [{"physical_name": "col_1", "display_name": "Account", "option_aliases": [{"canonical_value": "a", "display_alias": "Asset"}]}]});
        let actual = serde_json::json!({"columns": [{"physical_name": "col_1", "display_name": "Accounts", "option_aliases": [{"canonical_value": "a", "display_alias": "Assets"}]}]});
        let mut differences = Vec::new();
        collect_contract_differences("", Some(&expected), Some(&actual), &mut differences);
        assert_eq!(differences, vec![
            "columns[0, \"col_1\"].display_name: blueprint expected \"Account\", stored actual \"Accounts\"",
            "columns[0, \"col_1\"].option_aliases[0, \"a\"].display_alias: blueprint expected \"Asset\", stored actual \"Assets\"",
        ]);
    }

    #[test]
    fn contract_difference_distinguishes_missing_from_null_and_limits_output() {
        let expected = serde_json::json!([null]);
        let actual = serde_json::json!([]);
        let mut differences = Vec::new();
        collect_contract_differences("columns_json", Some(&expected), Some(&actual), &mut differences);
        assert_eq!(differences, vec!["columns_json[0]: blueprint expected null, stored actual <missing>"]);
        let expected = serde_json::json!(vec!["x".repeat(300); 20]);
        differences.clear();
        collect_contract_differences("columns_json", Some(&expected), Some(&actual), &mut differences);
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
        let mut source = table("source", true);
        source.links.push(LinkContract {
            physical_column: "1".into(), target_global: false, target_table: "anchor".into(),
        });
        source.scripts.push(ScriptContract {
            target_column: "2".into(), target_column_type: "bigint".into(),
            script: "(steel_related_count_rows \"end\" \"anchor\")".into(), description: None,
        });
        let mut bridge = table("bridge", true);
        for target in ["anchor", "end"] {
            bridge.links.push(LinkContract {
                physical_column: target.into(), target_global: false, target_table: target.into(),
            });
        }
        let mut blueprint = blueprint(vec![source, table("anchor", true), bridge, table("end", true)]);
        assert!(validate_blueprint_script_paths(&blueprint).is_ok());
        blueprint.tables.retain(|table| table.name != "bridge");
        let error = validate_blueprint_script_paths(&blueprint).unwrap_err();
        assert!(error.message().contains("source.2"));
        assert!(error.message().contains("No FK path"));
    }

    #[test]
    fn digest_matches_standard_sha256_vector() {
        assert_eq!(digest(b"abc"), "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
    }

    #[test]
    fn plan_hash_uses_canonical_blueprint_not_input_whitespace() {
        let compact = serde_json::to_string(&blueprint(vec![table("orders", true)])).unwrap();
        let pretty = serde_json::to_string_pretty(&serde_json::from_str::<Blueprint>(&compact).unwrap()).unwrap();
        let compact_blueprint: Blueprint = serde_json::from_str(&compact).unwrap();
        let pretty_blueprint: Blueprint = serde_json::from_str(&pretty).unwrap();
        let actions = vec![action("create", "profile/prod/orders", "selected blueprint table")];
        assert_eq!(plan_hash(&compact_blueprint, "prod", &actions).unwrap(), plan_hash(&pretty_blueprint, "prod", &actions).unwrap());
    }

    #[test]
    fn blueprint_rejects_unsafe_physical_column_name() {
        let mut table = table("orders", true);
        table.columns_json = serde_json::to_value(vec![ColumnDefinition { name: "Total".into(), field_type: "TEXT".into(), ..Default::default() }]).unwrap();
        table.columns.push(ColumnContract {
            ordinal: 1, physical_name: "amount\" text) cascade --".into(), display_name: "Total".into(),
            field_type: "TEXT".into(), rounding: MoneyRounding::None, currency: None,
            generated_from_physical_column: None, generated_role: None,
            hidden_from_forms: false, invoice_template_managed: false, option_aliases: Vec::new(),
            quantity_ledger: false, boolean_ledger: 0,
        });
        assert!(validate_contract(&blueprint(vec![table])).is_err());
    }

    #[test]
    fn blueprint_accepts_numeric_generated_physical_column_name() {
        let mut table = table("orders", true);
        table.columns_json = serde_json::to_value(vec![ColumnDefinition { name: "Total".into(), field_type: "TEXT".into(), ..Default::default() }]).unwrap();
        table.columns.push(ColumnContract {
            ordinal: 1, physical_name: "1".into(), display_name: "Total".into(),
            field_type: "TEXT".into(), rounding: MoneyRounding::None, currency: None,
            generated_from_physical_column: None, generated_role: None,
            hidden_from_forms: false, invoice_template_managed: false, option_aliases: Vec::new(),
            quantity_ledger: false, boolean_ledger: 0,
        });
        assert!(validate_contract(&blueprint(vec![table])).is_ok());
    }

    #[test]
    fn blueprint_rejects_missing_link_target() {
        let mut source = table("orders", true);
        source.links.push(LinkContract { physical_column: "1".into(), target_global: true, target_table: "tax_codes".into() });
        assert!(validate_contract(&blueprint(vec![source])).is_err());
    }

    #[test]
    fn blueprint_accepts_provisioned_ledger_accounts_link() {
        let mut source = table("accounting", true);
        source.columns_json = serde_json::to_value(vec![ColumnDefinition {
            name: "account".into(), field_type: "ACCOUNT".into(), ..Default::default()
        }]).unwrap();
        source.columns.push(ColumnContract {
            ordinal: 1, physical_name: "1".into(), display_name: "account".into(),
            field_type: "ACCOUNT".into(), rounding: MoneyRounding::None, currency: None,
            generated_from_physical_column: None, generated_role: None,
            hidden_from_forms: false, invoice_template_managed: false, option_aliases: Vec::new(),
            quantity_ledger: false, boolean_ledger: 0,
        });
        source.links.push(LinkContract {
            physical_column: "1".into(), target_global: false,
            target_table: crate::modules::accounting::LEDGER_ACCOUNTS_TABLE_NAME.into(),
        });
        let blueprint = blueprint(vec![source]);
        assert!(validate_contract(&blueprint).is_ok());
        assert!(blueprint_requires_accounts_system_table(&blueprint));
    }

    #[test]
    fn blueprint_rejects_malformed_typst_contract_even_with_valid_checksum() {
        let source = "#let something_else = (\"number\",)";
        let mut blueprint = blueprint(Vec::new());
        blueprint.templates.push(TemplateContract {
            name: "invoice".into(), input_table_name: "invoices".into(), source_code: source.into(),
            source_sha256: digest(source.as_bytes()), compiler_version: "test".into(),
        });
        assert!(validate_contract(&blueprint).is_err());
    }
}
