use super::*;
use crate::capabilities::contracts::{BlueprintActionKind, BlueprintOperation, BlueprintStep};
use crate::capabilities::runtime::ModuleImportPlan;
use crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME;
use crate::digest::sha256_hex;
use crate::table_definition::managed_table::ManagedTableKind;
use crate::table_definition::operations::post_table_definition::TableIdentifierKind;
use crate::table_definition::operations::post_table_definition::validate_column_alias;
#[cfg(test)]
use common::money::MoneyRounding;
#[cfg(test)]
use common::proto::komp_ac::table_definition::ColumnDefinition;
use common::proto::komp_ac::table_definition::{
    ExportProfileBlueprintRequest, ExportProfileBlueprintResponse, ImportProfileBlueprintRequest,
    ImportProfileBlueprintResponse, PlanProfileBlueprintImportRequest,
    PlanProfileBlueprintImportResponse, ProfileBlueprintImportAction,
};
use serde::{Deserialize, Serialize};

const FORMAT: &str = "komp-ac-profile-blueprint";
/// Version 4 removed the ACCOUNTING_TRANSFER column type; older blueprints are
/// converted by `migrate_accounting_transfer_blueprint`.
const VERSION: u32 = 4;

fn is_provisioned_profile_system_table(global: bool, name: &str) -> bool {
    crate::capabilities::registry().is_provisioned_blueprint_table(global, name)
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Blueprint {
    format: String,
    version: u32,
    source_profile: String,
    profile: ProfileContract,
    tables: Vec<TableContract>,
    reports: Vec<crate::reporting::blueprint::ReportContract>,
    modules: Vec<String>,
    module_tables: Vec<crate::catalog::module_tables::processing::ModuleTableConfiguration>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct ProfileContract {
    description: Option<String>,
    is_active: bool,
    #[serde(
        flatten,
        deserialize_with = "crate::capabilities::deserialize_blueprint_settings"
    )]
    settings: crate::capabilities::BlueprintSettings,
}

use crate::capabilities::{
    ColumnContract, LinkContract, OptionAliasContract, ProjectionContract, ScriptContract,
    TableContract, ValidationContract,
};

use crate::capabilities::BlueprintAction as ActionRecord;

#[derive(Serialize)]
enum TableImportOperation {
    Create,
    Reuse {
        id: i64,
        validations: Vec<ValidationContract>,
        scripts: Vec<ScriptContract>,
    },
    Conflict {
        detail: String,
    },
}

struct Plan {
    enable_modules: Vec<EnableModuleOperation>,
    modules: Vec<ModuleImportPlan>,
    module_tables: Vec<BlueprintStep<ModuleTableOperation>>,
    tables: Vec<TableImportOperation>,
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
    configuration: crate::catalog::module_tables::processing::ModuleTableConfiguration,
    existing: bool,
}

impl BlueprintOperation for ModuleTableOperation {
    fn phase(&self) -> crate::capabilities::BlueprintImportPhase {
        crate::capabilities::BlueprintImportPhase::AfterTables
    }

    fn action(&self) -> ActionRecord {
        action(
            if self.existing {
                BlueprintActionKind::Reuse
            } else {
                BlueprintActionKind::Create
            },
            format!(
                "module-table/{}/{}",
                self.configuration.module, self.configuration.table
            ),
            "restore module table presentation and processing configuration",
        )
    }

    async fn execute(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &crate::capabilities::BlueprintImportContext<'_>,
    ) -> Result<crate::capabilities::BlueprintApplyResult, Status> {
        let installed = crate::catalog::module_tables::processing::export_configurations(
            tx,
            context.target_schema_id,
        )
        .await?;
        if !installed
            .iter()
            .any(|configuration| configuration == &self.configuration)
        {
            crate::catalog::module_tables::processing::restore_configuration(
                tx,
                context.target_profile_name,
                context.target_schema_id,
                &self.configuration,
            )
            .await?;
        }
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
    let plan = plan_in_tx(&mut tx, &target, &blueprint).await?;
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
        .map(|table| common::alias::canonical_table_name(&table.name))
        .chain(
            blueprint
                .module_tables
                .iter()
                .map(|table| common::alias::canonical_table_name(&table.table)),
        )
        .collect::<Vec<_>>();
    sqlx::query_scalar::<_, i64>(
        "SELECT definition.id FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id
         WHERE definition.canonical_table_name = ANY($1) AND (profile.name = $2 OR definition.is_global = TRUE)
         ORDER BY definition.id FOR UPDATE OF definition",
    ).bind(names).bind(&target).fetch_all(&mut *tx).await.map_err(internal("Failed to lock imported table definitions"))?;
    crate::reporting::blueprint::lock(&mut tx, &target, &blueprint.reports).await?;
    let plan = plan_in_tx(&mut tx, &target, &blueprint).await?;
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
    verify_applied_tables(&mut tx, &target, &blueprint).await?;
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LegacyBlueprint {
    format: String,
    version: u32,
    source_profile: String,
    profile: ProfileContract,
    tables: Vec<TableContract>,
    #[serde(default)]
    reports: Vec<crate::reporting::blueprint::ReportContract>,
    #[serde(default, deserialize_with = "present_legacy_field")]
    modules: Option<Vec<String>>,
    #[serde(default, deserialize_with = "present_legacy_field")]
    module_tables: Option<Vec<crate::catalog::module_tables::processing::ModuleTableConfiguration>>,
    #[serde(default, deserialize_with = "present_legacy_field")]
    templates: Option<Vec<serde_json::Value>>,
    #[serde(default, deserialize_with = "present_legacy_field")]
    enabled_templates: Option<Vec<serde_json::Value>>,
    #[serde(default, deserialize_with = "present_legacy_field")]
    invoice_bindings: Option<Vec<serde_json::Value>>,
}

fn present_legacy_field<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

impl LegacyBlueprint {
    fn upgrade(mut self) -> Result<Blueprint, Status> {
        let conflict = |detail: &str| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-extra-16d57fa4e078",
                &[
                    ("v0", format!("{}", self.version)),
                    ("detail1", format!("{}", detail)),
                ],
            )
        };
        let has_documents = self.templates.is_some()
            || self.enabled_templates.is_some()
            || self.invoice_bindings.is_some();
        if self.version == 2
            && (self.modules.is_none() || self.module_tables.is_none() || has_documents)
        {
            return Err(conflict(
                "version 2 requires modules and module_tables, with document settings inside profile",
            ));
        }
        if has_documents {
            if self.profile.settings.contains_key("documents_typst") {
                return Err(conflict(
                    "both top-level templates and profile.documents_typst are present",
                ));
            }
            let mut templates = self
                .templates
                .take()
                .ok_or_else(|| conflict("missing templates"))?;
            let enabled_templates = self
                .enabled_templates
                .take()
                .ok_or_else(|| conflict("missing enabled_templates"))?;
            let mut invoice_bindings = self
                .invoice_bindings
                .take()
                .ok_or_else(|| conflict("missing invoice_bindings"))?;
            for template in &mut templates {
                let template = template
                    .as_object_mut()
                    .ok_or_else(|| conflict("invalid template"))?;
                if let Some(compiler) = template.remove("compiler_version") {
                    if template
                        .get("renderer_version")
                        .is_some_and(|renderer| renderer != &compiler)
                    {
                        return Err(conflict(
                            "template compiler_version and renderer_version disagree",
                        ));
                    }
                    template.insert("renderer_version".into(), compiler);
                }
            }
            for binding in &mut invoice_bindings {
                let binding = binding
                    .as_object_mut()
                    .ok_or_else(|| conflict("invalid invoice binding"))?;
                binding
                    .entry("source_global")
                    .or_insert(serde_json::Value::Bool(false));
            }
            self.profile.settings.insert("documents_typst".into(), serde_json::json!({
                "templates": templates, "enabled_templates": enabled_templates, "invoice_bindings": invoice_bindings,
            }));
        }
        let modules = self.modules.unwrap_or_else(|| {
            let mut modules = Vec::new();
            if self.profile.settings.contains_key("accounting_currency") {
                modules.push("accounting".into());
            }
            if [
                "enabled_rate_sources",
                "foreign_currency_sources",
                "foreign_currency_defaults",
            ]
            .iter()
            .any(|field| self.profile.settings.contains_key(*field))
            {
                modules.push("exchange_rates".into());
            }
            for module in ["documents_typst", "documents_text"] {
                if self.profile.settings.contains_key(module) {
                    modules.push(module.into());
                }
            }
            modules
        });
        Ok(Blueprint {
            format: self.format,
            version: VERSION,
            source_profile: self.source_profile,
            profile: self.profile,
            tables: self.tables,
            reports: self.reports,
            modules,
            module_tables: self.module_tables.unwrap_or_default(),
        })
    }
}

fn parse_blueprint(json: &str) -> Result<Blueprint, Status> {
    if json.len() > 16 * 1024 * 1024 {
        return Err(Status::invalid_argument(crate::i18n::text(
            "server-extra-b13f349f3673",
        )));
    }
    #[derive(Deserialize)]
    struct Header {
        format: String,
        version: u32,
    }
    let header: Header = serde_json::from_str(json).map_err(|error| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-extra-7e2b69d8aa69",
            &[("detail0", format!("{}", error))],
        )
    })?;
    if header.format != FORMAT || !(1..=VERSION).contains(&header.version) {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-extra-f36070edab95",
            &[
                ("v0", format!("{}", header.format)),
                ("v1", format!("{}", header.version)),
                ("v2", format!("{}", VERSION)),
            ],
        ));
    }
    let mut blueprint: Blueprint = if header.version < VERSION {
        let mut value: Value = serde_json::from_str(json).map_err(crate::error::internal)?;
        migrate_accounting_transfer_blueprint(&mut value);
        let legacy: LegacyBlueprint = serde_json::from_value(value).map_err(|error| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-extra-60acabdc08ca",
                &[("detail0", format!("{}", error))],
            )
        })?;
        legacy.upgrade()?
    } else {
        serde_json::from_str(json).map_err(|error| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-extra-7e2b69d8aa69",
                &[("detail0", format!("{}", error))],
            )
        })?
    };
    validate_exact_identifier(&blueprint.source_profile, "Blueprint source profile")?;
    crate::capabilities::registry().normalize_profile_blueprint(&mut blueprint.profile.settings)?;
    for table in &mut blueprint.tables {
        crate::capabilities::registry().normalize_table_blueprint(table)?;
    }
    validate_contract(&blueprint)?;
    migrate_custom_rate_blueprint(&mut blueprint)?;
    validate_contract(&blueprint)?;
    Ok(blueprint)
}

/// Converts the removed ACCOUNTING_TRANSFER columns of an older blueprint. Its
/// twelve connectors stay as ordinary columns with the same names, order and
/// scripts; only their types become plain. The `accounting_transfer` table
/// setting only named those connectors, so nothing else depends on it.
fn migrate_accounting_transfer_blueprint(blueprint: &mut Value) {
    let Some(tables) = blueprint.get_mut("tables").and_then(Value::as_array_mut) else {
        return;
    };
    for table in tables {
        if let Some(settings) = table.as_object_mut() {
            settings.remove("accounting_transfer");
        }
        for key in ["columns", "columns_json", "scripts"] {
            let Some(columns) = table.get_mut(key).and_then(Value::as_array_mut) else {
                continue;
            };
            let type_key = if key == "scripts" { "target_column_type" } else { "field_type" };
            for column in columns {
                let plain = column.get(type_key).and_then(Value::as_str).and_then(plain_transfer_type);
                if let Some(plain) = plain {
                    column[type_key] = plain.to_string().into();
                }
            }
        }
    }
}

/// Plain type of a removed ACCOUNTING_TRANSFER connector type, matching its
/// storage: periods were BIGINT, amounts NUMERIC, accounts and currencies TEXT.
fn plain_transfer_type(field_type: &str) -> Option<FieldType> {
    let field_type = field_type.to_ascii_lowercase();
    Some(match field_type.strip_prefix("accounting_transfer_")? {
        "source_period" | "target_period" => FieldType::BigInt,
        "source_number" | "target_number" => FieldType::Numeric,
        _ => FieldType::Text,
    })
}

fn migrate_custom_rate_blueprint(blueprint: &mut Blueprint) -> Result<(), Status> {
    use crate::catalog::module_tables::processing::{
        ModuleColumnConfiguration, ModuleTableConfiguration,
    };
    let Some(index) = blueprint
        .tables
        .iter()
        .position(|table| !table.global && table.name == "custom_rates")
    else {
        return Ok(());
    };
    let table = &blueprint.tables[index];
    let transition = |field: &str| {
        crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-extra-eb9dbe3d56b8",
            &[("v0", format!("{}", field))],
        )
    };
    if blueprint
        .module_tables
        .iter()
        .any(|table| table.table == "custom_rates")
    {
        return Err(transition("duplicate declaration"));
    }
    if table.root_table.is_some() {
        return Err(transition("root_table"));
    }
    if table.default_currency.is_some() {
        return Err(transition("default_currency"));
    }
    if !table.settings.is_empty() {
        return Err(transition("settings"));
    }
    if table.indexes_json != serde_json::json!([]) {
        return Err(transition("indexes_json"));
    }
    if !table.links.is_empty() || !table.projections.is_empty() {
        return Err(transition("links/projections"));
    }
    if !table.scripts.is_empty() {
        return Err(transition("scripts"));
    }
    let expected = [
        ("rate_date", FieldType::Date),
        ("accounting_currency", FieldType::Text),
        ("accounting_units", FieldType::Numeric),
        ("foreign_currency", FieldType::Text),
        ("foreign_units", FieldType::Numeric),
        ("note", FieldType::Text),
    ];
    if table.columns.len() != expected.len() {
        return Err(transition("columns"));
    }
    let mut physical_names = HashMap::new();
    let mut columns = Vec::new();
    for (name, kind) in expected {
        let column = table
            .columns
            .iter()
            .find(|column| column.display_name == name)
            .ok_or_else(|| transition(&format!("columns.{name}")))?;
        if column.field_type != kind
            || column.rounding != MoneyRounding::None
            || column.currency.is_some()
            || column.generated_from_physical_column.is_some()
            || column.invoice_template_managed
            || column.quantity_ledger
            || column.boolean_ledger != 0
        {
            return Err(transition(&format!("columns.{name}")));
        }
        physical_names.insert(column.physical_name.clone(), name.to_string());
        columns.push(ModuleColumnConfiguration {
            physical_name: name.into(),
            field_type: column.field_type.clone(),
            alias: column.display_name.clone(),
            required_override: None,
            hidden_from_forms: column.hidden_from_forms,
            option_aliases: column.option_aliases.clone(),
        });
    }
    let mut validations = table.validations.clone();
    for validation in &mut validations {
        validation.data_key = physical_names
            .get(&validation.data_key)
            .ok_or_else(|| transition("validations.data_key"))?
            .clone();
        let config = validation
            .config
            .as_object_mut()
            .ok_or_else(|| transition("validations.config"))?;
        if config.contains_key("data_key") {
            config.insert("data_key".into(), validation.data_key.clone().into());
        }
        if config.contains_key("dataKey") {
            config.insert("dataKey".into(), validation.data_key.clone().into());
        }
        if let Some(required) = config.get("required").and_then(serde_json::Value::as_bool) {
            if validation.data_key != "note" && !required {
                return Err(transition("validations.required"));
            }
            columns
                .iter_mut()
                .find(|column| column.physical_name == validation.data_key)
                .unwrap()
                .required_override = Some(required);
        }
    }
    let configuration = ModuleTableConfiguration {
        module: "exchange_rates".into(),
        table: table.name.clone(),
        columns,
        row_display_override: Some(table.row_display_columns.clone()),
        validations,
        scripts: vec![],
    };
    for source in &mut blueprint.tables {
        for projection in &mut source.projections {
            if source.links.iter().any(|link| {
                link.physical_column == projection.link_physical_column
                    && !link.target_global
                    && link.target_table == "custom_rates"
            }) {
                projection.source_physical_column = physical_names
                    .get(&projection.source_physical_column)
                    .ok_or_else(|| transition("projection source"))?
                    .clone();
            }
        }
    }
    blueprint.tables.remove(index);
    blueprint.module_tables.push(configuration);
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
        table.validate()?;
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
        if !identities.insert((
            table.global,
            common::alias::canonical_table_name(&table.name),
        )) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-extra-62a64350ce0d",
                &[("v0", format!("{}", table.name))],
            ));
        }
        let stored: Vec<ColumnDeclaration> = serde_json::from_value(table.columns_json.clone())
            .map_err(|error| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-extra-1b8e65edbaf9",
                    &[
                        ("v0", format!("{}", table.name)),
                        ("detail1", format!("{}", error)),
                    ],
                )
            })?;
        if stored.iter().any(|column| crate::modules::company_directory::is_company_link(&column.field_type)
            || column.field_type == FieldType::CompanySource)
        {
            selected.require_modules(&[common::company_registry::DIRECTORY_MODULE])?;
        }
        if stored.len() != table.columns.len() {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-extra-ffcfbe0c1147",
                &[("v0", format!("{}", table.name))],
            ));
        }
        let mut ordinals = HashSet::new();
        let mut physical_names = HashSet::new();
        let mut display_names = HashSet::new();
        for (index, column) in table.columns.iter().enumerate() {
            validate_physical_identifier(&column.physical_name, "Blueprint physical column")?;
            validate_column_alias(&column.display_name)?;
            crate::table_definition::models::field_type_sql(&column.field_type)
                .ok_or_else(|| Status::invalid_argument("Blueprint column has no storage type"))?;
            if column.ordinal
                != i32::try_from(index + 1).map_err(|_| {
                    Status::invalid_argument(crate::i18n::text("server-extra-dfebc42c43c2"))
                })?
                || stored[index].name != column.display_name
                || stored[index].field_type != column.field_type
                || stored[index].rounding != column.rounding as i32
                || stored[index].currency != column.currency.clone().unwrap_or_default()
                || stored[index].quantity_ledger != column.quantity_ledger
                || stored[index].boolean_ledger != column.boolean_ledger
            {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-extra-f1989f40551c",
                    &[("v0", format!("{}", table.name))],
                ));
            }
            crate::table_definition::models::validate_ledger_configuration(&stored[index])?;
            if !ordinals.insert(column.ordinal)
                || !physical_names.insert(column.physical_name.clone())
                || !display_names.insert(common::alias::canonical_alias(&column.display_name))
            {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-extra-bc9748510a2e",
                    &[("v0", format!("{}", table.name))],
                ));
            }
            if let Some(parent) = &column.generated_from_physical_column {
                validate_physical_identifier(parent, "Blueprint generated-column parent")?;
            }
            if column.generated_from_physical_column.is_some() != column.generated_role.is_some() {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-extra-16c5ffe6e211",
                    &[
                        ("v0", format!("{}", table.name)),
                        ("v1", format!("{}", column.physical_name)),
                    ],
                ));
            }
            let mut option_values = HashSet::new();
            let mut option_aliases = HashSet::new();
            for alias in &column.option_aliases {
                if alias.canonical_value.trim().is_empty()
                    || alias.display_alias.trim().is_empty()
                    || !option_values.insert(alias.canonical_value.clone())
                    || !option_aliases.insert(common::alias::canonical_alias(&alias.display_alias))
                {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-extra-73aaf223edda",
                        &[
                            ("v0", format!("{}", table.name)),
                            ("v1", format!("{}", column.display_name)),
                        ],
                    ));
                }
            }
        }
        if let Some(currency) = &table.default_currency {
            crate::column_types::money::normalize_currency_code(currency)?;
        }
        let column_names = table
            .columns
            .iter()
            .map(|column| column.physical_name.as_str())
            .collect::<HashSet<_>>();
        for link in table
            .columns
            .iter()
            .filter(|column| crate::modules::company_directory::is_company_link(&column.field_type))
        {
            let companions = table
                .columns
                .iter()
                .filter(|column| {
                    column.field_type == FieldType::CompanySource
                        && column.generated_from_physical_column.as_deref()
                            == Some(link.physical_name.as_str())
                })
                .count();
            if companions != 1 {
                return Err(Status::invalid_argument(
                    "Every company link needs exactly one company source companion",
                ));
            }
        }
        for column in &table.columns {
            if column.field_type == FieldType::CompanySource
                && (column.generated_role.as_deref() != Some(crate::table_definition::models::companion_role::SOURCE)
                    || !table.columns.iter().any(|parent|
                        Some(parent.physical_name.as_str()) == column.generated_from_physical_column.as_deref()
                            && crate::modules::company_directory::is_company_link(&parent.field_type)))
            {
                return Err(Status::invalid_argument("Company source must be a recorded companion of a company link"));
            }
            if column
                .generated_from_physical_column
                .as_ref()
                .is_some_and(|parent| !column_names.contains(parent.as_str()))
            {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-extra-68d6108397cf",
                    &[
                        ("v0", format!("{}", table.name)),
                        ("v1", format!("{}", column.physical_name)),
                    ],
                ));
            }
        }
        let display_names = table
            .columns
            .iter()
            .map(|column| column.display_name.as_str())
            .collect::<HashSet<_>>();
        let mut row_display = HashSet::new();
        for display_name in &table.row_display_columns {
            if !row_display.insert(display_name)
                || !display_names.contains(display_name.as_str())
                || table
                    .columns
                    .iter()
                    .any(|column| column.display_name == *display_name && column.hidden_from_forms)
            {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-extra-8a50ee2fc8e1",
                    &[
                        ("v0", format!("{}", table.name)),
                        ("v1", format!("{}", display_name)),
                    ],
                ));
            }
        }
        let indexes: Vec<String> =
            serde_json::from_value(table.indexes_json.clone()).map_err(|error| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-extra-ee72e1030460",
                    &[
                        ("v0", format!("{}", table.name)),
                        ("detail1", format!("{}", error)),
                    ],
                )
            })?;
        if indexes
            .iter()
            .any(|index| !display_names.contains(index.as_str()))
        {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-extra-1df6aade8415",
                &[("v0", format!("{}", table.name))],
            ));
        }
        let mut link_columns = HashSet::new();
        for link in &table.links {
            validate_physical_identifier(&link.physical_column, "Blueprint link column")?;
            validate_table_identifier(
                &link.target_table,
                TableIdentifierKind::Reference {
                    label: "Blueprint linked table",
                },
            )?;
            if !column_names.contains(link.physical_column.as_str())
                || !link_columns.insert(link.physical_column.as_str())
            {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-extra-67f36446a249",
                    &[
                        ("v0", format!("{}", table.name)),
                        ("v1", format!("{}", link.physical_column)),
                    ],
                ));
            }
        }
        let mut projection_outputs = HashSet::new();
        for projection in &table.projections {
            validate_physical_identifier(
                &projection.output_physical_column,
                "Blueprint projection output",
            )?;
            validate_physical_identifier(
                &projection.link_physical_column,
                "Blueprint projection link",
            )?;
            validate_physical_identifier(
                &projection.source_physical_column,
                "Blueprint projection source",
            )?;
            if !column_names.contains(projection.output_physical_column.as_str())
                || !table
                    .links
                    .iter()
                    .any(|link| link.physical_column == projection.link_physical_column)
            {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-extra-40479ad8e538",
                    &[("v0", format!("{}", table.name))],
                ));
            }
            if !projection_outputs.insert(projection.output_physical_column.as_str()) {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-extra-5f3beb2c6e45",
                    &[("v0", format!("{}", table.name))],
                ));
            }
        }
        for validation in &table.validations {
            validate_physical_identifier(&validation.data_key, "Blueprint validation column")?;
            if !column_names.contains(validation.data_key.as_str()) {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-extra-73f931da61c9",
                    &[
                        ("v0", format!("{}", table.name)),
                        ("v1", format!("{}", validation.data_key)),
                    ],
                ));
            }
        }
        let mut script_targets = HashSet::new();
        for script in &table.scripts {
            if !column_names.contains(script.target_column.as_str())
                || !script_targets.insert(script.target_column.as_str())
            {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-extra-fbf046de987f",
                    &[
                        ("v0", format!("{}", table.name)),
                        ("v1", format!("{}", script.target_column)),
                    ],
                ));
            }
        }
        crate::capabilities::registry().validate_table_blueprint(table)?;
        if let Some(root) = &table.root_table {
            validate_table_identifier(
                root,
                TableIdentifierKind::Reference {
                    label: "Blueprint family root",
                },
            )?;
        }
    }
    for table in &blueprint.tables {
        if let Some(root) = &table.root_table {
            if !identities.contains(&(table.global, common::alias::canonical_table_name(root))) {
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
        for link in &table.links {
            let target_key = (
                link.target_global,
                common::alias::canonical_table_name(&link.target_table),
            );
            if let Some(target) = blueprint.tables.iter().find(|candidate| {
                (
                    candidate.global,
                    common::alias::canonical_table_name(&candidate.name),
                ) == target_key
            }) {
                if table.global && !target.global {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-extra-31f547c2764e",
                        &[
                            ("v0", format!("{}", table.name)),
                            ("v1", format!("{}", target.name)),
                        ],
                    ));
                }
                for projection in table
                    .projections
                    .iter()
                    .filter(|projection| projection.link_physical_column == link.physical_column)
                {
                    if !target
                        .columns
                        .iter()
                        .any(|column| column.physical_name == projection.source_physical_column)
                    {
                        return Err(crate::i18n::status_args(
                            tonic::Code::InvalidArgument,
                            "server-extra-28dd8f47f34d",
                            &[
                                ("v0", format!("{}", table.name)),
                                ("v1", format!("{}", target.name)),
                                ("v2", format!("{}", projection.source_physical_column)),
                            ],
                        ));
                    }
                }
            } else if !table.global
                && !link.target_global
                && blueprint.module_tables.iter().any(|target| {
                    common::alias::canonical_table_name(&target.table) == target_key.1
                })
            {
                let target = blueprint
                    .module_tables
                    .iter()
                    .find(|target| {
                        common::alias::canonical_table_name(&target.table) == target_key.1
                    })
                    .expect("module target exists");
                for projection in table
                    .projections
                    .iter()
                    .filter(|projection| projection.link_physical_column == link.physical_column)
                {
                    if !target
                        .columns
                        .iter()
                        .any(|column| column.physical_name == projection.source_physical_column)
                    {
                        return Err(Status::invalid_argument(crate::i18n::text(
                            "server-extra-1723ab05af08",
                        )));
                    }
                }
            } else if table.global
                || !is_provisioned_profile_system_table(link.target_global, &link.target_table)
            {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-extra-ca56fc175d47",
                    &[
                        ("v0", format!("{}", table.name)),
                        ("v1", format!("{}", link.target_table)),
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

fn validate_physical_identifier(value: &str, kind: &str) -> Result<(), Status> {
    if !crate::catalog::shared::object_naming::is_physical_identifier(value) {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-7d0b2b63e80c",
            &[("v0", format!("{}", kind)), ("v1", format!("{}", value))],
        ));
    }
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
                candidate
                    .links
                    .iter()
                    .filter(move |link| link.target_global == table.global)
                    .map(move |link| common::relationship::RelationshipLink {
                        source_table: common::alias::canonical_table_name(&candidate.name),
                        target_table: common::alias::canonical_table_name(&link.target_table),
                        fk_column: link.physical_column.clone(),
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
                        &common::alias::canonical_table_name(&table.name),
                        &common::alias::canonical_table_name(&dependency.name_in_script),
                        &common::alias::canonical_table_name(&via_table),
                        &links,
                    )
                    .map_err(|error| {
                        crate::i18n::status_args(
                            tonic::Code::InvalidArgument,
                            "server-extra-f9c444d1d453",
                            &[
                                ("v0", format!("{}", table.name)),
                                ("v1", format!("{}", script.target_column)),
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
        crate::catalog::module_tables::processing::export_configurations(tx, schema_id).await?;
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
        let configuration = module_ids
            .get(&source_id)
            .and_then(|name| module_tables.iter().find(|table| &table.table == name));
        let (source_name, source_global, scripts) = match (&source, configuration) {
            (Some(source), _) => (&source.name, source.global, &source.scripts),
            (_, Some(configuration)) => (&configuration.table, false, &configuration.scripts),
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
                    .analyze_script_dependencies(&script.script)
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
            if target_kind == ManagedTableKind::System
                && target_schema == profile_name
                && (module_ids.contains_key(&target_id)
                    || is_provisioned_profile_system_table(false, &target_name))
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
        tables.push(load_table_contract(tx, id, create_ids.contains(&id)).await?);
    }
    let mut global_ids = globals.into_iter().collect::<Vec<_>>();
    global_ids.sort_unstable();
    for id in global_ids {
        tables.push(load_table_contract(tx, id, false).await?);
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
    )
    .bind(id)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal("Failed to load blueprint links"))?
    .into_iter()
    .map(|row| LinkContract {
        physical_column: row.get("physical_name"),
        target_table: row.get("table_name"),
        target_global: row.get("is_global"),
    })
    .collect::<Vec<_>>();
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

async fn plan_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    target: &str,
    blueprint: &Blueprint,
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
    for table in &blueprint.tables {
        let scope_name = if table.global {
            crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME
        } else {
            target
        };
        let modules = if table.global {
            crate::capabilities::for_profile_on(&mut **tx, scope_name).await?
        } else {
            crate::capabilities::registry().selected(&module_ids)?
        };
        modules.validate_field_types(
            table
                .columns
                .iter()
                .map(|column| &column.field_type),
        )?;
        modules.validate_table_blueprint(table)?;

        let existing = if table.global {
            find_global_table(tx, &table.name).await?
        } else if let Some(id) = target_schema_id {
            find_local_table(tx, id, &table.name).await?
        } else {
            None
        };
        let operation = if let Some(id) = existing {
            let actual = load_table_contract(tx, id, false).await?;
            if can_complete_existing_table(table, &actual) {
                TableImportOperation::Reuse {
                    id,
                    validations: table
                        .validations
                        .iter()
                        .filter(|item| !actual.validations.contains(item))
                        .cloned()
                        .collect(),
                    scripts: table
                        .scripts
                        .iter()
                        .filter(|item| !actual.scripts.contains(item))
                        .cloned()
                        .collect(),
                }
            } else {
                TableImportOperation::Conflict {
                    detail: contract_difference(table, &actual),
                }
            }
        } else if table.global {
            let local_conflict = sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS (SELECT 1 FROM table_definitions WHERE canonical_table_name = $1 AND is_global = FALSE AND deleted = FALSE)",
            ).bind(common::alias::canonical_table_name(&table.name)).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            if local_conflict {
                TableImportOperation::Conflict {
                    detail: "a local table already uses this globally reserved name".into(),
                }
            } else {
                TableImportOperation::Create
            }
        } else if !table.create {
            TableImportOperation::Conflict {
                detail: "required unselected local dependency is missing".into(),
            }
        } else if find_global_table(tx, &table.name).await?.is_some() {
            TableImportOperation::Conflict {
                detail: "a global table already uses this name".into(),
            }
        } else {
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
            TableImportOperation::Reuse { .. } => {
                (BlueprintActionKind::Reuse, "semantic contract is identical")
            }
            TableImportOperation::Conflict { detail } => {
                (BlueprintActionKind::Conflict, detail.as_str())
            }
        };
        actions.push(action(
            kind,
            if table.global {
                format!("global/{}", table.name)
            } else {
                format!("profile/{target}/{}", table.name)
            },
            detail,
        ));
        table_operations.push(operation);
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
            crate::catalog::module_tables::processing::export_configurations(tx, id).await?
        }
        None => Vec::new(),
    };
    let module_tables = blueprint
        .module_tables
        .iter()
        .map(|expected| {
            let existing = installed
                .iter()
                .find(|table| table.module == expected.module && table.table == expected.table);
            if existing.is_some_and(|actual| actual != expected) {
                BlueprintStep::Conflict {
                    resource: format!(
                        "profile/{target}/module-table/{}/{}",
                        expected.module, expected.table
                    ),
                    detail: "module table presentation or processing configuration differs".into(),
                }
            } else {
                BlueprintStep::Execute(ModuleTableOperation {
                    configuration: expected.clone(),
                    existing: existing.is_some(),
                })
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
        enable_modules,
        modules,
        module_tables,
        actions,
        can_import,
        hash,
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

fn can_complete_existing_table(expected: &TableContract, actual: &TableContract) -> bool {
    let mut completed = actual.clone();
    completed.create = expected.create;
    if expected.global || !expected.create {
        return completed == *expected;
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
        return false;
    }
    completed.scripts = expected.scripts.clone();
    completed.validations = expected.validations.clone();
    completed == *expected
}

fn contract_difference(expected: &TableContract, actual: &TableContract) -> String {
    let category =
        if expected.columns_json != actual.columns_json || expected.columns != actual.columns {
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
        } else if expected.root_table != actual.root_table
            || expected.row_display_columns != actual.row_display_columns
            || expected.default_currency != actual.default_currency
        {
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
            let keys = left
                .keys()
                .chain(right.keys())
                .collect::<std::collections::BTreeSet<_>>();
            for key in keys {
                let child = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                collect_contract_differences(&child, left.get(key), right.get(key), differences);
            }
        }
        (Some(Value::Array(left)), Some(Value::Array(right))) => {
            for index in 0..left.len().max(right.len()) {
                let identity = left
                    .get(index)
                    .or_else(|| right.get(index))
                    .and_then(|item| {
                        item.get("physical_name")
                            .or_else(|| item.get("canonical_value"))
                    })
                    .map(|name| format!(", {name}"))
                    .unwrap_or_default();
                collect_contract_differences(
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
    ).bind(common::alias::canonical_table_name(name)).fetch_optional(&mut **tx).await
        .map_err(internal("Failed to inspect destination global table"))
}

async fn find_local_table(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    name: &str,
) -> Result<Option<i64>, Status> {
    sqlx::query_scalar(
        "SELECT id FROM table_definitions WHERE schema_id = $1 AND canonical_table_name = $2 AND is_global = FALSE AND deleted = FALSE",
    ).bind(schema_id).bind(common::alias::canonical_table_name(name)).fetch_optional(&mut **tx).await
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
            .map(|(name, id)| ((false, common::alias::canonical_table_name(&name)), id)),
    );

    let local_create = blueprint
        .tables
        .iter()
        .filter(|table| !table.global && table.create)
        .collect::<Vec<_>>();
    let copies_quantity_ledger = local_create.iter().any(|table| {
        table
            .columns
            .iter()
            .any(|column| column_quantity_ledger(&table.columns_json, &column.display_name))
    });
    if target_is_new || copies_quantity_ledger {
        provision_quantity_ledger_system_table(tx, target_schema_id, target).await?;
    }

    let global_schema_id =
        ensure_global_schema_if_needed(tx, blueprint.tables.iter().any(|table| table.global))
            .await?;
    let mut globals_created = 0;
    let mut globals_reused = 0;
    let mut tables_created = 0;
    let mut actually_created = Vec::new();
    for (table, operation) in blueprint.tables.iter().zip(&plan.tables) {
        let id = match operation {
            TableImportOperation::Create => {
                let schema_id = if table.global {
                    global_schema_id.expect("global schema exists")
                } else {
                    target_schema_id
                };
                let id = insert_table_shell(tx, schema_id, table).await?;
                actually_created.push(table);
                if table.global {
                    globals_created += 1;
                } else {
                    tables_created += 1;
                }
                id
            }
            TableImportOperation::Reuse { id, .. } => {
                if table.global {
                    globals_reused += 1;
                }
                *id
            }
            TableImportOperation::Conflict { .. } => {
                return Err(Status::failed_precondition(crate::i18n::text(
                    "server-extra-08960aa58ac6",
                )));
            }
        };
        ids.insert(
            (
                table.global,
                common::alias::canonical_table_name(&table.name),
            ),
            id,
        );
    }
    for table in &actually_created {
        let id = table_id(&ids, table.global, &table.name)?;
        insert_columns(tx, id, &table.columns).await?;
        let mappings = column_mappings(&table.columns)?;
        create_physical_table(
            tx,
            if table.global {
                GLOBAL_SCHEMA_NAME
            } else {
                target
            },
            &table.name,
            &mappings,
            id,
        )
        .await?;
    }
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

    for table in &actually_created {
        if let Some(root) = &table.root_table {
            let id = table_id(&ids, table.global, &table.name)?;
            let root_id = table_id(&ids, table.global, root)?;
            sqlx::query("UPDATE table_definitions SET root_table_definition_id = $2 WHERE id = $1")
                .bind(id)
                .bind(root_id)
                .execute(&mut **tx)
                .await
                .map_err(internal("Failed to restore table family"))?;
        }
    }

    let mut links_by_table: HashMap<(bool, String), Vec<Link>> = HashMap::new();
    for table in &actually_created {
        let source_id = table_id(&ids, table.global, &table.name)?;
        let scope = if table.global {
            GLOBAL_SCHEMA_NAME
        } else {
            target
        };
        for link in &table.links {
            let target_id = table_id(&ids, link.target_global, &link.target_table)?;
            let column_id = sqlx::query_scalar::<_, i64>(
                "SELECT id FROM table_definition_columns WHERE table_definition_id = $1 AND physical_name = $2",
            ).bind(source_id).bind(&link.physical_column).fetch_one(&mut **tx).await
                .map_err(internal("Failed to resolve imported link column"))?;
            crate::catalog::shared::entries::attach_catalog_link(
                tx,
                source_id,
                column_id,
                &link.physical_column,
                target_id,
            )
            .await?;
            let runtime_link = Link {
                source_table_id: source_id,
                source_table_name: table.name.clone(),
                linked_table_id: target_id,
                physical_name: link.physical_column.clone(),
                linked_table_name: link.target_table.clone(),
                linked_table_global: link.target_global,
            };
            add_foreign_key(tx, scope, &runtime_link).await?;
            links_by_table
                .entry((
                    table.global,
                    common::alias::canonical_table_name(&table.name),
                ))
                .or_default()
                .push(runtime_link);
        }
    }

    for table in &actually_created {
        let id = table_id(&ids, table.global, &table.name)?;
        insert_projections(tx, id, table, &ids).await?;
        let mappings = column_mappings(&table.columns)?;
        let indexes = parse_indexes(&table.indexes_json, &table.name)?;
        let key = (
            table.global,
            common::alias::canonical_table_name(&table.name),
        );
        create_indexes(
            tx,
            if table.global {
                GLOBAL_SCHEMA_NAME
            } else {
                target
            },
            &table.name,
            &mappings,
            &indexes,
            links_by_table.get(&key).into_iter().flatten(),
        )
        .await?;
        insert_validations(tx, id, &table.validations).await?;
        for column in &table.columns {
            crate::table_definition::operations::set_column_option_aliases::restore_option_aliases(
                tx,
                id,
                &column.physical_name,
                &column.option_aliases,
            )
            .await?;
        }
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

    for table in &actually_created {
        let id = table_id(&ids, table.global, &table.name)?;
        let schema_id = if table.global {
            global_schema_id.expect("global schema exists")
        } else {
            target_schema_id
        };
        insert_scripts(tx, schema_id, id, &table.scripts).await?;
    }

    for (table, operation) in blueprint.tables.iter().zip(&plan.tables) {
        if let TableImportOperation::Reuse {
            id,
            validations,
            scripts,
        } = operation
        {
            insert_validations(tx, *id, validations).await?;
            let schema_id = if table.global {
                global_schema_id.expect("global schema exists")
            } else {
                target_schema_id
            };
            insert_scripts(tx, schema_id, *id, scripts).await?;
        }
    }

    for operation in &plan.module_tables {
        operation
            .execute(
                tx,
                crate::capabilities::BlueprintImportPhase::AfterTables,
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

async fn verify_applied_tables(
    tx: &mut Transaction<'_, Postgres>,
    target: &str,
    blueprint: &Blueprint,
) -> Result<(), Status> {
    let target_schema_id = get_schema_id(tx, target)
        .await?
        .ok_or_else(|| crate::error::internal("Imported destination profile is missing"))?;
    let configurations =
        crate::catalog::module_tables::processing::export_configurations(tx, target_schema_id)
            .await?;
    for expected in &blueprint.module_tables {
        if !configurations.contains(expected) {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-extra-0682bbfa9713",
                &[("v0", format!("{}", expected.table))],
            ));
        }
    }
    for expected in &blueprint.tables {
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
        let actual = load_table_contract(tx, actual_id, false).await?;
        let mut expected = expected.clone();
        expected.create = false;
        if actual != expected {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-extra-473af730449a",
                &[
                    ("v0", format!("{}", expected.name)),
                    ("v1", format!("{}", contract_difference(&expected, &actual))),
                ],
            ));
        }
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
    let definition = crate::table_definition::managed_table::ManagedTableDefinition {
        schema_id,
        profile_name: String::new(),
        table_name: table.name.clone(),
        global: table.global,
        default_currency: table.default_currency.clone(),
        stored_columns: serde_json::from_value(table.columns_json.clone())
            .map_err(crate::error::internal)?,
        columns: Vec::new(),
        indexes: serde_json::from_value(table.indexes_json.clone())
            .map_err(crate::error::internal)?,
        links: Vec::new(),
        row_display_columns: table.row_display_columns.clone(),
        table_kind: ManagedTableKind::Dynamic,
    };
    crate::catalog::shared::entries::reserve_catalog_entry(tx, &definition).await
}

async fn insert_columns(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    columns: &[ColumnContract],
) -> Result<(), Status> {
    let mut definitions = managed_columns(&column_mappings(columns)?);
    for (definition, column) in definitions.iter_mut().zip(columns) {
        definition.option_aliases = column.option_aliases.clone();
    }
    crate::catalog::shared::entries::insert_catalog_columns(tx, table_id, &definitions).await?;
    Ok(())
}

fn column_mappings(columns: &[ColumnContract]) -> Result<Vec<ColumnMapping>, Status> {
    columns
        .iter()
        .map(|column| {
            Ok(ColumnMapping {
                ordinal: column.ordinal,
                physical_name: column.physical_name.clone(),
                display_name: column.display_name.clone(),
                field_type: column.field_type.clone(),
                rounding: column.rounding,
                currency: column.currency.clone(),
                generated_from_physical_column: column.generated_from_physical_column.clone(),
                generated_role: column.generated_role.clone(),
                hidden_from_forms: column.hidden_from_forms,
                invoice_template_managed: column.invoice_template_managed,
                quantity_ledger: column.quantity_ledger,
                boolean_ledger: column.boolean_ledger,
            })
        })
        .collect()
}

fn column_quantity_ledger(columns_json: &Value, display_name: &str) -> bool {
    serde_json::from_value::<Vec<ColumnDeclaration>>(columns_json.clone())
        .ok()
        .is_some_and(|columns| {
            columns
                .into_iter()
                .any(|column| column.name == display_name && column.quantity_ledger)
        })
}

fn table_id(ids: &HashMap<(bool, String), i64>, global: bool, name: &str) -> Result<i64, Status> {
    ids.get(&(global, common::alias::canonical_table_name(name)))
        .copied()
        .ok_or_else(|| {
            crate::error::internal(format!(
                "Blueprint reference to unresolved {} table '{}'",
                if global { "global" } else { "profile" },
                name
            ))
        })
}

async fn insert_projections(
    tx: &mut Transaction<'_, Postgres>,
    source_table_id: i64,
    table: &TableContract,
    ids: &HashMap<(bool, String), i64>,
) -> Result<(), Status> {
    for projection in &table.projections {
        let link = table
            .links
            .iter()
            .find(|link| link.physical_column == projection.link_physical_column)
            .ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-extra-3e1d5e7b6295",
                    &[("v0", format!("{}", table.name))],
                )
            })?;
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
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-extra-307e1b154488",
                &[("v0", format!("{}", table.name))],
            ));
        }
    }
    Ok(())
}

async fn insert_validations(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    validations: &[ValidationContract],
) -> Result<(), Status> {
    for validation in validations {
        crate::table_validation::repo::restore_field_validation(
            tx,
            table_id,
            &validation.data_key,
            validation.config.clone(),
            validation.locked,
        )
        .await?;
    }
    Ok(())
}

async fn insert_scripts(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table_id: i64,
    scripts: &[ScriptContract],
) -> Result<(), Status> {
    for script in scripts {
        let column_type: String = sqlx::query_scalar("SELECT field_type FROM table_definition_columns WHERE table_definition_id = $1 AND physical_name = $2")
            .bind(table_id).bind(&script.target_column).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if FieldType::parse(&column_type).map_err(crate::error::internal)? != script.target_column_type {
            return Err(Status::invalid_argument(crate::i18n::text(
                "server-extra-95756254be3b",
            )));
        }
        crate::table_script::operations::post::store_table_script(
            tx,
            crate::table_script::operations::post::ScriptDefinition {
                table_definition_id: table_id,
                target_column: script.target_column.clone(),
                script: script.script.clone(),
                description: script.description.clone(),
            },
            crate::table_script::operations::post::ScriptWritePolicy::RestoreMissing,
        )
        .await?;
    }
    let _ = schema_id;
    Ok(())
}

fn internal(prefix: &'static str) -> impl FnOnce(sqlx::Error) -> Status {
    move |error| crate::error::internal(format!("{prefix}: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    const COMPANY_BLUEPRINT: &str = include_str!(concat!(env!("CARGO_MANIFEST_DIR"),
        "/../profile_export1/company_lookup_demo/company_lookup_demo3.komp-ac-profile.json"));

    #[test]
    fn company_source_blueprint_preserves_companions_and_rejects_missing_ones() {
        let original = parse_blueprint(COMPANY_BLUEPRINT).unwrap();
        let json = serde_json::to_string(&original).unwrap();
        assert_eq!(parse_blueprint(&json).unwrap(), original);
        let source = original.tables[0]
            .columns
            .iter()
            .find(|column| column.field_type == FieldType::CompanySource)
            .unwrap();
        assert_eq!(source.generated_from_physical_column.as_deref(), Some("1"));
        assert_eq!(source.generated_role.as_deref(), Some("source"));

        let mut without_companion = serde_json::from_str::<serde_json::Value>(COMPANY_BLUEPRINT).unwrap();
        let table = &mut without_companion["tables"][0];
        for key in ["columns", "columns_json"] {
            let columns = table[key].as_array_mut().unwrap();
            columns.retain(|column| {
                column["field_type"] != "company_source" && column["field_type"] != "CompanySource"
            });
        }
        assert!(parse_blueprint(&without_companion.to_string()).is_err());
    }

    #[sqlx::test(migrations = false)]
    #[serial_test::serial]
    async fn company_source_export_import_round_trip_verifies_applied_tables(pool: sqlx::PgPool) {
        crate::db::migrate(&pool).await.unwrap();
        let db = DatabaseContext::uncached(pool);
        let mut json = COMPANY_BLUEPRINT.to_string();
        let mut expected = None;
        for profile in ["company_source_first", "company_source_second"] {
            let plan = plan_profile_blueprint_import(&db, PlanProfileBlueprintImportRequest {
                target_profile_name: profile.into(), blueprint_json: json.clone(),
            }).await.unwrap();
            assert!(plan.can_import, "{:?}", plan.actions);
            assert!(import_profile_blueprint(&db, ImportProfileBlueprintRequest {
                target_profile_name: profile.into(), blueprint_json: json,
                expected_plan_sha256: plan.plan_sha256,
            }, uuid::Uuid::nil()).await.unwrap().success);
            if profile == "company_source_first" {
                use common::proto::komp_ac::common::{CellValue, LinkValue, cell_value::Kind};
                use common::proto::komp_ac::table_definition::{ColumnPresentation, SetColumnPresentationRequest};
                use common::proto::komp_ac::tables_data::{PostTableDataRequest, PutTableDataRequest};
                let (table_id, version) = sqlx::query_as::<_, (i64, i64)>(
                    "SELECT td.id, td.row_revision FROM table_definitions td JOIN schemas s ON s.id = td.schema_id WHERE s.name = $1 AND td.table_name = 'parties'",
                ).bind(profile).fetch_one(db.pool()).await.unwrap();
                let columns = sqlx::query_as::<_, (i64, String)>(
                    "SELECT id, display_name FROM table_definition_columns WHERE table_definition_id = $1 ORDER BY ordinal",
                ).bind(table_id).fetch_all(db.pool()).await.unwrap();
                crate::table_definition::set_column_presentation(&db, SetColumnPresentationRequest {
                    profile_name: profile.into(), table_name: "parties".into(), expected_row_version: version,
                    columns: columns.into_iter().map(|(id, name)| ColumnPresentation {
                        column_id: id,
                        alias: match name.as_str() {
                            "Company" => "Partner".into(), "Company source" => "Search in".into(),
                            _ => name,
                        },
                    }).collect(),
                }).await.unwrap();
                let (indexer, _receiver) = tokio::sync::mpsc::channel(32);
                let text = |value: &str| CellValue { kind: Some(Kind::Text(value.into())) };
                let manual = crate::tables_data::post_table_data(db.pool(), PostTableDataRequest {
                    profile_name: profile.into(), table_name: "company_directory".into(),
                    data: HashMap::from([("name".into(), text("Manual partner")), ("country_code".into(), text("SK"))]),
                }, &indexer).await.unwrap();
                let link = CellValue { kind: Some(Kind::Link(LinkValue { id: manual.inserted_id, version: None })) };
                let inserted = crate::tables_data::post_table_data(db.pool(), PostTableDataRequest {
                    profile_name: profile.into(), table_name: "parties".into(),
                    data: HashMap::from([("Partner".into(), link.clone())]),
                }, &indexer).await.unwrap();
                let stored: String = sqlx::query_scalar("SELECT \"2\" FROM company_source_first.parties WHERE id = $1")
                    .bind(inserted.inserted_id).fetch_one(db.pool()).await.unwrap();
                assert_eq!(stored, "manual");
                let mismatch = crate::tables_data::post_table_data(db.pool(), PostTableDataRequest {
                    profile_name: profile.into(), table_name: "parties".into(),
                    data: HashMap::from([("Partner".into(), link), ("Search in".into(), text("International (GLEIF)"))]),
                }, &indexer).await.unwrap_err();
                assert_eq!(mismatch.code(), tonic::Code::InvalidArgument);
                assert_eq!(mismatch.message(), crate::i18n::text("server-company-source-mismatch"));
                let mismatch = crate::tables_data::put_table_data(db.pool(), PutTableDataRequest {
                    profile_name: profile.into(), table_name: "parties".into(), id: inserted.inserted_id,
                    expected_revision: inserted.row_revision,
                    data: HashMap::from([("Search in".into(), text("International (GLEIF)"))]),
                }, &indexer).await.unwrap_err();
                assert_eq!(mismatch.message(), crate::i18n::text("server-company-source-mismatch"));
                crate::tables_data::put_table_data(db.pool(), PutTableDataRequest {
                    profile_name: profile.into(), table_name: "parties".into(), id: inserted.inserted_id,
                    expected_revision: inserted.row_revision,
                    data: HashMap::from([("Search in".into(), CellValue { kind: Some(Kind::Empty(Default::default())) })]),
                }, &indexer).await.unwrap();
                let stored: String = sqlx::query_scalar("SELECT \"2\" FROM company_source_first.parties WHERE id = $1")
                    .bind(inserted.inserted_id).fetch_one(db.pool()).await.unwrap();
                assert_eq!(stored, "manual");
            }
            let exported = export_profile_blueprint(&db, ExportProfileBlueprintRequest {
                profile_name: profile.into(), table_names: vec!["parties".into()],
            }).await.unwrap();
            let restored = parse_blueprint(&exported.blueprint_json).unwrap();
            let table = &restored.tables[0];
            assert_eq!(table.columns.iter().filter(|column| column.field_type == FieldType::CompanySource).count(), 1);
            if let Some(expected) = &expected {
                assert_eq!(table, expected);
            }
            expected = Some(table.clone());
            json = exported.blueprint_json;
        }
    }

    fn blueprint(tables: Vec<TableContract>) -> Blueprint {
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

    fn table(name: &str, create: bool) -> TableContract {
        TableContract {
            name: name.to_string(),
            global: false,
            create,
            root_table: None,
            columns_json: serde_json::json!([]),
            indexes_json: serde_json::json!([]),
            row_display_columns: Vec::new(),
            default_currency: None,
            columns: Vec::new(),
            links: Vec::new(),
            projections: Vec::new(),
            validations: Vec::new(),
            scripts: Vec::new(),
            settings: Default::default(),
        }
    }

    #[test]
    fn core_module_tables_do_not_require_optional_module_selection() {
        let mut original = blueprint(Vec::new());
        original.module_tables.push(
            crate::catalog::module_tables::processing::ModuleTableConfiguration {
                module: "core".into(),
                table: crate::quantity_ledger::QUANTITY_LEDGER_TABLE_NAME.into(),
                columns: Vec::new(),
                row_display_override: None,
                validations: Vec::new(),
                scripts: Vec::new(),
            },
        );
        let serialized = serde_json::to_string(&original).unwrap();
        assert_eq!(parse_blueprint(&serialized).unwrap(), original);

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

    fn legacy_custom_rates() -> TableContract {
        let mut source = table("custom_rates", true);
        let definitions = [
            ("rate_date", FieldType::Date),
            ("accounting_currency", FieldType::Text),
            ("accounting_units", FieldType::Numeric),
            ("foreign_currency", FieldType::Text),
            ("foreign_units", FieldType::Numeric),
            ("note", FieldType::Text),
        ];
        source.columns_json = serde_json::to_value(
            definitions
                .iter()
                .map(|(name, kind)| ColumnDefinition {
                    name: (*name).into(),
                    field_type: kind.to_string(),
                    ..Default::default()
                })
                .collect::<Vec<_>>(),
        )
        .unwrap();
        source.columns = definitions
            .iter()
            .enumerate()
            .map(|(index, (name, kind))| ColumnContract {
                ordinal: index as i32 + 1,
                physical_name: (index + 1).to_string(),
                display_name: (*name).into(),
                field_type: kind.clone(),
                rounding: MoneyRounding::None,
                currency: None,
                generated_from_physical_column: None,
                generated_role: None,
                hidden_from_forms: false,
                invoice_template_managed: false,
                quantity_ledger: false,
                boolean_ledger: 0,
                option_aliases: vec![],
            })
            .collect();
        source.row_display_columns = vec!["foreign_currency".into(), "rate_date".into()];
        source.validations = vec![ValidationContract {
            data_key: "6".into(),
            config: serde_json::json!({"dataKey": "6", "required": true}),
            locked: true,
        }];
        source
    }

    #[test]
    fn legacy_custom_rate_blueprint_preserves_presentation_and_validation() {
        let mut source = legacy_custom_rates();
        source.columns[5].hidden_from_forms = true;
        source.columns[5].option_aliases.push(OptionAliasContract {
            canonical_value: "reviewed".into(),
            display_alias: "Reviewed".into(),
        });
        let original = blueprint(vec![source]);
        let json = serde_json::to_string(&original).unwrap();
        let migrated = parse_blueprint(&json).unwrap();
        assert!(migrated.tables.is_empty());
        let configuration = &migrated.module_tables[0];
        assert_eq!(configuration.module, "exchange_rates");
        assert_eq!(configuration.columns[5].physical_name, "note");
        assert_eq!(configuration.columns[5].required_override, Some(true));
        assert!(configuration.columns[5].hidden_from_forms);
        assert_eq!(
            configuration.columns[5].option_aliases,
            original.tables[0].columns[5].option_aliases
        );
        assert_eq!(
            configuration.row_display_override.as_ref().unwrap(),
            &original.tables[0].row_display_columns
        );
        assert_eq!(configuration.validations[0].data_key, "note");
        assert_eq!(
            configuration.validations[0].config,
            serde_json::json!({"dataKey": "note", "required": true})
        );
        assert!(configuration.validations[0].locked);
        assert_eq!(
            parse_blueprint(&serde_json::to_string(&migrated).unwrap()).unwrap(),
            migrated
        );
        assert_eq!(serde_json::to_string(&original).unwrap(), json);
    }

    #[test]
    fn legacy_custom_rate_blueprint_reports_ambiguous_contents_without_discarding_them() {
        let mut source = legacy_custom_rates();
        source.scripts.push(ScriptContract {
            target_column: "6".into(),
            target_column_type: FieldType::Text,
            script: "return row[\"1\"]".into(),
            description: Some("Keep this script".into()),
        });
        let original = blueprint(vec![source]);
        let mut candidate = original.clone();
        let error = migrate_custom_rate_blueprint(&mut candidate).unwrap_err();
        assert!(error.message().contains("scripts"));
        assert!(error.message().contains("Your file is unchanged"));
        assert_eq!(candidate, original);
    }

    #[test]
    fn blueprint_compatibility_legacy_versions_preserve_contents_and_supply_only_missing_sections()
    {
        let original = blueprint(vec![table("orders", true)]);
        for version in [1, 2] {
            let mut legacy = serde_json::to_value(&original).unwrap();
            legacy["version"] = version.into();
            legacy.as_object_mut().unwrap().remove("reports");
            if version == 1 {
                legacy.as_object_mut().unwrap().remove("module_tables");
            }
            assert_eq!(parse_blueprint(&legacy.to_string()).unwrap(), original);
            legacy["reports"] = serde_json::Value::Null;
            assert!(parse_blueprint(&legacy.to_string()).is_err());
        }
        let mut current = serde_json::to_value(&original).unwrap();
        current.as_object_mut().unwrap().remove("reports");
        assert!(parse_blueprint(&current.to_string()).is_err());
        current["version"] = 2.into();
        current.as_object_mut().unwrap().remove("modules");
        assert!(parse_blueprint(&current.to_string()).is_err());
        let json = serde_json::to_string(&original)
            .unwrap()
            .replace("\"version\":3", "\"version\":2");
        let duplicate = json.replacen(
            "\"enabled_rate_sources\":[]",
            "\"enabled_rate_sources\":[],\"enabled_rate_sources\":[]",
            1,
        );
        assert!(parse_blueprint(&duplicate).is_err());
    }

    #[test]
    fn blueprint_compatibility_version_one_documents_preserve_source_and_bindings() {
        let original = blueprint(Vec::new());
        let mut legacy = serde_json::to_value(&original).unwrap();
        legacy["version"] = 1.into();
        for field in ["modules", "module_tables", "reports"] {
            legacy.as_object_mut().unwrap().remove(field);
        }
        legacy["templates"] = serde_json::json!([]);
        legacy["enabled_templates"] = serde_json::json!([]);
        legacy["invoice_bindings"] = serde_json::json!([]);
        let migrated = parse_blueprint(&legacy.to_string()).unwrap();
        assert_eq!(
            migrated.modules,
            vec!["accounting", "exchange_rates", "documents_typst"]
        );
        assert_eq!(
            migrated.profile.settings["documents_typst"],
            serde_json::json!({
                "templates": [], "enabled_templates": [], "invoice_bindings": [],
            })
        );
        assert_eq!(
            parse_blueprint(&serde_json::to_string(&migrated).unwrap()).unwrap(),
            migrated
        );
        legacy["templates"] = serde_json::json!([{
            "name": "Invoice", "input_table_name": "invoices", "source_code": "unchanged source",
            "source_sha256": "unchanged checksum", "compiler_version": "0.13.1",
        }]);
        legacy["invoice_bindings"] = serde_json::json!([{
            "template_name": "Invoice", "table": "invoices", "column": "1", "field_path": "amount",
        }]);
        let migrated = serde_json::from_value::<LegacyBlueprint>(legacy.clone())
            .unwrap()
            .upgrade()
            .unwrap();
        let documents = &migrated.profile.settings["documents_typst"];
        assert_eq!(documents["templates"][0]["renderer_version"], "0.13.1");
        assert_eq!(documents["templates"][0]["source_code"], "unchanged source");
        assert_eq!(
            documents["templates"][0]["source_sha256"],
            "unchanged checksum"
        );
        assert!(documents["templates"][0].get("compiler_version").is_none());
        assert_eq!(documents["invoice_bindings"][0]["source_global"], false);
        assert_eq!(documents["invoice_bindings"][0]["column"], "1");
        legacy["templates"][0]["renderer_version"] = "different".into();
        assert!(
            serde_json::from_value::<LegacyBlueprint>(legacy.clone())
                .unwrap()
                .upgrade()
                .is_err()
        );
        legacy["templates"][0]
            .as_object_mut()
            .unwrap()
            .remove("renderer_version");
        legacy["profile"]["documents_typst"] = serde_json::json!({});
        assert!(
            serde_json::from_value::<LegacyBlueprint>(legacy)
                .unwrap()
                .upgrade()
                .is_err()
        );
    }

    #[test]
    fn blueprint_compatibility_future_versions_report_supported_range() {
        let error = parse_blueprint(
            &serde_json::json!({ "format": FORMAT, "version": VERSION + 1 }).to_string(),
        )
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert!(
            error
                .message()
                .contains(&format!("supported versions are 1 through {VERSION}"))
        );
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
    fn version_three_accounting_transfer_columns_become_plain_columns_with_their_contents() {
        let connectors = [
            (
                "source_period_id",
                "accounting_transfer_source_period",
                FieldType::BigInt,
            ),
            (
                "source_account_segments",
                "accounting_transfer_source_account",
                FieldType::Text,
            ),
            (
                "source_book_balance",
                "accounting_transfer_source_number",
                FieldType::Numeric,
            ),
            (
                "source_book_currency",
                "accounting_transfer_source_currency",
                FieldType::Text,
            ),
            (
                "target_period_id",
                "accounting_transfer_target_period",
                FieldType::BigInt,
            ),
            (
                "target_book_balance",
                "accounting_transfer_target_number",
                FieldType::Numeric,
            ),
        ];
        let mut migrated = table("opening_transfers", true);
        migrated.columns = connectors
            .iter()
            .enumerate()
            .map(|(index, (name, _, plain))| ColumnContract {
                ordinal: index as i32 + 1,
                physical_name: (index + 1).to_string(),
                display_name: name.to_string(),
                field_type: plain.clone(),
                rounding: MoneyRounding::None,
                currency: None,
                generated_from_physical_column: None,
                generated_role: None,
                hidden_from_forms: false,
                invoice_template_managed: false,
                quantity_ledger: false,
                boolean_ledger: 0,
                option_aliases: Vec::new(),
            })
            .collect();
        migrated.columns_json = serde_json::to_value(
            connectors
                .iter()
                .map(|(name, _, plain)| ColumnDefinition {
                    name: name.to_string(),
                    field_type: plain.to_string(),
                    ..Default::default()
                })
                .collect::<Vec<_>>(),
        )
        .unwrap();
        migrated.scripts = vec![ScriptContract {
            target_column: "6".into(),
            target_column_type: FieldType::Numeric,
            script: "(decimal-mul 2 source_book_balance)".into(),
            description: Some("doubled".into()),
        }];
        let expected = blueprint(vec![migrated]);

        let mut legacy = serde_json::to_value(&expected).unwrap();
        legacy["version"] = 3.into();
        for (index, (_, removed, _)) in connectors.iter().enumerate() {
            legacy["tables"][0]["columns"][index]["field_type"] = (*removed).into();
            legacy["tables"][0]["columns_json"][index]["field_type"] = (*removed).into();
        }
        legacy["tables"][0]["scripts"][0]["target_column_type"] =
            "accounting_transfer_target_number".into();
        legacy["tables"][0]["accounting_transfer"] =
            serde_json::json!({ "columns": ["1", "2", "3", "4", "5", "6"] });

        assert_eq!(parse_blueprint(&legacy.to_string()).unwrap(), expected);
    }

    #[test]
    fn table_settings_normalize_optional_fields_and_reject_unknown_or_duplicate_fields() {
        let original = blueprint(vec![table("orders", true)]);
        let mut serialized = serde_json::to_value(&original).unwrap();
        assert_eq!(parse_blueprint(&serialized.to_string()).unwrap(), original);
        serialized["tables"][0]["accounting"] = serde_json::Value::Null;
        assert_eq!(parse_blueprint(&serialized.to_string()).unwrap(), original);
        serialized["tables"][0]
            .as_object_mut()
            .unwrap()
            .remove("accounting");
        assert_eq!(parse_blueprint(&serialized.to_string()).unwrap(), original);
        serialized["tables"][0]["accounting_transfer"] = serde_json::Value::Null;
        assert!(
            parse_blueprint(&serialized.to_string()).is_err(),
            "the removed transfer setting is unknown in the current version"
        );
        serialized["tables"][0]
            .as_object_mut()
            .unwrap()
            .remove("accounting_transfer");
        serialized["tables"][0]["unknown_setting"] = true.into();
        assert!(parse_blueprint(&serialized.to_string()).is_err());
        let json = serde_json::to_string(&original).unwrap();
        let duplicate_table = json.replacen(
            "\"columns_json\":",
            "\"accounting\":null,\"accounting\":null,\"columns_json\":",
            1,
        );
        assert!(parse_blueprint(&duplicate_table).is_err());
        let duplicate_profile = json.replacen(
            "\"enabled_rate_sources\":[]",
            "\"enabled_rate_sources\":[],\"enabled_rate_sources\":[]",
            1,
        );
        assert!(parse_blueprint(&duplicate_profile).is_err());
    }

    #[test]
    fn existing_selected_table_can_receive_only_missing_configuration() {
        let mut expected = table("orders", true);
        expected.scripts.push(ScriptContract {
            target_column: "1".into(),
            target_column_type: FieldType::Text,
            script: "\"imported\"".into(),
            description: None,
        });
        expected.validations.push(ValidationContract {
            data_key: "1".into(),
            config: serde_json::json!({"allow_empty": false}),
            locked: false,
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
        assert!(!can_complete_existing_table(
            &expected,
            &table("orders", false)
        ));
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
            target_column: "total".into(),
            target_column_type: FieldType::Money,
            script: "(decimal-add 1 1)".into(),
            description: None,
        });
        let detail = contract_difference(&expected, &actual);
        assert!(detail.starts_with(
            "Steel scripts differ: scripts[0]: blueprint expected <missing>, stored actual"
        ));
        assert!(detail.contains("total"));
    }

    #[test]
    fn contract_difference_identifies_alias_and_option_changes() {
        let expected = serde_json::json!({"columns": [{"physical_name": "col_1", "display_name": "Account", "option_aliases": [{"canonical_value": "a", "display_alias": "Asset"}]}]});
        let actual = serde_json::json!({"columns": [{"physical_name": "col_1", "display_name": "Accounts", "option_aliases": [{"canonical_value": "a", "display_alias": "Assets"}]}]});
        let mut differences = Vec::new();
        collect_contract_differences("", Some(&expected), Some(&actual), &mut differences);
        assert_eq!(
            differences,
            vec![
                "columns[0, \"col_1\"].display_name: blueprint expected \"Account\", stored actual \"Accounts\"",
                "columns[0, \"col_1\"].option_aliases[0, \"a\"].display_alias: blueprint expected \"Asset\", stored actual \"Assets\"",
            ]
        );
    }

    #[test]
    fn contract_difference_distinguishes_missing_from_null_and_limits_output() {
        let expected = serde_json::json!([null]);
        let actual = serde_json::json!([]);
        let mut differences = Vec::new();
        collect_contract_differences(
            "columns_json",
            Some(&expected),
            Some(&actual),
            &mut differences,
        );
        assert_eq!(
            differences,
            vec!["columns_json[0]: blueprint expected null, stored actual <missing>"]
        );
        let expected = serde_json::json!(vec!["x".repeat(300); 20]);
        differences.clear();
        collect_contract_differences(
            "columns_json",
            Some(&expected),
            Some(&actual),
            &mut differences,
        );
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
            physical_column: "1".into(),
            target_global: false,
            target_table: "anchor".into(),
        });
        source.scripts.push(ScriptContract {
            target_column: "2".into(),
            target_column_type: FieldType::BigInt,
            script: "(steel_related_count_rows \"end\" \"anchor\")".into(),
            description: None,
        });
        let mut bridge = table("bridge", true);
        for target in ["anchor", "end"] {
            bridge.links.push(LinkContract {
                physical_column: target.into(),
                target_global: false,
                target_table: target.into(),
            });
        }
        let mut blueprint = blueprint(vec![
            source,
            table("anchor", true),
            bridge,
            table("end", true),
        ]);
        assert!(validate_blueprint_script_paths(&blueprint).is_ok());
        blueprint.tables.retain(|table| table.name != "bridge");
        let error = validate_blueprint_script_paths(&blueprint).unwrap_err();
        assert!(error.message().contains("source.2"));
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
    fn blueprint_rejects_unsafe_physical_column_name() {
        let mut table = table("orders", true);
        table.columns_json = serde_json::to_value(vec![ColumnDefinition {
            name: "Total".into(),
            field_type: "TEXT".into(),
            ..Default::default()
        }])
        .unwrap();
        table.columns.push(ColumnContract {
            ordinal: 1,
            physical_name: "amount\" text) cascade --".into(),
            display_name: "Total".into(),
            field_type: FieldType::Text,
            rounding: MoneyRounding::None,
            currency: None,
            generated_from_physical_column: None,
            generated_role: None,
            hidden_from_forms: false,
            invoice_template_managed: false,
            option_aliases: Vec::new(),
            quantity_ledger: false,
            boolean_ledger: 0,
        });
        assert!(validate_contract(&blueprint(vec![table])).is_err());
    }

    #[test]
    fn blueprint_accepts_numeric_generated_physical_column_name() {
        let mut table = table("orders", true);
        table.columns_json = serde_json::to_value(vec![ColumnDefinition {
            name: "Total".into(),
            field_type: "TEXT".into(),
            ..Default::default()
        }])
        .unwrap();
        table.columns.push(ColumnContract {
            ordinal: 1,
            physical_name: "1".into(),
            display_name: "Total".into(),
            field_type: FieldType::Text,
            rounding: MoneyRounding::None,
            currency: None,
            generated_from_physical_column: None,
            generated_role: None,
            hidden_from_forms: false,
            invoice_template_managed: false,
            option_aliases: Vec::new(),
            quantity_ledger: false,
            boolean_ledger: 0,
        });
        assert!(validate_contract(&blueprint(vec![table])).is_ok());
    }

    #[test]
    fn blueprint_rejects_missing_link_target() {
        let mut source = table("orders", true);
        source.links.push(LinkContract {
            physical_column: "1".into(),
            target_global: true,
            target_table: "tax_codes".into(),
        });
        assert!(validate_contract(&blueprint(vec![source])).is_err());
    }

    #[test]
    fn blueprint_accepts_provisioned_ledger_accounts_link() {
        let mut source = table("accounting", true);
        source.columns_json = serde_json::to_value(vec![ColumnDefinition {
            name: "account".into(),
            field_type: "ACCOUNT".into(),
            ..Default::default()
        }])
        .unwrap();
        source.columns.push(ColumnContract {
            ordinal: 1,
            physical_name: "1".into(),
            display_name: "account".into(),
            field_type: FieldType::Accounting(common::field_type::AccountingField::Account),
            rounding: MoneyRounding::None,
            currency: None,
            generated_from_physical_column: None,
            generated_role: None,
            hidden_from_forms: false,
            invoice_template_managed: false,
            option_aliases: Vec::new(),
            quantity_ledger: false,
            boolean_ledger: 0,
        });
        source.links.push(LinkContract {
            physical_column: "1".into(),
            target_global: false,
            target_table: crate::modules::accounting::LEDGER_ACCOUNTS_TABLE_NAME.into(),
        });
        let blueprint = blueprint(vec![source]);
        assert!(validate_contract(&blueprint).is_ok());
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
}
