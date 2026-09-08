use std::collections::{BTreeMap, HashMap, HashSet};

use serde::Serialize;
use serde_json::Value;
use sqlx::{Postgres, Transaction};
use tonic::Status;

use super::{CapabilityRegistry, module::ModuleBlueprint};

pub(crate) type BlueprintSettings = BTreeMap<String, Value>;
pub(crate) type BlueprintTableIds = HashMap<(bool, String), i64>;

#[derive(Default)]
pub(crate) struct BlueprintApplyResult {
    pub table_ids: BlueprintTableIds,
    pub templates_created: i32,
    pub templates_reused: i32,
}

pub(crate) struct BlueprintPlanContext<'a> {
    pub target_schema_id: Option<i64>,
    pub target_profile_name: &'a str,
    pub tables: &'a [super::TableContract],
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum BlueprintImportPhase {
    BeforeTables,
    TablesCreated,
    AfterTables,
}

pub(crate) struct BlueprintImportContext<'a> {
    pub target_schema_id: i64,
    pub target_profile_name: &'a str,
    pub target_is_new: bool,
    pub tables: &'a [super::TableContract],
    pub created_tables: &'a [&'a super::TableContract],
    pub table_ids: &'a BlueprintTableIds,
}

impl BlueprintImportContext<'_> {
    pub(crate) fn table_id(&self, table: &super::TableContract) -> Result<i64, Status> {
        self.table_ids
            .get(&(
                table.global,
                common::alias::canonical_table_name(&table.name),
            ))
            .copied()
            .ok_or_else(|| {
                crate::error::internal(format!("Missing imported table '{}'", table.name))
            })
    }
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct BlueprintAction {
    pub action: String,
    pub resource: String,
    pub detail: String,
}

/// A module owns the declared fields in the portable profile contract. Only
/// those fields are passed to it. All database work uses the import transaction.
pub(crate) trait ProfileBlueprint: Sync {
    fn fields(&self) -> &'static [&'static str];

    fn template_count(&self, _settings: &BlueprintSettings) -> Result<usize, Status> { Ok(0) }

    fn validate_tables(&self, _settings: &BlueprintSettings, _tables: &[super::TableContract]) -> Result<(), Status> { Ok(()) }

    fn table_fields(&self) -> &'static [&'static str] {
        &[]
    }

    fn provisioned_local_tables(&self) -> &'static [&'static str] {
        &[]
    }

    fn validate_table(
        &self,
        _table: &super::TableContract,
        _settings: &BlueprintSettings,
    ) -> Result<(), Status> {
        Ok(())
    }

    fn binding_column(
        &self,
        _settings: &BlueprintSettings,
        _role: &str,
    ) -> Result<Option<String>, Status> {
        Ok(None)
    }

    fn validate(&self, settings: &BlueprintSettings) -> Result<(), Status>;

    fn normalize(&self, settings: BlueprintSettings) -> Result<BlueprintSettings, Status> {
        Ok(settings)
    }

    fn normalize_table(&self, settings: BlueprintSettings) -> Result<BlueprintSettings, Status> {
        Ok(settings)
    }

    async fn export(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        table_ids: &[i64],
    ) -> Result<BlueprintSettings, Status>;

    async fn export_table(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        _table_id: i64,
    ) -> Result<BlueprintSettings, Status> {
        Ok(BlueprintSettings::new())
    }

    async fn table_dependencies(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        _schema_id: i64,
        _table: &super::TableContract,
    ) -> Result<Vec<(i64, String)>, Status> {
        Ok(Vec::new())
    }

    async fn plan(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintPlanContext<'_>,
        settings: &BlueprintSettings,
    ) -> Result<Vec<BlueprintAction>, Status>;

    async fn apply(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: BlueprintImportPhase,
        context: &BlueprintImportContext<'_>,
        settings: &BlueprintSettings,
    ) -> Result<BlueprintApplyResult, Status>;
}

impl ProfileBlueprint for () {
    fn fields(&self) -> &'static [&'static str] { &[] }
    fn validate(&self, _settings: &BlueprintSettings) -> Result<(), Status> { Ok(()) }
    async fn export(&self, _tx: &mut Transaction<'_, Postgres>, _schema_id: i64, _table_ids: &[i64]) -> Result<BlueprintSettings, Status> {
        Ok(BlueprintSettings::new())
    }
    async fn plan(&self, _tx: &mut Transaction<'_, Postgres>, _context: &BlueprintPlanContext<'_>, _settings: &BlueprintSettings) -> Result<Vec<BlueprintAction>, Status> {
        Ok(Vec::new())
    }
    async fn apply(&self, _tx: &mut Transaction<'_, Postgres>, _phase: BlueprintImportPhase, _context: &BlueprintImportContext<'_>, _settings: &BlueprintSettings) -> Result<BlueprintApplyResult, Status> {
        Ok(BlueprintApplyResult::default())
    }
}

fn owned_settings(
    provider: &ModuleBlueprint<'_>,
    settings: &BlueprintSettings,
) -> BlueprintSettings {
    settings
        .iter()
        .filter(|(key, _)| provider.fields().contains(&key.as_str()))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

fn owned_table_settings(
    provider: &ModuleBlueprint<'_>,
    settings: &BlueprintSettings,
) -> BlueprintSettings {
    settings
        .iter()
        .filter(|(key, _)| provider.table_fields().contains(&key.as_str()))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

impl CapabilityRegistry<'_> {
    pub(crate) fn normalize_profile_blueprint(
        &self,
        settings: &mut BlueprintSettings,
    ) -> Result<(), Status> {
        self.validate_profile_blueprint(settings)?;
        for provider in self.blueprints() {
            let owned = owned_settings(&provider, settings);
            if owned.is_empty() { continue; }
            let normalized = provider.normalize(owned)?;
            if normalized
                .keys()
                .any(|key| !provider.fields().contains(&key.as_str()))
            {
                return Err(crate::error::internal(
                    "Capability normalized an undeclared profile blueprint field",
                ));
            }
            settings.retain(|key, _| !provider.fields().contains(&key.as_str()));
            settings.extend(normalized);
        }
        self.validate_profile_blueprint(settings)
    }

    pub(crate) fn normalize_table_blueprint(
        &self,
        table: &mut super::TableContract,
    ) -> Result<(), Status> {
        self.validate_table_blueprint(table)?;
        for provider in self.blueprints() {
            let owned = owned_table_settings(&provider, &table.settings);
            if owned.is_empty() { continue; }
            let normalized =
                provider.normalize_table(owned)?;
            if normalized
                .keys()
                .any(|key| !provider.table_fields().contains(&key.as_str()))
            {
                return Err(crate::error::internal(
                    "Capability normalized an undeclared table blueprint field",
                ));
            }
            table
                .settings
                .retain(|key, _| !provider.table_fields().contains(&key.as_str()));
            table.settings.extend(normalized);
        }
        self.validate_table_blueprint(table)
    }

    pub(super) fn validate_profile_blueprint_owners(&self) -> Result<(), Status> {
        let mut fields = HashSet::from(["description", "is_active"]);
        let mut table_fields = HashSet::from([
            "name",
            "global",
            "create",
            "root_table",
            "columns_json",
            "indexes_json",
            "row_display_columns",
            "columns",
            "links",
            "projections",
            "validations",
            "scripts",
        ]);
        let mut system_tables = HashSet::new();
        for provider in self.blueprints() {
            for field in provider.fields() {
                if field.is_empty() || !fields.insert(*field) {
                    return Err(Status::failed_precondition(
                        "Invalid or duplicate profile blueprint field",
                    ));
                }
            }
            for field in provider.table_fields() {
                if field.is_empty() || !table_fields.insert(*field) {
                    return Err(Status::failed_precondition(
                        "Invalid or duplicate table blueprint field",
                    ));
                }
            }
            for name in provider.provisioned_local_tables() {
                if name.is_empty()
                    || !system_tables.insert(common::alias::canonical_table_name(name))
                {
                    return Err(Status::failed_precondition(
                        "Invalid or duplicate blueprint system table",
                    ));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn validate_profile_blueprint(
        &self,
        settings: &BlueprintSettings,
    ) -> Result<(), Status> {
        self.validate()?;
        for key in settings.keys() {
            if !self.blueprints().any(|provider| provider.fields().contains(&key.as_str()))
            {
                return Err(Status::invalid_argument(format!(
                    "Unknown profile blueprint field '{key}'"
                )));
            }
        }
        for provider in self.blueprints() {
            let owned = owned_settings(&provider, settings);
            if !owned.is_empty() { provider.validate(&owned)?; }
        }
        Ok(())
    }

    pub(crate) fn validate_blueprint_tables(&self, settings: &BlueprintSettings, tables: &[super::TableContract]) -> Result<(), Status> {
        for provider in self.blueprints() {
            let owned = owned_settings(&provider, settings);
            if !owned.is_empty() { provider.validate_tables(&owned, tables)?; }
        }
        Ok(())
    }

    pub(crate) fn blueprint_template_count(&self, settings: &BlueprintSettings) -> Result<usize, Status> {
        let mut count = 0;
        for provider in self.blueprints() {
            let owned = owned_settings(&provider, settings);
            if !owned.is_empty() { count += provider.template_count(&owned)?; }
        }
        Ok(count)
    }

    pub(crate) fn is_provisioned_blueprint_table(&self, global: bool, name: &str) -> bool {
        if global { return false; }
        if self.entries.iter().any(|module| module.registered_tables().iter().any(|table| {
            common::alias::canonical_table_name(table) == common::alias::canonical_table_name(name)
        })) { return true; }
        for provider in self.blueprints() {
            if provider.provisioned_local_tables().iter().any(|owned| {
                common::alias::canonical_table_name(owned) == common::alias::canonical_table_name(name)
            }) {
                return true;
            }
        }
        false
    }

    pub(crate) fn validate_table_blueprint(
        &self,
        table: &super::TableContract,
    ) -> Result<(), Status> {
        self.validate()?;
        for key in table.settings.keys() {
            if !self.blueprints().any(|provider| provider.table_fields().contains(&key.as_str()))
            {
                return Err(Status::invalid_argument(format!(
                    "Unknown table blueprint field '{key}'"
                )));
            }
        }
        for provider in self.blueprints() {
            provider.validate_table(table, &owned_table_settings(&provider, &table.settings))?;
        }
        Ok(())
    }

    pub(crate) fn blueprint_binding_column(
        &self,
        table: &super::TableContract,
        role: &str,
    ) -> Result<Option<String>, Status> {
        self.validate_table_blueprint(table)?;
        let mut column = None;
        for provider in self.blueprints() {
            if let Some(candidate) =
                provider.binding_column(&owned_table_settings(&provider, &table.settings), role)?
            {
                if column.replace(candidate).is_some() {
                    return Err(Status::failed_precondition(
                        "Ambiguous blueprint binding role",
                    ));
                }
            }
        }
        Ok(column)
    }
}

impl CapabilityRegistry<'_> {
    pub(crate) async fn export_profile_blueprint(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        table_ids: &[i64],
    ) -> Result<BlueprintSettings, Status> {
        let selected = super::selection::for_schema_on(&mut **tx, schema_id).await?;
        selected.validate()?;
        let mut settings = BlueprintSettings::new();
        for provider in selected.blueprints() {
            let exported = provider.export(tx, schema_id, table_ids).await?;
            if exported
                .keys()
                .any(|key| !provider.fields().contains(&key.as_str()))
            {
                return Err(crate::error::internal(
                    "Capability exported an undeclared profile blueprint field",
                ));
            }
            provider.validate(&exported)?;
            settings.extend(exported);
        }
        Ok(settings)
    }

    pub(crate) async fn plan_profile_blueprint(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintPlanContext<'_>,
        settings: &BlueprintSettings,
    ) -> Result<Vec<BlueprintAction>, Status> {
        self.validate_profile_blueprint(settings)?;
        let selected = self;
        let mut actions = Vec::new();
        for provider in selected.blueprints() {
            let owned = owned_settings(&provider, settings);
            if owned.is_empty() { continue; }
            actions.extend(
                provider
                    .plan(tx, context, &owned)
                    .await?,
            );
        }
        Ok(actions)
    }

    pub(crate) async fn apply_profile_blueprint(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: BlueprintImportPhase,
        context: &BlueprintImportContext<'_>,
        settings: &BlueprintSettings,
    ) -> Result<BlueprintApplyResult, Status> {
        let selected = super::selection::for_profile_on(&mut **tx, context.target_profile_name).await?;
        selected.validate_profile_blueprint(settings)?;
        let mut result = BlueprintApplyResult::default();
        for provider in selected.blueprints() {
            let owned = owned_settings(&provider, settings);
            if owned.is_empty() { continue; }
            let applied = provider.apply(tx, phase, context, &owned).await?;
            result.templates_created += applied.templates_created;
            result.templates_reused += applied.templates_reused;
            for ((global, name), id) in applied.table_ids {
                let name = common::alias::canonical_table_name(&name);
                if phase != BlueprintImportPhase::BeforeTables
                    || global
                    || (!self.is_provisioned_blueprint_table(global, &name) && !provider
                        .provisioned_local_tables()
                        .iter()
                        .any(|owned| common::alias::canonical_table_name(owned) == name))
                    || result.table_ids.insert((global, name), id).is_some()
                {
                    return Err(crate::error::internal(
                        "Capability returned an invalid provisioned blueprint table",
                    ));
                }
            }
        }
        Ok(result)
    }

    pub(crate) async fn export_table_blueprint(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table_id: i64,
    ) -> Result<BlueprintSettings, Status> {
        let selected = super::selection::for_table_on(&mut **tx, table_id).await?;
        selected.validate()?;
        let mut settings = BlueprintSettings::new();
        for provider in selected.blueprints() {
            let exported = provider.export_table(tx, table_id).await?;
            if exported
                .keys()
                .any(|key| !provider.table_fields().contains(&key.as_str()))
            {
                return Err(crate::error::internal(
                    "Capability exported an undeclared table blueprint field",
                ));
            }
            settings.extend(exported);
        }
        Ok(settings)
    }

    pub(crate) async fn blueprint_table_dependencies(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        table: &super::TableContract,
    ) -> Result<Vec<(i64, String)>, Status> {
        let selected = super::selection::for_schema_on(&mut **tx, schema_id).await?;
        selected.validate_table_blueprint(table)?;
        let mut dependencies = Vec::new();
        for provider in selected.blueprints() {
            dependencies.extend(provider.table_dependencies(tx, schema_id, table).await?);
        }
        Ok(dependencies)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selected_blueprint_providers_reject_unknown_or_disabled_settings() {
        let empty = crate::capabilities::registry().selected(&[]).unwrap();
        empty.validate_profile_blueprint(&BlueprintSettings::new()).unwrap();
        let settings = BlueprintSettings::from([("accounting_currency".into(), Value::String("EUR".into()))]);
        assert_eq!(empty.validate_profile_blueprint(&settings).unwrap_err().code(), tonic::Code::InvalidArgument);
        let accounting = crate::capabilities::registry().selected(&["accounting".into()]).unwrap();
        accounting.validate_profile_blueprint(&settings).unwrap();
        let mut unknown = settings.clone();
        unknown.insert("unknown".into(), Value::Null);
        assert!(accounting.validate_profile_blueprint(&unknown).is_err());
        assert!(crate::capabilities::registry().selected(&["exchange_rates".into()]).unwrap()
            .validate_profile_blueprint(&settings).is_err());
    }

    #[test]
    fn blueprint_normalization_preserves_absent_modules_and_validates_present_settings() {
        let registry = crate::capabilities::registry();
        let mut settings = BlueprintSettings::new();
        registry.normalize_profile_blueprint(&mut settings).unwrap();
        assert!(settings.is_empty());

        settings.insert("accounting_currency".into(), Value::String("EUR".into()));
        registry.normalize_profile_blueprint(&mut settings).unwrap();
        assert_eq!(settings.len(), 1);
        assert_eq!(settings["accounting_currency"], "EUR");

        settings.insert("enabled_rate_sources".into(), serde_json::json!(["ecb"]));
        assert_eq!(registry.normalize_profile_blueprint(&mut settings).unwrap_err().code(), tonic::Code::InvalidArgument);
        settings.insert("foreign_currency_sources".into(), serde_json::json!([]));
        settings.insert("foreign_currency_defaults".into(), serde_json::json!([]));
        registry.normalize_profile_blueprint(&mut settings).unwrap();
        assert_eq!(settings.len(), 4);
    }

    #[test]
    fn builtin_blueprint_owners_are_unambiguous() {
        let registry = crate::capabilities::registry();
        registry.validate_profile_blueprint_owners().unwrap();
        let duplicate = CapabilityRegistry::new(vec![registry.entries[0], registry.entries[0]]);
        assert!(duplicate.validate_profile_blueprint_owners().is_err());
    }
}
