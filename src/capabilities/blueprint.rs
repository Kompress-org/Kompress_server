use std::collections::{BTreeMap, HashMap, HashSet};

use serde::Serialize;
use serde_json::Value;
use sqlx::{Postgres, Transaction};
use tonic::Status;

use super::{Capability, CapabilityRegistry};
use super::registry::for_each_capability;

pub(crate) type BlueprintSettings = BTreeMap<String, Value>;
pub(crate) type BlueprintTableIds = HashMap<(bool, String), i64>;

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

    fn export<'a, 'db>(
        &'a self,
        tx: &'a mut Transaction<'db, Postgres>,
        schema_id: i64,
    ) -> impl std::future::Future<Output = Result<BlueprintSettings, Status>> + Send + 'a;

    fn export_table<'a, 'db>(
        &'a self,
        _tx: &'a mut Transaction<'db, Postgres>,
        _table_id: i64,
    ) -> impl std::future::Future<Output = Result<BlueprintSettings, Status>> + Send + 'a {
        async { Ok(BlueprintSettings::new()) }
    }

    fn table_dependencies<'a, 'db>(
        &'a self,
        _tx: &'a mut Transaction<'db, Postgres>,
        _schema_id: i64,
        _table: &'a super::TableContract,
    ) -> impl std::future::Future<Output = Result<Vec<(i64, String)>, Status>> + Send + 'a {
        async { Ok(Vec::new()) }
    }

    fn plan<'a, 'db>(
        &'a self,
        tx: &'a mut Transaction<'db, Postgres>,
        context: &'a BlueprintPlanContext<'_>,
        settings: &'a BlueprintSettings,
    ) -> impl std::future::Future<Output = Result<Vec<BlueprintAction>, Status>> + Send + 'a;

    fn apply<'a, 'db>(
        &'a self,
        tx: &'a mut Transaction<'db, Postgres>,
        phase: BlueprintImportPhase,
        context: &'a BlueprintImportContext<'_>,
        settings: &'a BlueprintSettings,
    ) -> impl std::future::Future<Output = Result<BlueprintTableIds, Status>> + Send + 'a;
}

pub(super) struct NoProfileBlueprint;

impl ProfileBlueprint for NoProfileBlueprint {
    fn fields(&self) -> &'static [&'static str] { &[] }
    fn validate(&self, _settings: &BlueprintSettings) -> Result<(), Status> { Ok(()) }
    fn export<'a, 'db>(&'a self, _tx: &'a mut Transaction<'db, Postgres>, _schema_id: i64)
        -> impl std::future::Future<Output = Result<BlueprintSettings, Status>> + Send + 'a {
        async { Ok(BlueprintSettings::new()) }
    }
    fn plan<'a, 'db>(&'a self, _tx: &'a mut Transaction<'db, Postgres>, _context: &'a BlueprintPlanContext<'_>, _settings: &'a BlueprintSettings)
        -> impl std::future::Future<Output = Result<Vec<BlueprintAction>, Status>> + Send + 'a {
        async { Ok(Vec::new()) }
    }
    fn apply<'a, 'db>(&'a self, _tx: &'a mut Transaction<'db, Postgres>, _phase: BlueprintImportPhase, _context: &'a BlueprintImportContext<'_>, _settings: &'a BlueprintSettings)
        -> impl std::future::Future<Output = Result<BlueprintTableIds, Status>> + Send + 'a {
        async { Ok(BlueprintTableIds::new()) }
    }
}

fn has_profile_field(provider: Option<&impl ProfileBlueprint>, key: &str) -> bool {
    provider.is_some_and(|provider| provider.fields().contains(&key))
}

fn has_table_field(provider: Option<&impl ProfileBlueprint>, key: &str) -> bool {
    provider.is_some_and(|provider| provider.table_fields().contains(&key))
}

fn owned_settings(
    provider: &impl ProfileBlueprint,
    settings: &BlueprintSettings,
) -> BlueprintSettings {
    settings
        .iter()
        .filter(|(key, _)| provider.fields().contains(&key.as_str()))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

fn owned_table_settings(
    provider: &impl ProfileBlueprint,
    settings: &BlueprintSettings,
) -> BlueprintSettings {
    settings
        .iter()
        .filter(|(key, _)| provider.table_fields().contains(&key.as_str()))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

macro_rules! for_each_blueprint {
    ($registry:expr, $provider:ident, $body:block) => {
        for_each_capability!($registry, entry, {
            if let Some($provider) = entry.profile_blueprint() $body
        })
    };
}

impl<A: Capability, B: Capability> CapabilityRegistry<'_, A, B> {
    pub(crate) fn normalize_profile_blueprint(
        &self,
        settings: &mut BlueprintSettings,
    ) -> Result<(), Status> {
        self.validate_profile_blueprint(settings)?;
        for_each_blueprint!(self, provider, {
            let normalized = provider.normalize(owned_settings(provider, settings))?;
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
        });
        self.validate_profile_blueprint(settings)
    }

    pub(crate) fn normalize_table_blueprint(
        &self,
        table: &mut super::TableContract,
    ) -> Result<(), Status> {
        self.validate_table_blueprint(table)?;
        for_each_blueprint!(self, provider, {
            let normalized =
                provider.normalize_table(owned_table_settings(provider, &table.settings))?;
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
        });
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
        for_each_blueprint!(self, provider, {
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
        });
        Ok(())
    }

    pub(crate) fn validate_profile_blueprint(
        &self,
        settings: &BlueprintSettings,
    ) -> Result<(), Status> {
        self.validate()?;
        for key in settings.keys() {
            if !(has_profile_field(self.first.profile_blueprint(), key)
                || has_profile_field(self.second.profile_blueprint(), key))
            {
                return Err(Status::invalid_argument(format!(
                    "Unknown profile blueprint field '{key}'"
                )));
            }
        }
        for_each_blueprint!(self, provider, {
            provider.validate(&owned_settings(provider, settings))?;
        });
        Ok(())
    }

    pub(crate) async fn export_profile_blueprint(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
    ) -> Result<BlueprintSettings, Status> {
        self.validate()?;
        let mut settings = BlueprintSettings::new();
        for_each_blueprint!(self, provider, {
            let exported = provider.export(tx, schema_id).await?;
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
        });
        Ok(settings)
    }

    pub(crate) async fn plan_profile_blueprint(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintPlanContext<'_>,
        settings: &BlueprintSettings,
    ) -> Result<Vec<BlueprintAction>, Status> {
        self.validate_profile_blueprint(settings)?;
        let mut actions = Vec::new();
        for_each_blueprint!(self, provider, {
            actions.extend(
                provider
                    .plan(tx, context, &owned_settings(provider, settings))
                    .await?,
            );
        });
        Ok(actions)
    }

    pub(crate) async fn apply_profile_blueprint(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: BlueprintImportPhase,
        context: &BlueprintImportContext<'_>,
        settings: &BlueprintSettings,
    ) -> Result<BlueprintTableIds, Status> {
        self.validate_profile_blueprint(settings)?;
        let mut provisioned = BlueprintTableIds::new();
        for_each_blueprint!(self, provider, {
            for ((global, name), id) in provider
                .apply(tx, phase, context, &owned_settings(provider, settings))
                .await?
            {
                let name = common::alias::canonical_table_name(&name);
                if phase != BlueprintImportPhase::BeforeTables
                    || global
                    || !provider
                        .provisioned_local_tables()
                        .iter()
                        .any(|owned| common::alias::canonical_table_name(owned) == name)
                    || provisioned.insert((global, name), id).is_some()
                {
                    return Err(crate::error::internal(
                        "Capability returned an invalid provisioned blueprint table",
                    ));
                }
            }
        });
        Ok(provisioned)
    }

    pub(crate) fn is_provisioned_blueprint_table(&self, global: bool, name: &str) -> bool {
        if global { return false; }
        for_each_blueprint!(self, provider, {
            if provider.provisioned_local_tables().iter().any(|owned| {
                common::alias::canonical_table_name(owned) == common::alias::canonical_table_name(name)
            }) {
                return true;
            }
        });
        false
    }

    pub(crate) fn validate_table_blueprint(
        &self,
        table: &super::TableContract,
    ) -> Result<(), Status> {
        self.validate()?;
        for key in table.settings.keys() {
            if !(has_table_field(self.first.profile_blueprint(), key)
                || has_table_field(self.second.profile_blueprint(), key))
            {
                return Err(Status::invalid_argument(format!(
                    "Unknown table blueprint field '{key}'"
                )));
            }
        }
        for_each_blueprint!(self, provider, {
            provider.validate_table(table, &owned_table_settings(provider, &table.settings))?;
        });
        Ok(())
    }

    pub(crate) async fn export_table_blueprint(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table_id: i64,
    ) -> Result<BlueprintSettings, Status> {
        self.validate()?;
        let mut settings = BlueprintSettings::new();
        for_each_blueprint!(self, provider, {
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
        });
        Ok(settings)
    }

    pub(crate) fn blueprint_binding_column(
        &self,
        table: &super::TableContract,
        role: &str,
    ) -> Result<Option<String>, Status> {
        self.validate_table_blueprint(table)?;
        let mut column = None;
        for_each_blueprint!(self, provider, {
            if let Some(candidate) =
                provider.binding_column(&owned_table_settings(provider, &table.settings), role)?
            {
                if column.replace(candidate).is_some() {
                    return Err(Status::failed_precondition(
                        "Ambiguous blueprint binding role",
                    ));
                }
            }
        });
        Ok(column)
    }

    pub(crate) async fn blueprint_table_dependencies(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        table: &super::TableContract,
    ) -> Result<Vec<(i64, String)>, Status> {
        self.validate_table_blueprint(table)?;
        let mut dependencies = Vec::new();
        for_each_blueprint!(self, provider, {
            dependencies.extend(provider.table_dependencies(tx, schema_id, table).await?);
        });
        Ok(dependencies)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capabilities::Capability;
    use crate::capabilities::tests::Empty;

    struct Module {
        id: &'static str,
        fields: &'static [&'static str],
    }

    impl Capability for Module {
        fn id(&self) -> &'static str {
            self.id
        }
        fn profile_blueprint(&self) -> Option<&impl ProfileBlueprint> {
            Some(self)
        }
    }

    impl ProfileBlueprint for Module {
        fn fields(&self) -> &'static [&'static str] {
            self.fields
        }
        fn validate(&self, settings: &BlueprintSettings) -> Result<(), Status> {
            if settings.len() == 1 && settings.contains_key(self.fields[0]) {
                Ok(())
            } else {
                Err(Status::invalid_argument(
                    "Missing field or another module's fields were passed",
                ))
            }
        }
        fn export<'a, 'db>(
            &'a self,
            _tx: &'a mut Transaction<'db, Postgres>,
            _schema_id: i64,
        ) -> impl std::future::Future<Output = Result<BlueprintSettings, Status>> + Send + 'a {
            async { unreachable!("validation must not access the database") }
        }
        fn plan<'a, 'db>(
            &'a self,
            _tx: &'a mut Transaction<'db, Postgres>,
            _context: &'a BlueprintPlanContext<'_>,
            _settings: &'a BlueprintSettings,
        ) -> impl std::future::Future<Output = Result<Vec<BlueprintAction>, Status>> + Send + 'a {
            async { unreachable!("validation must not access the database") }
        }
        fn apply<'a, 'db>(
            &'a self,
            _tx: &'a mut Transaction<'db, Postgres>,
            _phase: BlueprintImportPhase,
            _context: &'a BlueprintImportContext<'_>,
            _settings: &'a BlueprintSettings,
        ) -> impl std::future::Future<Output = Result<BlueprintTableIds, Status>> + Send + 'a {
            async { unreachable!("validation must not access the database") }
        }
    }

    #[test]
    fn profile_fields_have_one_owner_and_cannot_shadow_core_fields() {
        let first = Module {
            id: "first",
            fields: &["setting"],
        };
        let duplicate = Module {
            id: "second",
            fields: &["setting"],
        };
        let reserved = Module {
            id: "reserved",
            fields: &["description"],
        };
        assert!(
            CapabilityRegistry::new(&first, &duplicate)
                .validate()
                .is_err()
        );
        assert!(CapabilityRegistry::new(&reserved, &Empty).validate().is_err());
    }

    #[test]
    fn validation_rejects_unknown_and_missing_fields_and_isolates_each_owner() {
        let first = Module {
            id: "first",
            fields: &["first_setting"],
        };
        let second = Module {
            id: "second",
            fields: &["second_setting"],
        };
        let registry = CapabilityRegistry::new(&first, &second);
        let mut settings = BlueprintSettings::from([
            ("first_setting".into(), Value::Null),
            ("second_setting".into(), Value::Null),
        ]);
        registry.validate_profile_blueprint(&settings).unwrap();
        settings.insert("unknown".into(), Value::Null);
        assert_eq!(
            registry
                .validate_profile_blueprint(&settings)
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
        settings.remove("unknown");
        settings.remove("second_setting");
        assert!(registry.validate_profile_blueprint(&settings).is_err());
    }
}
