use std::collections::HashSet;

use common::proto::komp_ac::table_definition::{
    ModuleDataAccessDecision, ModuleDataAccessRequest, ModuleDataAccessUpdate,
};
use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use super::{CapabilityRegistry, Module, registry};
use super::data_exports::ExportRegistry;
use crate::capabilities::contracts::DataExportId;

pub(crate) struct AccessUpdate {
    requester: Module,
    export_id: DataExportId,
    decision: ModuleDataAccessDecision,
}

#[derive(sqlx::FromRow)]
struct StoredGrant {
    requesting_module: String,
    providing_module: String,
    export_name: String,
    export_version: i64,
}

impl StoredGrant {
    fn matches(&self, requester: &str, export: DataExportId) -> bool {
        self.requesting_module == requester && self.providing_module == export.provider()
            && self.export_name == export.name() && self.export_version == i64::from(export.version())
    }
}

pub(crate) fn parse_updates(
    updates: Vec<ModuleDataAccessUpdate>,
    selected: &CapabilityRegistry,
) -> Result<Vec<AccessUpdate>, Status> {
    let installed = registry();
    let exports = ExportRegistry::installed(&installed)?;
    let mut seen = HashSet::new();
    updates
        .into_iter()
        .map(|update| {
            let requester = installed
                .entries
                .iter()
                .find(|module| module.id() == update.requesting_module)
                .copied()
                .ok_or_else(|| Status::invalid_argument("Unknown module requesting data access"))?;
            let export = exports.resolve(update.export_id.as_ref()
                .ok_or_else(|| Status::invalid_argument("Module data export identity is required"))?)?.id();
            if !exports.requested_by(requester.id(), export) {
                return Err(Status::invalid_argument(
                    "Module has not declared this data request",
                ));
            }
            if !seen.insert((requester.id(), export)) {
                return Err(Status::invalid_argument(
                    "Duplicate module data access decision",
                ));
            }
            let decision = ModuleDataAccessDecision::try_from(update.decision)
                .map_err(|_| Status::invalid_argument("Unknown module data access decision"))?;
            match decision {
                ModuleDataAccessDecision::Allow => {
                    selected.require_modules(&[requester.id(), export.provider()])?
                }
                ModuleDataAccessDecision::Revoke => {}
                ModuleDataAccessDecision::Unspecified => {
                    return Err(Status::invalid_argument(
                        "Module data access decision is required",
                    ));
                }
            }
            Ok(AccessUpdate { requester, export_id: export, decision })
        })
        .collect()
}

async fn load_grants(connection: &mut PgConnection, schema_id: i64) -> Result<Vec<StoredGrant>, Status> {
    sqlx::query_as(
        "SELECT requesting_module, providing_module, export_name, export_version FROM module_data_grants WHERE schema_id = $1",
    ).bind(schema_id).fetch_all(connection).await.map_err(crate::error::internal)
}

pub(crate) async fn requests(
    connection: &mut PgConnection,
    schema_id: Option<i64>,
) -> Result<Vec<ModuleDataAccessRequest>, Status> {
    let installed = registry();
    let exports = ExportRegistry::installed(&installed)?;
    let grants = match schema_id {
        Some(schema_id) => load_grants(connection, schema_id).await?,
        None => Vec::new(),
    };
    let mut requests = Vec::new();
    for module in &installed.entries {
        for id in module.requested_data() {
            let export = exports.get(*id)?;
            requests.push(ModuleDataAccessRequest {
                requesting_module: module.id().to_string(),
                data_export: Some(export.to_proto()),
                granted: grants.iter().any(|grant| grant.matches(module.id(), *id)),
            });
        }
    }
    Ok(requests)
}

pub(crate) async fn apply_updates(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    selected: &CapabilityRegistry,
    updates: &[AccessUpdate],
) -> Result<(), Status> {
    let retained = selected.entries.iter().flat_map(|module| {
        module.requested_data().iter().filter(|id| selected.contains(id.provider()))
            .map(|id| (module.id(), *id)).collect::<Vec<_>>()
    }).collect::<Vec<_>>();
    for grant in load_grants(&mut **tx, schema_id).await? {
        if !retained.iter().any(|(requester, export)| grant.matches(requester, *export)) {
            sqlx::query(
                "DELETE FROM module_data_grants WHERE schema_id = $1 AND requesting_module = $2
                 AND providing_module = $3 AND export_name = $4 AND export_version = $5",
            ).bind(schema_id).bind(grant.requesting_module).bind(grant.providing_module)
                .bind(grant.export_name).bind(grant.export_version)
                .execute(&mut **tx).await.map_err(crate::error::internal)?;
        }
    }
    for update in updates {
        let id = update.export_id;
        match update.decision {
            ModuleDataAccessDecision::Allow => {
                sqlx::query(
                    "INSERT INTO module_data_grants (schema_id, requesting_module, providing_module, export_name, export_version)
                     VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING",
                ).bind(schema_id).bind(update.requester.id()).bind(id.provider()).bind(id.name()).bind(i64::from(id.version()))
                    .execute(&mut **tx).await.map_err(crate::error::internal)?;
            }
            ModuleDataAccessDecision::Revoke => {
                sqlx::query(
                    "DELETE FROM module_data_grants WHERE schema_id = $1 AND requesting_module = $2
                     AND providing_module = $3 AND export_name = $4 AND export_version = $5",
                ).bind(schema_id).bind(update.requester.id()).bind(id.provider()).bind(id.name()).bind(i64::from(id.version()))
                    .execute(&mut **tx).await.map_err(crate::error::internal)?;
            }
            ModuleDataAccessDecision::Unspecified => {
                return Err(crate::error::internal("Unvalidated module data access decision"));
            }
        }
    }
    Ok(())
}

pub(crate) async fn require_on(
    connection: &mut PgConnection,
    requester: Module,
    profile_name: &str,
    export_id: DataExportId,
) -> Result<(), Status> {
    let exports = ExportRegistry::installed(&registry())?;
    let export = exports.get(export_id)?;
    let selected = super::selection::for_profile_on(connection, profile_name).await?;
    selected.require_modules(&[requester.id(), export_id.provider()])?;
    if !exports.requested_by(requester.id(), export_id) {
        return Err(Status::permission_denied("Module has not declared this data request"));
    }
    let granted: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM module_data_grants grant_entry JOIN schemas profile ON profile.id = grant_entry.schema_id
         WHERE profile.name = $1 AND grant_entry.requesting_module = $2 AND grant_entry.providing_module = $3
           AND grant_entry.export_name = $4 AND grant_entry.export_version = $5)",
    ).bind(profile_name).bind(requester.id()).bind(export_id.provider()).bind(export_id.name()).bind(i64::from(export_id.version()))
        .fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    if !granted {
        return Err(Status::permission_denied(format!(
            "Module '{}' requests access to {} from '{}' in profile '{}'. Review the request in Profile settings → Modules.",
            requester.id(), export.description(), export_id.provider(), profile_name,
        )));
    }
    Ok(())
}
