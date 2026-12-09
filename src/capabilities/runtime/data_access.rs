use std::collections::HashSet;

use common::proto::kompress::table_definition::{
    ModuleDataAccessDecision, ModuleDataAccessRequest, ModuleDataAccessUpdate,
};
use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use super::data_exports::ExportRegistry;
use super::{CapabilityRegistry, Module, registry};
use crate::capabilities::contracts::DataExportId;

pub(crate) struct AccessUpdate {
    requester: Module,
    export_id: DataExportId,
    decision: ModuleDataAccessDecision,
}

struct StoredGrant {
    requesting_module: String,
    providing_module: String,
    export_name: String,
    export_version: i64,
}

impl StoredGrant {
    fn matches(&self, requester: &str, export: DataExportId) -> bool {
        self.requesting_module == requester
            && self.providing_module == export.provider()
            && self.export_name == export.name()
            && self.export_version == i64::from(export.version())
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
                .ok_or_else(|| {
                    crate::i18n::status(tonic::Code::InvalidArgument, "server-7e40dcf6e81f")
                })?;
            let export = exports
                .resolve(update.export_id.as_ref().ok_or_else(|| {
                    crate::i18n::status(tonic::Code::InvalidArgument, "server-8ae4f58819b1")
                })?)?
                .id();
            if !exports.requested_by(requester.id(), export) {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-9120bec11888",
                ));
            }
            if !seen.insert((requester.id(), export)) {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-d52d7b012a7c",
                ));
            }
            let decision = ModuleDataAccessDecision::try_from(update.decision).map_err(|_| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-4b5cdd8fd551")
            })?;
            match decision {
                ModuleDataAccessDecision::Allow => {
                    selected.require_modules(&[requester.id(), export.provider()])?
                }
                ModuleDataAccessDecision::Revoke => {}
                ModuleDataAccessDecision::Unspecified => {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-e8a64b08efc5",
                    ));
                }
            }
            Ok(AccessUpdate {
                requester,
                export_id: export,
                decision,
            })
        })
        .collect()
}

async fn load_grants(
    connection: &mut PgConnection,
    schema_id: i64,
) -> Result<Vec<StoredGrant>, Status> {
    sqlx::query_as!(
        StoredGrant,
        "SELECT requesting_module, providing_module, export_name, export_version FROM module_data_grants WHERE schema_id = $1",
        schema_id,
    ).fetch_all(connection).await.map_err(crate::error::internal)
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
    let retained = selected
        .entries
        .iter()
        .flat_map(|module| {
            module
                .requested_data()
                .iter()
                .filter(|id| selected.contains(id.provider()))
                .map(|id| (module.id(), *id))
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    for grant in load_grants(&mut **tx, schema_id).await? {
        if !retained
            .iter()
            .any(|(requester, export)| grant.matches(requester, *export))
        {
            sqlx::query!(
                "DELETE FROM module_data_grants WHERE schema_id = $1 AND requesting_module = $2
                 AND providing_module = $3 AND export_name = $4 AND export_version = $5",
                schema_id,
                grant.requesting_module,
                grant.providing_module,
                grant.export_name,
                grant.export_version,
            )
            .execute(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
        }
    }
    for update in updates {
        let id = update.export_id;
        match update.decision {
            ModuleDataAccessDecision::Allow => {
                sqlx::query!(
                    "INSERT INTO module_data_grants (schema_id, requesting_module, providing_module, export_name, export_version)
                     VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING",
                    schema_id,
                    update.requester.id(),
                    id.provider(),
                    id.name(),
                    i64::from(id.version()),
                )
                    .execute(&mut **tx).await.map_err(crate::error::internal)?;
            }
            ModuleDataAccessDecision::Revoke => {
                sqlx::query!(
                    "DELETE FROM module_data_grants WHERE schema_id = $1 AND requesting_module = $2
                     AND providing_module = $3 AND export_name = $4 AND export_version = $5",
                    schema_id,
                    update.requester.id(),
                    id.provider(),
                    id.name(),
                    i64::from(id.version()),
                )
                .execute(&mut **tx)
                .await
                .map_err(crate::error::internal)?;
            }
            ModuleDataAccessDecision::Unspecified => {
                return Err(crate::error::internal(
                    "Unvalidated module data access decision",
                ));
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
        return Err(crate::i18n::status(
            tonic::Code::PermissionDenied,
            "server-9120bec11888",
        ));
    }
    let granted: bool = sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM module_data_grants grant_entry JOIN schemas profile ON profile.id = grant_entry.schema_id
         WHERE profile.name = $1 AND grant_entry.requesting_module = $2 AND grant_entry.providing_module = $3
           AND grant_entry.export_name = $4 AND grant_entry.export_version = $5) AS "exists!""#,
        profile_name,
        requester.id(),
        export_id.provider(),
        export_id.name(),
        i64::from(export_id.version()),
    )
        .fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    if !granted {
        return Err(crate::i18n::status_args(
            tonic::Code::PermissionDenied,
            "server-template-b6fe882c48e3",
            &[
                ("v0", format!("{}", requester.id())),
                ("v1", format!("{}", export.description())),
                ("v2", format!("{}", export_id.provider())),
                ("v3", format!("{}", profile_name)),
            ],
        ));
    }
    Ok(())
}
