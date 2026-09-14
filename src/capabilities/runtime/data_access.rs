use std::collections::HashSet;

use common::proto::komp_ac::table_definition::{
    ModuleDataAccessDecision, ModuleDataAccessRequest, ModuleDataAccessUpdate,
};
use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use super::{CapabilityRegistry, Module, registry};
use crate::capabilities::contracts::DataPermission;

pub(crate) struct AccessUpdate {
    requester: Module,
    permission: DataPermission,
    decision: ModuleDataAccessDecision,
}

pub(crate) fn parse_updates(
    updates: Vec<ModuleDataAccessUpdate>,
    selected: &CapabilityRegistry,
) -> Result<Vec<AccessUpdate>, Status> {
    let installed = registry();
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
            let permission = DataPermission::from_proto(update.permission)?;
            if !requester.requested_data().contains(&permission) {
                return Err(Status::invalid_argument(
                    "Module has not declared this data permission",
                ));
            }
            if !seen.insert((requester.id(), permission)) {
                return Err(Status::invalid_argument(
                    "Duplicate module data access decision",
                ));
            }
            let decision = ModuleDataAccessDecision::try_from(update.decision)
                .map_err(|_| Status::invalid_argument("Unknown module data access decision"))?;
            match decision {
                ModuleDataAccessDecision::Allow => {
                    selected.require_modules(&[requester.id(), permission.provider()])?
                }
                ModuleDataAccessDecision::Revoke => {}
                ModuleDataAccessDecision::Unspecified => {
                    return Err(Status::invalid_argument(
                        "Module data access decision is required",
                    ));
                }
            }
            Ok(AccessUpdate {
                requester,
                permission,
                decision,
            })
        })
        .collect()
}

pub(crate) async fn requests(
    connection: &mut PgConnection,
    schema_id: Option<i64>,
) -> Result<Vec<ModuleDataAccessRequest>, Status> {
    let grants = if let Some(schema_id) = schema_id {
        sqlx::query_as::<_, (String, i32)>(
            "SELECT requesting_module, permission FROM module_data_grants WHERE schema_id = $1",
        )
        .bind(schema_id)
        .fetch_all(&mut *connection)
        .await
        .map_err(crate::error::internal)?
    } else {
        Vec::new()
    };
    Ok(registry()
        .entries
        .iter()
        .flat_map(|module| {
            module
                .requested_data()
                .iter()
                .map(|permission| ModuleDataAccessRequest {
                    requesting_module: module.id().to_string(),
                    providing_module: permission.provider().to_string(),
                    permission: permission.to_proto(),
                    granted: grants.iter().any(|(requester, granted)| {
                        requester == module.id() && *granted == permission.to_proto()
                    }),
                })
                .collect::<Vec<_>>()
        })
        .collect())
}

pub(crate) async fn apply_updates(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    selected: &CapabilityRegistry,
    updates: &[AccessUpdate],
) -> Result<(), Status> {
    let retained = registry()
        .entries
        .iter()
        .flat_map(|module| {
            module
                .requested_data()
                .iter()
                .filter(|permission| {
                    selected.contains(module.id()) && selected.contains(permission.provider())
                })
                .map(|permission| (module.id().to_string(), permission.to_proto()))
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    let existing = sqlx::query_as::<_, (String, i32)>(
        "SELECT requesting_module, permission FROM module_data_grants WHERE schema_id = $1",
    )
    .bind(schema_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    for (requester, permission) in existing {
        if !retained.contains(&(requester.clone(), permission)) {
            sqlx::query("DELETE FROM module_data_grants WHERE schema_id = $1 AND requesting_module = $2 AND permission = $3")
                .bind(schema_id).bind(requester).bind(permission).execute(&mut **tx).await.map_err(crate::error::internal)?;
        }
    }
    for update in updates {
        match update.decision {
            ModuleDataAccessDecision::Allow => {
                sqlx::query("INSERT INTO module_data_grants (schema_id, requesting_module, permission) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING")
                    .bind(schema_id).bind(update.requester.id()).bind(update.permission.to_proto())
                    .execute(&mut **tx).await.map_err(crate::error::internal)?;
            }
            ModuleDataAccessDecision::Revoke => {
                sqlx::query("DELETE FROM module_data_grants WHERE schema_id = $1 AND requesting_module = $2 AND permission = $3")
                    .bind(schema_id).bind(update.requester.id()).bind(update.permission.to_proto())
                    .execute(&mut **tx).await.map_err(crate::error::internal)?;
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
    permission: DataPermission,
) -> Result<(), Status> {
    let selected = super::selection::for_profile_on(connection, profile_name).await?;
    selected.require_modules(&[requester.id(), permission.provider()])?;
    if !requester.requested_data().contains(&permission) {
        return Err(Status::permission_denied(
            "Module has not declared this data permission",
        ));
    }
    let granted: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM module_data_grants grant_entry JOIN schemas profile ON profile.id = grant_entry.schema_id
         WHERE profile.name = $1 AND grant_entry.requesting_module = $2 AND grant_entry.permission = $3)",
    ).bind(profile_name).bind(requester.id()).bind(permission.to_proto())
        .fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    if !granted {
        return Err(Status::permission_denied(format!(
            "Module '{}' requests permission to {} from '{}' in profile '{}'. Review the request in Profile settings → Modules.",
            requester.id(),
            permission.description(),
            permission.provider(),
            profile_name,
        )));
    }
    Ok(())
}
