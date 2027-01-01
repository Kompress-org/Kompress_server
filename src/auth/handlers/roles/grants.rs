// src/auth/handlers/roles/grants.rs
//
// Granting, revoking and listing permissions on a role.

use crate::auth::audit::{self, AuthEvent, AuthEventRecord};
use crate::auth::rbac::{self, RoleKind};
use crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME;
use common::proto::kompress::auth::{
    GrantPermissionRequest, GrantableObject, GrantableObjectKind, ListGrantableObjectsRequest,
    ListGrantableObjectsResponse, ListRolePermissionsRequest, Permission, PermissionAction,
    RevokePermissionRequest, RolePermissions,
};
use sqlx::PgPool;
use std::collections::BTreeMap;
use tonic::{Request, Response, Status};

use super::store::{database_error, load_role, validate_role_name};

struct GrantableObjectRow {
    profile_name: String,
    table_name: Option<String>,
}

pub async fn grant_permission(
    pool: &PgPool,
    request: Request<GrantPermissionRequest>,
) -> Result<Response<RolePermissions>, Status> {
    rbac::authorize_area(pool, &request, rbac::area::ROLE).await?;
    let actor = rbac::role_of(pool, &request).await?;
    let actor_id = rbac::claims(&request)?.sub;
    let payload = request.into_inner();
    let target = validate_role_name(&payload.role)?.to_string();
    let action = requested_action(payload.action)?;

    validate_grant(pool, &actor, &target, &payload.object, action).await?;

    // The permission mutation and session revocation are one PostgreSQL
    // statement, so users can never retain a session after a committed change.
    // Descendant roles are included because they inherit the target's grants.
    let inserted = sqlx::query_scalar!(
        r#"WITH RECURSIVE inserted AS (
               INSERT INTO role_permissions (role, object, action)
               VALUES ($1, $2, $3)
               ON CONFLICT (role, object, action) DO NOTHING
               RETURNING role
           ), affected_roles(name) AS (
               SELECT $1 WHERE EXISTS (SELECT 1 FROM inserted)
               UNION ALL
               SELECT child.name
               FROM roles child
               JOIN affected_roles parent ON child.parent = parent.name
           ), revoked_sessions AS (
               UPDATE users
               SET token_epoch = token_epoch + 1
               WHERE role IN (SELECT name FROM affected_roles)
               RETURNING id
           )
           SELECT EXISTS (SELECT 1 FROM inserted) AS "inserted!""#,
        &target,
        &payload.object,
        action,
    )
    .fetch_one(pool)
    .await
    .map_err(database_error)?;

    if inserted {
        audit::succeeded(
            pool,
            AuthEvent::PermissionGranted,
            AuthEventRecord::new()
                .actor(actor_id, actor.as_str())
                .subject_name(target.as_str())
                .detail(format!(
                    "Granted '{}' on '{}'",
                    action, payload.object
                )),
        )
        .await;
    }

    rbac::reload(pool)
        .await
        .map_err(|e| crate::error::internal(e.to_string()))?;

    role_permissions(pool, &target).await.map(Response::new)
}

pub async fn revoke_permission(
    pool: &PgPool,
    request: Request<RevokePermissionRequest>,
) -> Result<Response<RolePermissions>, Status> {
    rbac::authorize_area(pool, &request, rbac::area::ROLE).await?;
    let actor = rbac::role_of(pool, &request).await?;
    let actor_id = rbac::claims(&request)?.sub;
    let payload = request.into_inner();
    let target = validate_role_name(&payload.role)?.to_string();
    let action = requested_action(payload.action)?;

    if !rbac::outranks(&actor, &target) {
        return Err(crate::i18n::status_args(
            tonic::Code::PermissionDenied,
            "server-template-8afd32158894",
            &[("v0", format!("{}", actor)), ("v1", format!("{}", target))],
        ));
    }

    // Keep revocation atomic with removal for the same reason as granting.
    let removed = sqlx::query_scalar!(
        r#"WITH RECURSIVE removed AS (
               DELETE FROM role_permissions
               WHERE role = $1 AND object = $2 AND action = $3
               RETURNING role
           ), affected_roles(name) AS (
               SELECT $1 WHERE EXISTS (SELECT 1 FROM removed)
               UNION ALL
               SELECT child.name
               FROM roles child
               JOIN affected_roles parent ON child.parent = parent.name
           ), revoked_sessions AS (
               UPDATE users
               SET token_epoch = token_epoch + 1
               WHERE role IN (SELECT name FROM affected_roles)
               RETURNING id
           )
           SELECT EXISTS (SELECT 1 FROM removed) AS "removed!""#,
        &target,
        &payload.object,
        action,
    )
    .fetch_one(pool)
    .await
    .map_err(database_error)?;

    if !removed {
        return Err(crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-d44e3f4d322b",
            &[
                ("v0", format!("{}", target)),
                ("v1", format!("{}", action)),
                ("v2", format!("{}", payload.object)),
            ],
        ));
    }

    audit::succeeded(
        pool,
        AuthEvent::PermissionRevoked,
        AuthEventRecord::new()
            .actor(actor_id, actor.as_str())
            .subject_name(target.as_str())
            .detail(format!(
                "Revoked '{}' on '{}'",
                action, payload.object
            )),
    )
    .await;

    rbac::reload(pool)
        .await
        .map_err(|e| crate::error::internal(e.to_string()))?;

    role_permissions(pool, &target).await.map(Response::new)
}

pub async fn list_role_permissions(
    pool: &PgPool,
    request: Request<ListRolePermissionsRequest>,
) -> Result<Response<RolePermissions>, Status> {
    rbac::authorize_area(pool, &request, rbac::area::ROLE).await?;
    let payload = request.into_inner();
    let role = validate_role_name(&payload.role)?.to_string();
    load_role(pool, &role).await?;

    role_permissions(pool, &role).await.map(Response::new)
}

pub async fn list_grantable_objects(
    pool: &PgPool,
    request: Request<ListGrantableObjectsRequest>,
) -> Result<Response<ListGrantableObjectsResponse>, Status> {
    rbac::authorize_area(pool, &request, rbac::area::ROLE).await?;
    let actor = rbac::role_of(pool, &request).await?;
    let target = validate_role_name(&request.get_ref().target_role)?.to_string();
    let target_role = load_role(pool, &target).await?;

    if !rbac::outranks(&actor, &target) {
        return Err(crate::i18n::status_args(
            tonic::Code::PermissionDenied,
            "server-template-8afd32158894",
            &[("v0", format!("{}", actor)), ("v1", format!("{}", target))],
        ));
    }

    let target_kind =
        RoleKind::parse(&target_role.kind).map_err(|e| crate::error::internal(e.to_string()))?;
    let allowed_actions = match target_kind {
        RoleKind::Structural => contract_actions(&rbac::STRUCTURAL_ACTIONS)?,
        RoleKind::Data => [contract_actions(&rbac::DATA_ACTIONS)?, contract_actions(&rbac::DENY_ACTIONS)?].concat(),
    };

    // Exchange-rate conversion data is imported by the server, so read is the only thing
    // that can be granted on it regardless of the target role's kind.
    let exchange_rate_actions = contract_actions(&rbac::EXCHANGE_RATE_ACTIONS)?;

    let rows = sqlx::query_as!(
        GrantableObjectRow,
        r#"
        SELECT schema.name AS "profile_name!", definition.table_name AS "table_name?"
        FROM schemas schema
        LEFT JOIN table_definitions definition
          ON definition.schema_id = schema.id
         AND definition.deleted = FALSE
         AND definition.root_table_definition_id IS NULL
        WHERE schema.name <> $1
        ORDER BY schema.name, definition.table_name
        "#,
        GLOBAL_SCHEMA_NAME,
    )
    .fetch_all(pool)
    .await
    .map_err(database_error)?;

    let global_tables = sqlx::query_scalar!(
        r#"
        SELECT definition.table_name
        FROM table_definitions definition
        JOIN schemas schema ON schema.id = definition.schema_id
        WHERE definition.deleted = FALSE AND schema.name = $1
          AND definition.root_table_definition_id IS NULL
        ORDER BY definition.table_name
        "#,
        GLOBAL_SCHEMA_NAME,
    )
    .fetch_all(pool)
    .await
    .map_err(database_error)?;

    let mut profiles: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for row in rows {
        if let Some(table) = row.table_name {
            profiles.entry(row.profile_name).or_default().push(table);
        } else {
            profiles.entry(row.profile_name).or_default();
        }
    }

    let mut objects = vec![
        GrantableObject {
            object: rbac::ALL_DATA.to_string(),
            profile_name: String::new(),
            table_name: String::new(),
            kind: GrantableObjectKind::AllData as i32,
            allowed_actions: allowed_actions.clone(),
        },
        GrantableObject {
            object: rbac::ALL_JOURNALS.to_string(),
            profile_name: String::new(),
            table_name: String::new(),
            kind: GrantableObjectKind::AllJournals as i32,
            allowed_actions: allowed_actions.clone(),
        },
        GrantableObject {
            object: rbac::ALL_EXCHANGE_RATES.to_string(),
            profile_name: String::new(),
            table_name: String::new(),
            kind: GrantableObjectKind::AllExchangeRates as i32,
            allowed_actions: exchange_rate_actions.clone(),
        },
        GrantableObject {
            object: rbac::INTERNAL_ERROR_DETAILS.to_string(),
            profile_name: String::new(),
            table_name: String::new(),
            kind: GrantableObjectKind::Diagnostics as i32,
            allowed_actions: if target_kind == RoleKind::Data {
                vec![PermissionAction::DenyRead as i32]
            } else {
                Vec::new()
            },
        },
    ];

    objects.push(GrantableObject {
        object: rbac::profile_object(GLOBAL_SCHEMA_NAME),
        profile_name: GLOBAL_SCHEMA_NAME.to_string(),
        table_name: String::new(),
        kind: GrantableObjectKind::Profile as i32,
        allowed_actions: allowed_actions.clone(),
    });
    for table in global_tables {
        objects.push(GrantableObject {
            object: rbac::table_object(GLOBAL_SCHEMA_NAME, &table),
            profile_name: GLOBAL_SCHEMA_NAME.to_string(),
            table_name: table,
            kind: GrantableObjectKind::Table as i32,
            allowed_actions: allowed_actions.clone(),
        });
    }

    for (profile, tables) in profiles {
        if target_kind == RoleKind::Data {
            objects.push(GrantableObject {
                object: rbac::templates_object(&profile),
                profile_name: profile.clone(),
                table_name: String::new(),
                kind: GrantableObjectKind::Templates as i32,
                allowed_actions: vec![PermissionAction::CreateDelete as i32],
            });
        }
        objects.push(GrantableObject {
            object: rbac::profile_object(&profile),
            profile_name: profile.clone(),
            table_name: String::new(),
            kind: GrantableObjectKind::Profile as i32,
            allowed_actions: allowed_actions.clone(),
        });
        objects.push(GrantableObject {
            object: rbac::journal_object(&profile),
            profile_name: profile.clone(),
            table_name: String::new(),
            kind: GrantableObjectKind::Journal as i32,
            allowed_actions: allowed_actions.clone(),
        });
        objects.push(GrantableObject {
            object: rbac::exchange_rate_object(&profile),
            profile_name: profile.clone(),
            table_name: String::new(),
            kind: GrantableObjectKind::ExchangeRates as i32,
            allowed_actions: exchange_rate_actions.clone(),
        });
        for table in tables {
            objects.push(GrantableObject {
                object: rbac::table_object(&profile, &table),
                profile_name: profile.clone(),
                table_name: table,
                kind: GrantableObjectKind::Table as i32,
                allowed_actions: allowed_actions.clone(),
            });
        }
    }

    Ok(Response::new(ListGrantableObjectsResponse { objects }))
}

/// The word the policy store keeps for an action of the contract.
fn requested_action(action: i32) -> Result<&'static str, Status> {
    common::permission::action_name(action).ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-e8512c5c8d73",
            &[("v0", format!("{:?}", rbac::DATA_ACTIONS))],
        )
    })
}

fn contract_actions(names: &[&str]) -> Result<Vec<i32>, Status> {
    names.iter().map(|name| contract_action(name)).collect()
}

fn contract_action(name: &str) -> Result<i32, Status> {
    common::permission::parse_action(name)
        .map(i32::from)
        .ok_or_else(|| crate::error::internal(format!("Unknown stored permission action '{name}'")))
}

/// What the policy store holds, as the contract carries it.
pub(in crate::auth::handlers) fn permissions(
    stored: impl IntoIterator<Item = (String, String)>,
) -> Result<Vec<Permission>, Status> {
    stored
        .into_iter()
        .map(|(object, action)| Ok(Permission { object, action: contract_action(&action)? }))
        .collect()
}

/// Validates a proposed grant against every rule that keeps the two planes
/// apart, then checks that the object names something that actually exists.
async fn validate_grant(
    pool: &PgPool,
    actor: &str,
    target: &str,
    object: &str,
    action: &str,
) -> Result<(), Status> {
    let stored = load_role(pool, target).await?;
    let kind = RoleKind::parse(&stored.kind).map_err(|e| crate::error::internal(e.to_string()))?;

    rbac::validate_grant_rules(actor, target, kind, object, action)?;
    verify_object_exists(pool, object).await
}

/// Rejects grants that point at a profile or table that is not there, so a
/// typo fails at grant time rather than silently granting nothing.
async fn verify_object_exists(pool: &PgPool, object: &str) -> Result<(), Status> {
    let Some(profile) = rbac::object_profile(object) else {
        return Ok(());
    };

    let profile_exists = crate::catalog::repo::profiles::exists_by_name(pool, profile)
        .await
        .map_err(database_error)?;

    if !profile_exists {
        return Err(crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-e927b7623722",
            &[("v0", format!("{}", profile))],
        ));
    }

    let Some(table) = rbac::object_table(object) else {
        return Ok(());
    };

    // Only family roots are grantable. A child table is covered by its root's
    // grant, so naming one directly is a mistake worth reporting.
    let root_exists = sqlx::query_scalar!(
        r#"
        SELECT EXISTS(
            SELECT 1
            FROM table_definitions definition
            JOIN schemas schema ON schema.id = definition.schema_id
            WHERE definition.deleted = FALSE AND schema.name = $1
              AND definition.canonical_table_name = $2
              AND definition.root_table_definition_id IS NULL
        ) AS "exists!"
        "#,
        profile,
        common::alias::canonical_table_name(table),
    )
    .fetch_one(pool)
    .await
    .map_err(database_error)?;

    if !root_exists {
        return Err(crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-final-4a27ae17bf93",
            &[("v0", format!("{}", table)), ("v1", format!("{}", profile))],
        ));
    }

    Ok(())
}

async fn role_permissions(pool: &PgPool, role: &str) -> Result<RolePermissions, Status> {
    let direct = permissions(sqlx::query!(
        "SELECT object, action FROM role_permissions WHERE role = $1 ORDER BY object, action",
        role,
    )
    .fetch_all(pool)
    .await
    .map_err(database_error)?
    .into_iter()
    .map(|row| (row.object, row.action)))?;

    let effective = permissions(
        rbac::effective_permissions(role).map_err(|e| crate::error::internal(e.to_string()))?,
    )?;

    Ok(RolePermissions {
        role: role.to_string(),
        permissions: direct,
        effective_permissions: effective,
    })
}
