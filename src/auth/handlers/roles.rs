// src/auth/handlers/roles.rs
//
// Role and grant administration. Two rules run through every call here:
//
//   * the caller must hold the struct:role area (admin and superadmin do), and
//   * the target role must rank strictly below the caller's own role.
//
// The second rule is what stops an admin from minting another admin, editing
// superadmin, or promoting anyone past themselves. Combined with roles created
// at runtime always being data roles, it also means an admin can never acquire
// data access: taking a data role would mean giving up being an admin.

use crate::auth::logic::rbac::{self, RoleKind};
use common::proto::komp_ac::auth::{
    AddRoleRequest, GrantPermissionRequest, GrantableObject, ListGrantableObjectsRequest,
    ListGrantableObjectsResponse, ListRolePermissionsRequest, ListRolesRequest, ListRolesResponse,
    Permission, RemoveRoleRequest, RevokePermissionRequest, Role, RolePermissions,
};
use sqlx::PgPool;
use std::collections::BTreeMap;
use tonic::{Request, Response, Status};

const MAX_ROLE_NAME_LENGTH: usize = 50;

#[derive(sqlx::FromRow)]
struct StoredRole {
    name: String,
    kind: String,
    built_in: bool,
    parent: Option<String>,
}

#[derive(sqlx::FromRow)]
struct GrantableObjectRow {
    profile_name: String,
    table_name: Option<String>,
}

impl From<StoredRole> for Role {
    fn from(role: StoredRole) -> Self {
        Role {
            name: role.name,
            kind: role.kind,
            built_in: role.built_in,
            parent: role.parent.unwrap_or_default(),
        }
    }
}

pub async fn list_roles(
    pool: &PgPool,
    request: Request<ListRolesRequest>,
) -> Result<Response<ListRolesResponse>, Status> {
    rbac::authorize_area(pool, &request, rbac::area::ROLE).await?;

    let roles = sqlx::query_as::<_, StoredRole>(
        "SELECT name, kind, built_in, parent FROM roles ORDER BY kind, built_in DESC, name",
    )
    .fetch_all(pool)
    .await
    .map_err(database_error)?
    .into_iter()
    .map(Role::from)
    .collect();

    Ok(Response::new(ListRolesResponse { roles }))
}

pub async fn add_role(
    pool: &PgPool,
    request: Request<AddRoleRequest>,
) -> Result<Response<Role>, Status> {
    rbac::authorize_area(pool, &request, rbac::area::ROLE).await?;
    let actor = rbac::role_of(pool, &request).await?;
    let payload = request.into_inner();
    let name = validate_role_name(&payload.name)?;

    // Every role created at runtime is a data role. Structural roles are fixed
    // in Rust precisely so the system-shaping plane cannot be extended through
    // the API.
    if rbac::is_structural(name) {
        return Err(Status::already_exists(format!(
            "Role '{name}' is a built-in structural role"
        )));
    }
    if !rbac::outranks(&actor, name) {
        return Err(Status::permission_denied(format!(
            "Role '{actor}' may not create a role at or above its own authority"
        )));
    }

    let parent = match payload.parent.trim() {
        "" => None,
        parent => {
            let parent = validate_role_name(parent)?.to_string();
            let stored = load_role(pool, &parent).await?;
            if RoleKind::parse(&stored.kind).map_err(|e| Status::internal(e.to_string()))?
                != RoleKind::Data
            {
                return Err(Status::invalid_argument(
                    "A data role may only inherit from another data role",
                ));
            }
            if !rbac::outranks(&actor, &parent) {
                return Err(Status::permission_denied(format!(
                    "Role '{actor}' may not hand out the permissions of '{parent}'"
                )));
            }
            Some(parent)
        }
    };

    let role = sqlx::query_as::<_, StoredRole>(
        r#"
        INSERT INTO roles (name, kind, built_in, parent)
        VALUES ($1, 'data', FALSE, $2)
        RETURNING name, kind, built_in, parent
        "#,
    )
    .bind(name)
    .bind(parent.as_deref())
    .fetch_one(pool)
    .await
    .map_err(|error| {
        if error
            .as_database_error()
            .is_some_and(|error| error.constraint() == Some("roles_pkey"))
        {
            Status::already_exists(format!("Role '{name}' already exists"))
        } else {
            database_error(error)
        }
    })?;

    rbac::reload(pool)
        .await
        .map_err(|e| Status::internal(e.to_string()))?;

    Ok(Response::new(role.into()))
}

pub async fn remove_role(
    pool: &PgPool,
    request: Request<RemoveRoleRequest>,
) -> Result<Response<Role>, Status> {
    rbac::authorize_area(pool, &request, rbac::area::ROLE).await?;
    let actor = rbac::role_of(pool, &request).await?;
    let payload = request.into_inner();
    let name = validate_role_name(&payload.name)?;

    let role = load_role(pool, name).await?;

    if role.built_in {
        return Err(Status::failed_precondition(format!(
            "Built-in role '{name}' cannot be removed"
        )));
    }
    if !rbac::outranks(&actor, name) {
        return Err(Status::permission_denied(format!(
            "Role '{actor}' may not remove role '{name}'"
        )));
    }

    // Grants cascade with the role; users and child roles deliberately do not,
    // so removing a role in use fails loudly instead of silently stripping
    // someone's access.
    sqlx::query("DELETE FROM roles WHERE name = $1")
        .bind(name)
        .execute(pool)
        .await
        .map_err(|error| match error.as_database_error().and_then(|e| e.constraint()) {
            Some("users_role_fkey") => Status::failed_precondition(format!(
                "Role '{name}' cannot be removed while it is assigned to users"
            )),
            Some("roles_parent_fkey") => Status::failed_precondition(format!(
                "Role '{name}' cannot be removed while other roles inherit from it"
            )),
            _ => database_error(error),
        })?;

    rbac::reload(pool)
        .await
        .map_err(|e| Status::internal(e.to_string()))?;

    Ok(Response::new(role.into()))
}

pub async fn grant_permission(
    pool: &PgPool,
    request: Request<GrantPermissionRequest>,
) -> Result<Response<RolePermissions>, Status> {
    rbac::authorize_area(pool, &request, rbac::area::ROLE).await?;
    let actor = rbac::role_of(pool, &request).await?;
    let payload = request.into_inner();
    let target = validate_role_name(&payload.role)?.to_string();

    validate_grant(pool, &actor, &target, &payload.object, &payload.action).await?;

    sqlx::query(
        r#"
        INSERT INTO role_permissions (role, object, action)
        VALUES ($1, $2, $3)
        ON CONFLICT (role, object, action) DO NOTHING
        "#,
    )
    .bind(&target)
    .bind(&payload.object)
    .bind(&payload.action)
    .execute(pool)
    .await
    .map_err(database_error)?;

    rbac::reload(pool)
        .await
        .map_err(|e| Status::internal(e.to_string()))?;

    role_permissions(pool, &target).await.map(Response::new)
}

pub async fn revoke_permission(
    pool: &PgPool,
    request: Request<RevokePermissionRequest>,
) -> Result<Response<RolePermissions>, Status> {
    rbac::authorize_area(pool, &request, rbac::area::ROLE).await?;
    let actor = rbac::role_of(pool, &request).await?;
    let payload = request.into_inner();
    let target = validate_role_name(&payload.role)?.to_string();

    if !rbac::outranks(&actor, &target) {
        return Err(Status::permission_denied(format!(
            "Role '{actor}' may not edit the permissions of '{target}'"
        )));
    }

    let removed = sqlx::query(
        "DELETE FROM role_permissions WHERE role = $1 AND object = $2 AND action = $3",
    )
    .bind(&target)
    .bind(&payload.object)
    .bind(&payload.action)
    .execute(pool)
    .await
    .map_err(database_error)?
    .rows_affected();

    if removed == 0 {
        return Err(Status::not_found(format!(
            "Role '{}' holds no '{}' grant on '{}'",
            target, payload.action, payload.object
        )));
    }

    rbac::reload(pool)
        .await
        .map_err(|e| Status::internal(e.to_string()))?;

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
        return Err(Status::permission_denied(format!(
            "Role '{actor}' may not edit the permissions of '{target}'"
        )));
    }

    let target_kind =
        RoleKind::parse(&target_role.kind).map_err(|e| Status::internal(e.to_string()))?;
    let allowed_actions = match target_kind {
        RoleKind::Structural => vec![rbac::action::READ.to_string()],
        RoleKind::Data => rbac::DATA_ACTIONS
            .iter()
            .map(|action| (*action).to_string())
            .collect(),
    };

    // ECB conversion data is imported by the server, so read is the only thing
    // that can be granted on it regardless of the target role's kind.
    let ecb_actions: Vec<String> = rbac::ECB_ACTIONS
        .iter()
        .map(|action| (*action).to_string())
        .collect();

    let rows = sqlx::query_as::<_, GrantableObjectRow>(
        r#"
        SELECT schema.name AS profile_name, definition.table_name AS table_name
        FROM schemas schema
        LEFT JOIN table_definitions definition
          ON definition.schema_id = schema.id
         AND definition.deleted = FALSE
         AND definition.root_table_definition_id IS NULL
        ORDER BY schema.name, definition.table_name
        "#,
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
            profile: String::new(),
            table: String::new(),
            kind: "global_data".to_string(),
            allowed_actions: allowed_actions.clone(),
        },
        GrantableObject {
            object: rbac::ALL_JOURNALS.to_string(),
            profile: String::new(),
            table: String::new(),
            kind: "global_journal".to_string(),
            allowed_actions: allowed_actions.clone(),
        },
        GrantableObject {
            object: rbac::ALL_ECB.to_string(),
            profile: String::new(),
            table: String::new(),
            kind: "global_ecb".to_string(),
            allowed_actions: ecb_actions.clone(),
        },
    ];

    for (profile, tables) in profiles {
        objects.push(GrantableObject {
            object: rbac::profile_object(&profile),
            profile: profile.clone(),
            table: String::new(),
            kind: "profile".to_string(),
            allowed_actions: allowed_actions.clone(),
        });
        objects.push(GrantableObject {
            object: rbac::journal_object(&profile),
            profile: profile.clone(),
            table: String::new(),
            kind: "journal".to_string(),
            allowed_actions: allowed_actions.clone(),
        });
        objects.push(GrantableObject {
            object: rbac::ecb_object(&profile),
            profile: profile.clone(),
            table: String::new(),
            kind: "ecb".to_string(),
            allowed_actions: ecb_actions.clone(),
        });
        for table in tables {
            objects.push(GrantableObject {
                object: rbac::table_object(&profile, &table),
                profile: profile.clone(),
                table,
                kind: "table".to_string(),
                allowed_actions: allowed_actions.clone(),
            });
        }
    }

    Ok(Response::new(ListGrantableObjectsResponse { objects }))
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
    let kind = RoleKind::parse(&stored.kind).map_err(|e| Status::internal(e.to_string()))?;

    rbac::validate_grant_rules(actor, target, kind, object, action)?;
    verify_object_exists(pool, object).await
}

/// Rejects grants that point at a profile or table that is not there, so a
/// typo fails at grant time rather than silently granting nothing.
async fn verify_object_exists(pool: &PgPool, object: &str) -> Result<(), Status> {
    let Some(profile) = rbac::object_profile(object) else {
        return Ok(());
    };

    let profile_exists = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT 1 FROM schemas WHERE name = $1)",
    )
    .bind(profile)
    .fetch_one(pool)
    .await
    .map_err(database_error)?;

    if !profile_exists {
        return Err(Status::not_found(format!("Profile '{profile}' not found")));
    }

    let Some(table) = rbac::object_table(object) else {
        return Ok(());
    };

    // Only family roots are grantable. A child table is covered by its root's
    // grant, so naming one directly is a mistake worth reporting.
    let root_exists = sqlx::query_scalar::<_, bool>(
        r#"
        SELECT EXISTS(
            SELECT 1
            FROM table_definitions definition
            JOIN schemas schema ON schema.id = definition.schema_id
            WHERE schema.name = $1
              AND definition.table_name = $2
              AND definition.deleted = FALSE
              AND definition.root_table_definition_id IS NULL
        )
        "#,
    )
    .bind(profile)
    .bind(table)
    .fetch_one(pool)
    .await
    .map_err(database_error)?;

    if !root_exists {
        return Err(Status::not_found(format!(
            "'{table}' is not a grantable table in profile '{profile}'; it either does not \
             exist or belongs to another table's family, in which case grant the family root"
        )));
    }

    Ok(())
}

async fn role_permissions(pool: &PgPool, role: &str) -> Result<RolePermissions, Status> {
    let direct = sqlx::query_as::<_, (String, String)>(
        "SELECT object, action FROM role_permissions WHERE role = $1 ORDER BY object, action",
    )
    .bind(role)
    .fetch_all(pool)
    .await
    .map_err(database_error)?
    .into_iter()
    .map(|(object, action)| Permission { object, action })
    .collect();

    let effective = rbac::effective_permissions(role)
        .map_err(|e| Status::internal(e.to_string()))?
        .into_iter()
        .map(|(object, action)| Permission { object, action })
        .collect();

    Ok(RolePermissions {
        role: role.to_string(),
        permissions: direct,
        effective_permissions: effective,
    })
}

async fn load_role(pool: &PgPool, name: &str) -> Result<StoredRole, Status> {
    sqlx::query_as::<_, StoredRole>(
        "SELECT name, kind, built_in, parent FROM roles WHERE name = $1",
    )
    .bind(name)
    .fetch_optional(pool)
    .await
    .map_err(database_error)?
    .ok_or_else(|| Status::not_found(format!("Role '{name}' does not exist")))
}

pub(crate) fn validate_role_name(name: &str) -> Result<&str, Status> {
    if name.is_empty() || name.len() > MAX_ROLE_NAME_LENGTH {
        return Err(Status::invalid_argument(format!(
            "Role name must contain between 1 and {MAX_ROLE_NAME_LENGTH} characters"
        )));
    }

    let mut characters = name.chars();
    if !characters
        .next()
        .is_some_and(|character| character.is_ascii_lowercase())
        || !characters.all(|character| {
            character.is_ascii_lowercase()
                || character.is_ascii_digit()
                || character == '_'
                || character == '-'
        })
    {
        return Err(Status::invalid_argument(
            "Role name must start with a lowercase letter and contain only lowercase letters, digits, underscores, or hyphens",
        ));
    }

    Ok(name)
}

fn database_error(error: sqlx::Error) -> Status {
    Status::internal(format!("Role database operation failed: {error}"))
}

#[cfg(test)]
mod tests {
    use super::validate_role_name;

    #[test]
    fn accepts_valid_custom_role_names() {
        for name in ["auditor", "warehouse_manager", "level-2"] {
            assert_eq!(validate_role_name(name).unwrap(), name);
        }
    }

    #[test]
    fn rejects_invalid_custom_role_names() {
        for name in ["", "Admin", "2nd_level", "space separated", "role!"] {
            assert!(validate_role_name(name).is_err(), "{name}");
        }
    }
}
