// src/auth/handlers/roles/crud.rs
//
// Listing, creating and removing roles.

use crate::auth::audit::{self, AuthEvent, AuthEventRecord};
use crate::auth::rbac::{self, RoleKind};
use common::proto::komp_ac::auth::{
    AddRoleRequest, ListRolesRequest, ListRolesResponse, RemoveRoleRequest, Role,
};
use sqlx::PgPool;
use tonic::{Request, Response, Status};

use super::store::{StoredRole, database_error, load_role, validate_role_name};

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
    let actor_id = rbac::claims(&request)?.sub;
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
            if RoleKind::parse(&stored.kind).map_err(|e| crate::shared::error::internal(e.to_string()))?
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

    audit::succeeded(
        pool,
        AuthEvent::RoleCreated,
        AuthEventRecord::new()
            .actor(actor_id, actor.as_str())
            .subject_name(role.name.as_str())
            .detail(match parent.as_deref() {
                Some(parent) => format!("Data role created, inheriting from '{parent}'"),
                None => "Data role created with no parent".to_string(),
            }),
    )
    .await;

    rbac::reload(pool)
        .await
        .map_err(|e| crate::shared::error::internal(e.to_string()))?;

    Ok(Response::new(role.into()))
}

pub async fn remove_role(
    pool: &PgPool,
    request: Request<RemoveRoleRequest>,
) -> Result<Response<Role>, Status> {
    rbac::authorize_area(pool, &request, rbac::area::ROLE).await?;
    let actor = rbac::role_of(pool, &request).await?;
    let actor_id = rbac::claims(&request)?.sub;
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

    audit::succeeded(
        pool,
        AuthEvent::RoleRemoved,
        AuthEventRecord::new()
            .actor(actor_id, actor.as_str())
            .subject_name(role.name.as_str())
            .detail("Role and all of its grants removed"),
    )
    .await;

    rbac::reload(pool)
        .await
        .map_err(|e| crate::shared::error::internal(e.to_string()))?;

    Ok(Response::new(role.into()))
}
