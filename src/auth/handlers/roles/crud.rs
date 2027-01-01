// src/auth/handlers/roles/crud.rs
//
// Listing, creating and removing roles.

use crate::auth::audit::{self, AuthEvent, AuthEventRecord};
use crate::auth::rbac::{self, RoleKind};
use common::proto::kompress::auth::{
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

    let roles = sqlx::query_as!(
        StoredRole,
        "SELECT name, kind, built_in, parent FROM roles ORDER BY kind, built_in DESC, name",
    )
    .fetch_all(pool)
    .await
    .map_err(database_error)?
    .into_iter()
    .map(Role::try_from)
    .collect::<Result<_, _>>()?;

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
        return Err(crate::i18n::status_args(
            tonic::Code::AlreadyExists,
            "server-template-e120b4f9a225",
            &[("v0", format!("{}", name))],
        ));
    }
    if !rbac::outranks(&actor, name) {
        return Err(crate::i18n::status_args(
            tonic::Code::PermissionDenied,
            "server-template-54e0a6d0b271",
            &[("v0", format!("{}", actor))],
        ));
    }

    let parent = match payload.parent.trim() {
        "" => None,
        parent => {
            let parent = validate_role_name(parent)?.to_string();
            let stored = load_role(pool, &parent).await?;
            if RoleKind::parse(&stored.kind).map_err(|e| crate::error::internal(e.to_string()))?
                != RoleKind::Data
            {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-cd0a5ddcdfe7",
                ));
            }
            if !rbac::outranks(&actor, &parent) {
                return Err(crate::i18n::status_args(
                    tonic::Code::PermissionDenied,
                    "server-template-6760bdb6ac6c",
                    &[("v0", format!("{}", actor)), ("v1", format!("{}", parent))],
                ));
            }
            // A role's parent never changes after creation, so a chain's depth
            // is fixed and this walk cannot race another request.
            let mut steps = 1;
            let mut ancestor = stored.parent;
            while let Some(next) = ancestor {
                steps += 1;
                if steps > rbac::roles::MAX_INHERITANCE_STEPS {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-role-inheritance-too-deep",
                        &[("v0", rbac::roles::MAX_INHERITANCE_STEPS.to_string())],
                    ));
                }
                ancestor = load_role(pool, &next).await?.parent;
            }
            Some(parent)
        }
    };

    let role = sqlx::query_as!(
        StoredRole,
        r#"
        INSERT INTO roles (name, kind, built_in, parent)
        VALUES ($1, 'data', FALSE, $2)
        RETURNING name, kind, built_in, parent
        "#,
        name,
        parent.as_deref(),
    )
    .fetch_one(pool)
    .await
    .map_err(|error| {
        if error
            .as_database_error()
            .is_some_and(|error| error.constraint() == Some("roles_pkey"))
        {
            crate::i18n::status_args(
                tonic::Code::AlreadyExists,
                "server-template-5cba59b72773",
                &[("v0", format!("{}", name))],
            )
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
        .map_err(|e| crate::error::internal(e.to_string()))?;

    Ok(Response::new(role.try_into()?))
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
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-139c511db0ad",
            &[("v0", format!("{}", name))],
        ));
    }
    if !rbac::outranks(&actor, name) {
        return Err(crate::i18n::status_args(
            tonic::Code::PermissionDenied,
            "server-template-6c97b1811734",
            &[("v0", format!("{}", actor)), ("v1", format!("{}", name))],
        ));
    }

    // Grants cascade with the role; users and child roles deliberately do not,
    // so removing a role in use fails loudly instead of silently stripping
    // someone's access.
    sqlx::query!("DELETE FROM roles WHERE name = $1", name)
        .execute(pool)
        .await
        .map_err(
            |error| match error.as_database_error().and_then(|e| e.constraint()) {
                Some("users_role_fkey") => crate::i18n::status_args(
                    tonic::Code::FailedPrecondition,
                    "server-template-24722436db74",
                    &[("v0", format!("{}", name))],
                ),
                Some("roles_parent_fkey") => crate::i18n::status_args(
                    tonic::Code::FailedPrecondition,
                    "server-template-fdb75de41d20",
                    &[("v0", format!("{}", name))],
                ),
                _ => database_error(error),
            },
        )?;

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
        .map_err(|e| crate::error::internal(e.to_string()))?;

    Ok(Response::new(role.try_into()?))
}
