// src/auth/handlers/users.rs
//
// User administration. Assigning a role is the other half of the ladder: it is
// checked against the same rank rule as editing a role, because otherwise an
// admin could simply promote a second account instead of promoting themselves.

use crate::auth::audit::{self, AuthEvent, AuthEventRecord};
use crate::auth::rbac;
use common::proto::komp_ac::auth::{
    AssignUserRoleRequest, ListUsersRequest, ListUsersResponse, UserSummary,
};
use sqlx::PgPool;
use tonic::{Request, Response, Status};

use super::roles::validate_role_name;

#[derive(sqlx::FromRow)]
struct StoredUser {
    id: uuid::Uuid,
    username: String,
    email: Option<String>,
    role: String,
}

impl From<StoredUser> for UserSummary {
    fn from(user: StoredUser) -> Self {
        UserSummary {
            id: user.id.to_string(),
            username: user.username,
            email: user.email.unwrap_or_default(),
            role: user.role,
        }
    }
}

pub async fn list_users(
    pool: &PgPool,
    request: Request<ListUsersRequest>,
) -> Result<Response<ListUsersResponse>, Status> {
    rbac::authorize_area(pool, &request, rbac::area::USER).await?;

    let users = sqlx::query_as::<_, StoredUser>(
        "SELECT id, username, email, role FROM users ORDER BY username",
    )
    .fetch_all(pool)
    .await
    .map_err(database_error)?
    .into_iter()
    .map(UserSummary::from)
    .collect();

    Ok(Response::new(ListUsersResponse { users }))
}

pub async fn assign_user_role(
    pool: &PgPool,
    request: Request<AssignUserRoleRequest>,
) -> Result<Response<UserSummary>, Status> {
    rbac::authorize_area(pool, &request, rbac::area::USER).await?;
    let actor = rbac::role_of(pool, &request).await?;
    let actor_id = rbac::claims(&request)?.sub;
    let payload = request.into_inner();
    let new_role = validate_role_name(&payload.role)?.to_string();

    let user = sqlx::query_as::<_, StoredUser>(
        "SELECT id, username, email, role FROM users WHERE username = $1",
    )
    .bind(&payload.username)
    .fetch_optional(pool)
    .await
    .map_err(database_error)?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-6985203b7626",
            &[("v0", format!("{}", payload.username))],
        )
    })?;

    // Both ends are checked: an admin may not hand out a role at or above their
    // own authority, and may not touch anyone who already holds one.
    if !rbac::outranks(&actor, &new_role) {
        return Err(crate::i18n::status_args(
            tonic::Code::PermissionDenied,
            "server-template-492b932a50ca",
            &[
                ("v0", format!("{}", actor)),
                ("v1", format!("{}", new_role)),
            ],
        ));
    }
    if !rbac::outranks(&actor, &user.role) {
        return Err(crate::i18n::status_args(
            tonic::Code::PermissionDenied,
            "server-template-0293e4568791",
            &[
                ("v0", format!("{}", actor)),
                ("v1", format!("{}", user.role)),
            ],
        ));
    }

    let updated = sqlx::query_as::<_, StoredUser>(
        r#"
        UPDATE users SET role = $2, token_epoch = token_epoch + 1 WHERE id = $1
        RETURNING id, username, email, role
        "#,
    )
    .bind(user.id)
    .bind(&new_role)
    .fetch_one(pool)
    .await
    .map_err(|error| {
        if error
            .as_database_error()
            .is_some_and(|error| error.constraint() == Some("users_role_fkey"))
        {
            crate::i18n::status_args(
                tonic::Code::NotFound,
                "server-template-1786647a53e2",
                &[("v0", format!("{}", new_role))],
            )
        } else {
            database_error(error)
        }
    })?;

    audit::succeeded(
        pool,
        AuthEvent::UserRoleAssigned,
        AuthEventRecord::new()
            .actor(actor_id, actor.as_str())
            .subject_user(updated.id, updated.username.as_str())
            .detail(format!("Role changed from '{}' to '{new_role}'", user.role)),
    )
    .await;

    Ok(Response::new(updated.into()))
}

fn database_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("User database operation failed: {error}"))
}
