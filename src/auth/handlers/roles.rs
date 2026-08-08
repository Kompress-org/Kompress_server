use crate::auth::logic::{jwt, rbac};
use common::proto::komp_ac::auth::{
    AddRoleRequest, ListRolesRequest, ListRolesResponse, RemoveRoleRequest, Role,
};
use sqlx::PgPool;
use tonic::{Request, Response, Status};

const MAX_ROLE_NAME_LENGTH: usize = 50;
const BUILT_IN_ROLES: [&str; 5] = [
    "superadmin",
    "admin",
    "moderator",
    "accountant",
    "viewer",
];

#[derive(sqlx::FromRow)]
struct StoredRole {
    name: String,
    built_in: bool,
}

pub async fn list_roles(
    pool: &PgPool,
    request: Request<ListRolesRequest>,
) -> Result<Response<ListRolesResponse>, Status> {
    authorize_role_management(&request)?;

    let roles = sqlx::query_as::<_, StoredRole>(
        "SELECT name, built_in FROM roles ORDER BY built_in DESC, name",
    )
    .fetch_all(pool)
    .await
    .map_err(database_error)?
    .into_iter()
    .map(|role| Role {
        name: role.name,
        built_in: role.built_in,
    })
    .collect();

    Ok(Response::new(ListRolesResponse { roles }))
}

pub async fn add_role(
    pool: &PgPool,
    request: Request<AddRoleRequest>,
) -> Result<Response<Role>, Status> {
    authorize_role_management(&request)?;
    let name = validate_role_name(&request.get_ref().name)?;

    let role = sqlx::query_as::<_, StoredRole>(
        r#"
        INSERT INTO roles (name, built_in)
        VALUES ($1, FALSE)
        RETURNING name, built_in
        "#,
    )
    .bind(name)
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

    Ok(Response::new(Role {
        name: role.name,
        built_in: role.built_in,
    }))
}

pub async fn remove_role(
    pool: &PgPool,
    request: Request<RemoveRoleRequest>,
) -> Result<Response<Role>, Status> {
    authorize_role_management(&request)?;
    let name = validate_role_name(&request.get_ref().name)?;

    let role = sqlx::query_as::<_, StoredRole>(
        "SELECT name, built_in FROM roles WHERE name = $1",
    )
    .bind(name)
    .fetch_optional(pool)
    .await
    .map_err(database_error)?
    .ok_or_else(|| Status::not_found(format!("Role '{name}' does not exist")))?;

    if BUILT_IN_ROLES.contains(&name) {
        return Err(Status::failed_precondition(format!(
            "Built-in role '{name}' cannot be removed"
        )));
    }

    sqlx::query("DELETE FROM roles WHERE name = $1")
        .bind(name)
        .execute(pool)
        .await
        .map_err(|error| {
            if error
                .as_database_error()
                .is_some_and(|error| error.constraint() == Some("users_role_fkey"))
            {
                Status::failed_precondition(format!(
                    "Role '{name}' cannot be removed while it is assigned to users"
                ))
            } else {
                database_error(error)
            }
        })?;

    Ok(Response::new(Role {
        name: role.name,
        built_in: role.built_in,
    }))
}

fn authorize_role_management<T>(request: &Request<T>) -> Result<(), Status> {
    let token = request
        .metadata()
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .ok_or_else(|| Status::unauthenticated("Missing authorization header"))?;
    let claims = jwt::validate_token(token)
        .map_err(|error| Status::unauthenticated(error.to_string()))?;

    if rbac::enforce(
        &claims.role,
        rbac::resource::AUTHORIZATION,
        rbac::action::MANAGE,
    )
    .map_err(|error| Status::internal(error.to_string()))?
    {
        Ok(())
    } else {
        Err(Status::permission_denied(
            "The current role may not manage roles",
        ))
    }
}

fn validate_role_name(name: &str) -> Result<&str, Status> {
    if name.is_empty() || name.len() > MAX_ROLE_NAME_LENGTH {
        return Err(Status::invalid_argument(format!(
            "Role name must contain between 1 and {MAX_ROLE_NAME_LENGTH} characters"
        )));
    }

    let mut characters = name.chars();
    if !characters.next().is_some_and(|character| character.is_ascii_lowercase())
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
