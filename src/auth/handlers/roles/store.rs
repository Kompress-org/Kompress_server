// src/auth/handlers/roles/store.rs
//
// The stored shape of a role and the helpers both halves of role
// administration need: loading one, naming one, and reporting a database
// failure the same way everywhere.

use crate::auth::rbac::RoleKind;
use common::proto::kompress::auth::{self as api, Role};
use sqlx::PgPool;
use tonic::Status;

const MAX_ROLE_NAME_LENGTH: usize = 50;

pub(super) struct StoredRole {
    pub(super) name: String,
    pub(super) kind: String,
    pub(super) built_in: bool,
    pub(super) parent: Option<String>,
}

impl TryFrom<StoredRole> for Role {
    type Error = Status;

    fn try_from(role: StoredRole) -> Result<Self, Status> {
        let kind =
            RoleKind::parse(&role.kind).map_err(|e| crate::error::internal(e.to_string()))?;
        Ok(Role {
            name: role.name,
            kind: api::RoleKind::from(kind) as i32,
            built_in: role.built_in,
            parent: role.parent.unwrap_or_default(),
        })
    }
}

pub(super) async fn load_role(pool: &PgPool, name: &str) -> Result<StoredRole, Status> {
    sqlx::query_as!(
        StoredRole,
        "SELECT name, kind, built_in, parent FROM roles WHERE name = $1",
        name,
    )
    .fetch_optional(pool)
    .await
    .map_err(database_error)?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-1786647a53e2",
            &[("v0", format!("{}", name))],
        )
    })
}

pub(crate) fn validate_role_name(name: &str) -> Result<&str, Status> {
    if name.is_empty() || name.len() > MAX_ROLE_NAME_LENGTH {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-9dfb3ca63e92",
            &[("v0", format!("{}", MAX_ROLE_NAME_LENGTH))],
        ));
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
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-1345c9db68f8",
        ));
    }

    Ok(name)
}

pub(super) fn database_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Role database operation failed: {error}"))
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
