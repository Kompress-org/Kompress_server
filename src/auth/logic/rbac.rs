// src/auth/logic/rbac.rs
//
// Casbin-backed RBAC. Not yet enforced by any service — call
// `rbac::authorize(&request, resource::TABLES_DATA, action::WRITE)` from a
// handler (after AuthInterceptor has run) when you are ready to switch a
// service over. `init_rbac()` is already called at server startup.
//
// Role hierarchy (each role inherits everything below it):
//   superadmin > admin > moderator > accountant > viewer

use casbin::{CoreApi, DefaultModel, Enforcer, MemoryAdapter, MgmtApi};
use std::str::FromStr;
use std::sync::OnceLock;
use tonic::Status;

use crate::auth::logic::jwt::Claims;
use crate::auth::models::AuthError;

static ENFORCER: OnceLock<Enforcer> = OnceLock::new();

/// The RBAC model: subjects are roles, objects are resources, actions are verbs.
/// `keyMatch` lets a policy use `*` as a wildcard for object or action.
const MODEL: &str = r#"
[request_definition]
r = sub, obj, act

[policy_definition]
p = sub, obj, act

[role_definition]
g = _, _

[policy_effect]
e = some(where (p.eft == allow))

[matchers]
m = g(r.sub, p.sub) && keyMatch(r.obj, p.obj) && keyMatch(r.act, p.act)
"#;

/// Resource names, one per gRPC service.
pub mod resource {
    pub const TABLES_DATA: &str = "tables_data";
    pub const TABLE_DEFINITION: &str = "table_definition";
    pub const TABLE_SCRIPT: &str = "table_script";
    pub const TABLE_STRUCTURE: &str = "table_structure";
    pub const TABLE_VALIDATION: &str = "table_validation";
    pub const BACKUP: &str = "backup";
    pub const SEARCH: &str = "search";
    pub const ANALYTICS: &str = "analytics";
}

/// Actions a role can perform on a resource.
pub mod action {
    pub const READ: &str = "read";
    pub const WRITE: &str = "write";
    /// Bulk/batch operations (e.g. bulk import into tables_data).
    pub const BULK: &str = "bulk";
    /// Administrative operations (e.g. triggering backups).
    pub const MANAGE: &str = "manage";
}

pub const KNOWN_RESOURCES: [&str; 8] = [
    resource::TABLES_DATA,
    resource::TABLE_DEFINITION,
    resource::TABLE_SCRIPT,
    resource::TABLE_STRUCTURE,
    resource::TABLE_VALIDATION,
    resource::BACKUP,
    resource::SEARCH,
    resource::ANALYTICS,
];

pub const KNOWN_ACTIONS: [&str; 4] = [action::READ, action::WRITE, action::BULK, action::MANAGE];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Superadmin,
    Admin,
    Moderator,
    Accountant,
    Viewer,
}

impl Role {
    pub const ALL: [Role; 5] = [
        Role::Superadmin,
        Role::Admin,
        Role::Moderator,
        Role::Accountant,
        Role::Viewer,
    ];

    /// The string stored in `users.role` and carried in JWT claims.
    pub fn as_str(&self) -> &'static str {
        match self {
            Role::Superadmin => "superadmin",
            Role::Admin => "admin",
            Role::Moderator => "moderator",
            Role::Accountant => "accountant",
            Role::Viewer => "viewer",
        }
    }
}

impl FromStr for Role {
    type Err = AuthError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "superadmin" => Ok(Role::Superadmin),
            "admin" => Ok(Role::Admin),
            "moderator" => Ok(Role::Moderator),
            "accountant" => Ok(Role::Accountant),
            "viewer" => Ok(Role::Viewer),
            other => Err(AuthError::ConfigError(format!("Unknown role: '{other}'"))),
        }
    }
}

/// Role inheritance edges: (role, inherits_from).
fn grouping_policies() -> Vec<Vec<String>> {
    [
        ("superadmin", "admin"),
        ("admin", "moderator"),
        ("moderator", "accountant"),
        ("accountant", "viewer"),
    ]
    .into_iter()
    .map(|(child, parent)| vec![child.to_string(), parent.to_string()])
    .collect()
}

/// Permission grants: (role, resource, action). Inherited grants are not repeated.
fn policies() -> Vec<Vec<String>> {
    use action::*;
    use resource::*;
    [
        // viewer: read-only everywhere
        ("viewer", "*", READ),
        // accountant: day-to-day data entry
        ("accountant", TABLES_DATA, WRITE),
        // moderator: may also shape tables, scripts and validations
        ("moderator", TABLE_DEFINITION, WRITE),
        ("moderator", TABLE_STRUCTURE, WRITE),
        ("moderator", TABLE_SCRIPT, WRITE),
        ("moderator", TABLE_VALIDATION, WRITE),
        // admin: bulk operations and backups on top of everything above
        ("admin", TABLES_DATA, BULK),
        ("admin", BACKUP, MANAGE),
        // superadmin: unrestricted
        ("superadmin", "*", "*"),
    ]
    .into_iter()
    .map(|(sub, obj, act)| vec![sub.to_string(), obj.to_string(), act.to_string()])
    .collect()
}

/// Build the enforcer and install it. Call once at server startup.
pub async fn init_rbac() -> Result<(), AuthError> {
    let model = DefaultModel::from_str(MODEL)
        .await
        .map_err(|e| AuthError::ConfigError(format!("RBAC model error: {e}")))?;

    let mut enforcer = Enforcer::new(model, MemoryAdapter::default())
        .await
        .map_err(|e| AuthError::ConfigError(format!("RBAC enforcer error: {e}")))?;

    enforcer
        .add_grouping_policies(grouping_policies())
        .await
        .map_err(|e| AuthError::ConfigError(format!("RBAC grouping policy error: {e}")))?;
    enforcer
        .add_policies(policies())
        .await
        .map_err(|e| AuthError::ConfigError(format!("RBAC policy error: {e}")))?;

    ENFORCER
        .set(enforcer)
        .map_err(|_| AuthError::ConfigError("RBAC already initialized".to_string()))?;

    Ok(())
}

/// Raw check: may `role` perform `action` on `resource`?
pub fn enforce(role: &str, resource: &str, action: &str) -> Result<bool, AuthError> {
    let enforcer = ENFORCER
        .get()
        .ok_or_else(|| AuthError::ConfigError("RBAC not initialized".to_string()))?;

    enforcer
        .enforce((role, resource, action))
        .map_err(|e| AuthError::ConfigError(format!("RBAC enforce error: {e}")))
}

pub fn effective_permissions(role: &str) -> Result<Vec<(String, String)>, AuthError> {
    let mut permissions = Vec::new();

    for resource in KNOWN_RESOURCES {
        for action in KNOWN_ACTIONS {
            if enforce(role, resource, action)? {
                permissions.push((resource.to_string(), action.to_string()));
            }
        }
    }

    Ok(permissions)
}

/// Handler-facing check: reads `Claims` placed in extensions by `AuthInterceptor`
/// and enforces the policy, mapping failures onto gRPC statuses.
pub fn authorize<T>(
    request: &tonic::Request<T>,
    resource: &str,
    action: &str,
) -> Result<(), Status> {
    let claims = request
        .extensions()
        .get::<Claims>()
        .ok_or_else(|| Status::unauthenticated("Missing authentication claims"))?;

    if enforce(&claims.role, resource, action).map_err(|e| Status::internal(e.to_string()))? {
        Ok(())
    } else {
        Err(Status::permission_denied(format!(
            "Role '{}' may not perform '{}' on '{}'",
            claims.role, action, resource
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn ensure_init() {
        if ENFORCER.get().is_none() {
            // Ignore the race where another test initialized it first.
            let _ = init_rbac().await;
        }
    }

    #[tokio::test]
    async fn viewer_reads_but_cannot_write() {
        ensure_init().await;
        assert!(enforce("viewer", resource::TABLES_DATA, action::READ).unwrap());
        assert!(enforce("viewer", resource::ANALYTICS, action::READ).unwrap());
        assert!(!enforce("viewer", resource::TABLES_DATA, action::WRITE).unwrap());
    }

    #[tokio::test]
    async fn accountant_writes_data_but_not_definitions() {
        ensure_init().await;
        assert!(enforce("accountant", resource::TABLES_DATA, action::WRITE).unwrap());
        assert!(enforce("accountant", resource::TABLE_SCRIPT, action::READ).unwrap());
        assert!(!enforce("accountant", resource::TABLE_DEFINITION, action::WRITE).unwrap());
        assert!(!enforce("accountant", resource::TABLES_DATA, action::BULK).unwrap());
    }

    #[tokio::test]
    async fn moderator_writes_definitions_but_no_bulk_or_backup() {
        ensure_init().await;
        assert!(enforce("moderator", resource::TABLE_DEFINITION, action::WRITE).unwrap());
        assert!(enforce("moderator", resource::TABLES_DATA, action::WRITE).unwrap());
        assert!(!enforce("moderator", resource::TABLES_DATA, action::BULK).unwrap());
        assert!(!enforce("moderator", resource::BACKUP, action::MANAGE).unwrap());
    }

    #[tokio::test]
    async fn admin_inherits_everything_plus_bulk_and_backup() {
        ensure_init().await;
        assert!(enforce("admin", resource::TABLES_DATA, action::WRITE).unwrap());
        assert!(enforce("admin", resource::TABLES_DATA, action::BULK).unwrap());
        assert!(enforce("admin", resource::BACKUP, action::MANAGE).unwrap());
    }

    #[tokio::test]
    async fn superadmin_can_do_anything() {
        ensure_init().await;
        for res in [resource::TABLES_DATA, resource::BACKUP, "anything_future"] {
            for act in [action::READ, action::WRITE, action::BULK, action::MANAGE] {
                assert!(enforce("superadmin", res, act).unwrap(), "{res}/{act}");
            }
        }
    }

    #[tokio::test]
    async fn unknown_role_is_denied() {
        ensure_init().await;
        assert!(!enforce("intruder", resource::TABLES_DATA, action::READ).unwrap());
    }

    #[test]
    fn role_round_trips_through_strings() {
        for role in Role::ALL {
            assert_eq!(role.as_str().parse::<Role>().unwrap(), role);
        }
        assert!("bogus".parse::<Role>().is_err());
    }
}
