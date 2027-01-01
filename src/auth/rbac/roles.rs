// src/auth/rbac/roles.rs
//
// The role vocabulary and the authority ranking every "may X administer Y"
// question is answered with.

use crate::auth::error::AuthError;

pub const SUPERADMIN: &str = "superadmin";
pub const ADMIN: &str = "admin";
pub const GUEST: &str = "guest";

/// The only structural roles that will ever exist. Roles created at runtime are
/// always data roles, which is what keeps the two planes from mixing.
pub const STRUCTURAL_ROLES: [&str; 2] = [SUPERADMIN, ADMIN];

/// Roles that cannot be renamed, deleted, or reparented through the API.
pub const BUILT_IN_ROLES: [&str; 3] = [SUPERADMIN, ADMIN, GUEST];

/// How many parent steps a role may sit below the top of its chain. Casbin's
/// role manager stops following inheritance after this many, so anything deeper
/// would silently lose its inherited grants and denials.
pub const MAX_INHERITANCE_STEPS: usize = 9;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoleKind {
    Structural,
    Data,
}

impl RoleKind {
    pub fn as_str(self) -> &'static str {
        match self {
            RoleKind::Structural => "structural",
            RoleKind::Data => "data",
        }
    }

    pub fn parse(value: &str) -> Result<Self, AuthError> {
        match value {
            "structural" => Ok(RoleKind::Structural),
            "data" => Ok(RoleKind::Data),
            other => Err(AuthError::ConfigError(format!(
                "Unknown role kind '{other}'"
            ))),
        }
    }
}

impl From<RoleKind> for common::proto::kompress::auth::RoleKind {
    fn from(kind: RoleKind) -> Self {
        match kind {
            RoleKind::Structural => Self::Structural,
            RoleKind::Data => Self::Data,
        }
    }
}

pub fn is_structural(role: &str) -> bool {
    STRUCTURAL_ROLES.contains(&role)
}

pub fn kind_of(role: &str) -> RoleKind {
    if is_structural(role) {
        RoleKind::Structural
    } else {
        RoleKind::Data
    }
}

/// Authority ranking, used for every "may X administer Y" question. superadmin
/// outranks admin, admin outranks every data role, and no role outranks itself
/// -- so superadmin is never editable and an admin can never mint another admin.
pub fn rank(role: &str) -> u8 {
    match role {
        SUPERADMIN => 3,
        ADMIN => 2,
        _ => 1,
    }
}

/// Strictly greater rank: the single rule behind editing roles, editing grants,
/// and assigning roles to users.
pub fn outranks(actor: &str, target: &str) -> bool {
    rank(actor) > rank(target)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranking_decides_who_may_administer_whom() {
        assert!(outranks(SUPERADMIN, ADMIN));
        assert!(outranks(ADMIN, "accountant"));
        assert!(!outranks(ADMIN, ADMIN));
        assert!(!outranks(ADMIN, SUPERADMIN));
        assert!(!outranks("accountant", "clerk"));
    }
}
