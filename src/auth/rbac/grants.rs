// src/auth/rbac/grants.rs
//
// The rules a proposed grant must satisfy before it is written. Nothing here
// touches the database: the caller still has to check that the profile and
// table named actually exist.

use tonic::Status;

use crate::auth::rbac::objects::{DATA_ACTIONS, action, is_ecb_object, is_grantable_object};
use crate::auth::rbac::roles::{RoleKind, outranks};

/// Every rule a proposed grant must satisfy, with no database involved. The
/// caller still has to check that the profile and table named actually exist.
///
/// Together these keep the two planes apart: a structural role can be handed
/// read access (that is how a superadmin lets an admin see data) but never a
/// write, and nobody can grant at or above their own authority.
pub fn validate_grant_rules(
    actor: &str,
    target: &str,
    target_kind: RoleKind,
    object: &str,
    action: &str,
) -> Result<(), Status> {
    if !DATA_ACTIONS.contains(&action) {
        return Err(Status::invalid_argument(format!(
            "Action must be one of {DATA_ACTIONS:?}"
        )));
    }
    if !is_grantable_object(object) {
        return Err(Status::invalid_argument(format!(
            "'{object}' is not a grantable object; expected data:<profile>/<table>, \
             data:<profile>/*, data:*, journal:<profile>, journal:*, ecb:<profile> \
             or ecb:*"
        )));
    }
    if is_ecb_object(object) && action != action::READ {
        return Err(Status::invalid_argument(
            "ECB conversion data is written by the server and can only be granted for reading",
        ));
    }
    if !outranks(actor, target) {
        return Err(Status::permission_denied(format!(
            "Role '{actor}' may not edit the permissions of '{target}'"
        )));
    }
    // A structural role may be handed what only looks at data -- reading it,
    // and taking a copy out -- and nothing that puts rows in.
    if target_kind == RoleKind::Structural
        && !matches!(action, action::READ | action::EXPORT)
    {
        return Err(Status::permission_denied(format!(
            "Role '{target}' designs the system and may never write row data"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::rbac::objects::{ALL_ECB, WRITE_ACTIONS, area};
    use crate::auth::rbac::roles::{ADMIN, SUPERADMIN};

    #[test]
    fn a_superadmin_may_let_an_admin_read_data_but_not_write_it() {
        assert!(
            validate_grant_rules(
                SUPERADMIN,
                ADMIN,
                RoleKind::Structural,
                "data:acme/*",
                action::READ
            )
            .is_ok()
        );

        for act in WRITE_ACTIONS {
            let error = validate_grant_rules(
                SUPERADMIN,
                ADMIN,
                RoleKind::Structural,
                "data:acme/*",
                act,
            )
            .expect_err("a structural role must never receive a write grant");
            assert_eq!(error.code(), tonic::Code::PermissionDenied, "{act}");
        }
    }

    /// Bulk transfer is grantable like any other data action, and which half a
    /// structural role may receive follows the same line as everything else:
    /// taking a copy out is looking at data, loading a file in is writing it.
    #[test]
    fn transfer_is_granted_on_its_own_and_import_never_to_a_structural_role() {
        for action in [action::EXPORT, action::IMPORT] {
            assert!(
                validate_grant_rules(
                    SUPERADMIN,
                    "clerk",
                    RoleKind::Data,
                    "data:acme/invoices",
                    action
                )
                .is_ok(),
                "{action}"
            );
        }

        assert!(
            validate_grant_rules(
                SUPERADMIN,
                ADMIN,
                RoleKind::Structural,
                "data:acme/*",
                action::EXPORT
            )
            .is_ok()
        );
        let error = validate_grant_rules(
            SUPERADMIN,
            ADMIN,
            RoleKind::Structural,
            "data:acme/*",
            action::IMPORT,
        )
        .expect_err("a structural role may not be handed an import");
        assert_eq!(error.code(), tonic::Code::PermissionDenied);
    }

    #[test]
    fn an_admin_may_not_grant_to_a_peer_or_a_superior() {
        for target in [ADMIN, SUPERADMIN] {
            let error = validate_grant_rules(
                ADMIN,
                target,
                RoleKind::Structural,
                "data:acme/*",
                action::READ,
            )
            .expect_err("nobody may edit a role at or above their own authority");
            assert_eq!(error.code(), tonic::Code::PermissionDenied, "{target}");
        }
    }

    #[test]
    fn an_admin_grants_freely_on_the_data_plane() {
        for act in DATA_ACTIONS {
            assert!(
                validate_grant_rules(ADMIN, "clerk", RoleKind::Data, "data:acme/invoices", act)
                    .is_ok(),
                "{act}"
            );
        }
    }

    #[test]
    fn structural_areas_and_unknown_actions_are_refused_as_grants() {
        let error =
            validate_grant_rules(SUPERADMIN, "clerk", RoleKind::Data, area::BACKUP, action::READ)
                .expect_err("structural areas are not grantable");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);

        let error = validate_grant_rules(
            SUPERADMIN,
            "clerk",
            RoleKind::Data,
            "data:acme/*",
            "manage",
        )
        .expect_err("manage is not a data-plane action");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn ecb_objects_are_grantable_for_reading_only() {
        assert!(is_grantable_object(ALL_ECB));
        assert!(is_grantable_object("ecb:acme"));
        assert!(!is_grantable_object("ecb:Acme"));

        assert!(
            validate_grant_rules(ADMIN, "clerk", RoleKind::Data, "ecb:acme", action::READ).is_ok()
        );
        for act in WRITE_ACTIONS {
            let error =
                validate_grant_rules(ADMIN, "clerk", RoleKind::Data, "ecb:acme", act)
                    .expect_err("ECB data is written by the server alone");
            assert_eq!(error.code(), tonic::Code::InvalidArgument, "{act}");
        }
    }
}
