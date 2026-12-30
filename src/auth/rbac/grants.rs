// src/auth/rbac/grants.rs
//
// The rules a proposed grant must satisfy before it is written. Nothing here
// touches the database: the caller still has to check that the profile and
// table named actually exist.

use tonic::Status;

use crate::auth::rbac::objects::{
    DATA_ACTIONS, STRUCTURAL_ACTIONS, action, is_exchange_rate_object, is_grantable_action,
    is_grantable_object, is_internal_error_object,
};
use crate::auth::rbac::roles::{RoleKind, outranks};

/// Every rule a proposed grant must satisfy, with no database involved. The
/// caller still has to check that the profile and table named actually exist.
///
/// Together these keep the two planes apart: a structural role can be handed
/// read access (that is how a superadmin lets an admin see data) and either
/// bulk transfer, but never a bare row write, and nobody can grant at or above
/// their own authority. Diagnostic lookup is available by default; deny_read
/// grants restrict it for the target role and its descendants.
pub fn validate_grant_rules(
    actor: &str,
    target: &str,
    target_kind: RoleKind,
    object: &str,
    action: &str,
) -> Result<(), Status> {
    if !is_grantable_action(object, action) {
        let actions = if object.starts_with("templates:") {
            &crate::auth::rbac::objects::TEMPLATE_ACTIONS[..]
        } else {
            &DATA_ACTIONS[..]
        };
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-e8512c5c8d73",
            &[("v0", format!("{actions:?}"))],
        ));
    }
    if !is_grantable_object(object) {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-final-8a4483527f07",
            &[("v0", format!("{}", object))],
        ));
    }
    if is_internal_error_object(object) && target_kind == RoleKind::Structural {
        return Err(crate::i18n::status(
            tonic::Code::PermissionDenied,
            "server-81d4b9c569ad",
        ));
    }
    if is_exchange_rate_object(object) && action != action::READ {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-2767e5f83e15",
        ));
    }
    if !outranks(actor, target) {
        return Err(crate::i18n::status_args(
            tonic::Code::PermissionDenied,
            "server-template-8afd32158894",
            &[("v0", format!("{}", actor)), ("v1", format!("{}", target))],
        ));
    }
    // A structural role may be handed what looks at data, what takes a copy
    // out, and the bulk load that fills a deployment -- but never the bare row
    // actions. Rewriting rows that are already there stays off the structural
    // plane, and `insert` on its own is not grantable either: it arrives only
    // as the write an `import` grant carries, scoped to that grant's object.
    if target_kind == RoleKind::Structural && !STRUCTURAL_ACTIONS.contains(&action) {
        return Err(crate::i18n::status_args(
            tonic::Code::PermissionDenied,
            "server-final-1f0054b41665",
            &[
                ("v0", format!("{}", target)),
                ("v1", format!("{:?}", STRUCTURAL_ACTIONS)),
            ],
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::rbac::objects::{
        ALL_EXCHANGE_RATES, INTERNAL_ERROR_DETAILS, WRITE_ACTIONS, area,
    };
    use crate::auth::rbac::roles::{ADMIN, SUPERADMIN};

    #[test]
    fn template_grants_require_one_business_profile_and_a_template_action() {
        use crate::auth::rbac::objects::{TEMPLATE_ACTIONS, templates_object, object_profile};
        let valid = |object: &str, action: &str| validate_grant_rules(ADMIN, "accountant", RoleKind::Data, object, action).is_ok();
        let object = templates_object("year_2026");
        assert_eq!(object_profile(&object), Some("year_2026"));
        for action in TEMPLATE_ACTIONS {
            assert!(valid(&object, action));
            for other in ["templates:*", "templates:global", "templates:year_2026/*", "data:year_2026/*", "struct:table"] {
                assert!(!valid(other, action));
            }
        }
        for action in DATA_ACTIONS {
            assert!(!valid(&object, action));
        }
    }

    #[test]
    fn a_superadmin_may_let_an_admin_read_data_but_never_hand_it_a_bare_row_write() {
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

        // Including `insert`: a structural role only ever gets the insert an
        // import carries, never the row action by itself.
        for act in WRITE_ACTIONS {
            let error =
                validate_grant_rules(SUPERADMIN, ADMIN, RoleKind::Structural, "data:acme/*", act)
                    .expect_err("a structural role must never receive a bare row write");
            assert_eq!(error.code(), tonic::Code::PermissionDenied, "{act}");
        }
    }

    /// Bulk transfer is grantable like any other data action, and a structural
    /// role may receive either half: taking a copy out is looking at data, and
    /// loading a file in is the act that fills a deployment, which is system
    /// work rather than day-to-day row editing.
    #[test]
    fn transfer_is_granted_on_its_own_and_either_half_may_reach_a_structural_role() {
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
            assert!(
                validate_grant_rules(
                    SUPERADMIN,
                    ADMIN,
                    RoleKind::Structural,
                    "data:acme/*",
                    action
                )
                .is_ok(),
                "{action}"
            );
        }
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
        let error = validate_grant_rules(
            SUPERADMIN,
            "clerk",
            RoleKind::Data,
            area::BACKUP,
            action::READ,
        )
        .expect_err("structural areas are not grantable");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);

        let error =
            validate_grant_rules(SUPERADMIN, "clerk", RoleKind::Data, "data:acme/*", "manage")
                .expect_err("manage is not a data-plane action");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn exchange_rate_objects_are_grantable_for_reading_only() {
        assert!(is_grantable_object(ALL_EXCHANGE_RATES));
        assert!(is_grantable_object("exchange-rates:acme"));
        assert!(!is_grantable_object("exchange-rates:Acme"));

        assert!(
            validate_grant_rules(
                ADMIN,
                "clerk",
                RoleKind::Data,
                "exchange-rates:acme",
                action::READ
            )
            .is_ok()
        );
        for act in WRITE_ACTIONS {
            let error =
                validate_grant_rules(ADMIN, "clerk", RoleKind::Data, "exchange-rates:acme", act)
                    .expect_err("Exchange-rate data is written by the server alone");
            assert_eq!(error.code(), tonic::Code::InvalidArgument, "{act}");
        }
    }

    #[test]
    fn denials_are_grantable_on_data_objects_but_not_to_structural_roles_or_rates() {
        for denial in crate::auth::rbac::objects::DENY_ACTIONS {
            assert!(
                validate_grant_rules(ADMIN, "clerk", RoleKind::Data, "data:acme/invoices", denial)
                    .is_ok(),
                "{denial}"
            );
            assert!(
                validate_grant_rules(ADMIN, "clerk", RoleKind::Data, "journal:acme", denial)
                    .is_ok(),
                "{denial}"
            );
            assert!(
                validate_grant_rules(
                    SUPERADMIN,
                    ADMIN,
                    RoleKind::Structural,
                    "data:acme/invoices",
                    denial
                )
                .is_err(),
                "{denial}"
            );
            assert!(
                validate_grant_rules(
                    ADMIN,
                    "clerk",
                    RoleKind::Data,
                    "exchange-rates:acme",
                    denial
                )
                .is_err(),
                "{denial}"
            );
        }
    }

    #[test]
    fn internal_error_restrictions_use_role_grants() {
        assert!(
            validate_grant_rules(
                ADMIN,
                "support",
                RoleKind::Data,
                INTERNAL_ERROR_DETAILS,
                action::DENY_READ,
            )
            .is_ok()
        );
        for act in [action::READ, action::INSERT, action::UPDATE, action::DELETE] {
            let error = validate_grant_rules(
                ADMIN,
                "support",
                RoleKind::Data,
                INTERNAL_ERROR_DETAILS,
                act,
            )
            .expect_err("Diagnostics only accept deny_read");
            assert_eq!(error.code(), tonic::Code::InvalidArgument, "{act}");
        }
    }
    #[test]
    fn diagnostic_restrictions_preserve_data_denials_and_admin_access() {
        let object = crate::auth::rbac::objects::internal_error_object(uuid::Uuid::new_v4());
        assert!(
            validate_grant_rules(
                ADMIN,
                "accountant",
                RoleKind::Data,
                &object,
                action::DENY_READ
            )
            .is_ok()
        );
        for object in ["data:*", "journal:*"] {
            assert!(
                validate_grant_rules(
                    ADMIN,
                    "accountant",
                    RoleKind::Data,
                    object,
                    action::DENY_READ
                )
                .is_ok(),
                "{object}"
            );
        }
        for object in ["exchange-rates:*", "struct:role"] {
            assert!(
                validate_grant_rules(
                    ADMIN,
                    "accountant",
                    RoleKind::Data,
                    object,
                    action::DENY_READ
                )
                .is_err(),
                "{object}"
            );
        }
        assert!(
            validate_grant_rules(
                SUPERADMIN,
                ADMIN,
                RoleKind::Structural,
                INTERNAL_ERROR_DETAILS,
                action::DENY_READ
            )
            .is_err()
        );
        assert!(
            validate_grant_rules(
                "accountant",
                "support",
                RoleKind::Data,
                INTERNAL_ERROR_DETAILS,
                action::DENY_READ
            )
            .is_err()
        );
        for reference in [
            "not-a-uuid",
            "*",
            "AAAAAAAA-AAAA-4AAA-8AAA-AAAAAAAAAAAA",
            "aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa",
        ] {
            let object = format!("{INTERNAL_ERROR_DETAILS}/{reference}");
            assert!(
                validate_grant_rules(
                    ADMIN,
                    "accountant",
                    RoleKind::Data,
                    &object,
                    action::DENY_READ
                )
                .is_err()
            );
        }
    }
}
