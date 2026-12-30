use super::{
    internal,
    permission::{PermissionContext, area_object},
};
use crate::auth::rbac;
use sqlx::PgPool;
use tonic::Status;
use ui_guide::{help::Requirement, protocol as g, types::*};

fn resource(object: &str, profile: &str) -> Option<g::PermissionResource> {
    let bare = |kind| g::PermissionResource {
        kind,
        table: None,
        area: None,
    };
    if let Some(area) = object.strip_prefix("struct:").and_then(|v| v.parse().ok()) {
        return Some(g::PermissionResource {
            kind: ResourceKind::StructuralArea,
            table: None,
            area: Some(area),
        });
    }
    match object {
        rbac::ALL_DATA => return Some(bare(ResourceKind::AllData)),
        rbac::ALL_JOURNALS => return Some(bare(ResourceKind::AllJournals)),
        rbac::ALL_EXCHANGE_RATES => return Some(bare(ResourceKind::AllExchangeRates)),
        rbac::INTERNAL_ERROR_DETAILS => return Some(bare(ResourceKind::Diagnostics)),
        _ => (),
    }
    if !rbac::is_grantable_object(object) || rbac::object_profile(object) != Some(profile) {
        return None;
    }
    if object.starts_with("journal:") {
        return Some(bare(ResourceKind::Journal));
    }
    if object.starts_with("templates:") {
        return Some(bare(ResourceKind::Templates));
    }
    if object.starts_with("exchange-rates:") {
        return Some(bare(ResourceKind::ExchangeRates));
    }
    match rbac::object_table(object) {
        Some(table) => Some(g::PermissionResource {
            kind: ResourceKind::Table,
            table: Some(UserText::new(table)),
            area: None,
        }),
        None => Some(bare(ResourceKind::Profile)),
    }
}
pub(super) fn permissions(
    role: &str,
    profile: &str,
    ctx: &PermissionContext,
) -> Result<g::Permissions, Status> {
    let mut rules = Vec::new();
    for (object, action) in rbac::effective_permissions(role).map_err(internal)? {
        let Some(resource) = resource(&object, profile) else {
            continue;
        };
        // A role's wildcards stay true anywhere, but anything scoped to this
        // profile says nothing unless the caller may see the profile.
        let scoped = matches!(
            resource.kind,
            ResourceKind::Table
                | ResourceKind::Profile
                | ResourceKind::Journal
                | ResourceKind::Templates
                | ResourceKind::ExchangeRates
        );
        if scoped && !ctx.visible {
            continue;
        }
        // A policy naming a hidden table must not disclose that name.
        if resource
            .table
            .as_ref()
            .is_some_and(|table| ctx.table(table).is_none())
        {
            continue;
        }
        let (effect, action) = match action.strip_prefix("deny_") {
            Some(action) => (PermissionEffect::Deny, action),
            None => (PermissionEffect::Allow, action.as_str()),
        };
        let Ok(action) = action.parse() else {
            continue;
        };
        rules.push(g::Permission {
            resource,
            action,
            effect,
        });
    }
    Ok(g::Permissions { rules })
}
async fn object(
    pool: &PgPool,
    ctx: &PermissionContext,
    profile: &str,
    resource: &g::PermissionResource,
) -> Result<Option<String>, Status> {
    let value = match resource.kind {
        ResourceKind::StructuralArea => resource.area.map(|area| area_object(area).to_owned()),
        ResourceKind::Table => match resource.table.as_ref().and_then(|name| ctx.table(name)) {
            Some(table) => rbac::resolve_table_object(pool, profile, &table.name)
                .await
                .map_err(internal)?,
            None => None,
        },
        ResourceKind::Profile => Some(rbac::profile_object(profile)),
        ResourceKind::Journal => Some(rbac::journal_object(profile)),
        ResourceKind::Templates => Some(rbac::templates_object(profile)).filter(|o| rbac::is_grantable_object(o)),
        ResourceKind::ExchangeRates => Some(rbac::exchange_rate_object(profile)),
        ResourceKind::Diagnostics => Some(rbac::INTERNAL_ERROR_DETAILS.to_owned()),
        ResourceKind::AllData => Some(rbac::ALL_DATA.to_owned()),
        ResourceKind::AllJournals => Some(rbac::ALL_JOURNALS.to_owned()),
        ResourceKind::AllExchangeRates => Some(rbac::ALL_EXCHANGE_RATES.to_owned()),
    };
    Ok(value)
}
pub(super) async fn explain(
    pool: &PgPool,
    actor: &str,
    profile: &str,
    ctx: &PermissionContext,
    target: &UserText,
    resource: &g::PermissionResource,
    action: PermissionAction,
) -> Result<g::Authority, Status> {
    let empty = || g::Authority {
        allowed: false,
        origin: DecisionOrigin::None,
        grantable: false,
    };
    if !ctx.permits(&Requirement::Area(StructArea::Role)) {
        return Err(super::denied());
    }
    if !rbac::outranks(actor, target.as_str()) {
        return Ok(empty());
    }
    let target_exists: bool =
        sqlx::query_scalar!(r#"SELECT EXISTS (SELECT 1 FROM roles WHERE name = $1) AS "exists!""#, target.as_str())
            .fetch_one(pool)
            .await
            .map_err(internal)?;
    if !target_exists {
        return Ok(empty());
    }
    let Some(object) = object(pool, ctx, profile, resource).await? else {
        return Ok(empty());
    };
    // Administrators manage templates through their table authority.
    let (policy_object, policy_action) = if resource.kind == ResourceKind::Templates && rbac::is_structural(target.as_str()) {
        (rbac::area::TABLE, rbac::MANAGE)
    } else {
        (object.as_str(), action.as_str())
    };
    let allowed = match resource.kind {
        ResourceKind::Table => {
            let Some(table) = resource.table.as_ref().and_then(|name| ctx.table(name)) else {
                return Ok(empty());
            };
            match rbac::authorize_table_for_role(
                pool,
                target.as_str(),
                profile,
                &table.name,
                action.as_str(),
            )
            .await
            {
                Ok(()) => true,
                Err(status)
                    if status.code() == tonic::Code::PermissionDenied
                        || status.code() == tonic::Code::NotFound =>
                {
                    false
                }
                Err(status) => return Err(status),
            }
        }
        ResourceKind::Journal => {
            match rbac::authorize_journal_for_role(target.as_str(), profile, action.as_str()) {
                Ok(()) => true,
                Err(status) if status.code() == tonic::Code::PermissionDenied => false,
                Err(status) => return Err(status),
            }
        }
        ResourceKind::Profile | ResourceKind::AllData | ResourceKind::AllJournals => {
            if rbac::guard::reject_structural_write(target.as_str(), action.as_str()).is_err() {
                false
            } else {
                rbac::enforce(target.as_str(), &object, action.as_str()).map_err(internal)?
            }
        }
        // Reading internal errors is allowed by default and restricted by a deny.
        ResourceKind::Diagnostics if action == PermissionAction::Read => {
            rbac::may_lookup_internal_errors(target.as_str())?
        }
        ResourceKind::StructuralArea
        | ResourceKind::Templates
        | ResourceKind::ExchangeRates
        | ResourceKind::Diagnostics
        | ResourceKind::AllExchangeRates => {
            rbac::enforce(target.as_str(), policy_object, policy_action).map_err(internal)?
        }
    };
    let direct = rbac::policy::direct_decision(target.as_str(), policy_object, policy_action, allowed)
        .map_err(internal)?;
    let origin = match direct {
        Some(true) => DecisionOrigin::Direct,
        Some(false) => DecisionOrigin::Inherited,
        None => DecisionOrigin::None,
    };
    let grantable = rbac::validate_grant_rules(
        actor,
        target.as_str(),
        rbac::kind_of(target.as_str()),
        &object,
        action.as_str(),
    )
    .is_ok();
    Ok(g::Authority {
        allowed,
        origin,
        grantable,
    })
}
#[cfg(test)]
mod ui_guide_tests {
    use super::*;
    #[test]
    fn rules_are_scoped_and_profile_is_stripped() {
        let templates = resource("templates:current", "current").unwrap();
        assert_eq!(templates.kind, ResourceKind::Templates);
        assert!(templates.accepts(PermissionAction::CreateDelete));
        assert_eq!(PermissionAction::CreateDelete.as_str(), rbac::action::CREATE_DELETE);
        assert!(!templates.accepts(PermissionAction::Delete));
        assert!(resource("templates:other", "current").is_none());
        assert!(resource("data:other/secret", "current").is_none());
        assert!(resource("malformed", "current").is_none());
        let output = resource("data:current/table", "current").unwrap();
        assert!(!serde_json::to_string(&output).unwrap().contains("current"));
        assert!(resource("data:*", "current").is_some());
        assert!(resource("struct:role", "current").is_some());
    }
}
