use super::{internal, permission::PermissionContext};
use crate::capabilities::Capability;
use crate::modules::accounting::capability::AccountingCapability;
use sqlx::PgPool;
use tonic::Status;
use ui_guide::{help::Requirement, protocol as g, types::*};

pub(super) async fn state(
    pool: &PgPool,
    profile: &str,
    ctx: &PermissionContext,
) -> Result<g::AccountingState, Status> {
    let mut output = g::AccountingState {
        periods: Vec::new(),
        profile_approved: false,
    };
    if !ctx.permits(&Requirement::Journal(PermissionAction::Read)) {
        return Err(super::denied());
    }
    if !ctx.modules.contains(AccountingCapability.id()) {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-3c178abb200b"));
    }
    let rows = sqlx::query!(
        r#"SELECT period.period_type AS "period_type!", period.period_start AS "period_start!: jiff_sqlx::Date",
                period.period_end AS "period_end!: jiff_sqlx::Date", period.status = 'open' AS "open!",
                COALESCE(predecessor.status = 'closed', period.previous_period_id IS NULL) AS "predecessor_closed!"
         FROM periods period JOIN schemas profile ON profile.id = period.schema_id
         LEFT JOIN periods predecessor ON predecessor.id = period.previous_period_id
         WHERE profile.name = $1 ORDER BY period.period_start, period.period_end"#,
        profile,
    )
    .fetch_all(pool)
    .await
    .map_err(internal)?;
    for row in rows {
        output.periods.push(g::AccountingPeriod {
            kind: row.period_type.parse().map_err(internal)?,
            start: row.period_start.to_jiff().to_string(),
            end: row.period_end.to_jiff().to_string(),
            open: row.open,
            predecessor_closed: row.predecessor_closed,
        });
    }
    output.profile_approved = sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM book_approvals approval JOIN schemas profile ON profile.id = approval.schema_id WHERE profile.name = $1) AS "exists!""#,
        profile,
    ).fetch_one(pool).await.map_err(internal)?;
    Ok(output)
}

pub(super) fn modules(ctx: &PermissionContext, module: Option<&str>) -> g::Modules {
    if !ctx.visible {
        return g::Modules {
            modules: Vec::new(),
        };
    }
    let setup = ctx.permits(&Requirement::Area(StructArea::Profile));
    g::Modules {
        modules: crate::capabilities::registry()
            .ids()
            .into_iter()
            .filter(|id| module.is_none_or(|requested| requested == *id))
            .map(|id| {
                let enabled = ctx.modules.contains(id);
                g::ModuleState {
                    module: id.to_string(),
                    enabled,
                    missing_setup: if setup && !enabled {
                        vec![SetupStepCategory::EnableModule]
                    } else {
                        Vec::new()
                    },
                }
            })
            .collect(),
    }
}

pub(super) fn diagnostics(
    ctx: &PermissionContext,
    component: Option<DiagnosticComponent>,
) -> g::Diagnostics {
    let mut output = g::Diagnostics {
        components: Vec::new(),
    };
    if !ctx.permits(&Requirement::StructuralRole) {
        return output;
    }
    for id in DiagnosticComponent::ALL.iter().copied() {
        if component.is_some_and(|requested| requested != id) {
            continue;
        }
        // Module configuration only means something for a profile the caller can see.
        if id == DiagnosticComponent::Modules && !ctx.visible {
            continue;
        }
        let healthy = match id {
            DiagnosticComponent::Modules => ctx.modules_healthy,
        };
        output.components.push(g::ComponentHealth {
            component: id,
            healthy,
        });
    }
    output
}

#[cfg(test)]
mod ui_guide_tests {
    use super::*;

    #[test]
    fn module_status_includes_all_registered_capabilities() {
        let ctx = PermissionContext::for_tests(&[], true);
        let result = modules(&ctx, None);
        let ids: Vec<&str> = result.modules.iter().map(|m| m.module.as_str()).collect();
        for expected in crate::capabilities::registry().ids() {
            assert!(ids.contains(&expected), "missing registered module {expected}");
        }
        assert!(ids.contains(&"carry_basic"));
        assert!(ids.contains(&"carry_exact"));
        assert!(ids.contains(&"carry_manual"));
    }
}
