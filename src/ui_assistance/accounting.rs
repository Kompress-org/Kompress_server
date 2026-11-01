use super::{internal, permission::PermissionContext};
use sqlx::PgPool;
use tonic::Status;
use ui_guide::{catalog::Requirement, protocol as g, types::*};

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
    if !ctx.modules.contains(&ModuleId::Accounting) {
        return Err(Status::failed_precondition("module off"));
    }
    let rows = sqlx::query_as::<_, (String, jiff_sqlx::Date, jiff_sqlx::Date, bool, bool)>(
        "SELECT period.period_type, period.period_start, period.period_end, period.status = 'open',
                COALESCE(predecessor.status = 'closed', period.previous_period_id IS NULL)
         FROM periods period JOIN schemas profile ON profile.id = period.schema_id
         LEFT JOIN periods predecessor ON predecessor.id = period.previous_period_id
         WHERE profile.name = $1 ORDER BY period.period_start, period.period_end",
    )
    .bind(profile)
    .fetch_all(pool)
    .await
    .map_err(internal)?;
    for (kind, start, end, open, predecessor_closed) in rows {
        output.periods.push(g::AccountingPeriod {
            kind: kind.parse().map_err(internal)?,
            start: start.to_jiff().to_string(),
            end: end.to_jiff().to_string(),
            open,
            predecessor_closed,
        });
    }
    output.profile_approved = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM book_approvals approval JOIN schemas profile ON profile.id = approval.schema_id WHERE profile.name = $1)",
    ).bind(profile).fetch_one(pool).await.map_err(internal)?;
    Ok(output)
}
pub(super) fn modules(ctx: &PermissionContext, module: Option<ModuleId>) -> g::Modules {
    if !ctx.visible {
        return g::Modules {
            modules: Vec::new(),
        };
    }
    let setup = ctx.permits(&Requirement::Area(StructArea::Profile));
    g::Modules {
        modules: ModuleId::ALL
            .iter()
            .copied()
            .filter(|id| module.is_none_or(|requested| requested == *id))
            .map(|module| {
                let enabled = ctx.modules.contains(&module);
                g::ModuleState {
                    module,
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
pub(super) async fn diagnostics(
    pool: &PgPool,
    profile: &str,
    ctx: &PermissionContext,
    component: Option<DiagnosticComponent>,
) -> g::Diagnostics {
    let mut output = g::Diagnostics {
        components: Vec::new(),
    };
    if !ctx.permits(&Requirement::StructuralRole) {
        return output;
    }
    for id in [
        DiagnosticComponent::Server,
        DiagnosticComponent::Database,
        DiagnosticComponent::Modules,
    ] {
        if component.is_some_and(|requested| requested != id) {
            continue;
        }
        // Module configuration only means something for a profile the caller can see.
        if id == DiagnosticComponent::Modules && !ctx.visible {
            continue;
        }
        let healthy = match id {
            DiagnosticComponent::Server => true,
            DiagnosticComponent::Database => sqlx::query_scalar::<_, i32>("SELECT 1")
                .fetch_one(pool)
                .await
                .is_ok(),
            DiagnosticComponent::Modules => crate::capabilities::for_profile(pool, profile)
                .await
                .is_ok(),
        };
        output.components.push(g::ComponentHealth {
            component: id,
            healthy,
            fix_destination: None,
        });
    }
    output
}
