use super::{ReportingServiceImpl, authorization::Actor, parameters, store};
use common::proto::komp_ac::analytics::*;
use sqlx::types::Json;
use std::collections::HashSet;
use tonic::Status;
use uuid::Uuid;

fn validate_view(
    actor: &Actor,
    definition: &ReportDefinition,
    view: &ReportPersonalView,
) -> Result<(), Status> {
    actor.require(definition, ReportCapability::Customize)?;
    let Some(report_definition::Content::Dashboard(dashboard)) = &definition.content else {
        return Err(Status::invalid_argument(
            "Personal views require a dashboard",
        ));
    };
    if view.title.trim().is_empty() || view.title.len() > 200 {
        return Err(Status::invalid_argument(
            "View title must contain 1–200 bytes",
        ));
    }
    let size = serde_json::to_vec(view)
        .map_err(|error| crate::error::internal(error.to_string()))?
        .len();
    if size > 64 * 1024 {
        return Err(Status::invalid_argument("Personal view exceeds 64 KiB"));
    }
    let mut panels = HashSet::new();
    for panel in &view.panels {
        if !panels.insert(&panel.panel_id)
            || !dashboard
                .panels
                .iter()
                .any(|known| known.id == panel.panel_id)
            || !(1..=12).contains(&panel.width)
            || !(160..=1200).contains(&panel.height)
        {
            return Err(Status::invalid_argument(
                "Invalid or duplicate panel preference",
            ));
        }
    }
    let declarations: Vec<_> = dashboard
        .filters
        .iter()
        .filter_map(|filter| filter.parameter.clone())
        .collect();
    let values = parameters::resolve(&declarations, &view.filters, actor.today, false)?;
    let defaults = parameters::resolve(&declarations, &[], actor.today, true)?;
    if values != defaults {
        actor.require(definition, ReportCapability::Filter)?;
    }
    Ok(())
}

impl ReportingServiceImpl {
    pub(super) async fn get_personal_views(
        &self,
        actor: &Actor,
        reference: ReportAssetRef,
    ) -> Result<GetReportPersonalViewsResponse, Status> {
        let asset = store::load(&self.pool, &reference).await?;
        store::published(&self.pool, &asset, actor).await?;
        let views = sqlx::query_scalar::<_, Json<ReportPersonalView>>(
            "SELECT definition FROM analytics_report_personal_views
            WHERE asset_id = $1 AND user_id = $2 ORDER BY updated_at DESC, id",
        )
        .bind(asset.id)
        .bind(actor.id)
        .fetch_all(&self.pool)
        .await
        .map_err(store::database_error)?;
        Ok(GetReportPersonalViewsResponse {
            views: views.into_iter().map(|view| view.0).collect(),
        })
    }

    pub(super) async fn save_personal_view(
        &self,
        actor: &Actor,
        request: SaveReportPersonalViewRequest,
    ) -> Result<ReportPersonalView, Status> {
        let reference = request
            .asset
            .ok_or_else(|| Status::invalid_argument("An asset reference is required"))?;
        let mut view = request
            .view
            .ok_or_else(|| Status::invalid_argument("A personal view is required"))?;
        let asset = store::load(&self.pool, &reference).await?;
        let published = store::published(&self.pool, &asset, actor).await?;
        if view.report_version != asset.published_version as u64 {
            return Err(Status::failed_precondition(
                "Refresh the report before saving a personal view",
            ));
        }
        validate_view(actor, &published.definition, &view)?;
        let expected = store::revision(view.revision)?;
        let creating = view.id.is_empty();
        if creating && expected != 0 {
            return Err(store::conflict());
        }
        let id = if creating {
            Uuid::new_v4()
        } else {
            store::uuid(&view.id)?
        };
        view.id = id.to_string();
        view.title = view.title.trim().to_owned();
        view.revision = expected.checked_add(1).ok_or_else(store::conflict)? as u64;
        let mut tx = self.pool.begin().await.map_err(store::database_error)?;
        let current = store::lock(&mut tx, &reference).await?;
        if current.archived || current.published_version != asset.published_version {
            return Err(store::conflict());
        }
        if creating {
            let count: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM analytics_report_personal_views WHERE asset_id = $1 AND user_id = $2",
            ).bind(asset.id).bind(actor.id).fetch_one(&mut *tx).await.map_err(store::database_error)?;
            if count >= 50 {
                return Err(Status::resource_exhausted(
                    "A dashboard supports up to 50 personal views per user",
                ));
            }
            sqlx::query(
                "INSERT INTO analytics_report_personal_views (id, asset_id, user_id, definition, revision)
                VALUES ($1, $2, $3, $4, $5)",
            ).bind(id).bind(asset.id).bind(actor.id).bind(Json(&view)).bind(view.revision as i64)
                .execute(&mut *tx).await.map_err(store::database_error)?;
        } else {
            let changed = sqlx::query(
                "UPDATE analytics_report_personal_views SET definition = $1, revision = $2, updated_at = now()
                WHERE id = $3 AND asset_id = $4 AND user_id = $5 AND revision = $6",
            ).bind(Json(&view)).bind(view.revision as i64).bind(id).bind(asset.id).bind(actor.id).bind(expected)
                .execute(&mut *tx).await.map_err(store::database_error)?;
            if changed.rows_affected() != 1 {
                return Err(store::conflict());
            }
        }
        tx.commit().await.map_err(store::database_error)?;
        Ok(view)
    }

    pub(super) async fn delete_personal_view(
        &self,
        actor: &Actor,
        request: DeleteReportPersonalViewRequest,
    ) -> Result<ReportMutationResult, Status> {
        let reference = request
            .asset
            .ok_or_else(|| Status::invalid_argument("An asset reference is required"))?;
        let asset = store::load(&self.pool, &reference).await?;
        let published = store::published(&self.pool, &asset, actor).await?;
        actor.require(&published.definition, ReportCapability::Customize)?;
        let mut tx = self.pool.begin().await.map_err(store::database_error)?;
        let current = store::lock(&mut tx, &reference).await?;
        if current.archived || current.published_version != asset.published_version {
            return Err(store::conflict());
        }
        let changed = sqlx::query(
            "DELETE FROM analytics_report_personal_views
            WHERE id = $1 AND asset_id = $2 AND user_id = $3 AND revision = $4",
        )
        .bind(store::uuid(&request.view_id)?)
        .bind(asset.id)
        .bind(actor.id)
        .bind(store::revision(request.expected_revision)?)
        .execute(&mut *tx)
        .await
        .map_err(store::database_error)?;
        if changed.rows_affected() != 1 {
            return Err(store::conflict());
        }
        tx.commit().await.map_err(store::database_error)?;
        Ok(ReportMutationResult { success: true })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> (Actor, ReportDefinition, ReportPersonalView) {
        let actor = Actor {
            id: Uuid::new_v4(),
            role: "accountant".into(),
            roles: HashSet::from(["accountant".into()]),
            manage: false,
            today: jiff::civil::Date::new(2026, 9, 16).unwrap(),
        };
        let definition = ReportDefinition {
            schema_version: 1,
            content: Some(report_definition::Content::Dashboard(
                ReportDashboardDefinition {
                    panels: vec![ReportPanel {
                        id: "sales".into(),
                        ..Default::default()
                    }],
                    filters: vec![ReportDashboardFilter {
                        primary: false,
                        parameter: Some(ReportParameter {
                            key: "region".into(),
                            label: "Region".into(),
                            data_type: ReportDataType::Text.into(),
                            control: ReportFilterControl::Text.into(),
                            default_kind: ReportDefaultKind::Literal.into(),
                            ..Default::default()
                        }),
                        targets: vec![],
                    }],
                    grants: vec![ReportGrant {
                        subject: Some(report_grant::Subject::Role("accountant".into())),
                        capabilities: vec![
                            ReportCapability::View.into(),
                            ReportCapability::Customize.into(),
                        ],
                    }],
                    ..Default::default()
                },
            )),
        };
        let view = ReportPersonalView {
            title: "My overview".into(),
            report_version: 1,
            panels: vec![ReportPanelPreference {
                panel_id: "sales".into(),
                width: 6,
                height: 320,
                hidden: false,
            }],
            ..Default::default()
        };
        (actor, definition, view)
    }

    #[test]
    fn customization_does_not_grant_permission_to_change_filters() {
        let (actor, mut definition, mut view) = fixture();
        assert!(validate_view(&actor, &definition, &view).is_ok());
        view.filters.push(ReportParameterBinding {
            key: "region".into(),
            values: vec![ReportScalar {
                value: Some(report_scalar::Value::Text("west".into())),
            }],
        });
        assert_eq!(
            validate_view(&actor, &definition, &view)
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );
        if let Some(report_definition::Content::Dashboard(dashboard)) = &mut definition.content {
            dashboard.grants[0]
                .capabilities
                .push(ReportCapability::Filter.into());
        }
        assert!(validate_view(&actor, &definition, &view).is_ok());
    }

    #[test]
    fn saved_layouts_reject_unknown_panels_duplicates_and_invalid_dimensions() {
        let (actor, definition, view) = fixture();
        let mut invalid = view.clone();
        invalid.panels[0].panel_id = "another-report".into();
        assert!(validate_view(&actor, &definition, &invalid).is_err());
        let mut invalid = view.clone();
        invalid.panels.push(invalid.panels[0].clone());
        assert!(validate_view(&actor, &definition, &invalid).is_err());
        let mut invalid = view.clone();
        invalid.panels[0].width = 13;
        assert!(validate_view(&actor, &definition, &invalid).is_err());
        let mut invalid = view;
        invalid.panels[0].height = 1;
        assert!(validate_view(&actor, &definition, &invalid).is_err());
    }
}
