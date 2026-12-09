use super::{ReportingServiceImpl, authorization::Actor, parameters, store};
use common::proto::kompress::analytics::*;
use sqlx::types::Json;
use std::collections::HashSet;
use tonic::Status;
use uuid::Uuid;

fn validate_view(
    actor: &Actor,
    definition: &ReportDefinition,
    view: &ReportPersonalView,
) -> Result<(), Status> {
    let Some(report_definition::Content::Dashboard(dashboard)) = &definition.content else {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-bf9173ae37d9",
        ));
    };
    if view.title.trim().is_empty() || view.title.len() > 200 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-e37738d97c17",
        ));
    }
    let size = serde_json::to_vec(view)
        .map_err(|error| crate::error::internal(error.to_string()))?
        .len();
    if size > 64 * 1024 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-5a2a5a6cffb1",
        ));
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
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-27623b0e2d85",
            ));
        }
    }
    let declarations: Vec<_> = dashboard
        .filters
        .iter()
        .filter_map(|filter| filter.parameter.clone())
        .collect();
    parameters::resolve(&declarations, &view.filters, actor.today, false)?;
    Ok(())
}

impl ReportingServiceImpl {
    pub(super) async fn get_personal_views(
        &self,
        actor: &Actor,
        reference: ReportAssetRef,
    ) -> Result<GetReportPersonalViewsResponse, Status> {
        let asset = store::load(&self.pool, &reference).await?;
        self.published_report(actor, &reference.profile_name, &asset)
            .await?;
        let views = sqlx::query_scalar!(
            r#"SELECT definition AS "definition: sqlx::types::Json<ReportPersonalView>" FROM analytics_report_personal_views
            WHERE asset_id = $1 AND user_id = $2 ORDER BY updated_at DESC, id"#,
            asset.id,
            actor.id,
        )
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
        let reference = request.asset.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-7ea4f22928f8")
        })?;
        let mut view = request.view.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-6788c88e00a7")
        })?;
        let asset = store::load(&self.pool, &reference).await?;
        let published = self
            .published_report(actor, &reference.profile_name, &asset)
            .await?;
        if view.report_version != asset.published_version as u64 {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-3661a241bd78",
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
            let count: i64 = sqlx::query_scalar!(
                r#"SELECT count(*) AS "count!" FROM analytics_report_personal_views WHERE asset_id = $1 AND user_id = $2"#,
                asset.id,
                actor.id,
            ).fetch_one(&mut *tx).await.map_err(store::database_error)?;
            if count >= 50 {
                return Err(crate::i18n::status(
                    tonic::Code::ResourceExhausted,
                    "server-1b895f2a0613",
                ));
            }
            sqlx::query!(
                "INSERT INTO analytics_report_personal_views (id, asset_id, user_id, definition, revision)
                VALUES ($1, $2, $3, $4, $5)",
                id, asset.id, actor.id, Json(&view) as _, view.revision as i64,
            )
                .execute(&mut *tx).await.map_err(store::database_error)?;
        } else {
            let changed = sqlx::query!(
                "UPDATE analytics_report_personal_views SET definition = $1, revision = $2, updated_at = now()
                WHERE id = $3 AND asset_id = $4 AND user_id = $5 AND revision = $6",
                Json(&view) as _, view.revision as i64, id, asset.id, actor.id, expected,
            )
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
        let reference = request.asset.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-7ea4f22928f8")
        })?;
        let asset = store::load(&self.pool, &reference).await?;
        self.published_report(actor, &reference.profile_name, &asset)
            .await?;
        let mut tx = self.pool.begin().await.map_err(store::database_error)?;
        let current = store::lock(&mut tx, &reference).await?;
        if current.archived || current.published_version != asset.published_version {
            return Err(store::conflict());
        }
        let changed = sqlx::query!(
            "DELETE FROM analytics_report_personal_views
            WHERE id = $1 AND asset_id = $2 AND user_id = $3 AND revision = $4",
            store::uuid(&request.view_id)?,
            asset.id,
            actor.id,
            store::revision(request.expected_revision)?,
        )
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
    fn personal_views_can_change_filters_without_separate_report_permissions() {
        let (actor, definition, mut view) = fixture();
        assert!(validate_view(&actor, &definition, &view).is_ok());
        view.filters.push(ReportParameterBinding {
            key: "region".into(),
            values: vec![ReportScalar {
                value: Some(report_scalar::Value::Text("west".into())),
            }],
        });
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
