use common::proto::komp_ac::analytics::{
    ReportDefinition, ReportQuery, report_definition, report_panel_action,
};
use common::reporting;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{Postgres, Transaction, types::Json};
use std::collections::{BTreeSet, HashSet};
use tonic::Status;
use uuid::Uuid;

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ReportContract {
    pub id: Uuid,
    pub definition: ReportDefinition,
}

fn dataset_keys(
    dashboard: &common::proto::komp_ac::analytics::ReportDashboardDefinition,
) -> BTreeSet<&str> {
    reporting::referenced_datasets(dashboard)
        .into_iter()
        .chain(dashboard.filters.iter().flat_map(|filter| {
            filter
                .targets
                .iter()
                .map(|target| target.dataset_id.as_str())
        }))
        .collect()
}

pub(crate) fn validate(reports: &[ReportContract]) -> Result<(), Status> {
    let ids = reports
        .iter()
        .map(|report| report.id)
        .collect::<HashSet<_>>();
    if ids.len() != reports.len() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-33f9b10d105a",
        ));
    }
    for report in reports {
        reporting::validate_draft(&report.definition).map_err(Status::invalid_argument)?;
        if let Some(report_definition::Content::Dashboard(dashboard)) = &report.definition.content {
            if !dashboard.dataset_versions.is_empty()
                || dataset_keys(dashboard)
                    .iter()
                    .any(|id| !dashboard.queries.iter().any(|query| query.key == *id))
            {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-bc7457ea8952",
                ));
            }
            for panel in &dashboard.panels {
                for action in &panel.actions {
                    if let Some(report_panel_action::Target::Dashboard(target)) = &action.target {
                        let id = super::store::uuid(&target.dashboard_id)?;
                        if !reports.iter().any(|report| {
                            report.id == id
                                && matches!(
                                    report.definition.content,
                                    Some(report_definition::Content::Dashboard(_))
                                )
                        }) {
                            return Err(crate::i18n::status(
                                tonic::Code::InvalidArgument,
                                "server-a2976f26d8f9",
                            ));
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

pub(crate) async fn export(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<Vec<ReportContract>, Status> {
    let rows = sqlx::query_as::<_, (Uuid, Json<ReportDefinition>)>(
        "SELECT id, draft FROM analytics_report_assets WHERE schema_id = $1 AND archived = FALSE ORDER BY id",
    ).bind(schema_id).fetch_all(&mut **tx).await.map_err(super::store::database_error)?;
    let mut reports = Vec::with_capacity(rows.len());
    for (id, Json(mut definition)) in rows {
        if let Some(report_definition::Content::Dashboard(dashboard)) = &mut definition.content {
            let mut references = dataset_keys(dashboard)
                .into_iter()
                .map(str::to_owned)
                .collect::<Vec<_>>();
            references.sort();
            for key in references {
                if dashboard.queries.iter().any(|query| query.key == key) {
                    continue;
                }
                let version = dashboard
                    .dataset_versions
                    .iter()
                    .find(|reference| reference.dataset_id == key)
                    .map(|reference| super::store::revision(reference.version))
                    .transpose()?
                    .unwrap_or(0);
                let dataset = sqlx::query_scalar::<_, Json<ReportDefinition>>(
                    "SELECT CASE WHEN $3 = 0 AND asset.published_version = 0 THEN asset.draft ELSE version.definition END
                     FROM analytics_report_assets asset LEFT JOIN analytics_report_versions version ON version.asset_id = asset.id
                     AND version.version = CASE WHEN $3 = 0 THEN asset.published_version ELSE $3 END
                     WHERE asset.schema_id = $1 AND asset.id = $2
                     AND (($3 = 0 AND asset.published_version = 0) OR version.asset_id IS NOT NULL)",
                )
                .bind(schema_id)
                .bind(super::store::uuid(&key)?)
                .bind(version)
                .fetch_optional(&mut **tx)
                .await
                .map_err(super::store::database_error)?;
                let Some(report_definition::Content::Dataset(dataset)) =
                    dataset.and_then(|definition| definition.0.content)
                else {
                    return Err(crate::i18n::status_args(
                        tonic::Code::FailedPrecondition,
                        "server-template-58d9d8257503",
                        &[
                            ("v0", format!("{}", dashboard.title)),
                            ("v1", format!("{}", key)),
                        ],
                    ));
                };
                dashboard.queries.push(ReportQuery {
                    key,
                    definition: Some(dataset),
                });
            }
            dashboard.dataset_versions.clear();
        }
        reports.push(ReportContract { id, definition });
    }
    validate(&reports)?;
    Ok(reports)
}

fn destination_id(target: &str, source: Uuid) -> Uuid {
    let mut hash = Sha256::new();
    hash.update(b"komp-ac-blueprint-report\0");
    hash.update(target.as_bytes());
    hash.update(source.as_bytes());
    let mut bytes: [u8; 16] = hash.finalize()[..16]
        .try_into()
        .expect("SHA-256 has 16 bytes");
    bytes[6] = (bytes[6] & 0x0f) | 0x80;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}

fn destination(report: &ReportContract, target: &str) -> Result<ReportContract, Status> {
    let mut report = report.clone();
    report.id = destination_id(target, report.id);
    if let Some(report_definition::Content::Dashboard(dashboard)) = &mut report.definition.content {
        for panel in &mut dashboard.panels {
            for action in &mut panel.actions {
                if let Some(report_panel_action::Target::Dashboard(link)) = &mut action.target {
                    link.dashboard_id =
                        destination_id(target, super::store::uuid(&link.dashboard_id)?).to_string();
                }
            }
        }
    }
    Ok(report)
}

pub(crate) async fn lock(
    tx: &mut Transaction<'_, Postgres>,
    target: &str,
    reports: &[ReportContract],
) -> Result<(), Status> {
    let ids = reports
        .iter()
        .map(|report| destination_id(target, report.id))
        .collect::<Vec<_>>();
    sqlx::query("SELECT id FROM analytics_report_assets WHERE id = ANY($1) ORDER BY id FOR UPDATE")
        .bind(ids)
        .fetch_all(&mut **tx)
        .await
        .map_err(super::store::database_error)?;
    Ok(())
}

pub(crate) async fn plan(
    tx: &mut Transaction<'_, Postgres>,
    target: &str,
    reports: &[ReportContract],
) -> Result<Vec<crate::capabilities::BlueprintAction>, Status> {
    use crate::capabilities::contracts::BlueprintActionKind;
    let mut actions = Vec::new();
    for report in reports {
        let report = destination(report, target)?;
        let existing = sqlx::query_as::<_, (String, Json<ReportDefinition>, bool, i64, i64)>(
            "SELECT profile.name, asset.draft, asset.archived, asset.draft_revision, asset.published_version
             FROM analytics_report_assets asset JOIN schemas profile ON profile.id = asset.schema_id WHERE asset.id = $1",
        ).bind(report.id).fetch_optional(&mut **tx).await.map_err(super::store::database_error)?;
        let (action, detail) = match existing {
            None => (
                BlueprintActionKind::Create,
                "import report as an unpublished draft".to_string(),
            ),
            Some((profile, draft, false, revision, published))
                if profile == target && draft.0 == report.definition =>
            {
                (
                    BlueprintActionKind::Reuse,
                    crate::i18n::text_args(
                        "server-detail-aa2c32a5d4a5",
                        &[
                            ("v0", format!("{}", revision)),
                            ("v1", format!("{}", published)),
                        ],
                    ),
                )
            }
            Some(_) => (
                BlueprintActionKind::Conflict,
                "previously imported report was changed or archived".to_string(),
            ),
        };
        actions.push(crate::capabilities::BlueprintAction {
            differences: None,
            action,
            resource: format!(
                "profile/{target}/report/{} ({})",
                report.id,
                reporting::title(&report.definition)
            ),
            detail,
        });
    }
    Ok(actions)
}

pub(crate) async fn import(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    target: &str,
    reports: &[ReportContract],
    actor: Uuid,
) -> Result<(), Status> {
    for report in reports {
        let report = destination(report, target)?;
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM analytics_report_assets WHERE id = $1)",
        )
        .bind(report.id)
        .fetch_one(&mut **tx)
        .await
        .map_err(super::store::database_error)?;
        if exists {
            continue;
        }
        let kind = reporting::asset_kind(&report.definition).map_err(Status::invalid_argument)?;
        sqlx::query(
            "INSERT INTO analytics_report_assets (id, schema_id, kind, draft, draft_revision, created_by, updated_by)
             VALUES ($1, $2, $3, $4, 1, $5, $5)",
        ).bind(report.id).bind(schema_id).bind(i32::from(kind)).bind(Json(report.definition)).bind(actor)
            .execute(&mut **tx).await.map_err(super::store::database_error)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::proto::komp_ac::analytics::{
        ReportDashboardAction, ReportDashboardDefinition, ReportNullPolicy, ReportOrientation,
        ReportPanel, ReportPanelAction, ReportPanelKind, ReportSortOrder,
    };

    fn panel(dataset_id: String) -> ReportPanel {
        ReportPanel {
            dataset_id,
            kind: ReportPanelKind::Table.into(),
            orientation: ReportOrientation::Vertical.into(),
            sort_order: ReportSortOrder::Source.into(),
            null_policy: ReportNullPolicy::Gap.into(),
            ..Default::default()
        }
    }

    fn dashboard(id: Uuid) -> ReportContract {
        ReportContract {
            id,
            definition: ReportDefinition {
                schema_version: 1,
                content: Some(report_definition::Content::Dashboard(
                    ReportDashboardDefinition {
                        title: "Monthly totals".into(),
                        ..Default::default()
                    },
                )),
            },
        }
    }

    #[test]
    fn destination_ids_are_stable_and_dashboard_links_follow_them() {
        let mut report = dashboard(Uuid::new_v4());
        let Some(report_definition::Content::Dashboard(definition)) =
            &mut report.definition.content
        else {
            unreachable!()
        };
        definition.panels.push(ReportPanel {
            actions: vec![ReportPanelAction {
                label: "Open".into(),
                target: Some(report_panel_action::Target::Dashboard(
                    ReportDashboardAction {
                        dashboard_id: report.id.to_string(),
                        bindings: vec![],
                    },
                )),
            }],
            ..Default::default()
        });
        let imported = destination(&report, "other").unwrap();
        assert_eq!(imported, destination(&report, "other").unwrap());
        assert_ne!(imported.id, destination(&report, "third").unwrap().id);
        let Some(report_definition::Content::Dashboard(definition)) = imported.definition.content
        else {
            unreachable!()
        };
        let Some(report_panel_action::Target::Dashboard(link)) =
            &definition.panels[0].actions[0].target
        else {
            unreachable!()
        };
        assert_eq!(link.dashboard_id, imported.id.to_string());
    }

    #[test]
    fn rejects_duplicate_reports_and_external_dataset_references() {
        let mut report = dashboard(Uuid::new_v4());
        assert!(validate(&[report.clone()]).is_ok());
        assert!(validate(&[report.clone(), report.clone()]).is_err());
        let Some(report_definition::Content::Dashboard(definition)) =
            &mut report.definition.content
        else {
            unreachable!()
        };
        definition.panels.push(panel(Uuid::new_v4().to_string()));
        assert!(validate(&[report]).is_err());
    }

    #[sqlx::test(migrations = false)]
    async fn active_reports_round_trip_as_drafts_with_pinned_datasets(pool: sqlx::PgPool) {
        use crate::capabilities::contracts::BlueprintActionKind;
        use common::proto::komp_ac::analytics::{ReportDatasetDefinition, ReportDatasetVersionRef};
        crate::db::MIGRATOR.run(&pool).await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        let actor = Uuid::new_v4();
        sqlx::query("INSERT INTO users (id, username, phone_country) VALUES ($1, 'blueprint-report-test', 'SK')")
            .bind(actor).execute(&mut *tx).await.unwrap();
        let source: i64 =
            sqlx::query_scalar("INSERT INTO schemas (name) VALUES ('report_source') RETURNING id")
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        let target: i64 =
            sqlx::query_scalar("INSERT INTO schemas (name) VALUES ('report_target') RETURNING id")
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        let dataset_id = Uuid::new_v4();
        let dataset = ReportDefinition {
            schema_version: 1,
            content: Some(report_definition::Content::Dataset(
                ReportDatasetDefinition {
                    title: "Pinned totals".into(),
                    sql: "SELECT 1 AS total".into(),
                    ..Default::default()
                },
            )),
        };
        let mut report = dashboard(Uuid::new_v4());
        let Some(report_definition::Content::Dashboard(definition)) =
            &mut report.definition.content
        else {
            unreachable!()
        };
        definition.panels.push(panel(dataset_id.to_string()));
        definition.dataset_versions.push(ReportDatasetVersionRef {
            dataset_id: dataset_id.to_string(),
            version: 1,
        });
        for (id, definition, archived) in [
            (dataset_id, dataset.clone(), true),
            (report.id, report.definition.clone(), false),
        ] {
            sqlx::query("INSERT INTO analytics_report_assets (id, schema_id, kind, draft, draft_revision, archived, created_by, updated_by) VALUES ($1, $2, $3, $4, 1, $5, $6, $6)")
                .bind(id).bind(source).bind(i32::from(reporting::asset_kind(&definition).unwrap()))
                .bind(Json(definition)).bind(archived).bind(actor).execute(&mut *tx).await.unwrap();
        }
        sqlx::query("INSERT INTO analytics_report_versions (asset_id, version, definition, datasets, created_by) VALUES ($1, 1, $2, '[]', $3)")
            .bind(dataset_id).bind(Json(dataset)).bind(actor).execute(&mut *tx).await.unwrap();
        let exported = export(&mut tx, source).await.unwrap();
        assert_eq!(exported.len(), 1);
        let Some(report_definition::Content::Dashboard(definition)) =
            &exported[0].definition.content
        else {
            unreachable!()
        };
        assert!(definition.dataset_versions.is_empty());
        assert_eq!(
            definition.queries[0].definition.as_ref().unwrap().sql,
            "SELECT 1 AS total"
        );
        assert_eq!(
            plan(&mut tx, "report_target", &exported).await.unwrap()[0].action,
            BlueprintActionKind::Create
        );
        import(&mut tx, target, "report_target", &exported, actor)
            .await
            .unwrap();
        let id = destination_id("report_target", report.id);
        let state: (i64, bool, Uuid) = sqlx::query_as("SELECT published_version, archived, created_by FROM analytics_report_assets WHERE id = $1")
            .bind(id).fetch_one(&mut *tx).await.unwrap();
        assert_eq!(state, (0, false, actor));
        assert_eq!(
            plan(&mut tx, "report_target", &exported).await.unwrap()[0].action,
            BlueprintActionKind::Reuse
        );
        import(&mut tx, target, "report_target", &exported, actor)
            .await
            .unwrap();
        let count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM analytics_report_assets WHERE schema_id = $1")
                .bind(target)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert_eq!(count, 1);
        sqlx::query("UPDATE analytics_report_assets SET archived = TRUE WHERE id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await
            .unwrap();
        assert_eq!(
            plan(&mut tx, "report_target", &exported).await.unwrap()[0].action,
            BlueprintActionKind::Conflict
        );
        tx.rollback().await.unwrap();
    }
}
