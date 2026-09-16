use super::authorization::Actor;
use common::proto::komp_ac::analytics::*;
use common::reporting;
use sqlx::{PgPool, Postgres, Transaction, types::Json};
use tonic::Status;
use uuid::Uuid;

#[derive(sqlx::FromRow)]
pub(super) struct Asset {
    pub id: Uuid,
    pub schema_id: i64,
    pub kind: i32,
    pub draft: Json<ReportDefinition>,
    pub draft_revision: i64,
    pub published_version: i64,
    pub archived: bool,
    pub updated_at: String,
}

#[derive(sqlx::FromRow)]
pub(super) struct Version {
    pub definition: Json<ReportDefinition>,
    pub datasets: Json<Vec<ReportDatasetSnapshot>>,
}

pub(super) fn database_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Report storage failed: {error}"))
}

pub(super) fn uuid(value: &str) -> Result<Uuid, Status> {
    Uuid::parse_str(value).map_err(|_| Status::invalid_argument("Invalid report identifier"))
}

pub(super) fn revision(value: u64) -> Result<i64, Status> {
    i64::try_from(value)
        .map_err(|_| Status::invalid_argument("Report revision is outside the supported range"))
}

pub(super) fn conflict() -> Status {
    Status::aborted("This report changed in another session. Reload it before saving.")
}

pub(super) fn check_revision(asset: &Asset, expected: u64) -> Result<(), Status> {
    if asset.draft_revision != revision(expected)? {
        return Err(conflict());
    }
    Ok(())
}

pub(super) async fn profile_id(pool: &PgPool, profile: &str) -> Result<i64, Status> {
    if profile.trim().is_empty() {
        return Err(Status::invalid_argument("A profile is required"));
    }
    sqlx::query_scalar("SELECT id FROM schemas WHERE name = $1")
        .bind(profile)
        .fetch_optional(pool)
        .await
        .map_err(database_error)?
        .ok_or_else(|| Status::not_found("Profile not found"))
}

pub(super) async fn load(pool: &PgPool, reference: &ReportAssetRef) -> Result<Asset, Status> {
    sqlx::query_as(
        "SELECT asset.id, asset.schema_id, asset.kind, asset.draft, asset.draft_revision,
            asset.published_version, asset.archived, asset.updated_at::text AS updated_at
        FROM analytics_report_assets asset JOIN schemas profile ON profile.id = asset.schema_id
        WHERE asset.id = $1 AND profile.name = $2",
    )
    .bind(uuid(&reference.asset_id)?)
    .bind(&reference.profile_name)
    .fetch_optional(pool)
    .await
    .map_err(database_error)?
    .ok_or_else(|| Status::not_found("Report not found in this profile"))
}

pub(super) async fn lock(
    tx: &mut Transaction<'_, Postgres>,
    reference: &ReportAssetRef,
) -> Result<Asset, Status> {
    sqlx::query_as(
        "SELECT asset.id, asset.schema_id, asset.kind, asset.draft, asset.draft_revision,
            asset.published_version, asset.archived, asset.updated_at::text AS updated_at
        FROM analytics_report_assets asset JOIN schemas profile ON profile.id = asset.schema_id
        WHERE asset.id = $1 AND profile.name = $2 FOR UPDATE OF asset",
    )
    .bind(uuid(&reference.asset_id)?)
    .bind(&reference.profile_name)
    .fetch_optional(&mut **tx)
    .await
    .map_err(database_error)?
    .ok_or_else(|| Status::not_found("Report not found in this profile"))
}

pub(super) async fn version(pool: &PgPool, asset: &Asset, version: u64) -> Result<Version, Status> {
    sqlx::query_as("SELECT definition, datasets FROM analytics_report_versions WHERE asset_id = $1 AND version = $2")
        .bind(asset.id).bind(revision(version)?).fetch_optional(pool).await.map_err(database_error)?
        .ok_or_else(|| Status::not_found("Published report version not found"))
}

pub(super) async fn published(
    pool: &PgPool,
    asset: &Asset,
    actor: &Actor,
) -> Result<Version, Status> {
    if asset.archived || asset.published_version == 0 {
        return Err(Status::not_found("Published report not found"));
    }
    let version = version(pool, asset, asset.published_version as u64).await?;
    actor.require(&version.definition, ReportCapability::View)?;
    Ok(version)
}

pub(super) fn summary(
    asset: &Asset,
    definition: &ReportDefinition,
    actor: &Actor,
) -> Result<ReportAssetSummary, Status> {
    let mut capabilities: Vec<_> = actor
        .capabilities(definition)?
        .into_iter()
        .map(i32::from)
        .collect();
    capabilities.sort_unstable();
    Ok(ReportAssetSummary {
        id: asset.id.to_string(),
        title: reporting::title(definition).into(),
        description: reporting::description(definition).into(),
        kind: reporting::asset_kind(definition)
            .map_err(Status::failed_precondition)?
            .into(),
        draft_revision: asset.draft_revision as u64,
        published_version: asset.published_version as u64,
        archived: asset.archived,
        updated_at: asset.updated_at.clone(),
        capabilities,
    })
}

pub(super) fn document(
    asset: &Asset,
    mut definition: ReportDefinition,
    mut datasets: Vec<ReportDatasetSnapshot>,
    actor: &Actor,
    profile: String,
    version: u64,
) -> Result<ReportAsset, Status> {
    let summary = summary(asset, &definition, actor)?;
    if !actor.manage {
        if let Some(report_definition::Content::Dashboard(dashboard)) = &mut definition.content {
            dashboard.grants.clear();
            dashboard.queries.clear();
        }
        for snapshot in &mut datasets {
            if let Some(definition) = &mut snapshot.definition {
                definition.sql.clear();
            }
        }
    }
    Ok(ReportAsset {
        summary: Some(summary),
        definition: Some(definition),
        datasets,
        profile_name: profile,
        version,
    })
}

#[cfg(test)]
mod authoring_tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn viewer_documents_remove_embedded_sql_and_grants_but_keep_result_metadata() {
        let query = ReportDatasetDefinition { sql: "SELECT private_amount FROM private_table".into(),
            columns: vec![ReportDatasetColumn { key: "amount".into(), label: "Amount".into(), ..Default::default() }],
            ..Default::default() };
        let definition = ReportDefinition { schema_version: 1, content: Some(report_definition::Content::Dashboard(
            ReportDashboardDefinition { title: "Sales".into(), queries: vec![ReportQuery { key: "sales".into(), definition: Some(query.clone()) }],
                grants: vec![ReportGrant { subject: Some(report_grant::Subject::Role("viewer".into())), capabilities: vec![ReportCapability::View.into()] }],
                ..Default::default() }
        )) };
        let asset = Asset { id: Uuid::new_v4(), schema_id: 1, kind: ReportAssetKind::Dashboard.into(), draft: Json(definition.clone()),
            draft_revision: 1, published_version: 1, archived: false, updated_at: String::new() };
        let actor = Actor { id: Uuid::new_v4(), role: "viewer".into(), roles: HashSet::from(["viewer".into()]), manage: false,
            today: jiff::civil::Date::new(2026, 9, 16).unwrap() };
        let result = document(&asset, definition, vec![ReportDatasetSnapshot { dataset_id: "sales".into(), version: 0, definition: Some(query) }],
            &actor, "profile".into(), 1).unwrap();
        let Some(report_definition::Content::Dashboard(dashboard)) = result.definition.unwrap().content else { panic!("Expected dashboard"); };
        assert!(dashboard.queries.is_empty());
        assert!(dashboard.grants.is_empty());
        let dataset = result.datasets[0].definition.as_ref().unwrap();
        assert!(dataset.sql.is_empty());
        assert_eq!(dataset.columns[0].key, "amount");
    }
}
