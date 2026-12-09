use super::authorization::Actor;
use common::proto::kompress::analytics::*;
use common::reporting;
use sqlx::{PgPool, Postgres, Transaction, types::Json};
use tonic::Status;
use uuid::Uuid;

pub(super) struct Asset {
    pub id: Uuid,
    pub schema_id: i64,
    pub created_by: Uuid,
    pub kind: i32,
    pub draft: Json<ReportDefinition>,
    pub draft_revision: i64,
    pub published_version: i64,
    pub archived: bool,
    pub updated_at: jiff_sqlx::Timestamp,
}

pub(super) struct Version {
    pub definition: Json<ReportDefinition>,
    pub datasets: Json<Vec<ReportDatasetSnapshot>>,
}

pub(super) fn database_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Report storage failed: {error}"))
}

pub(super) fn uuid(value: &str) -> Result<Uuid, Status> {
    Uuid::parse_str(value)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-2df57ff71980"))
}

pub(super) fn revision(value: u64) -> Result<i64, Status> {
    i64::try_from(value)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-92968ee597b3"))
}

pub(super) fn conflict() -> Status {
    crate::i18n::status(tonic::Code::Aborted, "server-535f97e7d919")
}

pub(super) fn check_revision(asset: &Asset, expected: u64) -> Result<(), Status> {
    if asset.draft_revision != revision(expected)? {
        return Err(conflict());
    }
    Ok(())
}

pub(super) async fn profile_id(pool: &PgPool, profile: &str) -> Result<i64, Status> {
    if profile.trim().is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-71e5bc0b405d",
        ));
    }
    crate::catalog::repo::profiles::id_by_name(pool, profile)
        .await
        .map_err(database_error)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-999930725d06"))
}

pub(super) async fn load(pool: &PgPool, reference: &ReportAssetRef) -> Result<Asset, Status> {
    sqlx::query_as!(
        Asset,
        r#"SELECT asset.id, asset.schema_id, asset.created_by, asset.kind,
            asset.draft AS "draft: sqlx::types::Json<ReportDefinition>", asset.draft_revision,
            asset.published_version, asset.archived, asset.updated_at AS "updated_at: jiff_sqlx::Timestamp"
        FROM analytics_report_assets asset JOIN schemas profile ON profile.id = asset.schema_id
        WHERE asset.id = $1 AND profile.name = $2"#,
        uuid(&reference.asset_id)?,
        &reference.profile_name,
    )
    .fetch_optional(pool)
    .await
    .map_err(database_error)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-9fe6bee2613e"))
}

pub(super) async fn lock(
    tx: &mut Transaction<'_, Postgres>,
    reference: &ReportAssetRef,
) -> Result<Asset, Status> {
    sqlx::query_as!(
        Asset,
        r#"SELECT asset.id, asset.schema_id, asset.created_by, asset.kind,
            asset.draft AS "draft: sqlx::types::Json<ReportDefinition>", asset.draft_revision,
            asset.published_version, asset.archived, asset.updated_at AS "updated_at: jiff_sqlx::Timestamp"
        FROM analytics_report_assets asset JOIN schemas profile ON profile.id = asset.schema_id
        WHERE asset.id = $1 AND profile.name = $2 FOR UPDATE OF asset"#,
        uuid(&reference.asset_id)?,
        &reference.profile_name,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(database_error)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-9fe6bee2613e"))
}

pub(super) async fn version(pool: &PgPool, asset: &Asset, version: u64) -> Result<Version, Status> {
    sqlx::query_as!(
        Version,
        r#"SELECT definition AS "definition: sqlx::types::Json<ReportDefinition>",
                  datasets AS "datasets: sqlx::types::Json<Vec<ReportDatasetSnapshot>>"
           FROM analytics_report_versions WHERE asset_id = $1 AND version = $2"#,
        asset.id,
        revision(version)?,
    )
    .fetch_optional(pool)
    .await
    .map_err(database_error)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-2f4d4b872c97"))
}

pub(super) async fn published(pool: &PgPool, asset: &Asset) -> Result<Version, Status> {
    if asset.archived || asset.published_version == 0 {
        return Err(crate::i18n::status(
            tonic::Code::NotFound,
            "server-89b2c5852b89",
        ));
    }
    let version = version(pool, asset, asset.published_version as u64).await?;
    Ok(version)
}

pub(super) fn summary(
    asset: &Asset,
    definition: &ReportDefinition,
    actor: &Actor,
) -> Result<ReportAssetSummary, Status> {
    Ok(ReportAssetSummary {
        id: asset.id.to_string(),
        can_edit: actor.can_edit(asset),
        title: reporting::title(definition).into(),
        description: reporting::description(definition).into(),
        kind: reporting::asset_kind(definition)
            .map_err(Status::failed_precondition)?
            .into(),
        draft_revision: asset.draft_revision as u64,
        published_version: asset.published_version as u64,
        archived: asset.archived,
        updated_at: asset.updated_at.to_jiff().to_string(),
    })
}

pub(super) fn document(
    asset: &Asset,
    definition: ReportDefinition,
    datasets: Vec<ReportDatasetSnapshot>,
    actor: &Actor,
    profile: String,
    version: u64,
) -> Result<ReportAsset, Status> {
    let summary = summary(asset, &definition, actor)?;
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

    #[test]
    fn authorized_documents_keep_sql_for_temporary_editing() {
        let query = ReportDatasetDefinition {
            sql: "SELECT private_amount FROM private_table".into(),
            columns: vec![ReportDatasetColumn {
                key: "amount".into(),
                label: "Amount".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let definition = ReportDefinition {
            schema_version: 1,
            content: Some(report_definition::Content::Dashboard(
                ReportDashboardDefinition {
                    title: "Sales".into(),
                    queries: vec![ReportQuery {
                        key: "sales".into(),
                        definition: Some(query.clone()),
                    }],
                    ..Default::default()
                },
            )),
        };
        let asset = Asset {
            id: Uuid::new_v4(),
            schema_id: 1,
            created_by: Uuid::new_v4(),
            kind: ReportAssetKind::Dashboard.into(),
            draft: Json(definition.clone()),
            draft_revision: 1,
            published_version: 1,
            archived: false,
            updated_at: jiff::Timestamp::UNIX_EPOCH.into(),
        };
        let actor = Actor {
            id: Uuid::new_v4(),
            role: "viewer".into(),
            manage: false,
            today: jiff::civil::Date::new(2026, 9, 16).unwrap(),
        };
        let result = document(
            &asset,
            definition,
            vec![ReportDatasetSnapshot {
                dataset_id: "sales".into(),
                version: 0,
                definition: Some(query),
            }],
            &actor,
            "profile".into(),
            1,
        )
        .unwrap();
        let Some(report_definition::Content::Dashboard(dashboard)) =
            result.definition.unwrap().content
        else {
            panic!("Expected dashboard");
        };
        assert_eq!(
            dashboard.queries[0].definition.as_ref().unwrap().sql,
            "SELECT private_amount FROM private_table"
        );
        let dataset = result.datasets[0].definition.as_ref().unwrap();
        assert_eq!(dataset.sql, "SELECT private_amount FROM private_table");
        assert_eq!(dataset.columns[0].key, "amount");
    }
}
