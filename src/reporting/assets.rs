use super::{ReportingServiceImpl, authorization::Actor, parameters, store};
use common::proto::kompress::analytics::*;
use common::reporting::{self, enum_value};
use sqlx::types::Json;
use tonic::Status;
use uuid::Uuid;

impl ReportingServiceImpl {
    pub(super) async fn snapshots(
        &self,
        profile: &str,
        definition: &ReportDefinition,
        strict: bool,
    ) -> Result<Vec<ReportDatasetSnapshot>, Status> {
        let Some(report_definition::Content::Dashboard(dashboard)) = &definition.content else {
            return Ok(vec![]);
        };
        let mut ids: Vec<_> = reporting::referenced_datasets(dashboard)
            .into_iter()
            .collect();
        ids.extend(dashboard.queries.iter().map(|query| query.key.as_str()));
        ids.sort_unstable();
        ids.dedup();
        let mut snapshots = Vec::with_capacity(ids.len());
        for id in ids {
            if let Some(query) = dashboard.queries.iter().find(|query| query.key == id) {
                snapshots.push(ReportDatasetSnapshot {
                    dataset_id: query.key.clone(),
                    version: 0,
                    definition: query.definition.clone(),
                });
                continue;
            }
            let reference = ReportAssetRef {
                profile_name: profile.into(),
                asset_id: id.into(),
            };
            let asset = match store::load(&self.pool, &reference).await {
                Err(error)
                    if !strict
                        && matches!(
                            error.code(),
                            tonic::Code::NotFound | tonic::Code::InvalidArgument
                        ) =>
                {
                    continue;
                }
                other => other?,
            };
            if asset.archived || asset.published_version == 0 {
                if !strict {
                    continue;
                }
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-2dc026ead7ee",
                ));
            }
            let selected_version = dashboard
                .dataset_versions
                .iter()
                .find(|reference| reference.dataset_id == id)
                .map(|reference| reference.version)
                .filter(|version| *version != 0)
                .unwrap_or(asset.published_version as u64);
            let version = match store::version(&self.pool, &asset, selected_version).await {
                Err(error)
                    if !strict
                        && matches!(
                            error.code(),
                            tonic::Code::NotFound | tonic::Code::InvalidArgument
                        ) =>
                {
                    continue;
                }
                other => other?,
            };
            let Some(report_definition::Content::Dataset(dataset)) = version.definition.0.content
            else {
                if !strict {
                    continue;
                }
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-987fcde3e328",
                ));
            };
            snapshots.push(ReportDatasetSnapshot {
                dataset_id: id.into(),
                version: selected_version,
                definition: Some(dataset),
            });
        }
        if strict {
            reporting::validate_dashboard_datasets(dashboard, &snapshots)
                .map_err(Status::invalid_argument)?;
        }
        Ok(snapshots)
    }

    pub(super) async fn list_assets(
        &self,
        actor: &Actor,
        request: ListReportAssetsRequest,
    ) -> Result<ListReportAssetsResponse, Status> {
        struct Listing {
            id: Uuid,
            kind: i32,
            created_by: Uuid,
            definition: Json<ReportDefinition>,
            datasets: Json<Vec<ReportDatasetSnapshot>>,
            draft_revision: i64,
            published_version: i64,
            archived: bool,
            updated_at: jiff_sqlx::Timestamp,
        }
        let schema_id = store::profile_id(&self.pool, &request.profile_name).await?;
        let rows: Vec<Listing> = sqlx::query_as!(
            Listing,
            r#"SELECT asset.id, asset.kind, asset.created_by,
                CASE WHEN ($2 OR asset.created_by = $4) THEN asset.draft ELSE version.definition END
                    AS "definition!: sqlx::types::Json<ReportDefinition>",
                CASE WHEN ($2 OR asset.created_by = $4) THEN '[]'::jsonb ELSE version.datasets END
                    AS "datasets!: sqlx::types::Json<Vec<ReportDatasetSnapshot>>",
                asset.draft_revision, asset.published_version, asset.archived, asset.updated_at AS "updated_at: jiff_sqlx::Timestamp"
            FROM analytics_report_assets asset
            LEFT JOIN analytics_report_versions version ON version.asset_id = asset.id AND version.version = asset.published_version
            WHERE asset.schema_id = $1 AND ($2 OR asset.created_by = $4 OR version.version IS NOT NULL)
                AND (NOT asset.archived OR ($3 AND ($2 OR asset.created_by = $4)))
            ORDER BY asset.updated_at DESC, asset.id"#,
            schema_id, actor.manage, request.include_retired, actor.id,
        )
            .fetch_all(&self.pool).await.map_err(store::database_error)?;
        let mut assets = vec![];
        for row in rows {
            if !actor.manage && row.created_by != actor.id {
                match self
                    .require_source_access(
                        actor,
                        &request.profile_name,
                        &row.definition,
                        &row.datasets,
                    )
                    .await
                {
                    Ok(()) => (),
                    Err(error)
                        if matches!(
                            error.code(),
                            tonic::Code::PermissionDenied | tonic::Code::FailedPrecondition
                        ) =>
                    {
                        continue;
                    }
                    Err(error) => return Err(error),
                }
            }
            let asset = store::Asset {
                id: row.id,
                created_by: row.created_by,
                schema_id,
                kind: row.kind,
                draft: row.definition,
                draft_revision: row.draft_revision,
                published_version: row.published_version,
                archived: row.archived,
                updated_at: row.updated_at,
            };
            assets.push(store::summary(&asset, &asset.draft, actor)?);
        }
        Ok(ListReportAssetsResponse {
            assets,
            can_manage: actor.manage,
        })
    }

    pub(super) async fn get_asset(
        &self,
        actor: &Actor,
        request: GetReportAssetRequest,
    ) -> Result<ReportAsset, Status> {
        let reference = request.asset.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-7ea4f22928f8")
        })?;
        let mode: ReportReadMode =
            enum_value(request.mode, "report read mode").map_err(Status::invalid_argument)?;
        let asset = store::load(&self.pool, &reference).await?;
        match mode {
            ReportReadMode::Draft => {
                actor.require_edit(&asset)?;
                let snapshots = self
                    .snapshots(&reference.profile_name, &asset.draft, false)
                    .await?;
                store::document(
                    &asset,
                    asset.draft.0.clone(),
                    snapshots,
                    actor,
                    reference.profile_name,
                    0,
                )
            }
            ReportReadMode::Published => {
                let version = self
                    .published_report(actor, &reference.profile_name, &asset)
                    .await?;
                store::document(
                    &asset,
                    version.definition.0,
                    version.datasets.0,
                    actor,
                    reference.profile_name,
                    asset.published_version as u64,
                )
            }
            ReportReadMode::Version => {
                actor.require_edit(&asset)?;
                let version = store::version(&self.pool, &asset, request.version).await?;
                store::document(
                    &asset,
                    version.definition.0,
                    version.datasets.0,
                    actor,
                    reference.profile_name,
                    request.version,
                )
            }
            ReportReadMode::Unspecified => Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-4e87ee2dc48d",
            )),
        }
    }

    pub(super) async fn save_draft(
        &self,
        actor: &Actor,
        request: SaveReportDraftRequest,
    ) -> Result<ReportAsset, Status> {
        let mut reference = request.asset.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-7ea4f22928f8")
        })?;
        let definition = request.definition.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-2ae644f095a6")
        })?;
        reporting::validate_draft(&definition).map_err(Status::invalid_argument)?;
        let kind = reporting::asset_kind(&definition).map_err(Status::invalid_argument)?;
        let schema_id = store::profile_id(&self.pool, &reference.profile_name).await?;
        if reference.asset_id.is_empty() {
            if request.expected_revision != 0 {
                return Err(store::conflict());
            }
            let id = Uuid::new_v4();
            sqlx::query!("INSERT INTO analytics_report_assets (id, schema_id, kind, draft, draft_revision, created_by, updated_by) VALUES ($1, $2, $3, $4, 1, $5, $5)", id, schema_id, i32::from(kind), Json(definition) as _, actor.id)
                .execute(&self.pool).await.map_err(store::database_error)?;
            reference.asset_id = id.to_string();
        } else {
            actor.require_edit(&store::load(&self.pool, &reference).await?)?;
            let changed = sqlx::query!(
                "UPDATE analytics_report_assets SET draft = $1, draft_revision = draft_revision + 1, updated_by = $2, updated_at = now()
                WHERE id = $3 AND schema_id = $4 AND kind = $5 AND draft_revision = $6 AND archived = FALSE",
                Json(definition) as _, actor.id, store::uuid(&reference.asset_id)?, schema_id, i32::from(kind), store::revision(request.expected_revision)?,
            )
                .execute(&self.pool).await.map_err(store::database_error)?;
            if changed.rows_affected() != 1 {
                return Err(store::conflict());
            }
        }
        self.get_asset(
            actor,
            GetReportAssetRequest {
                asset: Some(reference),
                mode: ReportReadMode::Draft.into(),
                version: 0,
            },
        )
        .await
    }

    pub(super) async fn validate_report(
        &self,
        actor: &Actor,
        request: ValidateReportRequest,
    ) -> Result<ReportAsset, Status> {
        let reference = request.asset.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-7ea4f22928f8")
        })?;
        let original = store::load(&self.pool, &reference).await?;
        actor.require_edit(&original)?;
        store::check_revision(&original, request.expected_revision)?;
        if original.archived {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-8a7ecb3ec888",
            ));
        }
        reporting::validate_definition(&original.draft).map_err(Status::invalid_argument)?;
        parameters::validate_defaults(&original.draft, actor.today)?;
        let snapshots = self
            .snapshots(&reference.profile_name, &original.draft, true)
            .await?;
        self.validate_publication(actor, &reference.profile_name, &original.draft, &snapshots)
            .await?;
        store::document(
            &original,
            original.draft.0.clone(),
            snapshots,
            actor,
            reference.profile_name,
            0,
        )
    }

    pub(super) async fn publish(
        &self,
        actor: &Actor,
        request: PublishReportRequest,
    ) -> Result<ReportAsset, Status> {
        actor.require_manage()?;
        let reference = request.asset.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-7ea4f22928f8")
        })?;
        let original = store::load(&self.pool, &reference).await?;
        store::check_revision(&original, request.expected_revision)?;
        if original.archived {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-8a7ecb3ec888",
            ));
        }
        reporting::validate_definition(&original.draft).map_err(Status::invalid_argument)?;
        parameters::validate_defaults(&original.draft, actor.today)?;
        let snapshots = self
            .snapshots(&reference.profile_name, &original.draft, true)
            .await?;
        self.validate_publication(actor, &reference.profile_name, &original.draft, &snapshots)
            .await?;
        let mut tx = self.pool.begin().await.map_err(store::database_error)?;
        let asset = store::lock(&mut tx, &reference).await?;
        store::check_revision(&asset, request.expected_revision)?;
        let next_version = asset.published_version.checked_add(1).ok_or_else(|| {
            crate::i18n::status(tonic::Code::ResourceExhausted, "server-8005f570c34e")
        })?;
        sqlx::query!("INSERT INTO analytics_report_versions (asset_id, version, definition, datasets, created_by) VALUES ($1, $2, $3, $4, $5)", asset.id, next_version, &asset.draft as _, Json(snapshots) as _, actor.id)
            .execute(&mut *tx).await.map_err(store::database_error)?;
        sqlx::query!("UPDATE analytics_report_assets SET published_version = $1, draft_revision = draft_revision + 1, updated_by = $2, updated_at = now() WHERE id = $3", next_version, actor.id, asset.id).execute(&mut *tx).await.map_err(store::database_error)?;
        tx.commit().await.map_err(store::database_error)?;
        self.get_asset(
            actor,
            GetReportAssetRequest {
                asset: Some(reference),
                mode: ReportReadMode::Published.into(),
                version: 0,
            },
        )
        .await
    }

    pub(super) async fn list_versions(
        &self,
        actor: &Actor,
        reference: ReportAssetRef,
    ) -> Result<ListReportVersionsResponse, Status> {
        let asset = store::load(&self.pool, &reference).await?;
        actor.require_edit(&asset)?;
        struct Row {
            version: i64,
            definition: Json<ReportDefinition>,
            created_at: jiff_sqlx::Timestamp,
            created_by: String,
        }
        let rows: Vec<Row> = sqlx::query_as!(
            Row,
            r#"SELECT version.version, version.definition AS "definition: sqlx::types::Json<ReportDefinition>",
                version.created_at AS "created_at: jiff_sqlx::Timestamp", actor.username AS created_by
            FROM analytics_report_versions version JOIN users actor ON actor.id = version.created_by
            WHERE version.asset_id = $1 ORDER BY version.version DESC"#,
            asset.id,
        ).fetch_all(&self.pool).await.map_err(store::database_error)?;
        Ok(ListReportVersionsResponse {
            versions: rows
                .into_iter()
                .map(|row| ReportVersionSummary {
                    version: row.version as u64,
                    title: reporting::title(&row.definition).into(),
                    created_at: row.created_at.to_jiff().to_string(),
                    created_by: row.created_by,
                })
                .collect(),
        })
    }

    pub(super) async fn restore_draft(
        &self,
        actor: &Actor,
        request: RestoreReportDraftRequest,
    ) -> Result<ReportAsset, Status> {
        let reference = request.asset.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-7ea4f22928f8")
        })?;
        let asset = store::load(&self.pool, &reference).await?;
        actor.require_edit(&asset)?;
        let version = store::version(&self.pool, &asset, request.version).await?;
        let mut definition = version.definition.0;
        if let Some(report_definition::Content::Dashboard(dashboard)) = &mut definition.content {
            dashboard.dataset_versions = version
                .datasets
                .0
                .into_iter()
                .filter(|snapshot| {
                    !dashboard
                        .queries
                        .iter()
                        .any(|query| query.key == snapshot.dataset_id)
                })
                .map(|snapshot| ReportDatasetVersionRef {
                    dataset_id: snapshot.dataset_id,
                    version: snapshot.version,
                })
                .collect();
        }
        self.save_draft(
            actor,
            SaveReportDraftRequest {
                asset: Some(reference),
                expected_revision: request.expected_revision,
                definition: Some(definition),
            },
        )
        .await
    }

    pub(super) async fn delete_asset(
        &self,
        actor: &Actor,
        request: DeleteReportAssetRequest,
    ) -> Result<ReportMutationResult, Status> {
        let reference = request.asset.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-7ea4f22928f8")
        })?;
        let asset = store::load(&self.pool, &reference).await?;
        actor.require_edit(&asset)?;
        let deleted = sqlx::query!(
            "DELETE FROM analytics_report_assets WHERE id = $1 AND schema_id = $2 AND draft_revision = $3",
            asset.id,
            asset.schema_id,
            store::revision(request.expected_revision)?,
        )
            .execute(&self.pool).await.map_err(store::database_error)?;
        if deleted.rows_affected() != 1 {
            return Err(store::conflict());
        }
        Ok(ReportMutationResult { success: true })
    }

    /// A retired report leaves active use, its published versions stay.
    pub(super) async fn set_retired(
        &self,
        actor: &Actor,
        request: SetReportRetiredRequest,
    ) -> Result<ReportAsset, Status> {
        let reference = request.asset.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-7ea4f22928f8")
        })?;
        actor.require_edit(&store::load(&self.pool, &reference).await?)?;
        let schema_id = store::profile_id(&self.pool, &reference.profile_name).await?;
        let changed = sqlx::query!(
            "UPDATE analytics_report_assets SET archived = $1, draft_revision = draft_revision + 1, updated_by = $2, updated_at = now()
            WHERE id = $3 AND schema_id = $4 AND draft_revision = $5",
            request.retired, actor.id, store::uuid(&reference.asset_id)?, schema_id, store::revision(request.expected_revision)?,
        )
            .execute(&self.pool).await.map_err(store::database_error)?;
        if changed.rows_affected() != 1 {
            return Err(store::conflict());
        }
        self.get_asset(
            actor,
            GetReportAssetRequest {
                asset: Some(reference),
                mode: ReportReadMode::Draft.into(),
                version: 0,
            },
        )
        .await
    }

    #[cfg(not(feature = "datafusion"))]
    async fn validate_publication(
        &self,
        _actor: &Actor,
        _profile: &str,
        _definition: &ReportDefinition,
        _snapshots: &[ReportDatasetSnapshot],
    ) -> Result<(), Status> {
        Err(crate::i18n::status(
            tonic::Code::Unimplemented,
            "server-ce8cde581e13",
        ))
    }
}
