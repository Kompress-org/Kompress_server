use common::proto::komp_ac::document_data::document_data_service_server::DocumentDataService;
use common::proto::komp_ac::document_data::*;
use sqlx::PgPool;
use tonic::{Request, Response, Status};

use super::{repo, templates};
use crate::auth::{jwt::Claims, rbac};

pub struct DocumentDataServiceImpl {
    pub db_pool: PgPool,
}

fn actor<T>(request: &Request<T>) -> Option<uuid::Uuid> {
    request
        .extensions()
        .get::<Claims>()
        .map(|claims| claims.sub)
}

async fn may_read_sources(
    pool: &PgPool,
    role: &str,
    sources: &[SourceRecord],
) -> Result<bool, Status> {
    if sources.is_empty() {
        return Ok(false);
    }
    for source in sources {
        if !rbac::may_read_table(pool, role, &source.profile_name, &source.table_name).await? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn data(json: &str) -> Result<serde_json::Value, Status> {
    if json.len() > 16 * 1024 * 1024 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-163648e66e5c",
        ));
    }
    let value: serde_json::Value = serde_json::from_str(json).map_err(|error| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-46bf15c8a28c",
            &[("detail0", format!("{}", error))],
        )
    })?;
    if !value.is_object() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-c30f064b81f6",
        ));
    }
    Ok(value)
}

#[tonic::async_trait]
impl DocumentDataService for DocumentDataServiceImpl {
    async fn register_document_template(
        &self,
        request: Request<RegisterDocumentTemplateRequest>,
    ) -> Result<Response<RegisterDocumentTemplateResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let created_by = actor(&request);
        let request = request.into_inner();
        let format = super::DocumentFormat::try_from(request.format)?;
        format.fields(&request.template_source)?;
        format.validate_renderer(&request.renderer_version)?;
        let version = templates::register_document_template_version(
            &self.db_pool,
            templates::DocumentTemplateVersionInput {
                template_name: request.template_name,
                input_table_name: request.input_table_name,
                format,
                source_code: request.template_source,
                renderer_version: request.renderer_version,
                created_by,
            },
        )
        .await
        .map_err(repo::status)?;
        Ok(Response::new(RegisterDocumentTemplateResponse {
            template_version: Some(template_version_to_proto(version)?),
        }))
    }

    async fn list_document_templates(
        &self,
        request: Request<ListDocumentTemplatesRequest>,
    ) -> Result<Response<ListDocumentTemplatesResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let request = request.into_inner();
        let format = super::DocumentFormat::try_from(request.format)?;
        let versions = templates::list_document_templates(
            &self.db_pool,
            format,
            &request.search,
            if request.limit == 0 {
                200
            } else {
                request.limit.into()
            },
        )
        .await
        .map_err(repo::status)?;
        Ok(Response::new(ListDocumentTemplatesResponse {
            templates: versions
                .into_iter()
                .map(template_version_to_proto)
                .collect::<Result<_, _>>()?,
        }))
    }

    async fn list_enabled_document_templates(
        &self,
        request: Request<ListEnabledDocumentTemplatesRequest>,
    ) -> Result<Response<ListDocumentTemplatesResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let request = request.into_inner();
        let versions =
            templates::list_enabled_document_templates(&self.db_pool, &request.profile_name)
                .await
                .map_err(repo::status)?;
        let mut visible = Vec::new();
        for version in versions {
            if !rbac::may_read_table(
                &self.db_pool,
                &role,
                &request.profile_name,
                &version.input_table_name,
            )
            .await?
            {
                continue;
            }
            let bindings = templates::list_document_template_field_bindings(
                &self.db_pool,
                &request.profile_name,
                version.id,
            )
            .await
            .map_err(repo::status)?;
            let mut readable = true;
            for binding in &bindings {
                if let Some(id) = binding.source_table_definition_id {
                    if !rbac::may_read_table_definition(&self.db_pool, &role, id).await? {
                        readable = false;
                        break;
                    }
                }
            }
            if !readable {
                continue;
            }
            let mut version = template_version_to_proto(version)?;
            version.field_bindings = bindings
                .into_iter()
                .map(|binding| DocumentTemplateFieldBinding {
                    field_path: binding.field_path,
                    collection_path: binding.collection_path,
                    column_name: binding.column_name,
                    source_table_name: binding.source_table_name,
                    source_column_name: binding.source_column_name,
                    source_profile_name: binding.source_profile_name,
                })
                .collect();
            visible.push(version);
        }
        Ok(Response::new(ListDocumentTemplatesResponse {
            templates: visible,
        }))
    }

    async fn save_document(
        &self,
        request: Request<SaveDocumentRequest>,
    ) -> Result<Response<SaveDocumentResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let created_by = actor(&request);
        let request = request.into_inner();
        if !may_read_sources(&self.db_pool, &role, &request.source_records).await? {
            return Err(crate::i18n::status(
                tonic::Code::PermissionDenied,
                "server-1888a4035671",
            ));
        }
        let result = repo::generate_document(
            &self.db_pool,
            repo::GeneratedDocumentInput {
                profile_name: request.profile_name,
                source_records: request.source_records,
                template_name: request.template_name,
                expected_template_version_id: request.expected_template_version_id,
                data: data(&request.data_json)?,
                created_by,
            },
        )
        .await
        .map_err(repo::status)?;
        Ok(Response::new(SaveDocumentResponse {
            document_id: result.snapshot.document_run_id,
            snapshot_id: result.snapshot.id,
            version_number: result.snapshot.version_number,
            template_version_id: result.template_version.id,
            template_version: result.template_version.version,
        }))
    }

    async fn update_document(
        &self,
        request: Request<UpdateDocumentRequest>,
    ) -> Result<Response<UpdateDocumentResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let changed_by = actor(&request);
        let request = request.into_inner();
        self.require_document(&role, &request.profile_name, request.document_id)
            .await?;
        let snapshot = repo::save_snapshot_version(
            &self.db_pool,
            repo::DocumentDataSnapshotInput {
                profile_name: request.profile_name,
                document_run_id: request.document_id,
                expected_version_number: request.expected_version_number,
                data: data(&request.data_json)?,
                changed_by,
            },
        )
        .await
        .map_err(repo::status)?;
        Ok(Response::new(UpdateDocumentResponse {
            document_id: snapshot.document_run_id,
            snapshot_id: snapshot.id,
            version_number: snapshot.version_number,
        }))
    }

    async fn render_text_document(
        &self,
        request: Request<RenderTextDocumentRequest>,
    ) -> Result<Response<RenderTextDocumentResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let request = request.into_inner();
        self.require_document(&role, &request.profile_name, request.document_id)
            .await?;
        let (text, data_sha256) = repo::render_text_document(
            &self.db_pool,
            &request.profile_name,
            request.document_id,
            request.expected_version_number,
        )
        .await
        .map_err(repo::status)?;
        Ok(Response::new(RenderTextDocumentResponse {
            text,
            data_sha256,
            renderer_version: crate::modules::documents_text::template::VERSION.into(),
        }))
    }

    async fn finalize_document(
        &self,
        request: Request<FinalizeDocumentRequest>,
    ) -> Result<Response<FinalizeDocumentResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let finalized_by = actor(&request);
        let request = request.into_inner();
        self.require_document(&role, &request.profile_name, request.document_id)
            .await?;
        let (archive_id, output_sha256) = repo::finalize_document(
            &self.db_pool,
            repo::FinalizeDocumentInput {
                profile_name: request.profile_name,
                document_run_id: request.document_id,
                expected_version_number: request.expected_version_number,
                rendered_output: request.rendered_output,
                renderer_version: request.renderer_version,
                finalized_by,
            },
        )
        .await
        .map_err(repo::status)?;
        Ok(Response::new(FinalizeDocumentResponse {
            archive_id,
            output_sha256,
        }))
    }

    async fn get_documents(
        &self,
        request: Request<GetDocumentsRequest>,
    ) -> Result<Response<GetDocumentsResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let request = request.into_inner();
        let snapshots = repo::list_documents(
            &self.db_pool,
            &request.profile_name,
            request.template_name.as_deref(),
            request.source_profile_name.as_deref(),
            request.source_table_name.as_deref(),
            if request.limit == 0 {
                200
            } else {
                request.limit.into()
            },
        )
        .await
        .map_err(repo::status)?;
        let mut documents = Vec::new();
        for snapshot in snapshots {
            if request.schema_id.is_some_and(|id| id != snapshot.schema_id) {
                continue;
            }
            if may_read_sources(&self.db_pool, &role, &snapshot.source_records).await? {
                documents.push(snapshot_to_document(snapshot));
            }
        }
        Ok(Response::new(GetDocumentsResponse { documents }))
    }

    async fn get_document(
        &self,
        request: Request<GetDocumentRequest>,
    ) -> Result<Response<GetDocumentResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let request = request.into_inner();
        let snapshot = repo::get_latest_snapshot_for_run(
            &self.db_pool,
            &request.profile_name,
            request.document_id,
        )
        .await
        .map_err(repo::status)?;
        Ok(Response::new(GetDocumentResponse {
            document: self.visible_document(&role, snapshot).await?,
        }))
    }

    async fn get_document_version(
        &self,
        request: Request<GetDocumentVersionRequest>,
    ) -> Result<Response<GetDocumentVersionResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let request = request.into_inner();
        let snapshot = repo::get_snapshot_version_for_run(
            &self.db_pool,
            &request.profile_name,
            request.document_id,
            Some(request.version_number),
        )
        .await
        .map_err(repo::status)?;
        Ok(Response::new(GetDocumentVersionResponse {
            document: self.visible_document(&role, snapshot).await?,
        }))
    }

    async fn get_document_template_version(
        &self,
        request: Request<GetDocumentTemplateVersionRequest>,
    ) -> Result<Response<GetDocumentTemplateVersionResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let request = request.into_inner();
        let snapshot = repo::get_latest_snapshot_for_run(
            &self.db_pool,
            &request.profile_name,
            request.document_id,
        )
        .await
        .map_err(repo::status)?;
        let mut version = None;
        if let Some(snapshot) = snapshot {
            if snapshot.template_version_id == request.template_version_id
                && may_read_sources(&self.db_pool, &role, &snapshot.source_records).await?
            {
                version = templates::get_document_template_version(
                    &self.db_pool,
                    &request.profile_name,
                    request.template_version_id,
                )
                .await
                .map_err(repo::status)?
                .map(template_version_to_proto)
                .transpose()?;
            }
        }
        Ok(Response::new(GetDocumentTemplateVersionResponse {
            template_version: version,
        }))
    }

    async fn get_archived_document(
        &self,
        request: Request<GetArchivedDocumentRequest>,
    ) -> Result<Response<GetArchivedDocumentResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let request = request.into_inner();
        let archive =
            repo::get_archived_document(&self.db_pool, &request.profile_name, request.archive_id)
                .await
                .map_err(repo::status)?;
        let document = match archive {
            Some(archive)
                if may_read_sources(&self.db_pool, &role, &archive.snapshot.source_records)
                    .await? =>
            {
                Some(ArchivedDocument {
                    id: archive.id,
                    document: Some(snapshot_to_document(archive.snapshot)),
                    template_version: Some(template_version_to_proto(archive.template_version)?),
                    format: DocumentFormat::from(archive.format).into(),
                    output: archive.output,
                    output_sha256: archive.output_sha256,
                    finalized_at: archive.finalized_at.to_string(),
                })
            }
            _ => None,
        };
        Ok(Response::new(GetArchivedDocumentResponse { document }))
    }
}

impl DocumentDataServiceImpl {
    async fn require_document(&self, role: &str, profile: &str, run: i64) -> Result<(), Status> {
        let snapshot = repo::get_latest_snapshot_for_run(&self.db_pool, profile, run)
            .await
            .map_err(repo::status)?
            .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-2717993aecde"))?;
        if !may_read_sources(&self.db_pool, role, &snapshot.source_records).await? {
            return Err(crate::i18n::status(
                tonic::Code::PermissionDenied,
                "server-1888a4035671",
            ));
        }
        Ok(())
    }

    async fn visible_document(
        &self,
        role: &str,
        snapshot: Option<repo::DocumentDataSnapshotRow>,
    ) -> Result<Option<Document>, Status> {
        match snapshot {
            Some(snapshot)
                if may_read_sources(&self.db_pool, role, &snapshot.source_records).await? =>
            {
                Ok(Some(snapshot_to_document(snapshot)))
            }
            _ => Ok(None),
        }
    }
}

fn snapshot_to_document(snapshot: repo::DocumentDataSnapshotRow) -> Document {
    Document {
        snapshot_id: snapshot.id,
        document_id: snapshot.document_run_id,
        schema_id: snapshot.schema_id,
        profile_name: snapshot.profile_name,
        source_records: snapshot.source_records,
        data_json: snapshot.data.to_string(),
        change_kind: DocumentDataChangeKind::from(snapshot.change_kind).into(),
        version_number: snapshot.version_number,
        created_at: snapshot.created_at.to_string(),
        updated_at: snapshot.updated_at.to_string(),
        template_version_id: snapshot.template_version_id,
        data_sha256: snapshot.data_sha256,
        archive_id: snapshot.archive_id,
        state: match snapshot.state {
            repo::DocumentState::Draft => DocumentState::Draft,
            repo::DocumentState::Finalized => DocumentState::Finalized,
        }
        .into(),
    }
}

pub(crate) fn template_version_to_proto(
    version: templates::DocumentTemplateVersionRow,
) -> Result<DocumentTemplateVersion, Status> {
    let field_paths = version.format.fields(&version.source_code)?;
    Ok(DocumentTemplateVersion {
        id: version.id,
        template_id: version.template_id,
        template_name: version.template_name,
        version: version.version,
        source_code: version.source_code,
        source_sha256: version.source_sha256,
        renderer_version: version.renderer_version,
        created_at: version.created_at.to_string(),
        input_table_name: version.input_table_name,
        field_paths,
        field_bindings: Vec::new(),
        format: DocumentFormat::from(version.format).into(),
    })
}
