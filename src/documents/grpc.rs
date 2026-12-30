use common::proto::kompress::common::Empty;
use common::proto::kompress::document_data::document_data_service_server::DocumentDataService;
use common::proto::kompress::document_data::*;
use sqlx::PgPool;
use std::collections::HashMap;
use tonic::{Request, Response, Status};

use super::{repo, templates};
use crate::auth::{jwt::Claims, rbac};

pub struct DocumentDataServiceImpl {
    pub db_pool: crate::db::DatabaseContext,
}

fn actor<T>(request: &Request<T>) -> Option<uuid::Uuid> {
    request
        .extensions()
        .get::<Claims>()
        .map(|claims| claims.sub)
}

pub(crate) async fn may_read_sources(
    pool: &PgPool,
    role: &str,
    sources: &[SourceRecord],
) -> Result<bool, Status> {
    if sources.is_empty() {
        return Ok(false);
    }
    for source in sources {
        if !rbac::may_read_table_definition(pool, role, source.table_def_id).await? {
            return Ok(false);
        }
    }
    Ok(true)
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
        let pdf_layout = request.pdf_layout.map(common::text_pdf::TextPdfLayout::try_from)
            .transpose().map_err(templates::pdf_layout_status)?;
        templates::validate_pdf_layout(format, pdf_layout.as_ref())?;
        let version = templates::register_document_template_version(
            &self.db_pool,
            templates::DocumentTemplateVersionInput {
                template_name: request.template_name,
                input_table_name: request.input_table_name,
                format,
                source_code: request.template_source,
                renderer_version: request.renderer_version,
                pdf_layout,
                created_by,
            },
        )
        .await
        .map_err(repo::status)?;
        Ok(Response::new(RegisterDocumentTemplateResponse {
            template_version: Some(template_version_to_proto(version, None)?),
        }))
    }

    async fn save_profile_document_template(
        &self,
        request: Request<SaveProfileDocumentTemplateRequest>,
    ) -> Result<Response<RegisterDocumentTemplateResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor = rbac::claims(&request)?.sub;
        let saved = templates::save_profile(&self.db_pool, &role, actor, request.into_inner()).await?;
        Ok(Response::new(RegisterDocumentTemplateResponse {
            template_version: Some(template_version_to_proto(saved, Some(actor))?),
        }))
    }

    async fn delete_profile_document_template(
        &self,
        request: Request<DeleteProfileDocumentTemplateRequest>,
    ) -> Result<Response<Empty>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor = actor(&request);
        let request = request.into_inner();
        templates::remove(&self.db_pool, &role, actor, Some(&request.profile_name), request.expected_template_version_id,
            Some(ReviewDocumentTemplateDeletionResponse {
                deletion_tables: Vec::new(),
                retained_tables: request.expected_retained_tables,
                preview_snapshot_ids: request.expected_preview_snapshot_ids,
            }),
        ).await?;
        Ok(Response::new(Empty {}))
    }

    async fn review_document_template_deletion(
        &self,
        request: Request<ReviewDocumentTemplateDeletionRequest>,
    ) -> Result<Response<ReviewDocumentTemplateDeletionResponse>, Status> {
        let profile = request.get_ref().profile_name.as_deref();
        if profile.is_none() {
            rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        }
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let review = templates::remove(
            &self.db_pool, &role, actor(&request), profile, request.get_ref().expected_template_version_id, None,
        ).await?;
        Ok(Response::new(review))
    }

    async fn delete_document_template(
        &self,
        request: Request<DeleteDocumentTemplateRequest>,
    ) -> Result<Response<Empty>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let actor = actor(&request);
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let request = request.into_inner();
        templates::remove(&self.db_pool, &role, actor, None, request.expected_template_version_id,
            Some(ReviewDocumentTemplateDeletionResponse {
                deletion_tables: request.expected_deletion_tables,
                retained_tables: request.expected_retained_tables,
                preview_snapshot_ids: Vec::new(),
            }),
        ).await?;
        Ok(Response::new(Empty {}))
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
                .map(|v| template_version_to_proto(v, None))
                .collect::<Result<_, _>>()?,
        }))
    }

    async fn list_enabled_document_templates(
        &self,
        request: Request<ListEnabledDocumentTemplatesRequest>,
    ) -> Result<Response<ListDocumentTemplatesResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor = actor(&request);
        let request = request.into_inner();
        let versions =
            templates::list_enabled_document_templates(&self.db_pool, &request.profile_name)
                .await
                .map_err(repo::status)?;
        let mut visible = Vec::new();
        let schema_id = crate::catalog::shared::table_resolution::require_data_scope(&self.db_pool, &request.profile_name).await?;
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
            let attachment = repo::saved_attachment(
                &mut *self.db_pool.acquire().await.map_err(crate::error::database)?, schema_id, version.id,
            ).await?;
            let mut sources: std::collections::HashSet<_> = bindings.iter()
                .flat_map(|binding| binding.source_tables.iter().copied())
                .collect();
            sources.extend(repo::bound_tables(&self.db_pool, schema_id, version.id).await?);
            for id in sources {
                if !rbac::may_read_table_definition(&self.db_pool, &role, id).await? {
                    readable = false;
                    break;
                }
            }
            if !readable {
                if attachment.is_some() && version.profile_id.is_none() {
                    // Keep the record button so opening it can explain the denial.
                    visible.push(DocumentTemplateVersion {
                        id: version.id, template_name: version.template_name,
                        input_table_name: version.input_table_name, format: DocumentFormat::from(version.format).into(),
                        ..Default::default()
                    });
                }
                continue;
            }
            let mut version = template_version_to_proto(version, actor)?;
            version.lost_fields = version.field_paths.iter()
                .filter(|path| match bindings.iter().find(|binding| binding.field_path == **path) {
                    Some(binding) => binding.broken,
                    None => attachment.is_some(),
                })
                .chain(attachment.iter().flat_map(|saved| &saved.lost_lists))
                .cloned().collect();
            version.existing_tables = attachment.map(|saved| saved.tables);
            if version.existing_tables.is_none() && version.lost_fields.is_empty() {
                version.generated_tables = super::table_definition::generated_tables(&self.db_pool, schema_id, version.id).await?;
            }
            version.issue_closure = super::issue::read(
                &mut *self.db_pool.acquire().await.map_err(crate::error::database)?, schema_id, version.template_id,
            ).await?;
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

    async fn prepare_document(
        &self,
        request: Request<PrepareDocumentRequest>,
    ) -> Result<Response<PrepareDocumentResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let prepared = super::autogenerate::prepare_document(&self.db_pool, &role, request.into_inner())
            .await
            .map_err(repo::status)?;
        Ok(Response::new(prepared))
    }

    async fn get_record_document(
        &self,
        request: Request<PrepareDocumentRequest>,
    ) -> Result<Response<GetDocumentResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor = actor(&request);
        let request = request.into_inner();
        let profile = request.profile_name.clone();
        let snapshot = repo::record_document(&self.db_pool, &role, actor, request).await?;
        let found = snapshot.is_some();
        let document = self.visible_document(&role, &profile, snapshot).await?;
        if found && document.is_none() {
            return Err(crate::i18n::status(tonic::Code::PermissionDenied, "server-1888a4035671"));
        }
        Ok(Response::new(GetDocumentResponse { document }))
    }

    async fn refresh_document_draft(
        &self,
        request: Request<RefreshDocumentDraftRequest>,
    ) -> Result<Response<GetDocumentResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor = actor(&request);
        let RefreshDocumentDraftRequest { revision, apply_template_version_id } = request.into_inner();
        let request = revision.ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-22104cfc3a60"))?;
        match self.require_edit(&role, &request.profile_name, request.document_id, request.expected_version_number, apply_template_version_id).await {
            Ok(_) => {}
            // Opening an issue also asks for a possible working draft. Once detached or
            // without one of its columns, a template has no live inputs. Keep the last issued edition.
            Err(error) if apply_template_version_id.is_none() && error.code() == tonic::Code::FailedPrecondition => {
                let Some(issue) = repo::last_issue(&self.db_pool, &request.profile_name, request.document_id)
                    .await.map_err(repo::status)? else { return Err(error) };
                let document = self.visible_document(&role, &request.profile_name, Some(issue)).await?;
                return Ok(Response::new(GetDocumentResponse { document }));
            }
            Err(error) => return Err(error),
        }
        let profile = request.profile_name.clone();
        let draft = repo::refresh_document_draft(&self.db_pool, request.into(), apply_template_version_id, actor)
            .await.map_err(repo::status)?;
        Ok(Response::new(GetDocumentResponse { document: self.visible_document(&role, &profile, Some(draft)).await? }))
    }

    async fn discard_document_draft(
        &self,
        request: Request<DocumentRevisionRequest>,
    ) -> Result<Response<GetDocumentResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let request = request.into_inner();
        self.require_edit(&role, &request.profile_name, request.document_id, request.expected_version_number, None).await?;
        let profile = request.profile_name.clone();
        let issued = repo::discard_document_draft(&self.db_pool, request.into())
            .await.map_err(repo::status)?;
        Ok(Response::new(GetDocumentResponse { document: self.visible_document(&role, &profile, Some(issued)).await? }))
    }

    async fn get_document_renderer(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<DocumentRenderer>, Status> {
        rbac::role_of(&self.db_pool, &request).await?;
        Ok(Response::new(DocumentRenderer { version: super::rendering::version().await? }))
    }

    async fn render_document_preview(
        &self,
        request: Request<RenderDocumentPreviewRequest>,
    ) -> Result<Response<DocumentPdf>, Status> {
        use render_document_preview_request::Source;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let mut input = request.into_inner();
        match input.source.take() {
            Some(Source::Revision(revision)) => {
                if !input.data_json.is_empty() || !input.profile_name.is_empty() {
                    return Err(Status::invalid_argument("A stored revision supplies its own profile and input"));
                }
                let profile = &revision.profile_name;
                let id = revision.document_id;
                let version = revision.expected_version_number;
                let snapshot = self.require_document(&role, profile, id, version).await?;
                if snapshot.state == repo::DocumentState::Finalized {
                    let output = repo::get_document_output(&self.db_pool, profile, id, version).await.map_err(repo::status)?;
                    if output.format() != DocumentFormat::PlainText {
                        return Err(Status::failed_precondition("Use the stored PDF for an issued Typst document"));
                    }
                    if input.pdf_layout.is_none() && let Some(pdf) = output.printable_pdf {
                        return Ok(Response::new(pdf));
                    }
                    let text = String::from_utf8(output.content)
                        .map_err(|_| crate::error::data_loss("Invalid text in issued document"))?;
                    input.source = Some(Source::Text(text));
                } else {
                    let template = templates::get_document_template_version(&self.db_pool, profile, snapshot.template_version_id)
                        .await.map_err(repo::status)?
                        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-138a80aa6486"))?;
                    input.source = Some(match template.format {
                        super::DocumentFormat::PlainText => {
                            input.pdf_layout = input.pdf_layout.or_else(|| template.pdf_layout.map(Into::into));
                            Source::Text(crate::modules::documents::template::render(&template.source_code, &snapshot.data)?)
                        }
                        super::DocumentFormat::Typst => {
                            input.data_json = snapshot.data.to_string();
                            Source::TemplateSource(template.source_code)
                        }
                    });
                }
            }
            Some(source) => {
                let profile = &input.profile_name;
                let admin = rbac::may_manage_area(&role, rbac::area::TABLE)?;
                if !admin {
                    templates::require_template_grant(&role, profile)?;
                }
                let mut tx = self.db_pool.begin().await.map_err(crate::error::database)?;
                if admin && profile == crate::catalog::repo::profiles::GLOBAL_SCHEMA_NAME {
                    templates::require_available(&mut tx).await.map_err(repo::status)?;
                } else {
                    repo::profile_context(&mut tx, profile).await.map_err(repo::status)?;
                }
                tx.commit().await.map_err(crate::error::database)?;
                input.source = Some(source);
            }
            None => return Err(Status::invalid_argument("Missing document preview source")),
        }
        Ok(Response::new(super::rendering::preview(input).await?))
    }

    async fn get_document_output(
        &self,
        request: Request<DocumentRevisionRequest>,
    ) -> Result<Response<DocumentOutput>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let request = request.into_inner();
        self.require_document(&role, &request.profile_name, request.document_id, request.expected_version_number)
            .await?;
        let output = repo::get_document_output(
            &self.db_pool,
            &request.profile_name,
            request.document_id,
            request.expected_version_number,
        )
        .await
        .map_err(repo::status)?;
        Ok(Response::new(output))
    }

    async fn get_document_sources(
        &self,
        request: Request<DocumentRevisionRequest>,
    ) -> Result<Response<common::proto::kompress::tables_data::RecordVersionGraph>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let request = request.into_inner();
        let document = self.require_document(
            &role, &request.profile_name, request.document_id, request.expected_version_number,
        ).await?;
        let mut tx = self.db_pool.begin().await.map_err(crate::error::database)?;
        let data = sqlx::query_scalar::<_, Vec<u8>>(
            "SELECT issued_graph FROM doc_draft_cycles
             WHERE schema_id = $1 AND document_run_id = $2 AND last_revision = $3
               AND finalized_at IS NOT NULL AND discarded_at IS NULL",
        )
        .bind(document.schema_id)
        .bind(document.document_run_id)
        .bind(document.version_number)
        .fetch_optional(&mut *tx)
        .await
        .map_err(crate::error::database)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-document-finalize-first"))?;
        let graph = crate::tables_data::operations::record_versions::capture::open(&mut tx, &role, &data).await?;
        Ok(Response::new(graph))
    }

    async fn finalize_document(
        &self,
        request: Request<FinalizeDocumentRequest>,
    ) -> Result<Response<FinalizeDocumentResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor = actor(&request)
            .ok_or_else(|| crate::i18n::status(tonic::Code::Unauthenticated, "server-3cef941d4635"))?;
        let FinalizeDocumentRequest { revision, expected_closure } = request.into_inner();
        let request = revision.ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-22104cfc3a60"))?;
        self.require_edit(&role, &request.profile_name, request.document_id, request.expected_version_number, None)
            .await?;
        let finalized_at = repo::finalize_document(
            &self.db_pool, request.into(), actor, expected_closure,
        ).await.map_err(repo::status)?;
        Ok(Response::new(FinalizeDocumentResponse {
            finalized_at: finalized_at.to_string(),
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
            request.source_record_id,
            if request.limit == 0 {
                200
            } else {
                request.limit.into()
            },
        )
        .await
        .map_err(repo::status)?;
        let mut visible = Vec::new();
        let mut readable_drafts = HashMap::new();
        for snapshot in snapshots {
            if request.schema_id.is_some_and(|id| id != snapshot.schema_id) {
                continue;
            }
            if !may_read_sources(&self.db_pool, &role, &snapshot.source_records).await? {
                continue;
            }
            if snapshot.state == repo::DocumentState::Draft {
                let version = snapshot.template_version_id;
                let readable = match readable_drafts.get(&version) {
                    Some(&readable) => readable,
                    None => {
                        let readable = match self.require_attachment_sources(&role, &snapshot, version).await {
                            Ok(()) => true,
                            // One template that cannot be read must not hide the other documents.
                            Err(error) if matches!(
                                error.code(),
                                tonic::Code::PermissionDenied | tonic::Code::FailedPrecondition | tonic::Code::InvalidArgument | tonic::Code::NotFound
                            ) => false,
                            Err(error) => return Err(error),
                        };
                        readable_drafts.insert(version, readable);
                        readable
                    }
                };
                if !readable {
                    continue;
                }
            }
            visible.push(snapshot);
        }
        let archived = self
            .archive_status(&role, &request.profile_name, &visible)
            .await?;
        let documents = visible
            .into_iter()
            .map(|snapshot| {
                let archived = archived.get(&snapshot.id).copied();
                snapshot_to_document(snapshot, archived)
            })
            .collect();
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
            document: self
                .visible_document(&role, &request.profile_name, snapshot)
                .await?,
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
            document: self
                .visible_document(&role, &request.profile_name, snapshot)
                .await?,
        }))
    }

    async fn get_document_template_version(
        &self,
        request: Request<GetDocumentTemplateVersionRequest>,
    ) -> Result<Response<GetDocumentTemplateVersionResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor = actor(&request);
        let request = request.into_inner();
        let snapshot = repo::get_snapshot_version_for_run(
            &self.db_pool,
            &request.profile_name,
            request.document_id,
            Some(request.version_number),
        )
        .await
        .map_err(repo::status)?;
        let mut version = None;
        if let Some(snapshot) = snapshot {
            if snapshot.template_version_id == request.template_version_id
                && may_read_sources(&self.db_pool, &role, &snapshot.source_records).await?
            {
                if snapshot.is_working_draft() {
                    self.require_attachment_sources(&role, &snapshot, snapshot.template_version_id).await?;
                }
                version = templates::get_document_template_version(
                    &self.db_pool,
                    &request.profile_name,
                    request.template_version_id,
                )
                .await
                .map_err(repo::status)?
                .map(|v| template_version_to_proto(v, actor))
                .transpose()?;
            }
        }
        Ok(Response::new(GetDocumentTemplateVersionResponse {
            template_version: version,
        }))
    }
}

impl From<DocumentRevisionRequest> for repo::FinalizeDocumentInput {
    fn from(request: DocumentRevisionRequest) -> Self {
        Self {
            profile_name: request.profile_name,
            document_run_id: request.document_id,
            expected_version_number: request.expected_version_number,
        }
    }
}

impl DocumentDataServiceImpl {
    // An issue may use an older template version that lost its inputs when the
    // template was detached. Only the version being applied has to be readable.
    async fn require_edit(&self, role: &str, profile: &str, run: i64, revision: i32, apply: Option<i64>) -> Result<repo::DocumentDataSnapshotRow, Status> {
        let snapshot = self.require_document(role, profile, run, revision).await?;
        if apply.is_some() || snapshot.state == repo::DocumentState::Finalized {
            self.require_attachment_sources(role, &snapshot, apply.unwrap_or(snapshot.template_version_id)).await?;
        }
        let root = snapshot.source_records.first()
            .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-2717993aecde"))?;
        // The attachment's profile and the source's profile may differ.
        // Authorize the recorded source, even if a local table has the same name.
        let mut connection = self.db_pool.acquire().await.map_err(crate::error::database)?;
        rbac::authorize_catalogue_on(&mut connection, role, root.table_def_id, rbac::action::UPDATE).await?;
        Ok(snapshot)
    }

    async fn require_attachment_sources(
        &self, role: &str, snapshot: &repo::DocumentDataSnapshotRow, version: i64,
    ) -> Result<(), Status> {
        let root = snapshot.source_records.first()
            .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-2717993aecde"))?;
        let mut tx = self.db_pool.begin().await.map_err(crate::error::database)?;
        super::autogenerate::authorize_attachment(
            &mut tx, role, snapshot.schema_id, version, root.table_def_id,
        ).await.map_err(repo::status)?;
        tx.commit().await.map_err(crate::error::database)
    }

    pub(crate) async fn require_document(&self, role: &str, profile: &str, run: i64, revision: i32) -> Result<repo::DocumentDataSnapshotRow, Status> {
        let snapshot = repo::get_snapshot_version_for_run(&self.db_pool, profile, run, Some(revision))
            .await
            .map_err(repo::status)?
            .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-2717993aecde"))?;
        if !may_read_sources(&self.db_pool, role, &snapshot.source_records).await? {
            return Err(crate::i18n::status(
                tonic::Code::PermissionDenied,
                "server-1888a4035671",
            ));
        }
        if snapshot.is_working_draft() {
            self.require_attachment_sources(role, &snapshot, snapshot.template_version_id).await?;
        }
        Ok(snapshot)
    }

    async fn visible_document(
        &self,
        role: &str,
        profile: &str,
        snapshot: Option<repo::DocumentDataSnapshotRow>,
    ) -> Result<Option<Document>, Status> {
        match snapshot {
            Some(snapshot)
                if may_read_sources(&self.db_pool, role, &snapshot.source_records).await? =>
            {
                if snapshot.is_working_draft() {
                    self.require_attachment_sources(role, &snapshot, snapshot.template_version_id).await?;
                }
                let archived = self
                    .archive_status(role, profile, std::slice::from_ref(&snapshot))
                    .await?
                    .get(&snapshot.id)
                    .copied();
                let closure = if snapshot.state == repo::DocumentState::Draft {
                    // The preview is advisory. Issue always rechecks the rule in its own transaction.
                    match self.db_pool.begin().await {
                        Ok(mut tx) => super::issue::preview(&mut tx, &snapshot).await,
                        Err(_) => None,
                    }
                } else {
                    None
                };
                let mut document = snapshot_to_document(snapshot, archived);
                document.issue_closure = closure;
                Ok(Some(document))
            }
            _ => Ok(None),
        }
    }

    /// The legal archive entries of the given revisions, as
    /// snapshot id -> (entry id, archived at). Empty when the caller may not
    /// read `legal_archive` or the profile has it disabled: archive status is
    /// extra detail and never fails a document read.
    async fn archive_status(
        &self,
        role: &str,
        profile: &str,
        snapshots: &[repo::DocumentDataSnapshotRow],
    ) -> Result<HashMap<i64, (i64, jiff::Timestamp)>, Status> {
        use crate::modules::legal_archive;

        let Some(first) = snapshots.first() else {
            return Ok(HashMap::new());
        };
        if !rbac::may_read_table(&self.db_pool, role, profile, legal_archive::TABLE).await? {
            return Ok(HashMap::new());
        }
        let mut tx = self.db_pool.begin().await.map_err(crate::error::internal)?;
        if !crate::capabilities::for_profile_on(&mut tx, profile)
            .await?
            .contains(legal_archive::ID)
        {
            return Ok(HashMap::new());
        }
        // Every snapshot of one listing belongs to the profile's data schema.
        let snapshot_ids: Vec<i64> = snapshots.iter().map(|snapshot| snapshot.id).collect();
        let found =
            legal_archive::documents::find_for_snapshots(&mut tx, first.schema_id, &snapshot_ids)
                .await?;
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(found)
    }
}

fn snapshot_to_document(
    snapshot: repo::DocumentDataSnapshotRow,
    archived: Option<(i64, jiff::Timestamp)>,
) -> Document {
    Document {
        issue_closure: None,
        snapshot_id: snapshot.id,
        document_id: snapshot.document_run_id,
        schema_id: snapshot.schema_id,
        profile_name: snapshot.profile_name,
        source_records: snapshot.source_records,
        data_json: snapshot.data.to_string(),
        change_kind: DocumentDataChangeKind::from(snapshot.change_kind).into(),
        version_number: snapshot.version_number,
        draft_version: snapshot.draft_version,
        document_version: snapshot.document_version,
        history: snapshot.history,
        created_at: snapshot.created_at.to_string(),
        updated_at: snapshot.updated_at.to_string(),
        template_version_id: snapshot.template_version_id,
        data_sha256: snapshot.data_sha256,
        finalized_at: snapshot
            .finalized_at
            .map(|at| at.to_string())
            .unwrap_or_default(),
        state: match snapshot.state {
            repo::DocumentState::Draft => DocumentState::Draft,
            repo::DocumentState::Finalized => DocumentState::Finalized,
        }
        .into(),
        archive_entry_id: archived.map(|(id, _)| id),
        archived_at: archived.map(|(_, at)| at.to_string()).unwrap_or_default(),
    }
}

pub(crate) fn template_version_to_proto(
    version: templates::DocumentTemplateVersionRow,
    actor: Option<uuid::Uuid>,
) -> Result<DocumentTemplateVersion, Status> {
    let field_paths = version.format.fields(&version.source_code)?;
    Ok(DocumentTemplateVersion {
        existing_tables: None,
        generated_tables: None,
        lost_fields: Vec::new(),
        id: version.id,
        template_id: version.template_id,
        profile_local: version.profile_id.is_some(),
        owned_by_me: version.profile_id.is_some() && actor.is_some() && version.owner == actor,
        has_issued_documents: version.has_issued_documents,
        template_name: version.template_name,
        version: version.version,
        source_code: version.source_code,
        source_sha256: version.source_sha256,
        renderer_version: version.renderer_version,
        pdf_layout: version.pdf_layout.map(Into::into),
        created_at: version.created_at.to_string(),
        input_table_name: version.input_table_name,
        field_paths,
        issue_closure: None,
        field_bindings: Vec::new(),
        format: DocumentFormat::from(version.format).into(),
    })
}
