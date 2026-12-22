use common::proto::kompress::document_data::document_data_service_server::DocumentDataService;
use common::proto::kompress::document_data::*;
use sqlx::PgPool;
use std::collections::{HashMap, HashSet};
use tonic::{Request, Response, Status};

use super::{repo, templates};
use crate::auth::{jwt::Claims, rbac};
use crate::modules::einvoicing::InvoiceIssue;

pub struct DocumentDataServiceImpl {
    pub db_pool: PgPool,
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
    may_read_tables(pool, role, sources.iter().map(|source| source.table_def_id).collect()).await
}

async fn may_read_tables(pool: &PgPool, role: &str, tables: HashSet<i64>) -> Result<bool, Status> {
    let ids = tables.into_iter().collect::<Vec<_>>();
    Ok(!ids.is_empty() && rbac::guard::readable_table_definitions(pool, role, &ids).await?.len() == ids.len())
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
            let (bindings, sources) = templates::bindings_with_sources(
                &self.db_pool,
                &request.profile_name,
                version.id,
            )
            .await
            .map_err(repo::status)?;
            let mut readable = true;
            for id in sources {
                if !rbac::may_read_table_definition(&self.db_pool, &role, id).await? {
                    readable = false;
                    break;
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
        let request = request.into_inner();
        let profile = request.profile_name.clone();
        let snapshot = repo::record_document(&self.db_pool, request).await.map_err(repo::status)?;
        let document = self.visible_document(&role, &profile, snapshot).await?;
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
        self.require_edit(&role, &request.profile_name, request.document_id, request.expected_version_number, apply_template_version_id).await?;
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
        let issued = repo::get_latest_snapshot_for_run(&self.db_pool, &request.profile_name, request.document_id)
            .await.map_err(repo::status)?
            .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-2717993aecde"))?;
        self.require_edit(&role, &request.profile_name, request.document_id, request.expected_version_number,
            Some(issued.template_version_id)).await?;
        let profile = request.profile_name.clone();
        let issued = repo::discard_document_draft(&self.db_pool, request.into())
            .await.map_err(repo::status)?;
        Ok(Response::new(GetDocumentResponse { document: self.visible_document(&role, &profile, Some(issued)).await? }))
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

    async fn finalize_document(
        &self,
        request: Request<FinalizeDocumentRequest>,
    ) -> Result<Response<FinalizeDocumentResponse>, Status> {
        let metadata = request.metadata().clone();
        crate::i18n::localized(&metadata, async {
            let role = rbac::role_of(&self.db_pool, &request).await?;
            let actor = actor(&request)
                .ok_or_else(|| crate::i18n::status(tonic::Code::Unauthenticated, "server-3cef941d4635"))?;
            let FinalizeDocumentRequest { revision, pdf, invoice_xml } = request.into_inner();
            let request = revision.ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-22104cfc3a60"))?;
            self.require_edit(&role, &request.profile_name, request.document_id, request.expected_version_number, None)
                .await?;
            let invoice_xml = if let Some(review) = invoice_xml {
                let issue = crate::modules::einvoicing::REVIEW_ROLE.scope(
                    role.clone(), InvoiceIssue::prepare(&self.db_pool, &request, review),
                ).await;
                if issue.requires_reauthorization() {
                    self.require_edit(&role, &request.profile_name, request.document_id, request.expected_version_number, None)
                        .await?;
                }
                Some(issue)
            } else {
                None
            };
            let finalized_at = crate::modules::einvoicing::REVIEW_ROLE.scope(role, repo::finalize_with_outputs(
                &self.db_pool, request.into(), actor, pdf, invoice_xml,
            )).await.map_err(repo::status)?;
            Ok(Response::new(FinalizeDocumentResponse {
                finalized_at: finalized_at.to_string(),
            }))
        }).await
    }

    async fn get_documents(
        &self,
        request: Request<GetDocumentsRequest>,
    ) -> Result<Response<GetDocumentsResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let request = request.into_inner();
        let (documents, has_more) = self.list_visible(
            &role,
            &request.profile_name,
            repo::DocumentFilter {
                template_name: request.template_name.as_deref(),
                source_profile: request.source_profile_name.as_deref(),
                source_table: request.source_table_name.as_deref(),
                source_record: request.source_record_id,
                schema_id: request.schema_id,
                ..Default::default()
            },
            if request.limit == 0 {
                200
            } else {
                request.limit.into()
            },
        )
        .await?;
        Ok(Response::new(GetDocumentsResponse { documents, has_more }))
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
                && self.may_read_snapshot(&role, &snapshot).await?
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
    async fn may_read_design(&self, role: &str, snapshot: &repo::DocumentDataSnapshotRow, version: i64) -> Result<bool, Status> {
        let Some(root) = snapshot.source_records.first() else { return Ok(false) };
        let tables = {
            let mut connection = self.db_pool.acquire().await.map_err(crate::error::internal)?;
            super::autogenerate::source_tables(&mut connection, snapshot.schema_id, version, root.table_def_id)
                .await.map_err(repo::status)?
        };
        may_read_tables(&self.db_pool, role, tables).await
    }

    async fn may_read_snapshot(&self, role: &str, snapshot: &repo::DocumentDataSnapshotRow) -> Result<bool, Status> {
        Ok(may_read_sources(&self.db_pool, role, &snapshot.source_records).await?
            && (snapshot.state == repo::DocumentState::Finalized
                || self.may_read_design(role, snapshot, snapshot.template_version_id).await?))
    }

    async fn require_edit(&self, role: &str, profile: &str, run: i64, revision: i32, design: Option<i64>) -> Result<(), Status> {
        let snapshot = self.require_document(role, profile, run, revision).await?;
        let root = snapshot.source_records.first()
            .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-2717993aecde"))?;
        let version = design.unwrap_or(snapshot.template_version_id);
        if (snapshot.state == repo::DocumentState::Finalized || version != snapshot.template_version_id)
            && !self.may_read_design(role, &snapshot, version).await?
        {
            return Err(crate::i18n::status(tonic::Code::PermissionDenied, "server-1888a4035671"));
        }
        let mut connection = self.db_pool.acquire().await.map_err(crate::error::internal)?;
        rbac::authorize_catalogue_on(&mut connection, role, root.table_def_id, rbac::action::UPDATE).await
    }

    pub(crate) async fn require_document(&self, role: &str, profile: &str, run: i64, revision: i32) -> Result<repo::DocumentDataSnapshotRow, Status> {
        let snapshot = repo::get_snapshot_version_for_run(&self.db_pool, profile, run, Some(revision))
            .await
            .map_err(repo::status)?
            .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-2717993aecde"))?;
        if !self.may_read_snapshot(role, &snapshot).await? {
            return Err(crate::i18n::status(
                tonic::Code::PermissionDenied,
                "server-1888a4035671",
            ));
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
                if self.may_read_snapshot(role, &snapshot).await? =>
            {
                let archived = self
                    .archive_status(role, profile, std::slice::from_ref(&snapshot))
                    .await?
                    .get(&snapshot.id)
                    .copied();
                Ok(Some(snapshot_to_document(snapshot, archived)))
            }
            _ => Ok(None),
        }
    }

    /// Grants are decided before the limit. Neither the documents nor the
    /// "more" marker reveal what the role may not read.
    async fn list_visible(
        &self,
        role: &str,
        profile: &str,
        filter: repo::DocumentFilter<'_>,
        limit: i64,
    ) -> Result<(Vec<Document>, bool), Status> {
        let tables = repo::source_tables(&self.db_pool, profile).await.map_err(repo::status)?;
        let readable: Vec<_> = rbac::guard::readable_table_definitions(&self.db_pool, role, &tables)
            .await?.into_iter().collect();
        let filter = repo::DocumentFilter {
            readable: Some(&readable), reads_all_tables: readable.len() == tables.len(), ..filter
        };
        let (snapshots, has_more) = repo::list_documents_page(&self.db_pool, profile, filter, limit)
            .await
            .map_err(repo::status)?;
        let archived = self.archive_status(role, profile, &snapshots).await?;
        let documents = snapshots
            .into_iter()
            .map(|snapshot| {
                let archived = archived.get(&snapshot.id).copied();
                snapshot_to_document(snapshot, archived)
            })
            .collect();
        Ok((documents, has_more))
    }

    /// The listed form of up to 1000 chosen documents that the role may read.
    pub(crate) async fn documents_by_id(
        &self,
        role: &str,
        profile: &str,
        ids: &[i64],
    ) -> Result<Vec<Document>, Status> {
        let filter = repo::DocumentFilter { runs: Some(ids), ..Default::default() };
        Ok(self.list_visible(role, profile, filter, 1000).await?.0)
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
        invoice_xml: snapshot.invoice_xml,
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
        pdf_layout: version.pdf_layout.map(Into::into),
        created_at: version.created_at.to_string(),
        input_table_name: version.input_table_name,
        field_paths,
        field_bindings: Vec::new(),
        format: DocumentFormat::from(version.format).into(),
    })
}

#[cfg(test)]
#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn source_permissions_are_checked_once_for_repeated_rows(pool: PgPool) {
    use crate::modules::xml::tests::database::{PROFILE, create_table, setup};
    use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};

    let (db, _) = setup(&pool, &["documents_text"]).await;
    create_table(&db, "items", &[("Name", "text")]).await;
    let table = crate::catalog::shared::table_resolution::resolve_visible_table(&db, PROFILE, "items")
        .await.unwrap().table_definition_id;
    let _ = rbac::init_rbac(&pool).await;
    rbac::reload(&pool).await.unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let acquisitions = count.clone();
    let measured = sqlx::postgres::PgPoolOptions::new().max_connections(1)
        .before_acquire(move |_, _| {
            acquisitions.fetch_add(1, Ordering::Relaxed);
            Box::pin(async { Ok(true) })
        })
        .connect_with((*pool.connect_options()).clone()).await.unwrap();
    let sources = [1, 2, 3].map(|record_id| SourceRecord { table_def_id: table, record_id, ..Default::default() });
    assert!(may_read_sources(&measured, rbac::SUPERADMIN, &sources).await.unwrap());
    assert_eq!(count.load(Ordering::Relaxed), 1);
    assert!(!may_read_sources(&measured, rbac::SUPERADMIN, &[]).await.unwrap());
}
