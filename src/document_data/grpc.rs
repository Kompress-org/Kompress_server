use common::proto::komp_ac::document_data::document_data_service_server::DocumentDataService;
use common::proto::komp_ac::document_data::{
    Document, GetDocumentRequest, GetDocumentResponse, GetDocumentVersionRequest,
    GetDocumentVersionResponse, GetDocumentsRequest, GetDocumentsResponse,
    GetTypstTemplateVersionRequest, GetTypstTemplateVersionResponse, SaveDocumentRequest,
    SaveDocumentResponse, SourceRecord, TypstTemplateVersion, UpdateDocumentRequest,
    UpdateDocumentResponse,
};
use serde_json::json;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use tonic::{Request, Response, Status};

use crate::auth::jwt::Claims;
use crate::auth::rbac;
use crate::document_data::{
    DocumentDataChangeKind, DocumentDataRunInput, DocumentDataSnapshotInput,
    DocumentDataSnapshotRow, TypstTemplateVersionInput, TypstTemplateVersionRow, create_run,
    get_latest_snapshot_for_run, get_snapshot_version_for_run, get_typst_template_version,
    list_latest_document_archive_snapshots, register_typst_template_version,
    save_snapshot_version,
};


/// A document is a rendering of table rows, so it inherits their permissions:
/// a caller may touch a document only if it may read every table the document
/// was built from. Documents with no source records fall back to needing read
/// on the whole profile, since there is nothing narrower to check.
async fn authorize_document_sources(
    db_pool: &PgPool,
    role: &str,
    schema_id: Option<i64>,
    sources: &[(String, String)],
) -> Result<bool, Status> {
    if sources.is_empty() {
        // No source records and no profile leaves nothing to check against, so
        // the document stays out of reach rather than open to everyone.
        let Some(schema_id) = schema_id else {
            return Ok(false);
        };
        let profile = sqlx::query_scalar::<_, String>("SELECT name FROM schemas WHERE id = $1")
            .bind(schema_id)
            .fetch_optional(db_pool)
            .await
            .map_err(|error| crate::error::internal(format!("Profile lookup failed: {error}")))?
            .ok_or_else(|| Status::not_found("Profile not found"))?;
        return rbac::may_read_any_in_profile(role, &profile);
    }

    for (profile, table) in sources {
        if !rbac::may_read_table(db_pool, role, profile, table).await? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn source_pairs(records: &[SourceRecord]) -> Vec<(String, String)> {
    records
        .iter()
        .map(|record| (record.profile_name.clone(), record.table_name.clone()))
        .collect()
}

fn document_source_pairs(document: &Document) -> Vec<(String, String)> {
    source_pairs(&document.source_records)
}

async fn resolve_document_schema_id(
    db_pool: &PgPool,
    requested_schema_id: Option<i64>,
    records: &[SourceRecord],
) -> Result<Option<i64>, Status> {
    if requested_schema_id.is_some() {
        return Ok(requested_schema_id);
    }
    let Some(profile_name) = records.first().map(|record| record.profile_name.as_str()) else {
        return Ok(None);
    };
    if records
        .iter()
        .any(|record| record.profile_name != profile_name)
    {
        return Ok(None);
    }
    sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(profile_name)
        .fetch_optional(db_pool)
        .await
        .map_err(|error| crate::error::internal(format!("Profile lookup failed: {error}")))
}

#[derive(Debug)]
pub struct DocumentDataServiceImpl {
    pub db_pool: PgPool,
}

#[tonic::async_trait]
impl DocumentDataService for DocumentDataServiceImpl {
    async fn save_document(
        &self,
        request: Request<SaveDocumentRequest>,
    ) -> Result<Response<SaveDocumentResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let changed_by = request
            .extensions()
            .get::<Claims>()
            .map(|claims| claims.sub);
        let request = request.into_inner();
        let schema_id = resolve_document_schema_id(
            &self.db_pool,
            request.schema_id,
            &request.source_records,
        )
        .await?;
        if !authorize_document_sources(
            &self.db_pool,
            &role,
            schema_id,
            &source_pairs(&request.source_records),
        )
        .await?
        {
            return Err(Status::permission_denied(
                "Role may not read every table this document is built from",
            ));
        }
        let data = serde_json::from_str(&request.data_json)
            .map_err(|error| Status::invalid_argument(format!("Invalid print JSON: {error}")))?;
        let template_name = request.template_name.trim();
        if template_name.is_empty() {
            return Err(Status::invalid_argument("template_name is required"));
        }
        let template_name = template_name.to_string();
        if request.typst_source.is_empty() {
            return Err(Status::invalid_argument("typst_source is required"));
        }
        if request.typst_compiler_version.trim().is_empty() {
            return Err(Status::invalid_argument(
                "typst_compiler_version is required",
            ));
        }
        let template_version = register_typst_template_version(
            &self.db_pool,
            TypstTemplateVersionInput {
                schema_id,
                template_name,
                source_sha256: sha256_hex(request.typst_source.as_bytes()),
                source_code: request.typst_source,
                typst_compiler_version: request.typst_compiler_version,
                created_by: changed_by,
            },
        )
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to register Typst template version: {error}"))
        })?;
        let data_sha256 = sha256_json(&data)?;

        let run = create_run(
            &self.db_pool,
            DocumentDataRunInput {
                schema_id,
                created_by: changed_by,
            },
        )
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to create document data run: {error}"))
        })?;

        let source_records = request
            .source_records
            .into_iter()
            .map(|record| {
                json!({
                    "profile_name": record.profile_name,
                    "table_name": record.table_name,
                    "table_def_id": record.table_def_id,
                    "record_id": record.record_id,
                })
            })
            .collect::<Vec<_>>();

        let result = save_snapshot_version(
            &self.db_pool,
            DocumentDataSnapshotInput {
                document_run_id: run.id,
                schema_id,
                source_records: serde_json::Value::Array(source_records),
                template_version_id: template_version.id,
                data,
                data_sha256,
                change_kind: DocumentDataChangeKind::Generated,
                changed_by,
            },
        )
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to save generated print JSON: {error}"))
        })?;

        Ok(Response::new(SaveDocumentResponse {
            document_id: result.snapshot.document_run_id,
            snapshot_id: result.snapshot.id,
            version_number: result.snapshot.version_number,
            template_version_id: template_version.id,
            template_version: template_version.version,
        }))
    }

    async fn update_document(
        &self,
        request: Request<UpdateDocumentRequest>,
    ) -> Result<Response<UpdateDocumentResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let changed_by = request
            .extensions()
            .get::<Claims>()
            .map(|claims| claims.sub);
        let request = request.into_inner();
        let latest = get_latest_snapshot_for_run(&self.db_pool, request.document_id)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to load document before update: {error}"))
            })?
            .ok_or_else(|| Status::not_found("Document not found"))?;
        let latest_document = snapshot_to_document(latest.clone());
        if !authorize_document_sources(
            &self.db_pool,
            &role,
            latest.schema_id,
            &document_source_pairs(&latest_document),
        )
        .await?
        {
            return Err(Status::permission_denied(
                "Role may not read every table this document is built from",
            ));
        }
        let data = serde_json::from_str(&request.data_json)
            .map_err(|error| Status::invalid_argument(format!("Invalid print JSON: {error}")))?;
        let data_sha256 = sha256_json(&data)?;

        let result = save_snapshot_version(
            &self.db_pool,
            DocumentDataSnapshotInput {
                document_run_id: request.document_id,
                schema_id: latest.schema_id,
                source_records: latest.source_records,
                template_version_id: latest.template_version_id,
                data,
                data_sha256,
                change_kind: DocumentDataChangeKind::UserAdjustment,
                changed_by,
            },
        )
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to save adjusted print JSON: {error}"))
        })?;

        Ok(Response::new(UpdateDocumentResponse {
            document_id: result.snapshot.document_run_id,
            snapshot_id: result.snapshot.id,
            version_number: result.snapshot.version_number,
        }))
    }
    async fn get_documents(
        &self,
        request: Request<GetDocumentsRequest>,
    ) -> Result<Response<GetDocumentsResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let request = request.into_inner();
        let schema_id = request.schema_id;
        let limit = if request.limit == 0 {
            200
        } else {
            i64::from(request.limit.min(1000))
        };
        let documents = list_latest_document_archive_snapshots(
            &self.db_pool,
            request.schema_id,
            request.template_name,
            limit,
        )
        .await
        .map_err(|error| crate::error::internal(format!("Failed to get documents: {error}")))?
        .into_iter()
        .map(snapshot_to_document)
        .collect::<Vec<_>>();

        // Listings are filtered rather than refused, so a narrow role still
        // gets a usable archive of its own documents.
        let mut visible = Vec::with_capacity(documents.len());
        for document in documents {
            if authorize_document_sources(
                &self.db_pool,
                &role,
                schema_id,
                &document_source_pairs(&document),
            )
            .await?
            {
                visible.push(document);
            }
        }

        Ok(Response::new(GetDocumentsResponse { documents: visible }))
    }

    async fn get_document(
        &self,
        request: Request<GetDocumentRequest>,
    ) -> Result<Response<GetDocumentResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let request = request.into_inner();
        let document = get_latest_snapshot_for_run(&self.db_pool, request.document_id)
            .await
            .map_err(|error| crate::error::internal(format!("Failed to get document: {error}")))?
            .map(snapshot_to_document);

        let document = self.visible_document(&role, document).await?;

        Ok(Response::new(GetDocumentResponse { document }))
    }

    async fn get_document_version(
        &self,
        request: Request<GetDocumentVersionRequest>,
    ) -> Result<Response<GetDocumentVersionResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let request = request.into_inner();
        let document = get_snapshot_version_for_run(
            &self.db_pool,
            request.document_id,
            request.version_number,
        )
        .await
        .map_err(|error| crate::error::internal(format!("Failed to get document version: {error}")))?
        .map(snapshot_to_document);

        let document = self.visible_document(&role, document).await?;

        Ok(Response::new(GetDocumentVersionResponse { document }))
    }

    async fn get_typst_template_version(
        &self,
        request: Request<GetTypstTemplateVersionRequest>,
    ) -> Result<Response<GetTypstTemplateVersionResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let request = request.into_inner();
        let document = get_latest_snapshot_for_run(&self.db_pool, request.document_id)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to load template document: {error}"))
            })?;
        let Some(document) = document else {
            return Ok(Response::new(GetTypstTemplateVersionResponse {
                template_version: None,
            }));
        };
        if document.template_version_id != request.template_version_id {
            return Ok(Response::new(GetTypstTemplateVersionResponse {
                template_version: None,
            }));
        }
        let visible = authorize_document_sources(
            &self.db_pool,
            &role,
            document.schema_id,
            &document_source_pairs(&snapshot_to_document(document)),
        )
        .await?;
        if !visible {
            return Ok(Response::new(GetTypstTemplateVersionResponse {
                template_version: None,
            }));
        }
        let template_version = get_typst_template_version(
            &self.db_pool,
            request.template_version_id,
        )
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to get Typst template version: {error}"))
        })?;

        let template_version = template_version.map(template_version_to_proto);

        Ok(Response::new(GetTypstTemplateVersionResponse {
            template_version,
        }))
    }
}

impl DocumentDataServiceImpl {
    /// Hides a document whose source tables the caller may not read. Hiding
    /// rather than denying keeps the response shape identical to a document
    /// that simply does not exist.
    async fn visible_document(
        &self,
        role: &str,
        document: Option<Document>,
    ) -> Result<Option<Document>, Status> {
        let Some(document) = document else {
            return Ok(None);
        };
        if authorize_document_sources(
            &self.db_pool,
            role,
            document.schema_id,
            &document_source_pairs(&document),
        )
        .await?
        {
            Ok(Some(document))
        } else {
            Ok(None)
        }
    }
}

fn snapshot_to_document(snapshot: DocumentDataSnapshotRow) -> Document {
    let source_records = serde_json::from_value::<Vec<serde_json::Value>>(snapshot.source_records)
        .unwrap_or_default()
        .into_iter()
        .map(|value| SourceRecord {
            profile_name: value
                .get("profile_name")
                .and_then(|value| value.as_str())
                .unwrap_or_default()
                .to_string(),
            table_name: value
                .get("table_name")
                .and_then(|value| value.as_str())
                .unwrap_or_default()
                .to_string(),
            table_def_id: value
                .get("table_def_id")
                .and_then(|value| value.as_i64())
                .unwrap_or_default(),
            record_id: value
                .get("record_id")
                .and_then(|value| value.as_i64())
                .unwrap_or_default(),
        })
        .collect::<Vec<_>>();
    let data_json =
        serde_json::to_string_pretty(&snapshot.data).unwrap_or_else(|_| snapshot.data.to_string());

    Document {
        snapshot_id: snapshot.id,
        document_id: snapshot.document_run_id,
        schema_id: snapshot.schema_id,
        source_records,
        data_json,
        change_kind: snapshot.change_kind,
        version_number: snapshot.version_number,
        created_at: snapshot.created_at.to_string(),
        updated_at: snapshot.updated_at.to_string(),
        template_version_id: snapshot.template_version_id,
        data_sha256: snapshot.data_sha256,
    }
}

fn template_version_to_proto(version: TypstTemplateVersionRow) -> TypstTemplateVersion {
    TypstTemplateVersion {
        id: version.id,
        schema_id: version.schema_id,
        template_name: version.template_name,
        version: version.version,
        source_code: version.source_code,
        source_sha256: version.source_sha256,
        typst_compiler_version: version.typst_compiler_version,
        created_at: version.created_at.to_string(),
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn sha256_json(data: &serde_json::Value) -> Result<String, Status> {
    serde_json::to_vec(data)
        .map(|bytes| sha256_hex(&bytes))
        .map_err(|error| crate::error::internal(format!("Failed to hash document JSON: {error}")))
}
