use common::proto::komp_ac::document_data::document_data_service_server::DocumentDataService;
use common::proto::komp_ac::document_data::{
    Document, GetDocumentRequest, GetDocumentResponse, GetDocumentVersionRequest,
    GetDocumentVersionResponse, GetDocumentsRequest, GetDocumentsResponse,
    GetTypstTemplateVersionRequest, GetTypstTemplateVersionResponse,
    ListEnabledTypstTemplatesRequest, ListTypstTemplatesRequest, ListTypstTemplatesResponse,
    RegisterTypstTemplateRequest, RegisterTypstTemplateResponse, SaveDocumentRequest,
    SaveDocumentResponse, SourceRecord, TypstTemplateFieldBinding, TypstTemplateVersion, UpdateDocumentRequest,
    UpdateDocumentResponse,
};
use serde_json::json;
use sqlx::PgPool;
use tonic::{Request, Response, Status};

use crate::auth::jwt::Claims;
use crate::auth::rbac;
use crate::document_data::{
    DocumentDataChangeKind, DocumentDataSnapshotInput, DocumentDataSnapshotRow,
    GeneratedDocumentInput, TypstTemplateVersionRow, generate_document,
    get_latest_snapshot_for_run, get_snapshot_version_for_run, get_typst_template_version,
    list_enabled_typst_templates, list_latest_document_archive_snapshots, list_typst_template_field_bindings, list_typst_templates,
    register_typst_template_version, save_snapshot_version, TypstTemplateVersionInput,
};

/// A document is a rendering of table rows, so it inherits their permissions:
/// a caller may touch a document only if it may read every table the document
/// was built from. Documents with no source records fall back to needing read
/// on the whole profile, since there is nothing narrower to check.
async fn authorize_document_sources(
    db_pool: &PgPool,
    role: &str,
    sources: &[(String, String)],
) -> Result<bool, Status> {
    if sources.is_empty() {
        return Ok(false);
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
    records: &[SourceRecord],
) -> Result<i64, Status> {
    let Some(profile_name) = records.first().map(|record| record.profile_name.as_str()) else {
        return Err(Status::invalid_argument(
            "At least one source record is required",
        ));
    };
    if records
        .iter()
        .any(|record| record.profile_name != profile_name)
    {
        return Err(Status::invalid_argument(
            "All source records must belong to the same profile",
        ));
    }
    sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(profile_name)
        .fetch_one(db_pool)
        .await
        .map_err(|error| crate::error::internal(format!("Profile lookup failed: {error}")))
}

#[derive(Debug)]
pub struct DocumentDataServiceImpl {
    pub db_pool: PgPool,
}

#[tonic::async_trait]
impl DocumentDataService for DocumentDataServiceImpl {
    async fn register_typst_template(
        &self,
        request: Request<RegisterTypstTemplateRequest>,
    ) -> Result<Response<RegisterTypstTemplateResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let created_by = request
            .extensions()
            .get::<Claims>()
            .map(|claims| claims.sub);
        let request = request.into_inner();
        let version = register_typst_template_version(
            &self.db_pool,
            TypstTemplateVersionInput {
                template_name: request.template_name,
                input_table_name: request.input_table_name,
                source_code: request.typst_source,
                typst_compiler_version: request.typst_compiler_version,
                created_by,
            },
        )
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to register Typst template: {error}"))
        })?;
        Ok(Response::new(RegisterTypstTemplateResponse {
            template_version: Some(template_version_to_proto(version)?),
        }))
    }

    async fn list_typst_templates(
        &self,
        request: Request<ListTypstTemplatesRequest>,
    ) -> Result<Response<ListTypstTemplatesResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let request = request.into_inner();
        let limit = if request.limit == 0 {
            200
        } else {
            i64::from(request.limit)
        };
        let templates = list_typst_templates(&self.db_pool, &request.search, limit)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to list Typst templates: {error}"))
            })?
            .into_iter()
            .map(template_version_to_proto)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Response::new(ListTypstTemplatesResponse { templates }))
    }

    async fn list_enabled_typst_templates(
        &self,
        request: Request<ListEnabledTypstTemplatesRequest>,
    ) -> Result<Response<ListTypstTemplatesResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let request = request.into_inner();
        let enabled = list_enabled_typst_templates(&self.db_pool, &request.profile_name)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to list enabled Typst templates: {error}"))
            })?;
        let mut templates = Vec::with_capacity(enabled.len());
        for template in enabled {
            if rbac::may_read_table(
                &self.db_pool,
                &role,
                &request.profile_name,
                &template.input_table_name,
            )
            .await?
            {
                let bindings = list_typst_template_field_bindings(&self.db_pool, &request.profile_name, template.id)
                    .await
                    .map_err(|error| crate::error::internal(format!("Failed to load invoice template field bindings: {error}")))?;
                let mut result = template_version_to_proto(template)?;
                result.field_bindings = bindings.into_iter().map(|binding| TypstTemplateFieldBinding {
                    field_path: binding.field_path,
                    collection_path: binding.collection_path,
                    column_name: binding.column_name,
                    source_table_name: binding.source_table_name,
                    source_column_name: binding.source_column_name,
                }).collect();
                templates.push(result);
            }
        }
        Ok(Response::new(ListTypstTemplatesResponse { templates }))
    }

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
        let schema_id = resolve_document_schema_id(&self.db_pool, &request.source_records).await?;
        if !authorize_document_sources(
            &self.db_pool,
            &role,
            &source_pairs(&request.source_records),
        )
        .await?
        {
            return Err(Status::permission_denied(
                "Role may not read every table this document is built from",
            ));
        }
        let data: serde_json::Value = serde_json::from_str(&request.data_json)
            .map_err(|error| Status::invalid_argument(format!("Invalid print JSON: {error}")))?;
        if !data.is_object() {
            return Err(Status::invalid_argument("Invoice data must be a JSON object"));
        }
        let template_name = request.template_name.trim();
        if template_name.is_empty() {
            return Err(Status::invalid_argument("template_name is required"));
        }
        let template_name = template_name.to_string();
        let primary_source = request
            .source_records
            .first()
            .cloned()
            .ok_or_else(|| Status::invalid_argument("At least one source record is required"))?;
        let profile_name = primary_source.profile_name.clone();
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

        let result = generate_document(
            &self.db_pool,
            GeneratedDocumentInput {
                schema_id,
                profile_name,
                source_table_definition_id: primary_source.table_def_id,
                source_table_name: primary_source.table_name,
                source_record_id: primary_source.record_id,
                source_records: serde_json::Value::Array(source_records),
                template_name,
                expected_template_version_id: request.expected_template_version_id,
                data,
                created_by: changed_by,
            },
        )
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to generate document: {error}"))
        })?;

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
            &document_source_pairs(&latest_document),
        )
        .await?
        {
            return Err(Status::permission_denied(
                "Role may not read every table this document is built from",
            ));
        }
        let data: serde_json::Value = serde_json::from_str(&request.data_json)
            .map_err(|error| Status::invalid_argument(format!("Invalid print JSON: {error}")))?;
        if !data.is_object() {
            return Err(Status::invalid_argument("Invoice data must be a JSON object"));
        }
        let result = save_snapshot_version(
            &self.db_pool,
            DocumentDataSnapshotInput {
                document_run_id: request.document_id,
                schema_id: latest.schema_id,
                source_records: latest.source_records,
                template_version_id: latest.template_version_id,
                data,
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
        let limit = if request.limit == 0 {
            200
        } else {
            i64::from(request.limit.min(1000))
        };
        let documents = list_latest_document_archive_snapshots(
            &self.db_pool,
            request.schema_id,
            request.template_name,
            request.source_profile_name,
            request.source_table_name,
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

        let template_version = template_version
            .map(template_version_to_proto)
            .transpose()?;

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
        change_kind: common::proto::komp_ac::document_data::DocumentDataChangeKind::from(snapshot.change_kind).into(),
        version_number: snapshot.version_number,
        created_at: snapshot.created_at.to_string(),
        updated_at: snapshot.updated_at.to_string(),
        template_version_id: snapshot.template_version_id,
        data_sha256: snapshot.data_sha256,
    }
}

fn template_version_to_proto(
    version: TypstTemplateVersionRow,
) -> Result<TypstTemplateVersion, Status> {
    let field_paths =
        crate::table_definition::operations::create_invoice_template_table::parse_contract(
            &version.source_code,
        )?;
    Ok(TypstTemplateVersion {
        id: version.id,
        template_id: version.template_id,
        template_name: version.template_name,
        version: version.version,
        source_code: version.source_code,
        source_sha256: version.source_sha256,
        typst_compiler_version: version.typst_compiler_version,
        created_at: version.created_at.to_string(),
        input_table_name: version.input_table_name,
        field_paths,
        field_bindings: Vec::new(),
    })
}

#[cfg(test)]
mod tests {
    use super::template_version_to_proto;
    use crate::document_data::TypstTemplateVersionRow;

    #[test]
    fn typst_template_proto_contains_the_parsed_field_contract() {
        let version = TypstTemplateVersionRow {
            id: 17,
            template_id: 9,
            template_name: "invoice".to_string(),
            input_table_name: "invoice".to_string(),
            version: 3,
            source_code: r#"#let komp_ac_fields = (
                "invoice.number",
                "items[].description",
            )"#
            .to_string(),
            source_sha256: "sha256".to_string(),
            typst_compiler_version: "typst 0.13.1".to_string(),
            created_by: None,
            created_at: jiff::Timestamp::now(),
        };

        let proto = template_version_to_proto(version).unwrap();

        assert_eq!(
            proto.field_paths,
            vec!["invoice.number", "items[].description"]
        );
    }
}
