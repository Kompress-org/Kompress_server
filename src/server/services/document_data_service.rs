use common::proto::komp_ac::document_data::document_data_service_server::DocumentDataService;
use common::proto::komp_ac::document_data::{
    Document, GetDocumentRequest, GetDocumentResponse, GetDocumentVersionRequest,
    GetDocumentVersionResponse, GetDocumentsRequest, GetDocumentsResponse, SaveDocumentRequest,
    SaveDocumentResponse, SourceRecord, UpdateDocumentRequest, UpdateDocumentResponse,
};
use serde_json::json;
use sqlx::PgPool;
use tonic::{Request, Response, Status};

use crate::auth::logic::jwt::Claims;
use crate::document_data::{
    DocumentDataChangeKind, DocumentDataRunInput, DocumentDataSnapshotInput,
    DocumentDataSnapshotRow, create_run, get_latest_snapshot_for_run, get_snapshot_version_for_run,
    list_latest_document_archive_snapshots, save_snapshot_version,
};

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
        let changed_by = request
            .extensions()
            .get::<Claims>()
            .map(|claims| claims.sub);
        let request = request.into_inner();
        let data = serde_json::from_str(&request.data_json)
            .map_err(|error| Status::invalid_argument(format!("Invalid print JSON: {error}")))?;

        let run = create_run(
            &self.db_pool,
            DocumentDataRunInput {
                schema_id: request.schema_id,
                created_by: changed_by,
            },
        )
        .await
        .map_err(|error| {
            Status::internal(format!("Failed to create document data run: {error}"))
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
                schema_id: request.schema_id,
                source_records: serde_json::Value::Array(source_records),
                template_name: request.template_name,
                template_kind: request.template_kind,
                template_path: request.template_path,
                data,
                change_kind: DocumentDataChangeKind::Generated,
                changed_by,
            },
        )
        .await
        .map_err(|error| {
            Status::internal(format!("Failed to save generated print JSON: {error}"))
        })?;

        Ok(Response::new(SaveDocumentResponse {
            document_id: result.snapshot.document_run_id,
            snapshot_id: result.snapshot.id,
            version_number: result.snapshot.version_number,
        }))
    }

    async fn update_document(
        &self,
        request: Request<UpdateDocumentRequest>,
    ) -> Result<Response<UpdateDocumentResponse>, Status> {
        let changed_by = request
            .extensions()
            .get::<Claims>()
            .map(|claims| claims.sub);
        let request = request.into_inner();
        let data = serde_json::from_str(&request.data_json)
            .map_err(|error| Status::invalid_argument(format!("Invalid print JSON: {error}")))?;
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
                document_run_id: request.document_id,
                schema_id: request.schema_id,
                source_records: serde_json::Value::Array(source_records),
                template_name: request.template_name,
                template_kind: request.template_kind,
                template_path: request.template_path,
                data,
                change_kind: DocumentDataChangeKind::UserAdjustment,
                changed_by,
            },
        )
        .await
        .map_err(|error| {
            Status::internal(format!("Failed to save adjusted print JSON: {error}"))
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
            limit,
        )
        .await
        .map_err(|error| Status::internal(format!("Failed to get documents: {error}")))?
        .into_iter()
        .map(snapshot_to_document)
        .collect();

        Ok(Response::new(GetDocumentsResponse { documents }))
    }

    async fn get_document(
        &self,
        request: Request<GetDocumentRequest>,
    ) -> Result<Response<GetDocumentResponse>, Status> {
        let request = request.into_inner();
        let document = get_latest_snapshot_for_run(&self.db_pool, request.document_id)
            .await
            .map_err(|error| Status::internal(format!("Failed to get document: {error}")))?
            .map(snapshot_to_document);

        Ok(Response::new(GetDocumentResponse { document }))
    }

    async fn get_document_version(
        &self,
        request: Request<GetDocumentVersionRequest>,
    ) -> Result<Response<GetDocumentVersionResponse>, Status> {
        let request = request.into_inner();
        let document = get_snapshot_version_for_run(
            &self.db_pool,
            request.document_id,
            request.version_number,
        )
        .await
        .map_err(|error| Status::internal(format!("Failed to get document version: {error}")))?
        .map(snapshot_to_document);

        Ok(Response::new(GetDocumentVersionResponse { document }))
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
        template_name: snapshot.template_name,
        template_kind: snapshot.template_kind,
        template_path: snapshot.template_path,
        data_json,
        change_kind: snapshot.change_kind,
        version_number: snapshot.version_number,
        created_at: snapshot.created_at.to_rfc3339(),
        updated_at: snapshot.updated_at.to_rfc3339(),
    }
}
