use common::proto::komp_ac::document_data::document_data_service_server::DocumentDataService;
use common::proto::komp_ac::document_data::{
    SaveGeneratedPrintJsonRequest, SaveGeneratedPrintJsonResponse,
    SaveUserAdjustedPrintJsonRequest, SaveUserAdjustedPrintJsonResponse,
};
use serde_json::json;
use sqlx::PgPool;
use tonic::{Request, Response, Status};

use crate::auth::logic::jwt::Claims;
use crate::document_data::{
    DocumentDataChangeKind, DocumentDataRunInput, DocumentDataSnapshotInput, create_run,
    save_snapshot_version,
};

#[derive(Debug)]
pub struct DocumentDataServiceImpl {
    pub db_pool: PgPool,
}

#[tonic::async_trait]
impl DocumentDataService for DocumentDataServiceImpl {
    async fn save_generated_print_json(
        &self,
        request: Request<SaveGeneratedPrintJsonRequest>,
    ) -> Result<Response<SaveGeneratedPrintJsonResponse>, Status> {
        let changed_by = request.extensions().get::<Claims>().map(|claims| claims.sub);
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
        .map_err(|error| Status::internal(format!("Failed to create document data run: {error}")))?;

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

        Ok(Response::new(SaveGeneratedPrintJsonResponse {
            document_run_id: result.snapshot.document_run_id,
            snapshot_id: result.snapshot.id,
            version_number: result.snapshot.version_number,
        }))
    }

    async fn save_user_adjusted_print_json(
        &self,
        request: Request<SaveUserAdjustedPrintJsonRequest>,
    ) -> Result<Response<SaveUserAdjustedPrintJsonResponse>, Status> {
        let changed_by = request.extensions().get::<Claims>().map(|claims| claims.sub);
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
                document_run_id: request.document_run_id,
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

        Ok(Response::new(SaveUserAdjustedPrintJsonResponse {
            document_run_id: result.snapshot.document_run_id,
            snapshot_id: result.snapshot.id,
            version_number: result.snapshot.version_number,
        }))
    }
}
