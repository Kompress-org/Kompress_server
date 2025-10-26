// src/table_validation/get/service.rs

use tonic::{Request, Response, Status};
use sqlx::PgPool;
use common::proto::komp_ac::table_validation::{
    table_validation_service_server::TableValidationService,
    GetTableValidationRequest, TableValidationResponse,
    UpdateFieldValidationRequest, UpdateFieldValidationResponse,
    FieldValidation,
};
use crate::table_validation::post::repo; // repo still lives in post

pub struct TableValidationSvc {
    pub db: PgPool,
}

#[tonic::async_trait]
impl TableValidationService for TableValidationSvc {
    async fn get_table_validation(
        &self,
        req: Request<GetTableValidationRequest>,
    ) -> Result<Response<TableValidationResponse>, Status> {
        let req = req.into_inner();

        // 1. Get table_def_id
        let table_def_id = repo::get_table_def_id(&self.db, &req.profile_name, &req.table_name)
            .await
            .map_err(|_| Status::not_found("Table definition not found"))?;

        // 2. Get validations
        let rules = repo::get_validations(&self.db, table_def_id)
            .await
            .map_err(|e| Status::internal(format!("Failed to fetch rules: {}", e)))?;

        // 3. Parse JSON directly into proto types
        let mut fields_out = Vec::new();
        for r in rules {
            match serde_json::from_value::<FieldValidation>(r.config) {
                Ok(mut fv) => {
                    // Set the data_key from the database row
                    fv.data_key = r.data_key;
                    
                    // Keep entries that have either meaningful limits or a mask
                    let has_meaningful_limits = fv
                        .limits
                        .as_ref()
                        .map_or(false, |l| l.min > 0 || l.max > 0 || l.warn_at.is_some());
                    let has_mask = fv.mask.is_some();
                    if !has_meaningful_limits && !has_mask {
                        continue;
                    }                    

                    fields_out.push(fv);
                }
                Err(e) => {
                    tracing::warn!("Invalid JSON for {}: {}", r.data_key, e);
                    continue;
                }
            }
        }

        Ok(Response::new(TableValidationResponse { fields: fields_out }))
    }

    async fn update_field_validation(
        &self,
        req: Request<UpdateFieldValidationRequest>,
    ) -> Result<Response<UpdateFieldValidationResponse>, Status> {
        let req = req.into_inner();

        let table_def_id = repo::get_table_def_id(
            &self.db, &req.profile_name, &req.table_name,
        )
        .await
        .map_err(|_| Status::not_found("Table definition not found"))?;

        // Check if validation is provided
        if let Some(validation) = req.validation {
            // Convert proto FieldValidation directly to JSON
            let json_value = serde_json::to_value(&validation)
                .map_err(|e| Status::internal(format!("serialize error: {e}")))?;

            sqlx::query!(
                r#"
                INSERT INTO table_validation_rules (
                    table_def_id, data_key, config, updated_at
                )
                VALUES ($1, $2, $3, now())
                ON CONFLICT (table_def_id, data_key)
                DO UPDATE SET
                    config = EXCLUDED.config,
                    updated_at = now()
                "#,
                table_def_id,
                req.data_key,
                json_value
            )
            .execute(&self.db)
            .await
            .map_err(|e| Status::internal(format!("DB error: {e}")))?;

            Ok(Response::new(UpdateFieldValidationResponse {
                success: true,
                message: format!(
                    "Validation rules updated for {}.{} column {}",
                    req.profile_name, req.table_name, req.data_key
                ),
            }))
        } else {
            Err(Status::invalid_argument("No validation provided"))
        }
    }
}
