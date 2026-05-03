// src/table_validation/get/service.rs
use crate::table_validation::post::repo;
use crate::table_validation::config::{
    deserialize_field_validation, has_meaningful_validation, serialize_field_validation,
    validate_and_normalize_field_validation, validate_field_keys_exist,
};
use common::proto::komp_ac::table_validation::{
    table_validation_service_server::TableValidationService, GetTableValidationRequest,
    ReplaceTableValidationRequest,
    ReplaceTableValidationResponse, TableValidationResponse, UpdateFieldValidationRequest,
    UpdateFieldValidationResponse,
};
use sqlx::PgPool;
use std::collections::HashSet;
use tonic::{Request, Response, Status}; // repo still lives in post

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

        let table_def_id = repo::get_table_def_id(&self.db, &req.profile_name, &req.table_name)
            .await
            .map_err(|_| Status::not_found("Table definition not found"))?;

        let rules = repo::get_validations(&self.db, table_def_id)
            .await
            .map_err(|e| Status::internal(format!("Failed to fetch rules: {}", e)))?;

        let mut fields_out = Vec::new();
        for r in rules {
            match deserialize_field_validation(r.data_key.clone(), r.config) {
                Ok(mut fv) => {
                    fv.data_key = r.data_key;
                    if !has_meaningful_validation(&fv) {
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

        Ok(Response::new(TableValidationResponse {
            fields: fields_out,
        }))
    }

    async fn update_field_validation(
        &self,
        req: Request<UpdateFieldValidationRequest>,
    ) -> Result<Response<UpdateFieldValidationResponse>, Status> {
        let req = req.into_inner();

        let table_def_id = repo::get_table_def_id(&self.db, &req.profile_name, &req.table_name)
            .await
            .map_err(|_| Status::not_found("Table definition not found"))?;

        if let Some(validation) = req.validation {
            let validation = validate_and_normalize_field_validation(
                &self.db,
                table_def_id,
                &req.data_key,
                validation,
            )
            .await?;

            let json_value = serialize_field_validation(&validation)?;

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

    async fn replace_table_validation(
        &self,
        req: Request<ReplaceTableValidationRequest>,
    ) -> Result<Response<ReplaceTableValidationResponse>, Status> {
        let req = req.into_inner();

        let table_def_id = repo::get_table_def_id(&self.db, &req.profile_name, &req.table_name)
            .await
            .map_err(|_| Status::not_found("Table definition not found"))?;

        let mut seen = HashSet::new();
        let mut keys = Vec::with_capacity(req.fields.len());
        for field in &req.fields {
            if field.data_key.trim().is_empty() {
                return Err(Status::invalid_argument(
                    "Each field in ReplaceTableValidation must provide dataKey",
                ));
            }

            if !seen.insert(field.data_key.clone()) {
                return Err(Status::invalid_argument(format!(
                    "Duplicate validation definition for column '{}'",
                    field.data_key
                )));
            }

            keys.push(field.data_key.clone());
        }

        validate_field_keys_exist(&self.db, table_def_id, keys).await?;

        let mut normalized_fields = Vec::with_capacity(req.fields.len());
        for field in req.fields {
            let data_key = field.data_key.clone();
            normalized_fields.push(
                validate_and_normalize_field_validation(&self.db, table_def_id, &data_key, field)
                    .await?,
            );
        }

        let mut tx = self
            .db
            .begin()
            .await
            .map_err(|e| Status::internal(format!("DB error: {e}")))?;

        sqlx::query!(
            "DELETE FROM table_validation_rules WHERE table_def_id = $1",
            table_def_id
        )
        .execute(&mut *tx)
        .await
        .map_err(|e| Status::internal(format!("DB error: {e}")))?;

        for field in &normalized_fields {
            let json_value = serialize_field_validation(field)?;

            sqlx::query!(
                r#"
                INSERT INTO table_validation_rules (
                    table_def_id, data_key, config, updated_at
                )
                VALUES ($1, $2, $3, now())
                "#,
                table_def_id,
                field.data_key,
                json_value
            )
            .execute(&mut *tx)
            .await
            .map_err(|e| Status::internal(format!("DB error: {e}")))?;
        }

        tx.commit()
            .await
            .map_err(|e| Status::internal(format!("DB error: {e}")))?;

        Ok(Response::new(ReplaceTableValidationResponse {
            success: true,
            message: format!(
                "Validation rules replaced for {}.{}",
                req.profile_name, req.table_name
            ),
        }))
    }
}
