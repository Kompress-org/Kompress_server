// src/table_validation/get/service.rs

use tonic::{Request, Response, Status};
use sqlx::PgPool;
use serde::Deserialize;
use common::proto::komp_ac::table_validation::{
    table_validation_service_server::TableValidationService,
    GetTableValidationRequest, TableValidationResponse,
    FieldValidation, CharacterLimits, CountMode as PbCountMode,
};
use crate::table_validation::post::repo; // repo still lives in post

#[derive(Deserialize)]
struct FieldConfig {
    #[serde(default)]
    character_limits: Option<CharacterLimitsCfg>,
}

#[derive(Deserialize)]
struct CharacterLimitsCfg {
    #[serde(default)] min: Option<u32>,
    #[serde(default)] max: Option<u32>,
    #[serde(default)] warn_at: Option<u32>,
    #[serde(default)] count_mode: Option<String>, // "CHARS"/"BYTES"/"DISPLAY_WIDTH"
}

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

        // 3. Map JSON -> proto
        let mut fields_out = Vec::new();
        for r in rules {
            let cfg: FieldConfig = match serde_json::from_value(r.config) {
                Ok(c) => c,
                Err(e) => {
                    tracing::warn!("Invalid config for {}: {}", r.data_key, e);
                    continue;
                }
            };

            if let Some(cl) = cfg.character_limits {
                let min = cl.min.unwrap_or(0);
                let max = cl.max.unwrap_or(0);

                // Skip "empty" validations (min=0,max=0,warn_at=None)
                if min == 0 && max == 0 && cl.warn_at.is_none() {
                    continue;
                }

                let pb_mode = match cl.count_mode.as_deref() {
                    Some("BYTES") => PbCountMode::Bytes as i32,
                    Some("DISPLAY_WIDTH") => PbCountMode::DisplayWidth as i32,
                    _ => PbCountMode::Chars as i32,
                };

                let limits = CharacterLimits {
                    min,
                    max,
                    warn_at: cl.warn_at,
                    count_mode: pb_mode,
                };

                fields_out.push(FieldValidation {
                    data_key: r.data_key,
                    limits: Some(limits),
                });
            }
        }

        Ok(Response::new(TableValidationResponse { fields: fields_out }))
    }
}
