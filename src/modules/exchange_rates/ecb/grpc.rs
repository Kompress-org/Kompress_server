use crate::auth::rbac;
use crate::auth::rbac::objects::{ALL_EXCHANGE_RATES, action};
use common::proto::kompress::ecb::ecb_service_server::EcbService;
use common::proto::kompress::ecb::{
    EcbCurrencyCoverage, EcbImportBatch, GetEcbPipelineStatusRequest, GetEcbPipelineStatusResponse,
};
use sqlx::PgPool;
use tonic::{Request, Response, Status};

use super::{EcbImportBatchRow, ExchangeRateError, ecb_pipeline_status};

#[derive(Debug)]
pub struct EcbServiceImpl {
    pub db_pool: PgPool,
}

#[tonic::async_trait]
impl EcbService for EcbServiceImpl {
    async fn get_ecb_pipeline_status(
        &self,
        request: Request<GetEcbPipelineStatusRequest>,
    ) -> Result<Response<GetEcbPipelineStatusResponse>, Status> {
        rbac::authorize(&self.db_pool, &request, ALL_EXCHANGE_RATES, action::READ).await?;
        super::super::application::availability::require_enabled_anywhere(&self.db_pool).await?;
        let status = ecb_pipeline_status(&self.db_pool, request.into_inner().batch_limit)
            .await
            .map_err(|error| match error {
                ExchangeRateError::Internal(status) => status,
                error => crate::error::internal(error),
            })?;
        let rows = sqlx::query!(
            r#"SELECT foreign_currency AS currency, status AS "status: super::status::CurrencyCoverageStatus",
                      verified_from_date AS "verified_from_date: jiff_sqlx::Date",
                      verified_through_date AS "verified_through_date: jiff_sqlx::Date"
               FROM exchange_rate_coverage WHERE source_id = $1 AND accounting_currency = $2
               ORDER BY foreign_currency"#,
            super::ECB_SOURCE_ID,
            "EUR",
        )
        .fetch_all(&self.db_pool)
        .await
        .map_err(crate::error::internal)?;
        let currency_coverage = rows
            .into_iter()
            .map(|row| EcbCurrencyCoverage {
                currency: row.currency,
                status: common::proto::kompress::ecb::CurrencyCoverageStatus::from(row.status).into(),
                verified_from_date: row.verified_from_date.map(|date| date.to_jiff().to_string()),
                verified_through_date: row.verified_through_date.map(|date| date.to_jiff().to_string()),
            })
            .collect();
        Ok(Response::new(GetEcbPipelineStatusResponse {
            verified_through_date: status.verified_through_date.map(|date| date.to_string()),
            latest_verifiable_date: status.latest_verifiable_date.to_string(),
            healthy: status.healthy,
            days_behind: status.days_behind,
            import_running: status.import_running,
            next_import_at: status.next_import_at.to_string(),
            batches: status.batches.into_iter().map(batch_message).collect(),
            covered_currencies: status.covered_currencies,
            transactions_postable_through: status
                .transactions_postable_through
                .map(|date| date.to_string()),
            statements_postable_through: status
                .statements_postable_through
                .map(|date| date.to_string()),
            currency_coverage,
        }))
    }
}

fn batch_message(batch: EcbImportBatchRow) -> EcbImportBatch {
    EcbImportBatch {
        batch_id: batch.batch_id,
        status: common::proto::kompress::ecb::ImportBatchStatus::from(batch.status).into(),
        requested_from: batch.requested_from.to_string(),
        requested_through: batch.requested_through.to_string(),
        endpoint: batch.endpoint,
        started_at: batch.started_at.to_string(),
        completed_at: batch.completed_at.map(|value| value.to_string()),
        verified_through_date: batch.verified_through_date.map(|date| date.to_string()),
        observation_count: batch.observation_count,
        inserted_observation_count: batch.inserted_observation_count,
        error_message: batch.error_message,
    }
}
