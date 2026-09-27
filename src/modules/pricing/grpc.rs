use common::proto::komp_ac::pricing::{pricing_server::Pricing, *};
use common::proto::komp_ac::tables_data::{PostTableDataResponse, PutTableDataResponse};
use tokio::sync::mpsc;
use tonic::{Request, Response, Status};

use crate::auth::rbac::{self, action};
use crate::db::DatabaseContext;
use crate::search::IndexCommand;
use crate::tables_data::grpc::{
    authorize_table_action, load_user_table_preferences, require_post_operation,
};

#[derive(Debug)]
pub struct PricingService {
    pub db_pool: DatabaseContext,
    pub indexer_tx: mpsc::Sender<IndexCommand>,
}

#[tonic::async_trait]
impl Pricing for PricingService {
    async fn put_reviewed_record(
        &self, request: Request<PutReviewedRecordRequest>,
    ) -> Result<Response<PutReviewedRecordResponse>, Status> {
        let row = request.get_ref().row.as_ref().ok_or_else(|| Status::invalid_argument("Document update is required"))?;
        let actor = authorize_table_action(&self.db_pool, &request, &row.profile_name, &row.table_name, action::UPDATE).await?;
        let preferences = load_user_table_preferences(&self.db_pool, actor).await?;
        let input = request.into_inner();
        let row = input.row.ok_or_else(|| Status::invalid_argument("Document update is required"))?;
        let mut options = input.accounting_conversion_options.map(|conversion| crate::capabilities::RowOptionsRequest::Accounting(conversion).prepare());
        if !input.choices.is_empty() {
            options = Some(crate::capabilities::RowOptions::with_pricing(options, super::options::SaveOptions::from_proto(input.choices)?)?);
        }
        crate::capabilities::for_profile(&self.db_pool, &row.profile_name).await?.validate_row_options(options.as_ref().map(|options| options.values()))?;
        let (saved, inventory_preview) = crate::tables_data::operations::put_table_data::put_table_data_with_review(
            &self.db_pool, row, &self.indexer_tx, &preferences.timezone, Some(&preferences.phone_country),
            input.confirmed, &input.expected_affected_profiles, options, Some(actor),
            Some((&input.inventory_fingerprint, input.inventory_accounting)),
        ).await?;
        Ok(Response::new(PutReviewedRecordResponse { saved: inventory_preview.is_none().then_some(saved), inventory_preview }))
    }

    async fn get_pricing_setup(
        &self,
        request: Request<GetPricingSetupRequest>,
    ) -> Result<Response<PricingSetup>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        Ok(Response::new(
            super::api::setup(&self.db_pool, &role, request.into_inner()).await?,
        ))
    }

    async fn create_pricing_tables(
        &self,
        request: Request<CreatePricingTablesRequest>,
    ) -> Result<Response<CreatePricingTablesResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        Ok(Response::new(
            super::create_tables::create(&self.db_pool, request.into_inner()).await?,
        ))
    }

    async fn preview_pricing(
        &self,
        request: Request<PreviewPricingRequest>,
    ) -> Result<Response<PreviewPricingResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        Ok(Response::new(
            super::api::preview(&self.db_pool, &role, request.into_inner()).await?,
        ))
    }

    async fn get_pricing_history(
        &self,
        request: Request<GetPricingHistoryRequest>,
    ) -> Result<Response<PricingHistory>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        Ok(Response::new(
            super::api::history(&self.db_pool, &role, request.into_inner()).await?,
        ))
    }

    async fn post_priced_record(
        &self,
        request: Request<PostPricedRecordRequest>,
    ) -> Result<Response<PostTableDataResponse>, Status> {
        let row = request
            .get_ref()
            .row
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("Sale row is required"))?;
        let actor = authorize_table_action(
            &self.db_pool,
            &request,
            &row.profile_name,
            &row.table_name,
            action::INSERT,
        )
        .await?;
        let key = require_post_operation(&request, jiff::Timestamp::now())?;
        let preferences = load_user_table_preferences(&self.db_pool, actor).await?;
        let input = request.into_inner();
        let row = input
            .row
            .ok_or_else(|| Status::invalid_argument("Sale row is required"))?;
        let options = super::options::SaveOptions::from_proto(input.choices)?;
        let result = super::record_api::post(
            &self.db_pool,
            row,
            options,
            input.accounting_conversion_options,
            actor,
            key,
            &self.indexer_tx,
            &preferences.timezone,
            Some(&preferences.phone_country),
        )
        .await?;
        Ok(Response::new(result))
    }

    async fn put_priced_record(
        &self,
        request: Request<PutPricedRecordRequest>,
    ) -> Result<Response<PutTableDataResponse>, Status> {
        let row = request
            .get_ref()
            .row
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("Sale row is required"))?;
        let actor = authorize_table_action(
            &self.db_pool,
            &request,
            &row.profile_name,
            &row.table_name,
            action::UPDATE,
        )
        .await?;
        let preferences = load_user_table_preferences(&self.db_pool, actor).await?;
        let input = request.into_inner();
        let row = input
            .row
            .ok_or_else(|| Status::invalid_argument("Sale row is required"))?;
        let options = super::options::SaveOptions::from_proto(input.choices)?;
        let result = super::record_api::put(
            &self.db_pool,
            row,
            options,
            input.accounting_conversion_options,
            actor,
            &self.indexer_tx,
            &preferences.timezone,
            Some(&preferences.phone_country),
            input.confirmed,
            input.expected_affected_profiles,
        )
        .await?;
        Ok(Response::new(result))
    }
}
