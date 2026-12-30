use common::proto::kompress::pricing::{pricing_server::Pricing, *};
use common::proto::kompress::tables_data::{
    OwnerMovePreview, PostTableDataResponse, ProtectedChangeResponse, PutTableDataResponse,
    protected_change_request::Change,
};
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

impl PricingService {
    async fn protected_change(
        &self,
        request: Request<PricedProtectedChangeRequest>,
        apply: bool,
    ) -> Result<(ProtectedChangeResponse, OwnerMovePreview), Status> {
        let (metadata, extensions, input) = request.into_parts();
        let missing = || crate::i18n::status(tonic::Code::InvalidArgument, "server-bf832e56a2d8");
        let change = input.change.ok_or_else(missing)?;
        match change.change.as_ref().ok_or_else(missing)? {
            Change::Insert(_) => {}
            Change::Update(update) => {
                if update.update.as_ref().ok_or_else(missing)?.data.is_empty() {
                    return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-2fdaa5598fb7"));
                }
            }
            Change::Delete(_) => return Err(crate::i18n::status(
                tonic::Code::InvalidArgument, "server-protection-priced-delete",
            )),
        }
        let pricing = super::options::SaveOptions::from_proto(input.choices)?;
        let service = crate::tables_data::grpc::TablesDataService {
            db_pool: self.db_pool.clone(),
            indexer_tx: self.indexer_tx.clone(),
        };
        crate::tables_data::protection::run(
            &service, Request::from_parts(metadata, extensions, change), apply, Some(pricing),
        ).await
    }
}

#[tonic::async_trait]
impl Pricing for PricingService {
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

    async fn apply_priced_protected_change(
        &self,
        request: Request<PricedProtectedChangeRequest>,
    ) -> Result<Response<ProtectedChangeResponse>, Status> {
        let (response, _) = self.protected_change(request, true).await?;
        Ok(Response::new(response))
    }

    async fn preview_priced_protected_change(
        &self,
        request: Request<PricedProtectedChangeRequest>,
    ) -> Result<Response<OwnerMovePreview>, Status> {
        let (_, preview) = self.protected_change(request, false).await?;
        Ok(Response::new(preview))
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
        let row = request.get_ref().row.as_ref().ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-bf832e56a2d8")
        })?;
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
        let row = input.row.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-bf832e56a2d8")
        })?;
        let options = super::options::SaveOptions::from_proto(input.choices)?;
        let result = super::record_api::post(
            &self.db_pool,
            row,
            options,
            actor,
            key,
            &self.indexer_tx,
            &preferences.timezone,
            Some(&preferences.phone_country),
        )
        .await?;
        Ok(Response::new(result))
    }

    async fn preview_priced_owner_move(
        &self,
        request: Request<PutPricedRecordRequest>,
    ) -> Result<Response<common::proto::kompress::tables_data::OwnerMovePreview>, Status> {
        use crate::tables_data::operations::owner_move;
        let actor = rbac::claims(&request)?.sub;
        let preferences = load_user_table_preferences(&self.db_pool, actor).await?;
        let input = request.into_inner();
        let row = input.row.ok_or_else(owner_move::stale)?;
        let pricing = super::options::SaveOptions::from_proto(input.choices)?;
        let options = super::record_api::options(&self.db_pool, &row.profile_name, pricing).await?;
        let (_, preview) = owner_move::run(
            &self.db_pool, &self.indexer_tx, row, actor, &preferences.timezone,
            Some(&preferences.phone_country),
            Some(options), input.owner_move.ok_or_else(owner_move::stale)?, false,
        ).await?;
        Ok(Response::new(preview))
    }

    async fn put_priced_record(
        &self,
        request: Request<PutPricedRecordRequest>,
    ) -> Result<Response<PutTableDataResponse>, Status> {
        let row = request.get_ref().row.as_ref().ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-bf832e56a2d8")
        })?;
        let actor = authorize_table_action(
            &self.db_pool,
            &request,
            &row.profile_name,
            &row.table_name,
            action::UPDATE,
        )
        .await?;
        if request.get_ref().owner_move.is_some() {
            authorize_table_action(
                &self.db_pool, &request, &row.profile_name, &row.table_name, action::READ,
            ).await?;
        }
        let preferences = load_user_table_preferences(&self.db_pool, actor).await?;
        let input = request.into_inner();
        let row = input.row.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-bf832e56a2d8")
        })?;
        let options = super::options::SaveOptions::from_proto(input.choices)?;
        let result = super::record_api::put(
            &self.db_pool,
            row,
            options,
            actor,
            &self.indexer_tx,
            &preferences.timezone,
            Some(&preferences.phone_country),
            input.owner_move,
        )
        .await?;
        Ok(Response::new(result))
    }
}
