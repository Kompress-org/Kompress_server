use common::proto::kompress::common::Empty;
use common::proto::kompress::exchange_rates::exchange_rate_service_server::ExchangeRateService;
use common::proto::kompress::exchange_rates::{
    GetProfileExchangeRateSettingsRequest, ListConversionEvidenceRequest,
    ListConversionEvidenceResponse, ListRateSourcesResponse, PreviewDirectConversionRequest,
    PreviewDirectConversionResponse, ProfileExchangeRateSettings, RateSourceProvider,
};
use sqlx::PgPool;
use tonic::{Request, Response, Status};

use crate::auth::rbac;

#[derive(Debug)]
pub struct ExchangeRateServiceImpl {
    pub db_pool: PgPool,
}

#[tonic::async_trait]
impl ExchangeRateService for ExchangeRateServiceImpl {
    async fn list_waiting_conversions(
        &self,
        request: Request<common::proto::kompress::exchange_rates::WaitingConversionsRequest>,
    ) -> Result<Response<common::proto::kompress::exchange_rates::ListWaitingConversionsResponse>, Status> {
        Ok(Response::new(super::waiting::list(&self.db_pool, request).await?))
    }

    async fn list_rate_sources(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<ListRateSourcesResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        super::require_enabled_anywhere(&self.db_pool).await?;
        Ok(Response::new(ListRateSourcesResponse {
            sources: super::source_ids()
                .into_iter()
                .map(|id| RateSourceProvider { id })
                .collect(),
        }))
    }

    async fn preview_direct_conversion(
        &self,
        request: Request<PreviewDirectConversionRequest>,
    ) -> Result<Response<PreviewDirectConversionResponse>, Status> {
        rbac::authorize_exchange_rates(&self.db_pool, &request, &request.get_ref().profile_name)
            .await?;
        let result = crate::modules::exchange_rates::preview_direct_conversion(
            &self.db_pool,
            request.into_inner(),
        )
        .await?;
        Ok(Response::new(result))
    }

    async fn list_conversion_evidence(
        &self,
        request: Request<ListConversionEvidenceRequest>,
    ) -> Result<Response<ListConversionEvidenceResponse>, Status> {
        rbac::authorize_exchange_rates(&self.db_pool, &request, &request.get_ref().profile_name)
            .await?;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let query = request.get_ref();
        rbac::authorize_table_for_role(
            &self.db_pool, &role, &query.profile_name, &query.table_name, rbac::action::READ,
        ).await?;
        let result = crate::modules::exchange_rates::list_conversion_evidence(
            &self.db_pool,
            request.into_inner(),
        )
        .await?;
        Ok(Response::new(result))
    }

    async fn get_profile_exchange_rate_settings(
        &self,
        request: Request<GetProfileExchangeRateSettingsRequest>,
    ) -> Result<Response<ProfileExchangeRateSettings>, Status> {
        rbac::authorize_exchange_rates(&self.db_pool, &request, &request.get_ref().profile_name)
            .await?;
        crate::capabilities::runtime::selection::require_enabled(
            &self.db_pool,
            &request.get_ref().profile_name,
            "exchange_rates",
        )
        .await?;
        let result = super::settings_read::get_profile_settings(
            &self.db_pool,
            &request.into_inner().profile_name,
        )
        .await?;
        Ok(Response::new(result))
    }
}
