use common::proto::komp_ac::common::Empty;
use common::proto::komp_ac::exchange_rates::exchange_rate_service_server::ExchangeRateService;
use common::proto::komp_ac::exchange_rates::{
    AddProfileCurrencySourceRequest, GetProfileExchangeRateSettingsRequest,
    ListConversionEvidenceRequest, ListConversionEvidenceResponse, ListRateSourcesResponse,
    PreviewDirectConversionRequest, PreviewDirectConversionResponse, ProfileExchangeRateSettings,
    ProfileForeignCurrency, RateSourceProvider,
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
    async fn list_rate_sources(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<ListRateSourcesResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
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
        crate::capabilities::selection::require_enabled(&self.db_pool, &request.get_ref().profile_name, "exchange_rates").await?;
        let result = super::preview_direct_conversion(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(result))
    }

    async fn list_conversion_evidence(
        &self,
        request: Request<ListConversionEvidenceRequest>,
    ) -> Result<Response<ListConversionEvidenceResponse>, Status> {
        rbac::authorize_exchange_rates(&self.db_pool, &request, &request.get_ref().profile_name)
            .await?;
        crate::capabilities::selection::require_enabled(&self.db_pool, &request.get_ref().profile_name, "exchange_rates").await?;
        let result =
            crate::tables_data::list_conversion_evidence(&self.db_pool, request.into_inner())
                .await?;
        Ok(Response::new(result))
    }

    async fn get_profile_exchange_rate_settings(
        &self,
        request: Request<GetProfileExchangeRateSettingsRequest>,
    ) -> Result<Response<ProfileExchangeRateSettings>, Status> {
        rbac::authorize_exchange_rates(&self.db_pool, &request, &request.get_ref().profile_name)
            .await?;
        crate::capabilities::selection::require_enabled(&self.db_pool, &request.get_ref().profile_name, "exchange_rates").await?;
        let result = super::settings::get_profile_settings(
            &self.db_pool,
            &request.into_inner().profile_name,
        )
        .await?;
        Ok(Response::new(result))
    }

    async fn add_profile_currency_source(
        &self,
        request: Request<AddProfileCurrencySourceRequest>,
    ) -> Result<Response<ProfileForeignCurrency>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let request = request.into_inner();
        let result = super::settings::add_currency_source(
            &self.db_pool,
            &request.profile_name,
            &request.currency,
            &request.source_id,
            request.make_default,
        )
        .await?;
        Ok(Response::new(result))
    }
}
