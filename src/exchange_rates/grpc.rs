use common::proto::komp_ac::exchange_rates::exchange_rate_service_server::ExchangeRateService;
use common::proto::komp_ac::exchange_rates::{
    AddProfileForeignCurrencyRequest, GetProfileExchangeRateSettingsRequest,
    ListConversionEvidenceRequest, ListConversionEvidenceResponse, PreviewDirectConversionRequest,
    PreviewDirectConversionResponse, ProfileExchangeRateSettings, ProfileForeignCurrency,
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
    async fn preview_direct_conversion(
        &self,
        request: Request<PreviewDirectConversionRequest>,
    ) -> Result<Response<PreviewDirectConversionResponse>, Status> {
        rbac::authorize_exchange_rates(&self.db_pool, &request, &request.get_ref().profile_name)
            .await?;
        let result = super::preview_direct_conversion(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(result))
    }

    async fn list_conversion_evidence(
        &self,
        request: Request<ListConversionEvidenceRequest>,
    ) -> Result<Response<ListConversionEvidenceResponse>, Status> {
        rbac::authorize_exchange_rates(&self.db_pool, &request, &request.get_ref().profile_name)
            .await?;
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
        let result = super::settings::get_profile_settings(
            &self.db_pool,
            &request.into_inner().profile_name,
        )
        .await?;
        Ok(Response::new(result))
    }

    async fn add_profile_foreign_currency(
        &self,
        request: Request<AddProfileForeignCurrencyRequest>,
    ) -> Result<Response<ProfileForeignCurrency>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let request = request.into_inner();
        let result = super::settings::add_foreign_currency(
            &self.db_pool,
            &request.profile_name,
            &request.currency,
        )
        .await?;
        Ok(Response::new(result))
    }
}
