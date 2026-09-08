use jiff::civil::Date;
use sqlx::PgConnection;

use super::{CurrencyCode, DirectConversionContext, ExchangeRateError, OfficialRateObservation};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DirectRateRequest {
    pub foreign_currency: CurrencyCode,
    pub accounting_currency: CurrencyCode,
    pub context: DirectConversionContext,
}

#[tonic::async_trait]
pub trait DirectRateSource: Send + Sync {
    fn id(&self) -> &'static str;
    fn supports_pair(
        &self,
        accounting_currency: CurrencyCode,
        foreign_currency: CurrencyCode,
    ) -> bool;
    fn required_rate_date(
        &self,
        context: DirectConversionContext,
    ) -> Result<Date, ExchangeRateError>;
    async fn resolve_official(
        &self,
        connection: &mut PgConnection,
        request: DirectRateRequest,
    ) -> Result<OfficialRateObservation, ExchangeRateError>;
    async fn validate_official(
        &self,
        connection: &mut PgConnection,
        observation: &OfficialRateObservation,
        context: DirectConversionContext,
    ) -> Result<(), ExchangeRateError>;
}
