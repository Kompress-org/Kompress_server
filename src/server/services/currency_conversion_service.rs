use std::str::FromStr;

use chrono::NaiveDate;
use common::proto::komp_ac::currency_conversion::{
    ConvertCurrencyRequest, ConvertCurrencyResponse, FxRateComponent, ListRequiredCurrenciesRequest,
    ListRequiredCurrenciesResponse, ResolveRateRequest, ResolvedFxRate as ProtoResolvedFxRate,
    currency_conversion_server::CurrencyConversion,
};
use rust_decimal::Decimal;
use sqlx::PgPool;
use tonic::{Request, Response, Status};

use crate::fx::{
    FxError, ResolvedFxRate, convert_decimal_money, currency, required_money_currencies,
    resolve_rate,
};

pub struct CurrencyConversionService {
    pub db_pool: PgPool,
}

#[tonic::async_trait]
impl CurrencyConversion for CurrencyConversionService {
    async fn convert_currency(
        &self,
        request: Request<ConvertCurrencyRequest>,
    ) -> Result<Response<ConvertCurrencyResponse>, Status> {
        let request = request.into_inner();
        let amount = Decimal::from_str(&request.amount)
            .map_err(|_| Status::invalid_argument("amount must be an exact decimal string"))?;
        let from = currency(&request.source_currency).map_err(fx_status)?;
        let to = currency(&request.target_currency).map_err(fx_status)?;
        let source = required_source(&request.source)?;
        let as_of = parse_optional_date(&request.as_of_date)?;
        let rate = resolve_rate(&self.db_pool, source, as_of, from, to)
            .await
            .map_err(fx_status)?;
        let converted = convert_decimal_money(amount, from, rate).map_err(fx_status)?;
        let resolved_rate = proto_rate(&converted.rate);
        Ok(Response::new(ConvertCurrencyResponse {
            amount: converted.amount.to_string(),
            currency: converted.currency.iso_alpha_code.to_string(),
            resolved_rate: Some(resolved_rate),
        }))
    }

    async fn resolve_rate(
        &self,
        request: Request<ResolveRateRequest>,
    ) -> Result<Response<ProtoResolvedFxRate>, Status> {
        let request = request.into_inner();
        let from = currency(&request.source_currency).map_err(fx_status)?;
        let to = currency(&request.target_currency).map_err(fx_status)?;
        let source = required_source(&request.source)?;
        let as_of = parse_optional_date(&request.as_of_date)?;
        let rate = resolve_rate(&self.db_pool, source, as_of, from, to)
            .await
            .map_err(fx_status)?;
        Ok(Response::new(proto_rate(&rate)))
    }

    async fn list_required_currencies(
        &self,
        _request: Request<ListRequiredCurrenciesRequest>,
    ) -> Result<Response<ListRequiredCurrenciesResponse>, Status> {
        let mut currencies = required_money_currencies(&self.db_pool)
            .await
            .map_err(fx_status)?
            .into_iter()
            .map(|currency| currency.iso_alpha_code.to_string())
            .collect::<Vec<_>>();
        currencies.sort();
        Ok(Response::new(ListRequiredCurrenciesResponse { currencies }))
    }
}

fn required_source(source: &str) -> Result<&str, Status> {
    let source = source.trim();
    if source.is_empty() {
        Err(Status::invalid_argument("exchange-rate source is required"))
    } else {
        Ok(source)
    }
}

fn parse_optional_date(value: &str) -> Result<Option<NaiveDate>, Status> {
    if value.trim().is_empty() {
        Ok(None)
    } else {
        NaiveDate::parse_from_str(value, "%Y-%m-%d")
            .map(Some)
            .map_err(|_| Status::invalid_argument("as_of_date must use YYYY-MM-DD"))
    }
}

fn proto_rate(rate: &ResolvedFxRate) -> ProtoResolvedFxRate {
    ProtoResolvedFxRate {
        source_currency: rate.from.iso_alpha_code.to_string(),
        target_currency: rate.to.iso_alpha_code.to_string(),
        rate: rate.rate.to_string(),
        effective_date: rate.effective_date.to_string(),
        source: rate.source.clone(),
        rate_set_id: rate.rate_set_id,
        revision: rate.revision,
        base_currency: rate.base_currency.iso_alpha_code.to_string(),
        components: rate
            .components
            .iter()
            .map(|component| FxRateComponent {
                currency: component.currency.iso_alpha_code.to_string(),
                units_per_base: component.units_per_base.to_string(),
            })
            .collect(),
    }
}

fn fx_status(error: FxError) -> Status {
    match error {
        FxError::UnknownCurrency(_)
        | FxError::CurrencyMismatch { .. }
        | FxError::InvalidAmount(_)
        | FxError::InvalidQuote { .. }
        | FxError::RateOverflow { .. } => Status::invalid_argument(error.to_string()),
        FxError::RateSetUnavailable { .. } | FxError::QuoteUnavailable { .. } => {
            Status::failed_precondition(error.to_string())
        }
        FxError::Database(_) | FxError::Money(_) => Status::internal(error.to_string()),
    }
}
