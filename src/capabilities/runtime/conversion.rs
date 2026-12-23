use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use super::*;

use crate::modules::exchange_rates::application::capability::ExchangeRatesCapability;

pub(crate) enum ModuleConversion {
    ExchangeRates(ExchangeRatesCapability),
}

impl ModuleConversion {
    pub(crate) async fn record_rate(
        &self,
        connection: &mut PgConnection,
        profile: &str,
        accounting: &'static rusty_money::iso::Currency,
        foreign: &'static rusty_money::iso::Currency,
        basis: jiff::civil::Date,
        publication: Option<jiff::civil::Date>,
    ) -> Result<Option<(jiff::civil::Date, rust_decimal::Decimal)>, Status> {
        match self {
            Self::ExchangeRates(module) => module.record_rate(connection, profile, accounting, foreign, basis, publication).await,
        }
    }
}

impl crate::currency_conversion::CurrencyConversion for ModuleConversion {
    async fn record(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        request: &crate::currency_conversion::ConversionRequest,
        context: &crate::currency_conversion::ConversionContext,
        result: &crate::currency_conversion::ConversionResult,
    ) -> Result<crate::currency_conversion::ConversionRecord, Status> {
        match self {
            Self::ExchangeRates(module) => module.record(tx, request, context, result).await,
        }
    }

    async fn quote(
        &self,
        connection: &mut PgConnection,
        request: &crate::currency_conversion::ConversionRequest,
    ) -> Result<crate::currency_conversion::ConversionQuote, Status> {
        match self {
            Self::ExchangeRates(module) => module.quote(connection, request).await,
        }
    }

    async fn quote_row(
        &self,
        connection: &mut PgConnection,
        request: &crate::currency_conversion::ConversionRequest,
    ) -> Result<Option<crate::currency_conversion::ConversionQuote>, Status> {
        match self {
            Self::ExchangeRates(module) => module.quote_row(connection, request).await,
        }
    }

    async fn validate_currency(
        &self,
        connection: &mut PgConnection,
        profile_name: &str,
        currency: &'static rusty_money::iso::Currency,
        require_coverage: bool,
    ) -> Result<(), Status> {
        match self {
            Self::ExchangeRates(module) => {
                module
                    .validate_currency(connection, profile_name, currency, require_coverage)
                    .await
            }
        }
    }

    async fn validate_source(&self, source_id: &str) -> Result<(), Status> {
        match self {
            Self::ExchangeRates(module) => module.validate_source(source_id).await,
        }
    }
}
