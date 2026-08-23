use jiff_sqlx::ToSqlx;
use sqlx::{PgConnection, Row};

use super::{
    CurrencyCode, ExchangeRateError, ecb_observation_on_connection, required_publication_date,
};
use crate::exchange_rates::{
    DirectOfficialObservation, DirectQuote, DirectRateRequest, DirectRateSource,
};

pub const ECB_SOURCE_ID: &str = "ecb";

const ECB_PUBLISHED_CURRENCIES: &[&str] = &[
    "AUD", "BGN", "BRL", "CAD", "CHF", "CNY", "CZK", "DKK", "GBP", "HKD", "HUF", "IDR", "ILS",
    "INR", "ISK", "JPY", "KRW", "MXN", "MYR", "NOK", "NZD", "PHP", "PLN", "RON", "SEK", "SGD",
    "THB", "TRY", "USD", "ZAR",
];

pub struct EcbDirectRateSource;
pub static ECB_DIRECT_RATE_SOURCE: EcbDirectRateSource = EcbDirectRateSource;

#[tonic::async_trait]
impl DirectRateSource for EcbDirectRateSource {
    fn id(&self) -> &'static str {
        ECB_SOURCE_ID
    }

    fn accounting_currency(&self) -> CurrencyCode {
        CurrencyCode::eur()
    }

    fn supports_foreign_currency(&self, currency: CurrencyCode) -> bool {
        ECB_PUBLISHED_CURRENCIES.contains(&currency.code())
    }

    async fn resolve_official(
        &self,
        connection: &mut PgConnection,
        request: DirectRateRequest,
    ) -> Result<DirectOfficialObservation, ExchangeRateError> {
        if request.accounting_currency != self.accounting_currency()
            || !self.supports_foreign_currency(request.foreign_currency)
        {
            return Err(ExchangeRateError::InvalidRateSelection(format!(
                "ECB supports direct conversion from its published currencies into EUR, not {}/{}",
                request.foreign_currency, request.accounting_currency
            )));
        }
        let rate_date = required_publication_date(request.context)?;
        let observation = ecb_observation_on_connection(
            connection,
            rate_date,
            request.foreign_currency,
            request.context.conversion_basis_date(),
        )
        .await?;
        let endpoint = sqlx::query_scalar::<_, String>(
            "SELECT endpoint FROM ecb_import_batches WHERE id = $1",
        )
        .bind(observation.import_batch_id)
        .fetch_one(&mut *connection)
        .await?;
        Ok(DirectOfficialObservation {
            source_id: ECB_SOURCE_ID,
            observation_id: observation.id,
            quote: DirectQuote::new(
                self.accounting_currency(),
                rust_decimal::Decimal::ONE,
                observation.currency,
                observation.units_per_eur,
            )?,
            rate_date: observation.rate_date,
            fetched_at: observation.fetched_at,
            source_payload_hash: observation.source_payload_hash,
            observation_hash: observation.observation_hash,
            import_batch_id: observation.import_batch_id,
            source_endpoint: endpoint,
        })
    }

    async fn validate_official(
        &self,
        connection: &mut PgConnection,
        observation: &DirectOfficialObservation,
        context: super::DirectConversionContext,
    ) -> Result<(), ExchangeRateError> {
        if observation.source_id != ECB_SOURCE_ID
            || observation.quote.accounting_currency != self.accounting_currency()
            || observation.quote.accounting_units != rust_decimal::Decimal::ONE
            || !self.supports_foreign_currency(observation.quote.foreign_currency)
            || observation.rate_date != required_publication_date(context)?
        {
            return Err(ExchangeRateError::InvalidEvidence(
                "official ECB evidence does not match its direct-rate request".to_string(),
            ));
        }
        let row = sqlx::query(
            r#"SELECT observation.currency, observation.units_per_eur,
                      observation.source_payload_hash, observation.observation_hash,
                      observation.import_batch_id, batch.endpoint, batch.status
               FROM ecb_reference_rate_observations observation
               JOIN ecb_import_batches batch ON batch.id = observation.import_batch_id
               WHERE observation.id = $1 AND observation.rate_date = $2"#,
        )
        .bind(observation.observation_id)
        .bind(observation.rate_date.to_sqlx())
        .fetch_optional(&mut *connection)
        .await?
        .ok_or_else(|| {
            ExchangeRateError::InvalidEvidence("ECB observation does not exist".to_string())
        })?;
        if row.try_get::<String, _>("currency")? != observation.quote.foreign_currency.code()
            || row.try_get::<rust_decimal::Decimal, _>("units_per_eur")?
                != observation.quote.foreign_units
            || row.try_get::<String, _>("source_payload_hash")? != observation.source_payload_hash
            || row.try_get::<String, _>("observation_hash")? != observation.observation_hash
            || row.try_get::<i64, _>("import_batch_id")? != observation.import_batch_id
            || row.try_get::<String, _>("endpoint")? != observation.source_endpoint
            || row.try_get::<String, _>("status")? != "succeeded"
        {
            return Err(ExchangeRateError::InvalidEvidence(
                "ECB observation does not match immutable storage".to_string(),
            ));
        }
        Ok(())
    }
}
