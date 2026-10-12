use jiff_sqlx::ToSqlx;
use sqlx::{PgConnection, Row};

use super::{
    CurrencyCode, ExchangeRateError, ecb_observation_on_connection, required_publication_date,
};
use crate::modules::exchange_rates::{
    DirectRateRequest, DirectRateSource, OfficialRateObservation,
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

    fn supports_pair(
        &self,
        accounting_currency: CurrencyCode,
        foreign_currency: CurrencyCode,
    ) -> bool {
        accounting_currency.code() == "EUR"
            && ECB_PUBLISHED_CURRENCIES.contains(&foreign_currency.code())
    }

    fn required_rate_date(
        &self,
        context: super::DirectConversionContext,
    ) -> Result<jiff::civil::Date, ExchangeRateError> {
        required_publication_date(context)
    }

    async fn resolve_official(
        &self,
        connection: &mut PgConnection,
        request: DirectRateRequest,
    ) -> Result<OfficialRateObservation, ExchangeRateError> {
        if !self.supports_pair(request.accounting_currency, request.foreign_currency) {
            return Err(ExchangeRateError::InvalidRateSelection(
                crate::i18n::text_args(
                    "server-final-346656ed3f5e",
                    &[
                        ("v0", format!("{}", request.foreign_currency)),
                        ("v1", format!("{}", request.accounting_currency)),
                    ],
                ),
            ));
        }
        let rate_date = required_publication_date(request.context)?;
        let observation = ecb_observation_on_connection(
            connection,
            rate_date,
            request.foreign_currency,
            request.context.conversion_basis_date(),
        )
        .await?;
        Ok(observation)
    }

    async fn validate_official(
        &self,
        connection: &mut PgConnection,
        observation: &OfficialRateObservation,
        context: super::DirectConversionContext,
    ) -> Result<(), ExchangeRateError> {
        if observation.source_id != ECB_SOURCE_ID
            || observation.quote.accounting_currency().code() != "EUR"
            || observation.quote.accounting_units() != rust_decimal::Decimal::ONE
            || !self.supports_pair(
                observation.quote.accounting_currency(),
                observation.quote.foreign_currency(),
            )
            || observation.rate_date != required_publication_date(context)?
        {
            return Err(ExchangeRateError::InvalidEvidence(
                crate::i18n::text("server-final-62a14e9a4987").to_string(),
            ));
        }
        let row = sqlx::query(
            r#"SELECT observation.source_id, observation.accounting_currency,
                      observation.accounting_units, observation.foreign_currency,
                      observation.foreign_units, observation.source_record_key,
                      observation.source_payload_hash, observation.observation_hash,
                      observation.import_batch_id, batch.source_id AS batch_source_id,
                      batch.endpoint, batch.status
               FROM official_direct_rate_observations observation
               JOIN exchange_rate_import_batches batch ON batch.id = observation.import_batch_id
               WHERE observation.id = $1 AND observation.rate_date = $2"#,
        )
        .bind(observation.id)
        .bind(observation.rate_date.to_sqlx())
        .fetch_optional(&mut *connection)
        .await?
        .ok_or_else(|| {
            ExchangeRateError::InvalidEvidence(
                crate::i18n::text("server-final-508c27dc1cdd").to_string(),
            )
        })?;
        if row.try_get::<String, _>("source_id")? != observation.source_id
            || row.try_get::<String, _>("accounting_currency")?
                != observation.quote.accounting_currency().code()
            || crate::column_types::stored_decimal::read(&row, "accounting_units")?
                != observation.quote.accounting_units()
            || row.try_get::<String, _>("foreign_currency")?
                != observation.quote.foreign_currency().code()
            || crate::column_types::stored_decimal::read(&row, "foreign_units")?
                != observation.quote.foreign_units()
            || row.try_get::<String, _>("source_record_key")? != observation.source_record_key
            || row.try_get::<String, _>("source_payload_hash")? != observation.source_payload_hash
            || row.try_get::<String, _>("observation_hash")? != observation.observation_hash
            || row.try_get::<i64, _>("import_batch_id")? != observation.import_batch_id
            || row.try_get::<String, _>("batch_source_id")? != observation.source_id
            || row.try_get::<String, _>("endpoint")? != observation.source_endpoint
            || row.try_get::<super::status::ImportBatchStatus, _>("status")?
                != super::status::ImportBatchStatus::Succeeded
        {
            return Err(ExchangeRateError::InvalidEvidence(
                crate::i18n::text("server-final-2c438ff97f56").to_string(),
            ));
        }
        Ok(())
    }
}
