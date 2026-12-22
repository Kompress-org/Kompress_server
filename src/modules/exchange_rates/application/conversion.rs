use crate::column_types::money::IsoMoney;
use common::proto::kompress::exchange_rates::ExchangeRateSource;
use sqlx::{PgConnection, PgPool};

use super::super::rates::conversion::convert_official_on_connection;
use super::super::rates::custom::convert_with_custom_rate_on_connection;
use super::*;

pub async fn convert_official(
    pool: &PgPool,
    source_id: &str,
    accounting_currency: CurrencyCode,
    original_money: IsoMoney,
    context: DirectConversionContext,
) -> Result<DirectConversion, ExchangeRateError> {
    super::require_operation_enabled(pool).await?;
    let mut connection = pool.acquire().await?;
    convert_official_on_connection(
        &mut connection,
        source_id,
        accounting_currency,
        CurrencyCode::from_iso(original_money.currency()),
        original_money,
        context,
    )
    .await
}

pub async fn convert_with_custom_rate(
    pool: &sqlx::PgPool,
    profile_name: &str,
    original_money: IsoMoney,
    context: DirectConversionContext,
) -> Result<DirectConversion, ExchangeRateError> {
    let profile = sqlx::query_scalar!(
        "SELECT accounting_currency FROM schemas WHERE name = $1",
        profile_name,
    )
    .fetch_optional(pool)
    .await?
    .ok_or_else(|| ExchangeRateError::UnknownProfile {
        profile: profile_name.to_string(),
    })?;
    let selected = crate::capabilities::for_profile(pool, profile_name)
        .await
        .map_err(|error| ExchangeRateError::Database(error.to_string()))?;
    if !selected.contains("exchange_rates") {
        return Err(ExchangeRateError::ModuleDisabled);
    }
    let accounting = accounting_currency(profile)?;
    let foreign = CurrencyCode::from_iso(original_money.currency());
    if accounting == foreign {
        return Ok(DirectConversion {
            original_money,
            converted_money: original_money,
            context,
            rate: ConversionRate::SameCurrency,
            selection_reason: String::new(),
            source_id: String::new(),
        });
    }
    let mut connection = pool.acquire().await?;
    let source_id = if matches!(context, DirectConversionContext::SpecificPublicationDate { .. }) {
        String::new()
    } else {
        super::settings_read::resolve_profile_source(
            &mut connection, profile_name, accounting, foreign, None,
        ).await?.0
    };
    convert_with_custom_rate_on_connection(
        &mut connection,
        profile_name,
        &source_id,
        accounting,
        foreign,
        original_money,
        context,
    )
    .await
}

fn accounting_currency(value: Option<String>) -> Result<CurrencyCode, ExchangeRateError> {
    let value = value.ok_or_else(|| sqlx::Error::ColumnDecode {
        index: format!("{:?}", "accounting_currency"),
        source: Box::new(sqlx::error::UnexpectedNullError),
    })?;
    CurrencyCode::from_stored_code(&value)
}

/// Rates are quoted against the accounting currency, so one side must be it.
/// There are no chained rates.
pub(crate) async fn convert_with_selection_on_connection(
    connection: &mut PgConnection,
    profile_name: &str,
    original_money: IsoMoney,
    target_currency: CurrencyCode,
    selection: ResolvedExchangeRateSelection,
) -> Result<DirectConversion, ExchangeRateError> {
    let (rate, source_id) = resolve_rate_on_connection(
        connection, profile_name, CurrencyCode::from_iso(original_money.currency()), target_currency, &selection,
    ).await?;
    let converted_money = match &rate {
        ConversionRate::SameCurrency => original_money,
        ConversionRate::SavedCustom(custom) => custom.quote.convert(original_money)?,
        ConversionRate::Official(official) => official.quote.convert(original_money)?,
    };
    Ok(DirectConversion {
        original_money, converted_money, rate, source_id,
        context: selection.context,
        selection_reason: selection.reason,
    })
}

/// Resolve the observation without an amount. Documents with amounts only on
/// their lines accept the same observation as a document with a local total.
pub(super) async fn resolve_rate_on_connection(
    connection: &mut PgConnection,
    profile_name: &str,
    original_currency: CurrencyCode,
    target_currency: CurrencyCode,
    selection: &ResolvedExchangeRateSelection,
) -> Result<(ConversionRate, String), ExchangeRateError> {
    let profile = sqlx::query_scalar!(
        "SELECT accounting_currency FROM schemas WHERE name = $1",
        profile_name,
    )
    .fetch_optional(&mut *connection)
    .await?
    .ok_or_else(|| ExchangeRateError::UnknownProfile {
        profile: profile_name.to_string(),
    })?;
    let accounting_currency = accounting_currency(profile)?;
    if original_currency == target_currency {
        return Ok((ConversionRate::SameCurrency, String::new()));
    }
    let foreign_currency = if target_currency == accounting_currency {
        original_currency
    } else if original_currency == accounting_currency {
        target_currency
    } else {
        return Err(invalid(&crate::i18n::text_args(
            "server-conversion-no-rate-pair",
            &[
                ("v0", original_currency.to_string()),
                ("v1", target_currency.to_string()),
                ("v2", accounting_currency.to_string()),
            ],
        )));
    };
    if let Some(record_id) = selection.custom_rate_record_id {
        if selection.source != ExchangeRateSource::SavedCustom {
            return Err(choice_error("server-conversion-choice-rate"));
        }
        let custom = super::super::rates::custom::rate_by_id(connection, profile_name, record_id, selection.custom_rate_version)
            .await?.ok_or_else(|| choice_error("server-conversion-choice-rate"))?;
        let pair = (custom.quote.accounting_currency(), custom.quote.foreign_currency());
        if !((pair.0 == original_currency && pair.1 == target_currency)
            || (pair.1 == original_currency && pair.0 == target_currency))
        {
            return Err(choice_error("server-conversion-choice-pair"));
        }
        if let DirectConversionContext::SpecificPublicationDate { publication_date, .. } = selection.context {
            if custom.rate_date != publication_date {
                return Err(choice_error("server-conversion-choice-date-mismatch"));
            }
        }
        return Ok((ConversionRate::SavedCustom(custom), String::new()));
    }
    if selection.is_manual() {
        let custom = super::super::rates::custom::resolve_custom_on_connection(
            connection, profile_name, "", accounting_currency, foreign_currency, selection.context,
        ).await?;
        return Ok((ConversionRate::SavedCustom(custom), String::new()));
    }
    let (source_id, source_override) = super::settings_read::resolve_profile_source(
        &mut *connection,
        profile_name,
        accounting_currency,
        foreign_currency,
        selection.requested_source_id.as_deref(),
    )
    .await?;
    if source_override && selection.reason.is_empty() {
        return Err(invalid(
            crate::i18n::text("server-extra-8944f4187ee8").as_str(),
        ));
    }
    let rate = match selection.source {
        ExchangeRateSource::Official => ConversionRate::Official(
            super::super::rates::conversion::resolve_official_on_connection(
                connection, &source_id, accounting_currency, foreign_currency, selection.context,
            ).await?,
        ),
        ExchangeRateSource::SavedCustom => ConversionRate::SavedCustom(
            super::super::rates::custom::resolve_custom_on_connection(
                connection, profile_name, &source_id, accounting_currency, foreign_currency, selection.context,
            ).await?,
        ),
        ExchangeRateSource::Unspecified => {
            return Err(invalid(
                crate::i18n::text("server-extra-a0c008b65cdf").as_str(),
            ));
        }
    };
    Ok((rate, source_id))
}

fn invalid(message: &str) -> ExchangeRateError {
    ExchangeRateError::InvalidRateSelection(message.to_string())
}

fn choice_error(key: &'static str) -> ExchangeRateError {
    ExchangeRateError::Internal(crate::i18n::status_args(tonic::Code::InvalidArgument, key,
        &[("v0", "rate".to_string()), ("v1", "rate date".to_string())]))
}
