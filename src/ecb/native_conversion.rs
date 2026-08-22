//! Converting a euro amount into whatever currency a profile actually keeps its
//! books in, and the top-level orchestration that decides whether a posting line
//! needs zero, one, or two conversion hops to get there.
//!
//! ECB only ever quotes a currency against the euro, so EUR is the one pivot every
//! rate goes through. A profile that keeps euro books needs at most the existing
//! "into EUR" hop. A profile that keeps its books in some other currency needs the
//! mirror hop below, "out of EUR"; and a posting whose original currency is neither
//! EUR nor the profile's native currency needs both, chained through EUR.

use common::proto::komp_ac::ecb::ExchangeRateSource;
use jiff::civil::Date;
use sqlx::{PgConnection, PgPool};

use super::selection::ResolvedExchangeRateSelection;
use super::{
    ConversionRate, EcbConversionContext, EcbCurrency, EcbError, ManualRateObservation,
    NativeCurrencyConversion, PostingConversion, convert_to_eur_on_connection,
    custom_rate_on_connection, ecb_observation_on_connection, required_publication_date,
};
use crate::column_types::money::IsoMoney;

/// Convert a euro amount into `native_currency` with the official ECB reference
/// rate for that currency.
pub(crate) async fn convert_from_eur_on_connection(
    connection: &mut PgConnection,
    eur_money: IsoMoney,
    native_currency: EcbCurrency,
    context: EcbConversionContext,
) -> Result<NativeCurrencyConversion, EcbError> {
    let rate_date = required_publication_date(context)?;
    let observation = ecb_observation_on_connection(
        connection,
        rate_date,
        native_currency,
        context.conversion_basis_date(),
    )
    .await?;
    let native_money = native_currency.checked_money_from_eur(eur_money, observation.units_per_eur)?;
    Ok(NativeCurrencyConversion {
        eur_money,
        native_money,
        context,
        rate: ConversionRate::Ecb(observation),
        selection_reason: String::new(),
    })
}

/// Convert a euro amount into `native_currency` with the profile's own saved custom
/// rate for that currency, never falling back to ECB.
async fn convert_from_eur_with_custom_rate_on_connection(
    connection: &mut PgConnection,
    profile_name: &str,
    eur_money: IsoMoney,
    native_currency: EcbCurrency,
    context: EcbConversionContext,
) -> Result<NativeCurrencyConversion, EcbError> {
    let rate_date = required_publication_date(context)?;
    let custom = custom_rate_on_connection(connection, profile_name, native_currency, rate_date)
        .await?
        .ok_or_else(|| EcbError::CustomRateNotEntered {
        currency: native_currency.code().to_string(),
        date: rate_date,
    })?;
    let native_money = native_currency.checked_money_from_eur(eur_money, custom.units_per_eur)?;
    Ok(NativeCurrencyConversion {
        eur_money,
        native_money,
        context,
        rate: ConversionRate::Custom(custom),
        selection_reason: String::new(),
    })
}

fn convert_from_eur_with_manual_rate(
    eur_money: IsoMoney,
    native_currency: EcbCurrency,
    units_per_eur: rust_decimal::Decimal,
    rate_date: Date,
    context: EcbConversionContext,
) -> Result<NativeCurrencyConversion, EcbError> {
    let native_money = native_currency.checked_money_from_eur(eur_money, units_per_eur)?;
    Ok(NativeCurrencyConversion {
        eur_money,
        native_money,
        context,
        rate: ConversionRate::Manual(ManualRateObservation {
            rate_date,
            units_per_eur,
        }),
        selection_reason: String::new(),
    })
}

/// Convert a euro amount into `native_currency`, honoring the same rate-source
/// selection an ordinary foreign-currency conversion would use.
async fn convert_from_eur_with_selection_on_connection(
    connection: &mut PgConnection,
    profile_name: &str,
    eur_money: IsoMoney,
    native_currency: EcbCurrency,
    selection: &ResolvedExchangeRateSelection,
) -> Result<NativeCurrencyConversion, EcbError> {
    let mut conversion = match selection.source() {
        ExchangeRateSource::Ecb => {
            convert_from_eur_on_connection(connection, eur_money, native_currency, selection.context())
                .await?
        }
        ExchangeRateSource::SavedCustom => {
            convert_from_eur_with_custom_rate_on_connection(
                connection,
                profile_name,
                eur_money,
                native_currency,
                selection.context(),
            )
            .await?
        }
        ExchangeRateSource::Manual => {
            let units_per_eur = selection.manual_units_per_eur().ok_or_else(|| {
                EcbError::InvalidRateSelection("manual rate is missing".to_string())
            })?;
            let rate_date = required_publication_date(selection.context())?;
            convert_from_eur_with_manual_rate(
                eur_money,
                native_currency,
                units_per_eur,
                rate_date,
                selection.context(),
            )?
        }
        ExchangeRateSource::Unspecified => {
            return Err(EcbError::InvalidRateSelection("source is required".to_string()));
        }
    };
    conversion.selection_reason = selection.reason().to_string();
    Ok(conversion)
}

/// Convert `original_money` into `native_currency`, the currency a profile keeps its
/// books in. This is the one entry point posting uses: it works out on its own
/// whether the conversion needs no hop (already the native currency), one hop
/// (either side is EUR), or two hops chained through EUR (neither side is EUR and
/// they differ) -- the only shape a rate that is always quoted against the euro
/// allows.
///
/// Custom and manual rate selections name one specific non-EUR currency's rate, so
/// they only make sense when exactly one hop is needed. A two-hop conversion always
/// uses the official ECB reference rate for both legs.
pub(crate) async fn convert_to_native_currency_with_selection_on_connection(
    connection: &mut PgConnection,
    profile_name: &str,
    original_money: IsoMoney,
    native_currency: EcbCurrency,
    selection: ResolvedExchangeRateSelection,
) -> Result<PostingConversion, EcbError> {
    let source_currency = EcbCurrency::from_iso(original_money.currency());
    if source_currency == native_currency {
        if selection.source() == ExchangeRateSource::Manual {
            return Err(EcbError::InvalidRateSelection(
                "a manual rate cannot be applied when no currency conversion is needed"
                    .to_string(),
            ));
        }
        return Ok(PostingConversion::unchanged(original_money));
    }
    if native_currency.is_eur() {
        let hop = super::convert_to_eur_with_selection_on_connection(
            connection,
            profile_name,
            original_money,
            selection,
        )
        .await?;
        return Ok(PostingConversion::single_hop_to_eur(hop));
    }
    if source_currency.is_eur() {
        let hop = convert_from_eur_with_selection_on_connection(
            connection,
            profile_name,
            original_money,
            native_currency,
            &selection,
        )
        .await?;
        return Ok(PostingConversion::single_hop_from_eur(hop));
    }
    if selection.source() != ExchangeRateSource::Ecb {
        return Err(EcbError::InvalidRateSelection(
            "custom and manual exchange rates are supported only when one side of the \
             conversion is EUR; converting between two other currencies always uses the \
             official ECB reference rate for both legs"
                .to_string(),
        ));
    }
    let to_eur = convert_to_eur_on_connection(connection, original_money, selection.context()).await?;
    let from_eur =
        convert_from_eur_on_connection(connection, to_eur.eur_money(), native_currency, selection.context())
            .await?;
    Ok(PostingConversion::chained(to_eur, from_eur))
}

pub(crate) async fn convert_to_native_currency_with_selection(
    pool: &PgPool,
    profile_name: &str,
    original_money: IsoMoney,
    native_currency: EcbCurrency,
    selection: ResolvedExchangeRateSelection,
) -> Result<PostingConversion, EcbError> {
    let mut connection = pool.acquire().await?;
    convert_to_native_currency_with_selection_on_connection(
        &mut connection,
        profile_name,
        original_money,
        native_currency,
        selection,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::column_types::money::money_from_decimal;
    use rust_decimal_macros::dec;

    fn eur(amount: rust_decimal::Decimal) -> IsoMoney {
        money_from_decimal(amount, "EUR").unwrap()
    }

    #[test]
    fn convert_from_eur_with_manual_rate_multiplies() {
        let conversion = convert_from_eur_with_manual_rate(
            eur(dec!(10)),
            EcbCurrency::from_user_input("CZK").unwrap(),
            dec!(25),
            jiff::civil::date(2026, 8, 12),
            EcbConversionContext::ManualRate {
                basis_date: jiff::civil::date(2026, 8, 13),
                rate_date: jiff::civil::date(2026, 8, 12),
            },
        )
        .unwrap();
        assert_eq!(*conversion.native_money().amount(), dec!(250));
        assert_eq!(
            conversion.native_money().currency().iso_alpha_code,
            "CZK"
        );
    }
}
