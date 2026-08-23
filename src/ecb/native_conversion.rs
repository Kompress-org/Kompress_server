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

use super::pivot_engine::{PivotRateSource, convert_via_pivot};
use super::selection::ResolvedExchangeRateSelection;
use super::{
    ConversionRate, EcbConversionContext, EcbCurrency, EcbError, FromPivotConversion,
    IntoPivotConversion, ManualRateObservation, OfficialRateObservation, PivotQuote,
    PostingConversion, RateSourceDescriptor, RateSourceInfo, convert_to_eur_on_connection,
    custom_rate_on_connection, ecb_observation_on_connection, required_publication_date,
};
use crate::column_types::money::IsoMoney;

/// Convert a euro amount into `native_currency` with the official ECB reference
/// rate for that currency.
pub(crate) async fn convert_from_eur_on_connection(
    connection: &mut PgConnection,
    pivot_money: IsoMoney,
    native_currency: EcbCurrency,
    context: EcbConversionContext,
) -> Result<FromPivotConversion, EcbError> {
    let rate_date = required_publication_date(context)?;
    let observation = ecb_observation_on_connection(
        connection,
        rate_date,
        native_currency,
        context.conversion_basis_date(),
    )
    .await?;
    let native_money = native_currency.checked_money_from_pivot(
        pivot_money,
        EcbCurrency::eur(),
        observation.units_per_eur,
    )?;
    Ok(FromPivotConversion {
        pivot_money,
        native_money,
        context,
        rate: ConversionRate::Official(ecb_official_observation(observation)?),
        selection_reason: String::new(),
        source_id: Some(ECB_SOURCE_ID),
    })
}

/// Convert a euro amount into `native_currency` with the profile's own saved custom
/// rate for that currency, never falling back to ECB.
async fn convert_from_eur_with_custom_rate_on_connection(
    connection: &mut PgConnection,
    profile_name: &str,
    pivot_money: IsoMoney,
    native_currency: EcbCurrency,
    context: EcbConversionContext,
) -> Result<FromPivotConversion, EcbError> {
    let rate_date = required_publication_date(context)?;
    let custom = custom_rate_on_connection(connection, profile_name, native_currency, rate_date)
        .await?
        .ok_or_else(|| EcbError::CustomRateNotEntered {
            currency: native_currency.code().to_string(),
            date: rate_date,
        })?;
    let native_money = native_currency.checked_money_from_pivot(
        pivot_money,
        EcbCurrency::eur(),
        custom.units_per_pivot,
    )?;
    Ok(FromPivotConversion {
        pivot_money,
        native_money,
        context,
        rate: ConversionRate::Custom(custom),
        selection_reason: String::new(),
        source_id: Some(ECB_SOURCE_ID),
    })
}

fn convert_from_eur_with_manual_rate(
    pivot_money: IsoMoney,
    native_currency: EcbCurrency,
    units_per_pivot: rust_decimal::Decimal,
    rate_date: Date,
    context: EcbConversionContext,
) -> Result<FromPivotConversion, EcbError> {
    let native_money = native_currency.checked_money_from_pivot(
        pivot_money,
        EcbCurrency::eur(),
        units_per_pivot,
    )?;
    Ok(FromPivotConversion {
        pivot_money,
        native_money,
        context,
        rate: ConversionRate::Manual(ManualRateObservation {
            rate_date,
            units_per_pivot,
        }),
        selection_reason: String::new(),
        source_id: Some(ECB_SOURCE_ID),
    })
}

/// Convert a euro amount into `native_currency`, honoring the same rate-source
/// selection an ordinary foreign-currency conversion would use.
async fn convert_from_eur_with_selection_on_connection(
    connection: &mut PgConnection,
    profile_name: &str,
    pivot_money: IsoMoney,
    native_currency: EcbCurrency,
    selection: &ResolvedExchangeRateSelection,
) -> Result<FromPivotConversion, EcbError> {
    let mut conversion = match selection.source() {
        ExchangeRateSource::Official => {
            convert_from_eur_on_connection(
                connection,
                pivot_money,
                native_currency,
                selection.context(),
            )
            .await?
        }
        ExchangeRateSource::SavedCustom => {
            convert_from_eur_with_custom_rate_on_connection(
                connection,
                profile_name,
                pivot_money,
                native_currency,
                selection.context(),
            )
            .await?
        }
        ExchangeRateSource::Manual => {
            let units_per_pivot = selection.manual_units_per_pivot().ok_or_else(|| {
                EcbError::InvalidRateSelection("manual rate is missing".to_string())
            })?;
            let rate_date = required_publication_date(selection.context())?;
            convert_from_eur_with_manual_rate(
                pivot_money,
                native_currency,
                units_per_pivot,
                rate_date,
                selection.context(),
            )?
        }
        ExchangeRateSource::Unspecified => {
            return Err(EcbError::InvalidRateSelection(
                "source is required".to_string(),
            ));
        }
    };
    conversion.selection_reason = selection.reason().to_string();
    Ok(conversion)
}

/// Currencies ECB has published a euro-referenced rate for. This mirrors ECB's
/// actual published set -- it is not the full ISO-4217 registry, which is why
/// coverage is checked separately from ordinary currency-code validation. This
/// is ECB's own knowledge of itself; nothing outside this file (and the
/// registry in `rate_source.rs`, which only ever calls `covers_currency`)
/// should need to know this list exists.
const ECB_PUBLISHED_CURRENCIES: &[&str] = &[
    "AUD", "BGN", "BRL", "CAD", "CHF", "CNY", "CZK", "DKK", "GBP", "HKD", "HUF", "IDR", "ILS",
    "INR", "ISK", "JPY", "KRW", "MXN", "MYR", "NOK", "NZD", "PHP", "PLN", "RON", "SEK", "SGD",
    "THB", "TRY", "USD", "ZAR",
];

/// ECB, as an implementation of both [`PivotRateSource`] (the async conversion
/// algorithm) and [`RateSourceDescriptor`] (the sync registry/coverage
/// interface). Together these are the entire "ECB plugin" -- a second
/// single-pivot source is another struct like it, not a change to
/// `pivot_engine::convert_via_pivot` or to how coverage is decided.
pub(crate) struct EcbPivotSource;

pub(crate) static ECB_PIVOT_SOURCE: EcbPivotSource = EcbPivotSource;

/// The identifier ECB is registered under, and the `policy_source_id`/
/// `observation_source_id` recorded on every hop it actually prices. Named
/// once here so every construction site agrees, rather than repeating the
/// string literal.
pub(crate) const ECB_SOURCE_ID: &str = "ecb";

pub(crate) fn ecb_official_observation(
    observation: super::EcbRateObservation,
) -> Result<OfficialRateObservation, EcbError> {
    let quote = PivotQuote::new(
        EcbCurrency::eur(),
        observation.currency,
        observation.units_per_eur,
    )?;
    Ok(OfficialRateObservation {
        source_id: ECB_SOURCE_ID,
        observation_id: observation.id,
        quote,
        rate_date: observation.rate_date,
        fetched_at: observation.fetched_at,
        source_payload_hash: observation.source_payload_hash,
        observation_hash: observation.observation_hash,
        import_batch_id: Some(observation.import_batch_id),
        source_endpoint: observation.source_endpoint,
    })
}

#[tonic::async_trait]
impl RateSourceDescriptor for EcbPivotSource {
    fn id(&self) -> &'static str {
        ECB_SOURCE_ID
    }

    fn pivot_currency(&self) -> EcbCurrency {
        EcbCurrency::eur()
    }

    fn covers_currency(&self, currency: EcbCurrency) -> bool {
        currency.is_eur() || ECB_PUBLISHED_CURRENCIES.contains(&currency.code())
    }

    fn describe_coverage(&self) -> &'static str {
        "EUR and whatever ECB publishes a reference rate for"
    }

    fn converter(&self) -> &dyn PivotRateSource {
        self
    }

    async fn validate_official_observation(
        &self,
        connection: &mut PgConnection,
        observation: &OfficialRateObservation,
        context: EcbConversionContext,
    ) -> Result<(), EcbError> {
        super::evidence::validate_stored_ecb_observation(connection, observation, context).await
    }
}

#[tonic::async_trait]
impl PivotRateSource for EcbPivotSource {
    fn pivot_currency(&self) -> EcbCurrency {
        EcbCurrency::eur()
    }

    async fn into_pivot(
        &self,
        connection: &mut PgConnection,
        profile_name: &str,
        money: IsoMoney,
        selection: ResolvedExchangeRateSelection,
    ) -> Result<IntoPivotConversion, EcbError> {
        super::convert_to_eur_with_selection_on_connection(
            connection,
            profile_name,
            money,
            selection,
        )
        .await
    }

    async fn from_pivot(
        &self,
        connection: &mut PgConnection,
        profile_name: &str,
        pivot_money: IsoMoney,
        target_currency: EcbCurrency,
        selection: &ResolvedExchangeRateSelection,
    ) -> Result<FromPivotConversion, EcbError> {
        convert_from_eur_with_selection_on_connection(
            connection,
            profile_name,
            pivot_money,
            target_currency,
            selection,
        )
        .await
    }

    async fn into_pivot_official(
        &self,
        connection: &mut PgConnection,
        money: IsoMoney,
        context: EcbConversionContext,
    ) -> Result<IntoPivotConversion, EcbError> {
        convert_to_eur_on_connection(connection, money, context).await
    }

    async fn from_pivot_official(
        &self,
        connection: &mut PgConnection,
        pivot_money: IsoMoney,
        target_currency: EcbCurrency,
        context: EcbConversionContext,
    ) -> Result<FromPivotConversion, EcbError> {
        convert_from_eur_on_connection(connection, pivot_money, target_currency, context).await
    }
}

/// Convert `original_money` into a profile's native currency using `native_source`,
/// the rate source pinned for that profile at provisioning (see
/// `rate_source::native_currency_rate_source`). The posting's own currency is not
/// pinned to anything -- but it is never resolved through the registry either.
/// Only the profile's already-pinned source is asked whether it covers this
/// particular transaction currency; there is no global "which source prices
/// currency X" lookup here at all.
///
/// The same-currency short circuit (and the manual-rate rejection that goes
/// with it) lives in `pivot_engine::convert_via_pivot` itself, not here --
/// it is true for any single-pivot source, not an ECB particular, so the
/// generic engine owns it rather than every caller re-deriving it.
pub(crate) async fn convert_to_native_currency_with_selection_on_connection(
    connection: &mut PgConnection,
    profile_name: &str,
    original_money: IsoMoney,
    native_currency: EcbCurrency,
    native_source: RateSourceInfo,
    selection: ResolvedExchangeRateSelection,
) -> Result<PostingConversion, EcbError> {
    let source_currency = EcbCurrency::from_iso(original_money.currency());
    if source_currency != native_currency
        && !super::pinned_source_covers_currency(native_source, source_currency)
    {
        return Err(EcbError::InvalidRateSelection(format!(
            "'{}' cannot be converted for this profile: its pinned rate source '{}' covers only \
             {}",
            source_currency.code(),
            native_source.id,
            super::describe_pinned_source_coverage(native_source)
        )));
    }

    let source = super::rate_source::registered_conversion_source(native_source)?;
    let conversion = convert_via_pivot(
        source,
        connection,
        profile_name,
        original_money,
        native_currency,
        selection,
    )
    .await?;
    Ok(conversion.attach_policy(native_source.policy_id))
}

pub(crate) async fn convert_to_native_currency_with_selection(
    pool: &PgPool,
    profile_name: &str,
    original_money: IsoMoney,
    native_currency: EcbCurrency,
    native_source: RateSourceInfo,
    selection: ResolvedExchangeRateSelection,
) -> Result<PostingConversion, EcbError> {
    let mut connection = pool.acquire().await?;
    convert_to_native_currency_with_selection_on_connection(
        &mut connection,
        profile_name,
        original_money,
        native_currency,
        native_source,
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
        assert_eq!(conversion.native_money().currency().iso_alpha_code, "CZK");
    }
}
