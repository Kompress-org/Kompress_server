use rust_decimal::Decimal;
use sqlx::{PgConnection, PgPool};

use super::{
    ConversionRate, CurrencyCode, DirectConversion, DirectConversionContext, EcbRateObservation,
    ExchangeRateError,
};
use crate::column_types::money::IsoMoney;
use crate::exchange_rates::{DirectRateRequest, source};

pub const ECB_DETERMINATION_METHOD: &str = "ecb_reference_rate";
pub const EUR_DETERMINATION_METHOD: &str = "already_eur";
pub const MANUAL_DETERMINATION_METHOD: &str = "manual_rate";
pub const NO_ROUNDING_METHOD: &str = "none";

/// Convert with the official ECB reference rate required by the accounting context.
pub async fn convert_to_eur(
    pool: &PgPool,
    original_money: IsoMoney,
    context: DirectConversionContext,
) -> Result<DirectConversion, ExchangeRateError> {
    if CurrencyCode::from_iso(original_money.currency()).is_eur() {
        return Ok(already_eur_conversion(original_money, context));
    }
    let mut connection = pool.acquire().await?;
    convert_to_eur_on_connection(&mut connection, original_money, context).await
}

pub(crate) async fn convert_to_eur_on_connection(
    connection: &mut PgConnection,
    original_money: IsoMoney,
    context: DirectConversionContext,
) -> Result<DirectConversion, ExchangeRateError> {
    let currency = CurrencyCode::from_iso(original_money.currency());
    if currency.is_eur() {
        return Ok(already_eur_conversion(original_money, context));
    }

    let rate_source = source(super::ECB_SOURCE_ID).ok_or_else(|| {
        ExchangeRateError::InvalidRateSelection("ECB rate source is not registered".to_string())
    })?;
    let official = rate_source
        .resolve_official(
            connection,
            DirectRateRequest {
                foreign_currency: currency,
                accounting_currency: CurrencyCode::eur(),
                context,
            },
        )
        .await?;
    rate_source
        .validate_official(connection, &official, context)
        .await?;
    let eur_money = convert_foreign_money_to_eur(
        original_money,
        official.quote.foreign_units / official.quote.accounting_units,
    )?;
    let observation = EcbRateObservation {
        id: official.observation_id,
        rate_date: official.rate_date,
        currency: official.quote.foreign_currency,
        units_per_eur: official.quote.foreign_units / official.quote.accounting_units,
        fetched_at: official.fetched_at,
        source_payload_hash: official.source_payload_hash,
        observation_hash: official.observation_hash,
        import_batch_id: official.import_batch_id,
    };
    Ok(DirectConversion {
        original_money,
        eur_money,
        context,
        rate: ConversionRate::Ecb(observation),
        selection_reason: String::new(),
    })
}

fn already_eur_conversion(
    original_money: IsoMoney,
    context: DirectConversionContext,
) -> DirectConversion {
    DirectConversion {
        original_money,
        eur_money: original_money,
        context,
        rate: ConversionRate::AlreadyEur,
        selection_reason: String::new(),
    }
}

pub(crate) fn convert_foreign_money_to_eur(
    money: IsoMoney,
    units_per_eur: Decimal,
) -> Result<IsoMoney, ExchangeRateError> {
    CurrencyCode::from_iso(money.currency()).checked_eur_money(money, units_per_eur)
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;
    use rusty_money::Money;

    use super::*;

    fn money(code: &str, amount: Decimal) -> IsoMoney {
        Money::from_decimal(
            amount,
            CurrencyCode::from_user_input(code).unwrap().as_iso(),
        )
    }

    #[test]
    fn periodic_rate_preserves_available_decimal_precision() {
        assert_eq!(
            *convert_foreign_money_to_eur(money("USD", dec!(100)), dec!(1.08))
                .unwrap()
                .amount(),
            dec!(92.59259259259259259259259259)
        );
    }

    #[test]
    fn conversion_does_not_round_to_eur_cents() {
        assert_eq!(
            *convert_foreign_money_to_eur(money("USD", dec!(1)), dec!(8))
                .unwrap()
                .amount(),
            dec!(0.125)
        );
    }

    #[test]
    fn published_eur_czk_quote_converts_czk_to_eur_by_division() {
        assert_eq!(
            *convert_foreign_money_to_eur(money("CZK", dec!(2415.30)), dec!(24.153))
                .unwrap()
                .amount(),
            dec!(100)
        );
    }

    #[test]
    fn negative_amounts_convert_symmetrically() {
        assert_eq!(
            *convert_foreign_money_to_eur(money("USD", dec!(-100)), dec!(2))
                .unwrap()
                .amount(),
            dec!(-50)
        );
    }

    #[test]
    fn overflowing_division_returns_an_error() {
        let huge = Decimal::MAX;
        assert!(matches!(
            convert_foreign_money_to_eur(money("GBP", huge), dec!(0.86)),
            Err(ExchangeRateError::ArithmeticOverflow)
        ));
    }

    #[test]
    fn zero_rate_returns_an_error() {
        assert!(matches!(
            convert_foreign_money_to_eur(money("USD", dec!(100)), Decimal::ZERO),
            Err(ExchangeRateError::ArithmeticOverflow)
        ));
    }
}
