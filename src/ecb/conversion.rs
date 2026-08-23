use rust_decimal::Decimal;
use sqlx::{PgConnection, PgPool};

use super::native_conversion::{ECB_SOURCE_ID, ecb_official_observation};
use super::{
    ConversionRate, EcbConversionContext, EcbCurrency, EcbError, IntoPivotConversion,
    ecb_observation_on_connection, required_publication_date,
};
use crate::column_types::money::IsoMoney;

pub const OFFICIAL_DETERMINATION_METHOD: &str = "official_reference_rate";
pub const SAME_CURRENCY_DETERMINATION_METHOD: &str = "already_same_currency";
pub const MANUAL_DETERMINATION_METHOD: &str = "manual_rate";
pub const NO_ROUNDING_METHOD: &str = "none";

/// Convert with the official ECB reference rate required by the accounting context.
pub async fn convert_to_eur(
    pool: &PgPool,
    original_money: IsoMoney,
    context: EcbConversionContext,
) -> Result<IntoPivotConversion, EcbError> {
    if EcbCurrency::from_iso(original_money.currency()).is_eur() {
        return Ok(already_same_currency_conversion(original_money, context));
    }
    let mut connection = pool.acquire().await?;
    convert_to_eur_on_connection(&mut connection, original_money, context).await
}

pub(crate) async fn convert_to_eur_on_connection(
    connection: &mut PgConnection,
    original_money: IsoMoney,
    context: EcbConversionContext,
) -> Result<IntoPivotConversion, EcbError> {
    let currency = EcbCurrency::from_iso(original_money.currency());
    if currency.is_eur() {
        return Ok(already_same_currency_conversion(original_money, context));
    }

    let rate_date = required_publication_date(context)?;
    let observation = ecb_observation_on_connection(
        connection,
        rate_date,
        currency,
        context.conversion_basis_date(),
    )
    .await?;
    let pivot_money = convert_foreign_money_to_eur(original_money, observation.units_per_eur)?;
    Ok(IntoPivotConversion {
        original_money,
        pivot_money,
        context,
        rate: ConversionRate::Official(ecb_official_observation(observation)?),
        selection_reason: String::new(),
        source_id: Some(ECB_SOURCE_ID),
    })
}

fn already_same_currency_conversion(
    original_money: IsoMoney,
    context: EcbConversionContext,
) -> IntoPivotConversion {
    IntoPivotConversion {
        original_money,
        pivot_money: original_money,
        context,
        rate: ConversionRate::AlreadySameCurrency,
        selection_reason: String::new(),
        source_id: None,
    }
}

pub(crate) fn convert_foreign_money_to_eur(
    money: IsoMoney,
    units_per_eur: Decimal,
) -> Result<IsoMoney, EcbError> {
    EcbCurrency::from_iso(money.currency()).checked_money_into_pivot(
        money,
        EcbCurrency::eur(),
        units_per_eur,
    )
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;
    use rusty_money::Money;

    use super::*;

    fn money(code: &str, amount: Decimal) -> IsoMoney {
        Money::from_decimal(amount, EcbCurrency::from_user_input(code).unwrap().as_iso())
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
            Err(EcbError::ArithmeticOverflow)
        ));
    }

    #[test]
    fn zero_rate_returns_an_error() {
        assert!(matches!(
            convert_foreign_money_to_eur(money("USD", dec!(100)), Decimal::ZERO),
            Err(EcbError::ArithmeticOverflow)
        ));
    }
}
