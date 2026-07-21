use rust_decimal::Decimal;
use sqlx::PgPool;

use crate::shared::money::IsoMoney;
use super::{
    EcbConversionContext, EcbCurrency, EcbError, EurConversion, rate_before, rate_on_or_before,
};

pub const ECB_DETERMINATION_METHOD: &str = "ecb_reference_rate";
pub const EUR_DETERMINATION_METHOD: &str = "already_eur";
pub const NO_ROUNDING_METHOD: &str = "none";

pub async fn convert_to_eur(
    pool: &PgPool,
    original_money: IsoMoney,
    context: EcbConversionContext,
) -> Result<EurConversion, EcbError> {
    let currency = EcbCurrency::from_iso(original_money.currency());
    if currency.is_eur() {
        return Ok(EurConversion {
            original_money,
            eur_money: original_money,
            context,
            rate_observation: None,
        });
    }

    let observation = match context {
        EcbConversionContext::OrdinaryTransaction { transaction_date } => {
            rate_before(pool, transaction_date, currency).await?
        }
        EcbConversionContext::FinancialStatement { statement_date } => {
            rate_on_or_before(pool, statement_date, currency).await?
        }
        EcbConversionContext::DecisiveDate { decisive_date } => {
            rate_on_or_before(pool, decisive_date, currency).await?
        }
    };
    let eur_money = convert_foreign_money_to_eur(original_money, observation.units_per_eur)?;
    Ok(EurConversion {
        original_money,
        eur_money,
        context,
        rate_observation: Some(observation),
    })
}

pub(crate) fn convert_foreign_money_to_eur(
    money: IsoMoney,
    units_per_eur: Decimal,
) -> Result<IsoMoney, EcbError> {
    EcbCurrency::from_iso(money.currency()).checked_eur_money(money, units_per_eur)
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
