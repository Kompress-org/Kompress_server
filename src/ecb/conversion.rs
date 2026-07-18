use rust_decimal::Decimal;
use sqlx::PgPool;

use super::{
    EcbConversionContext, EcbCurrency, EcbError, EurConversion, rate_before, rate_on_or_before,
};

pub const ECB_DETERMINATION_METHOD: &str = "ecb_reference_rate";
pub const EUR_DETERMINATION_METHOD: &str = "already_eur";
pub const NO_ROUNDING_METHOD: &str = "none";

pub async fn convert_to_eur(
    pool: &PgPool,
    amount: Decimal,
    currency: &str,
    context: EcbConversionContext,
) -> Result<EurConversion, EcbError> {
    let currency = EcbCurrency::from_user_input(currency)?;
    if currency.is_eur() {
        return Ok(EurConversion {
            original_amount: amount,
            original_currency: currency,
            eur_amount: amount,
            context,
            rate_observation: None,
            determination_method: EUR_DETERMINATION_METHOD,
            rounding_method: NO_ROUNDING_METHOD,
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
    let currency = observation.currency;
    let eur_amount =
        convert_foreign_amount_to_eur(currency, amount, observation.units_per_eur)?;
    Ok(EurConversion {
        original_amount: amount,
        original_currency: currency,
        eur_amount,
        context,
        rate_observation: Some(observation),
        determination_method: ECB_DETERMINATION_METHOD,
        rounding_method: NO_ROUNDING_METHOD,
    })
}

pub(crate) fn convert_foreign_amount_to_eur(
    currency: EcbCurrency,
    amount: Decimal,
    units_per_eur: Decimal,
) -> Result<Decimal, EcbError> {
    currency.checked_eur_amount(amount, units_per_eur)
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;

    use super::*;

    fn currency(code: &str) -> EcbCurrency {
        EcbCurrency::from_user_input(code).unwrap()
    }

    #[test]
    fn periodic_rate_preserves_available_decimal_precision() {
        assert_eq!(
            convert_foreign_amount_to_eur(currency("USD"), dec!(100), dec!(1.08))
                .unwrap(),
            dec!(92.59259259259259259259259259)
        );
    }

    #[test]
    fn conversion_does_not_round_to_eur_cents() {
        assert_eq!(
            convert_foreign_amount_to_eur(currency("USD"), dec!(1), dec!(8)).unwrap(),
            dec!(0.125)
        );
    }

    #[test]
    fn negative_amounts_convert_symmetrically() {
        assert_eq!(
            convert_foreign_amount_to_eur(currency("USD"), dec!(-100), dec!(2))
                .unwrap(),
            dec!(-50)
        );
    }

    #[test]
    fn overflowing_division_returns_an_error() {
        let huge = Decimal::MAX;
        assert!(matches!(
            convert_foreign_amount_to_eur(currency("GBP"), huge, dec!(0.86)),
            Err(EcbError::ArithmeticOverflow)
        ));
    }

    #[test]
    fn zero_rate_returns_an_error() {
        assert!(matches!(
            convert_foreign_amount_to_eur(
                currency("USD"),
                dec!(100),
                Decimal::ZERO
            ),
            Err(EcbError::ArithmeticOverflow)
        ));
    }
}
