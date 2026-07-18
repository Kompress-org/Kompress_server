use rust_decimal::{Decimal, RoundingStrategy};
use sqlx::PgPool;

use super::{
    EcbConversionContext, EcbError, EurConversion, normalize_currency_code, rate_before,
    rate_on_or_before,
};

pub const ECB_DETERMINATION_METHOD: &str = "ecb_reference_rate";
pub const EUR_DETERMINATION_METHOD: &str = "already_eur";
pub const EUR_ROUNDING_METHOD: &str = "midpoint_away_from_zero_2dp";
pub const NO_ROUNDING_METHOD: &str = "none";

pub async fn convert_to_eur(
    pool: &PgPool,
    amount: Decimal,
    currency: &str,
    context: EcbConversionContext,
) -> Result<EurConversion, EcbError> {
    let currency = normalize_currency_code(currency)?;
    if currency == "EUR" {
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
            rate_before(pool, transaction_date, &currency).await?
        }
        EcbConversionContext::FinancialStatement { statement_date } => {
            rate_on_or_before(pool, statement_date, &currency).await?
        }
        EcbConversionContext::DecisiveDate { decisive_date } => {
            rate_on_or_before(pool, decisive_date, &currency).await?
        }
    };
    let eur_amount = convert_foreign_amount_to_eur(amount, observation.units_per_eur)?;
    Ok(EurConversion {
        original_amount: amount,
        original_currency: currency,
        eur_amount,
        context,
        rate_observation: Some(observation),
        determination_method: ECB_DETERMINATION_METHOD,
        rounding_method: EUR_ROUNDING_METHOD,
    })
}

pub fn convert_foreign_amount_to_eur(
    amount: Decimal,
    units_per_eur: Decimal,
) -> Result<Decimal, EcbError> {
    if units_per_eur <= Decimal::ZERO {
        return Err(EcbError::ArithmeticOverflow);
    }
    amount
        .checked_div(units_per_eur)
        .map(|value| value.round_dp_with_strategy(2, RoundingStrategy::MidpointAwayFromZero))
        .ok_or(EcbError::ArithmeticOverflow)
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;

    use super::*;

    #[test]
    fn periodic_rate_rounds_once_at_the_eur_boundary() {
        assert_eq!(convert_foreign_amount_to_eur(dec!(100), dec!(1.08)).unwrap(), dec!(92.59));
    }

    #[test]
    fn midpoint_rounding_is_away_from_zero() {
        assert_eq!(convert_foreign_amount_to_eur(dec!(1.005), Decimal::ONE).unwrap(), dec!(1.01));
        assert_eq!(convert_foreign_amount_to_eur(dec!(-1.005), Decimal::ONE).unwrap(), dec!(-1.01));
    }
}
