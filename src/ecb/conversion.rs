use rust_decimal::Decimal;
use rusty_money::{Money, iso};
use sqlx::PgPool;

use super::{
    EcbConversionContext, EcbError, EurConversion, normalize_currency_code, rate_before,
    rate_on_or_before,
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
    if currency.trim().eq_ignore_ascii_case("EUR") {
        let currency = normalize_currency_code(currency)?;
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
    let currency = observation.currency.clone();
    let eur_amount = convert_foreign_amount_to_eur(
        amount,
        &currency,
        observation.units_per_eur,
    )?;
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
    amount: Decimal,
    currency: &str,
    units_per_eur: Decimal,
) -> Result<Decimal, EcbError> {
    let source_currency = iso::find(currency)
        .ok_or_else(|| EcbError::InvalidCurrency(currency.to_string()))?;
    let foreign_money = Money::from_decimal(amount, source_currency);
    let converted_amount = foreign_money
        .div(units_per_eur)
        .map_err(|_| EcbError::ArithmeticOverflow)?;
    let eur_money = Money::from_decimal(*converted_amount.amount(), iso::EUR);
    Ok(*eur_money.amount())
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;

    use super::*;

    #[test]
    fn periodic_rate_preserves_available_decimal_precision() {
        assert_eq!(
            convert_foreign_amount_to_eur(dec!(100), "USD", dec!(1.08)).unwrap(),
            dec!(92.59259259259259259259259259)
        );
    }

    #[test]
    fn conversion_does_not_round_to_eur_cents() {
        assert_eq!(
            convert_foreign_amount_to_eur(dec!(1), "USD", dec!(8)).unwrap(),
            dec!(0.125)
        );
    }
}
