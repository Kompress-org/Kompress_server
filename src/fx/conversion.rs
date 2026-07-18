use rust_decimal::Decimal;
use rusty_money::{Money, iso, ExchangeRate};

use super::{ConvertedMoney, FxError, ResolvedFxRate};

pub fn convert_decimal_money(
    amount: Decimal,
    currency: &'static iso::Currency,
    rate: ResolvedFxRate,
) -> Result<ConvertedMoney, FxError> {
    if currency != rate.from {
        return Err(FxError::CurrencyMismatch {
            expected: rate.from.iso_alpha_code.to_string(),
            actual: currency.iso_alpha_code.to_string(),
        });
    }

    let money = Money::from_decimal(amount, currency);
    let converted = if rate.from == rate.to {
        money
    } else {
        ExchangeRate::new(rate.from, rate.to, rate.rate)
            .map_err(|error| FxError::Money(error.to_string()))?
            .convert(&money)
            .map_err(|error| FxError::Money(error.to_string()))?
    };
    Ok(ConvertedMoney {
        amount: *converted.amount(),
        currency: converted.currency(),
        rate,
    })
}

#[cfg(test)]
mod tests {
    use chrono::NaiveDate;
    use rust_decimal_macros::dec;

    use super::*;

    fn rate(from: &'static iso::Currency, to: &'static iso::Currency) -> ResolvedFxRate {
        ResolvedFxRate {
            from,
            to,
            rate: dec!(25.1),
            effective_date: NaiveDate::from_ymd_opt(2026, 7, 18).unwrap(),
            source: "TEST".to_string(),
            rate_set_id: 1,
            revision: 1,
            base_currency: iso::EUR,
            components: Vec::new(),
        }
    }

    #[test]
    fn conversion_uses_rusty_money_exchange_rate() {
        let converted = convert_decimal_money(dec!(100), iso::EUR, rate(iso::EUR, iso::CZK))
            .unwrap();
        assert_eq!(converted.amount, dec!(2510.0));
        assert_eq!(converted.currency, iso::CZK);
    }

    #[test]
    fn conversion_rejects_wrong_source_currency() {
        let error = convert_decimal_money(dec!(100), iso::USD, rate(iso::EUR, iso::CZK))
            .unwrap_err();
        assert!(matches!(error, FxError::CurrencyMismatch { .. }));
    }
}
