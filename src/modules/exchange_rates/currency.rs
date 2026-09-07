use std::fmt;

use rusty_money::iso;

use super::ExchangeRateError;
use crate::column_types::money::require_iso_currency_code;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct CurrencyCode(&'static iso::Currency);

impl CurrencyCode {
    pub fn from_user_input(value: &str) -> Result<Self, ExchangeRateError> {
        if value != value.trim() {
            return Err(ExchangeRateError::InvalidCurrency(value.to_string()));
        }
        Self::from_stored_code(value)
    }

    pub fn from_stored_code(value: &str) -> Result<Self, ExchangeRateError> {
        require_iso_currency_code(value)
            .map(Self)
            .map_err(|_| ExchangeRateError::InvalidCurrency(value.to_string()))
    }

    pub fn code(self) -> &'static str {
        self.0.iso_alpha_code
    }

    pub fn as_iso(self) -> &'static iso::Currency {
        self.0
    }

    pub(crate) fn from_iso(currency: &'static iso::Currency) -> Self {
        Self(currency)
    }
}

impl fmt::Display for CurrencyCode {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.code())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn current_currency_maps_to_rusty_money_iso() {
        assert_eq!(
            CurrencyCode::from_user_input("USD").unwrap(),
            CurrencyCode(iso::USD)
        );
    }

    #[test]
    fn rejects_codes_missing_from_rusty_money_iso() {
        for code in ["CYP", "EEK", "GRD", "LTL", "LVL", "MTL", "SIT", "TRL"] {
            assert!(matches!(
                CurrencyCode::from_user_input(code),
                Err(ExchangeRateError::InvalidCurrency(_))
            ));
        }
    }

    #[test]
    fn rejects_unknown_and_whitespace_adjusted_codes() {
        for code in ["AAA", "usd", " USD", "USD "] {
            assert!(matches!(
                CurrencyCode::from_user_input(code),
                Err(ExchangeRateError::InvalidCurrency(_))
            ));
        }
    }
}
