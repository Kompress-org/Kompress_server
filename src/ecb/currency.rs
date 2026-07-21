use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};

use rusty_money::{Money, iso};

use crate::shared::money::IsoMoney;
use super::EcbError;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct EcbCurrency(&'static iso::Currency);

impl EcbCurrency {
    pub fn from_user_input(value: &str) -> Result<Self, EcbError> {
        if value != value.trim() {
            return Err(EcbError::InvalidCurrency(value.to_string()));
        }
        Self::from_stored_code(value)
    }

    pub fn from_stored_code(value: &str) -> Result<Self, EcbError> {
        if value.len() != 3
            || !value
                .chars()
                .all(|character| character.is_ascii_uppercase())
        {
            return Err(EcbError::InvalidCurrency(value.to_string()));
        }
        iso::find(value)
            .map(Self)
            .ok_or_else(|| EcbError::InvalidCurrency(value.to_string()))
    }

    pub fn code(self) -> &'static str {
        self.0.iso_alpha_code
    }

    pub fn is_eur(self) -> bool {
        self.0 == iso::EUR
    }

    pub fn as_iso(self) -> &'static iso::Currency {
        self.0
    }

    pub(crate) fn from_iso(currency: &'static iso::Currency) -> Self {
        Self(currency)
    }

    pub fn checked_eur_money(
        self,
        money: IsoMoney,
        units_per_eur: rust_decimal::Decimal,
    ) -> Result<IsoMoney, EcbError> {
        if money.currency() != self.as_iso() {
            return Err(EcbError::InvalidCurrency(
                money.currency().iso_alpha_code.to_string(),
            ));
        }
        let converted = catch_unwind(AssertUnwindSafe(|| money.div(units_per_eur)))
            .map_err(|_| EcbError::ArithmeticOverflow)?
            .map_err(|_| EcbError::ArithmeticOverflow)?;
        Ok(Money::from_decimal(*converted.amount(), iso::EUR))
    }
}

impl fmt::Display for EcbCurrency {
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
            EcbCurrency::from_user_input("USD").unwrap(),
            EcbCurrency(iso::USD)
        );
    }

    #[test]
    fn rejects_codes_missing_from_rusty_money_iso() {
        for code in ["CYP", "EEK", "GRD", "LTL", "LVL", "MTL", "SIT", "TRL"] {
            assert!(matches!(
                EcbCurrency::from_user_input(code),
                Err(EcbError::InvalidCurrency(_))
            ));
        }
    }

    #[test]
    fn rejects_unknown_and_whitespace_adjusted_codes() {
        for code in ["AAA", "usd", " USD", "USD "] {
            assert!(matches!(
                EcbCurrency::from_user_input(code),
                Err(EcbError::InvalidCurrency(_))
            ));
        }
    }
}
