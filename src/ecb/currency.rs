use std::fmt;

use rusty_money::{Money, iso};

use super::EcbError;
use crate::column_types::money::{IsoMoney, divide_money, multiply_money, require_iso_currency_code};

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
        require_iso_currency_code(value)
            .map(Self)
            .map_err(|_| EcbError::InvalidCurrency(value.to_string()))
    }

    pub fn code(self) -> &'static str {
        self.0.iso_alpha_code
    }

    pub fn eur() -> Self {
        Self(iso::EUR)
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
        let converted =
            divide_money(money, units_per_eur).map_err(|_| EcbError::ArithmeticOverflow)?;
        Ok(Money::from_decimal(*converted.amount(), iso::EUR))
    }

    /// The mirror of [`Self::checked_eur_money`]: `self` names the currency being
    /// produced rather than the one being consumed. ECB (and anything standing in
    /// for it, such as a custom or manual rate) only ever quotes a currency against
    /// the euro, so a native currency other than EUR is always reached by applying
    /// its own `units_per_eur` rate to a euro amount, never by combining two
    /// non-euro currencies' rates directly.
    pub fn checked_money_from_eur(
        self,
        eur_money: IsoMoney,
        units_per_eur: rust_decimal::Decimal,
    ) -> Result<IsoMoney, EcbError> {
        if eur_money.currency() != iso::EUR {
            return Err(EcbError::InvalidCurrency(
                eur_money.currency().iso_alpha_code.to_string(),
            ));
        }
        let converted =
            multiply_money(eur_money, units_per_eur).map_err(|_| EcbError::ArithmeticOverflow)?;
        Ok(Money::from_decimal(*converted.amount(), self.as_iso()))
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
