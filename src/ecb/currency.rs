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

    /// `self` is the foreign currency `money` is denominated in; `pivot` is the
    /// currency being produced. `units_per_pivot` is always "how many units of
    /// `self` equal one unit of `pivot`," which is how every single-pivot rate
    /// source (ECB against EUR, or anything else against its own pivot) quotes
    /// a currency. Nothing here assumes the pivot is EUR -- callers that only
    /// ever deal with ECB simply always pass [`Self::eur`].
    pub fn checked_money_into_pivot(
        self,
        money: IsoMoney,
        pivot: EcbCurrency,
        units_per_pivot: rust_decimal::Decimal,
    ) -> Result<IsoMoney, EcbError> {
        if money.currency() != self.as_iso() {
            return Err(EcbError::InvalidCurrency(
                money.currency().iso_alpha_code.to_string(),
            ));
        }
        let converted =
            divide_money(money, units_per_pivot).map_err(|_| EcbError::ArithmeticOverflow)?;
        Ok(Money::from_decimal(*converted.amount(), pivot.as_iso()))
    }

    /// The mirror of [`Self::checked_money_into_pivot`]: `self` names the
    /// currency being produced rather than the one being consumed, and
    /// `pivot_money` must already be denominated in `pivot`.
    pub fn checked_money_from_pivot(
        self,
        pivot_money: IsoMoney,
        pivot: EcbCurrency,
        units_per_pivot: rust_decimal::Decimal,
    ) -> Result<IsoMoney, EcbError> {
        if pivot_money.currency() != pivot.as_iso() {
            return Err(EcbError::InvalidCurrency(
                pivot_money.currency().iso_alpha_code.to_string(),
            ));
        }
        let converted =
            multiply_money(pivot_money, units_per_pivot).map_err(|_| EcbError::ArithmeticOverflow)?;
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
