use rust_decimal::Decimal;

use super::{CurrencyCode, ExchangeRateError};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DirectQuote {
    accounting_currency: CurrencyCode,
    accounting_units: Decimal,
    foreign_currency: CurrencyCode,
    foreign_units: Decimal,
}

impl DirectQuote {
    pub fn accounting_currency(&self) -> CurrencyCode {
        self.accounting_currency
    }
    pub fn foreign_currency(&self) -> CurrencyCode {
        self.foreign_currency
    }
    pub fn accounting_units(&self) -> Decimal {
        self.accounting_units
    }
    pub fn foreign_units(&self) -> Decimal {
        self.foreign_units
    }

    pub fn new(
        accounting_currency: CurrencyCode,
        accounting_units: Decimal,
        foreign_currency: CurrencyCode,
        foreign_units: Decimal,
    ) -> Result<Self, ExchangeRateError> {
        if accounting_currency == foreign_currency
            || accounting_units <= Decimal::ZERO
            || foreign_units <= Decimal::ZERO
        {
            return Err(ExchangeRateError::InvalidRateSelection(
                crate::i18n::text("server-final-438040ef85d6").to_string(),
            ));
        }
        Ok(Self {
            accounting_currency,
            accounting_units,
            foreign_currency,
            foreign_units,
        })
    }

    pub fn convert(
        self,
        money: crate::column_types::money::IsoMoney,
    ) -> Result<crate::column_types::money::IsoMoney, ExchangeRateError> {
        // One quote prices both directions: the money's currency says which.
        let (from, to, multiply, divide) = if money.currency() == self.foreign_currency.as_iso() {
            (
                self.foreign_currency,
                self.accounting_currency,
                self.accounting_units,
                self.foreign_units,
            )
        } else if money.currency() == self.accounting_currency.as_iso() {
            (
                self.accounting_currency,
                self.foreign_currency,
                self.foreign_units,
                self.accounting_units,
            )
        } else {
            return Err(ExchangeRateError::InvalidCurrency(
                money.currency().iso_alpha_code.to_string(),
            ));
        };
        // Multiply before dividing: a pre-divided rate such as 1/24.153 is already rounded.
        rusty_money::ExchangeRate::new(from.as_iso(), to.as_iso(), multiply)
            .and_then(|rate| rate.convert(&money))
            .and_then(|converted| converted.div(divide))
            .map_err(ExchangeRateError::Arithmetic)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::column_types::money::IsoMoney as Money;
    use rust_decimal_macros::dec;

    #[test]
    fn direct_quote_names_both_sides_without_a_route() {
        let quote = DirectQuote::new(
            CurrencyCode::from_user_input("USD").unwrap(),
            dec!(1),
            CurrencyCode::from_user_input("MXN").unwrap(),
            dec!(18.5),
        )
        .unwrap();
        assert_eq!(quote.accounting_currency.code(), "USD");
        assert_eq!(quote.accounting_units, dec!(1));
        assert_eq!(quote.foreign_currency.code(), "MXN");
        assert_eq!(quote.foreign_units, dec!(18.5));
    }

    #[test]
    fn direct_quote_uses_the_native_exchange_rate() {
        let quote = DirectQuote::new(
            CurrencyCode::from_user_input("EUR").unwrap(),
            dec!(1),
            CurrencyCode::from_user_input("CZK").unwrap(),
            dec!(24.153),
        )
        .unwrap();
        let foreign = Money::from_decimal(dec!(2415.30), rusty_money::iso::CZK);

        let accounting = quote.convert(foreign).unwrap();

        assert_eq!(accounting.currency().iso_alpha_code, "EUR");
        assert_eq!(*accounting.amount(), dec!(100));
    }

    #[test]
    fn direct_quote_also_converts_the_accounting_currency_to_the_foreign_one() {
        let quote = DirectQuote::new(
            CurrencyCode::from_user_input("EUR").unwrap(),
            dec!(1),
            CurrencyCode::from_user_input("CZK").unwrap(),
            dec!(24.153),
        )
        .unwrap();

        let foreign = quote
            .convert(Money::from_decimal(dec!(100), rusty_money::iso::EUR))
            .unwrap();

        assert_eq!(foreign.currency().iso_alpha_code, "CZK");
        assert_eq!(*foreign.amount(), dec!(2415.3));
    }

    #[test]
    fn direct_quote_refuses_a_currency_it_does_not_price() {
        let quote = DirectQuote::new(
            CurrencyCode::from_user_input("EUR").unwrap(),
            dec!(1),
            CurrencyCode::from_user_input("CZK").unwrap(),
            dec!(24.153),
        )
        .unwrap();

        assert!(
            quote
                .convert(Money::from_decimal(dec!(100), rusty_money::iso::USD))
                .is_err()
        );
    }
}
