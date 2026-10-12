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
    ) -> Result<crate::column_types::money::MoneyCalculation, ExchangeRateError> {
        if money.currency() != self.foreign_currency.as_iso() {
            return Err(ExchangeRateError::InvalidCurrency(
                money.currency().iso_alpha_code.to_string(),
            ));
        }
        crate::column_types::money::MoneyCalculation::convert(
            money,
            self.foreign_currency.as_iso(),
            self.accounting_currency.as_iso(),
            self.accounting_units,
            self.foreign_units,
        )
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

        let accounting = quote
            .convert(foreign)
            .unwrap()
            .finish(common::proto::komp_ac::table_definition::MoneyRounding::None)
            .unwrap();

        assert_eq!(accounting.currency().iso_alpha_code, "EUR");
        let rate = rusty_money::Money::from_decimal(dec!(1), rusty_money::iso::EUR)
            .div(dec!(24.153))
            .unwrap();
        let rate = rusty_money::ExchangeRate::new(
            rusty_money::iso::CZK,
            rusty_money::iso::EUR,
            *rate.amount(),
        )
        .unwrap();
        let expected = rate
            .convert(&rusty_money::Money::from_decimal(
                dec!(2415.30),
                rusty_money::iso::CZK,
            ))
            .unwrap();
        assert_eq!(*accounting.amount(), *expected.amount());
    }
}
