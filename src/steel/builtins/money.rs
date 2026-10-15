use rust_decimal::Decimal;
use std::fmt::Debug;
use steel::rvals::Custom;
use steel::steel_vm::engine::Engine;
use steel::steel_vm::register_fn::RegisterFn;

use crate::column_types::money::MoneyCalculation;
pub use crate::column_types::money::{
    IsoMoney, money_from_decimal, money_from_strings, parse_decimal_exact,
    require_iso_currency_code,
};
use common::proto::komp_ac::table_definition::MoneyRounding;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SteelValue<T>(T);

impl<T: Clone + Debug + Send + Sync + 'static> Custom for SteelValue<T> {}

impl<T> SteelValue<T> {
    pub fn new(value: T) -> Self {
        Self(value)
    }

    pub fn into_inner(self) -> T {
        self.0
    }

    pub fn inner(&self) -> &T {
        &self.0
    }
}

pub type ScriptMoney = SteelValue<MoneyCalculation>;

pub(crate) fn register(engine: &mut Engine) {
    engine.register_type::<ScriptMoney>("money?");
    engine.register_fn("money-new", money_new);
    engine.register_fn("money-add", money_add);
    engine.register_fn("money-sub", money_sub);
    engine.register_fn("money-mul", money_mul);
    engine.register_fn("money-div", money_div);
    engine.register_fn("money-abs", money_abs);
    engine.register_fn("money-amount", money_amount);
    engine.register_fn("money-eq", money_eq);
    engine.register_fn("money-gt", money_gt);
    engine.register_fn("money-gte", money_gte);
    engine.register_fn("money-lt", money_lt);
    engine.register_fn("money-lte", money_lte);
}

fn parse_scalar(value: String) -> Result<Decimal, String> {
    parse_decimal_exact(&value).map_err(|_| {
        crate::i18n::text_args(
            "server-detail-80946b5241a7",
            &[("v0", format!("{}", value))],
        )
    })
}

pub fn money_new(currency: String, amount: String) -> Result<ScriptMoney, String> {
    money_from_strings(currency, amount)
        .map(MoneyCalculation::from)
        .map(SteelValue::new)
}

pub fn money_add(left: ScriptMoney, right: ScriptMoney) -> Result<ScriptMoney, String> {
    left.into_inner()
        .add(right.into_inner())
        .map(SteelValue::new)
}

pub fn money_sub(left: ScriptMoney, right: ScriptMoney) -> Result<ScriptMoney, String> {
    left.into_inner()
        .sub(right.into_inner())
        .map(SteelValue::new)
}

pub fn money_mul(money: ScriptMoney, scalar: String) -> Result<ScriptMoney, String> {
    let scalar = parse_scalar(scalar)?;
    money
        .into_inner()
        .mul(scalar)
        .map_err(|error| error.to_string())
        .map(SteelValue::new)
}

pub fn money_div(money: ScriptMoney, scalar: String) -> Result<ScriptMoney, String> {
    let scalar = parse_scalar(scalar)?;
    money.into_inner().div(scalar).map(SteelValue::new)
}

pub fn money_abs(money: ScriptMoney) -> ScriptMoney {
    SteelValue::new(money.inner().abs())
}

pub fn money_amount(money: ScriptMoney, expected_currency: String) -> Result<String, String> {
    let expected = require_iso_currency_code(&expected_currency)?;
    if money.inner().currency() != expected {
        return Err(crate::i18n::text_args(
            "server-template-d52e36b77f02",
            &[
                ("v0", format!("{}", expected.iso_alpha_code)),
                ("v1", format!("{}", money.inner().currency().iso_alpha_code)),
            ],
        ));
    }
    Ok(money
        .inner()
        .finish(MoneyRounding::None)?
        .amount()
        .to_string())
}

pub fn money_eq(left: ScriptMoney, right: ScriptMoney) -> Result<bool, String> {
    left.inner()
        .compare(right.inner())
        .map(|ordering| ordering.is_eq())
}

pub fn money_gt(left: ScriptMoney, right: ScriptMoney) -> Result<bool, String> {
    left.inner()
        .compare(right.inner())
        .map(|ordering| ordering.is_gt())
}

pub fn money_gte(left: ScriptMoney, right: ScriptMoney) -> Result<bool, String> {
    left.inner()
        .compare(right.inner())
        .map(|ordering| ordering.is_ge())
}

pub fn money_lt(left: ScriptMoney, right: ScriptMoney) -> Result<bool, String> {
    left.inner()
        .compare(right.inner())
        .map(|ordering| ordering.is_lt())
}

pub fn money_lte(left: ScriptMoney, right: ScriptMoney) -> Result<bool, String> {
    left.inner()
        .compare(right.inner())
        .map(|ordering| ordering.is_le())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn script_money(amount: Decimal, currency: &str) -> ScriptMoney {
        SteelValue::new(MoneyCalculation::from(
            money_from_decimal(amount, currency).unwrap(),
        ))
    }

    #[test]
    fn money_operations_preserve_currency() {
        let result = money_mul(
            money_add(
                script_money(dec!(10), "EUR"),
                script_money(dec!(2.5), "EUR"),
            )
            .unwrap(),
            "2".to_string(),
        )
        .unwrap();

        assert_eq!(
            *result.inner().finish(MoneyRounding::None).unwrap().amount(),
            dec!(25)
        );
        assert_eq!(result.inner().currency().iso_alpha_code, "EUR");
    }

    #[test]
    fn money_operations_reject_currency_mismatch() {
        let error =
            money_add(script_money(dec!(10), "EUR"), script_money(dec!(10), "USD")).unwrap_err();

        assert!(error.contains("Currency mismatch"));
    }

    #[test]
    fn money_rejects_non_canonical_currency_input() {
        for currency in ["eur", " EUR", "EUR ", "AAA"] {
            assert!(money_from_decimal(dec!(10), currency).is_err());
        }
    }

    #[test]
    fn money_arithmetic_reports_invalid_results_without_panicking() {
        let large = money_add(
            script_money(Decimal::MAX, "EUR"),
            script_money(Decimal::ONE, "EUR"),
        )
        .unwrap();
        assert!(money_amount(large, "EUR".to_owned()).is_err());
        let large = money_mul(script_money(Decimal::MAX, "EUR"), "2".to_owned()).unwrap();
        assert!(money_amount(large, "EUR".to_owned()).is_err());
        let large = money_div(script_money(Decimal::MAX, "EUR"), "0.1".to_owned()).unwrap();
        assert!(money_amount(large, "EUR".to_owned()).is_err());
        assert!(money_div(script_money(dec!(10), "EUR"), "0".to_string()).is_err());
    }

    #[test]
    fn money_absolute_value_handles_decimal_extremes() {
        for amount in [Decimal::MIN, Decimal::MAX, Decimal::ZERO] {
            let result = std::panic::catch_unwind(|| money_abs(script_money(amount, "EUR")))
                .expect("money absolute value must not panic");
            assert_eq!(result.inner().currency(), rusty_money::iso::EUR);
            assert!(!result.inner().is_negative());
        }
    }
}
