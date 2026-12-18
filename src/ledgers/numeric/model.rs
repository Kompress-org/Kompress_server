use rust_decimal::Decimal;
use tonic::Status;

use crate::column_types::money::{IsoMoney, round_money};
use common::proto::kompress::table_definition::MoneyRounding;

const MAX_QUANTITY_NAME_LENGTH: usize = 128;
const MAX_QUANTITY_UNIT_LENGTH: usize = 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i16)]
pub(super) enum QuantityType {
    Integer = 1,
    Decimal = 2,
    Money = 3,
}

impl QuantityType {
    pub(crate) fn code(self) -> i16 {
        self as i16
    }

    pub(crate) fn from_code(value: i16) -> Result<Self, Status> {
        match value {
            1 => Ok(Self::Integer),
            2 => Ok(Self::Decimal),
            3 => Ok(Self::Money),
            _ => Err(crate::error::internal(format!(
                "Stored quantity type code '{}' is invalid",
                value
            ))),
        }
    }

    /// The plain-quantity kind; `None` for the money ledger.
    pub(super) fn kind(self) -> Option<QuantityKind> {
        match self {
            Self::Integer => Some(QuantityKind::Integer),
            Self::Decimal => Some(QuantityKind::Decimal),
            Self::Money => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i16)]
pub enum QuantityKind {
    Integer = 1,
    Decimal = 2,
}

impl QuantityKind {
    pub(crate) fn code(self) -> i16 {
        self as i16
    }

    /// A stored quantity type code; `None` when it is the money ledger's code.
    pub(crate) fn from_code(value: i16) -> Result<Option<Self>, Status> {
        QuantityType::from_code(value).map(QuantityType::kind)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuantityChange {
    Add(Decimal),
    Subtract(Decimal),
}

impl QuantityChange {
    pub fn amount(self) -> Decimal {
        match self {
            Self::Add(amount) | Self::Subtract(amount) => amount,
        }
    }

    /// The change that moves a balance by `delta`. Callers skip a zero delta:
    /// it would become `Subtract(0)`, which posting refuses.
    pub(crate) fn from_signed(delta: Decimal) -> Self {
        if delta > Decimal::ZERO {
            Self::Add(delta)
        } else {
            Self::Subtract(-delta)
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MoneyChange {
    Add(IsoMoney),
    Subtract(IsoMoney),
}

impl MoneyChange {
    pub fn amount(self) -> IsoMoney {
        match self {
            Self::Add(amount) | Self::Subtract(amount) => amount,
        }
    }

    /// The change that moves a balance by `delta`. Callers skip a zero delta:
    /// it would become `Subtract(0)`, which posting refuses.
    pub(crate) fn from_signed(delta: IsoMoney) -> Self {
        if delta.is_positive() {
            Self::Add(delta)
        } else {
            Self::Subtract(-delta)
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LedgerSource {
    pub table_definition_id: i64,
    pub row_id: i64,
    pub row_revision: i64,
    pub script_id: Option<i64>,
    pub effect_index: Option<i32>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QuantityEntry {
    pub corrects_entry_id: Option<i64>,
    pub source: Option<LedgerSource>,
    pub profile_name: String,
    pub name: String,
    pub kind: QuantityKind,
    pub unit: String,
    pub change: QuantityChange,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MoneyEntry {
    pub corrects_entry_id: Option<i64>,
    pub source: Option<LedgerSource>,
    pub profile_name: String,
    pub name: String,
    pub change: MoneyChange,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QuantityLedgerEntry {
    pub corrects_entry_id: Option<i64>,
    pub source: Option<LedgerSource>,
    pub id: i64,
    pub profile_name: String,
    pub name: String,
    pub kind: QuantityKind,
    pub unit: String,
    pub subtract: Option<Decimal>,
    pub add: Option<Decimal>,
    pub balance: Decimal,
    pub created_at: jiff::Timestamp,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MoneyLedgerEntry {
    pub corrects_entry_id: Option<i64>,
    pub source: Option<LedgerSource>,
    pub id: i64,
    pub profile_name: String,
    pub name: String,
    pub subtract: Option<IsoMoney>,
    pub add: Option<IsoMoney>,
    pub balance: IsoMoney,
    pub created_at: jiff::Timestamp,
}

pub(super) fn validate_names(profile_name: &str, name: &str, unit: &str) -> Result<(), Status> {
    if profile_name.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-3a939a125c00",
        ));
    }
    if name.is_empty() || name != name.trim() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-d8ca2d39e605",
        ));
    }
    if name.chars().count() > MAX_QUANTITY_NAME_LENGTH {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-f50afe287ea4",
            &[("v0", format!("{}", MAX_QUANTITY_NAME_LENGTH))],
        ));
    }
    if unit.is_empty() || unit != unit.trim() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-282385142c3b",
        ));
    }
    if unit.chars().count() > MAX_QUANTITY_UNIT_LENGTH {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-8b5a33174a14",
            &[("v0", format!("{}", MAX_QUANTITY_UNIT_LENGTH))],
        ));
    }

    Ok(())
}

pub(super) fn validate_quantity(amount: Decimal, kind: QuantityKind) -> Result<(), Status> {
    validate_positive(amount > Decimal::ZERO)?;
    if kind == QuantityKind::Integer && !amount.fract().is_zero() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-30b823152c90",
        ));
    }
    Ok(())
}

pub(super) fn validate_money(money: IsoMoney) -> Result<(), Status> {
    validate_positive(money.is_positive())?;
    if round_money(money, MoneyRounding::HalfUp) != money {
        let currency = money.currency();
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-4482cb874b03",
            &[
                ("v0", format!("{}", currency.exponent)),
                ("v1", format!("{}", currency.iso_alpha_code)),
            ],
        ));
    }
    Ok(())
}

fn validate_positive(positive: bool) -> Result<(), Status> {
    if !positive {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-38d6de93f1b6",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::column_types::money::money_from_decimal;
    use rust_decimal_macros::dec;

    #[test]
    fn integer_requires_whole_change() {
        assert!(validate_quantity(dec!(2), QuantityKind::Integer).is_ok());
        assert!(validate_quantity(dec!(2.5), QuantityKind::Integer).is_err());
        assert!(validate_quantity(dec!(2.5), QuantityKind::Decimal).is_ok());
    }

    #[test]
    fn money_requires_currency_precision() {
        for (currency, valid, invalid) in [
            ("EUR", dec!(2.50), dec!(2.501)),
            ("JPY", dec!(2), dec!(2.5)),
            ("KWD", dec!(2.501), dec!(2.5011)),
        ] {
            assert!(validate_money(money_from_decimal(valid, currency).unwrap()).is_ok());
            assert!(validate_money(money_from_decimal(invalid, currency).unwrap()).is_err());
        }
    }

    #[test]
    fn change_must_be_positive() {
        for amount in [Decimal::ZERO, dec!(-1)] {
            assert!(validate_quantity(amount, QuantityKind::Decimal).is_err());
            assert!(validate_money(money_from_decimal(amount, "EUR").unwrap()).is_err());
        }
    }

    #[test]
    fn storage_codes_stay_stable() {
        for (kind, code) in [(QuantityKind::Integer, 1), (QuantityKind::Decimal, 2)] {
            assert_eq!(kind.code(), code);
            assert_eq!(QuantityKind::from_code(code).unwrap(), Some(kind));
        }
        assert_eq!(QuantityType::Money.code(), 3);
        assert_eq!(QuantityKind::from_code(3).unwrap(), None);
        assert!(QuantityType::from_code(0).is_err());
    }
}
