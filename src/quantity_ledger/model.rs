use rust_decimal::Decimal;
use rusty_money::Round;
use tonic::Status;

use crate::column_types::money::{money_from_decimal, require_iso_currency_code};

const MAX_QUANTITY_NAME_LENGTH: usize = 128;
const MAX_QUANTITY_UNIT_LENGTH: usize = 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i16)]
pub enum QuantityType {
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
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PostQuantityEntry {
    pub profile_name: String,
    pub name: String,
    pub quantity_type: QuantityType,
    pub unit: String,
    pub change: QuantityChange,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QuantityLedgerEntry {
    pub id: i64,
    pub profile_name: String,
    pub name: String,
    pub quantity_type: QuantityType,
    pub unit: String,
    pub subtract: Option<Decimal>,
    pub add: Option<Decimal>,
    pub balance: Decimal,
    pub created_at: String,
}

pub(crate) fn validate_entry(entry: PostQuantityEntry) -> Result<PostQuantityEntry, Status> {
    if entry.profile_name.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-3a939a125c00",
        ));
    }
    if entry.name.is_empty() || entry.name != entry.name.trim() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-d8ca2d39e605",
        ));
    }
    if entry.name.chars().count() > MAX_QUANTITY_NAME_LENGTH {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-f50afe287ea4",
            &[("v0", format!("{}", MAX_QUANTITY_NAME_LENGTH))],
        ));
    }
    if entry.unit.is_empty() || entry.unit != entry.unit.trim() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-282385142c3b",
        ));
    }
    if entry.unit.chars().count() > MAX_QUANTITY_UNIT_LENGTH {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-8b5a33174a14",
            &[("v0", format!("{}", MAX_QUANTITY_UNIT_LENGTH))],
        ));
    }

    let amount = entry.change.amount();
    let positive = if entry.quantity_type == QuantityType::Money {
        money_from_decimal(amount, &entry.unit)
            .map_err(Status::invalid_argument)?
            .is_positive()
    } else {
        amount > Decimal::ZERO
    };
    if !positive {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-38d6de93f1b6",
        ));
    }

    match entry.quantity_type {
        QuantityType::Integer if !amount.fract().is_zero() => {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-30b823152c90",
            ));
        }
        QuantityType::Money => {
            let currency =
                require_iso_currency_code(&entry.unit).map_err(Status::invalid_argument)?;
            let money =
                money_from_decimal(amount, &entry.unit).map_err(Status::invalid_argument)?;
            if !money
                .round(currency.exponent, Round::HalfUp)
                .eq(&money)
                .map_err(Status::out_of_range)?
            {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-4482cb874b03",
                    &[
                        ("v0", format!("{}", currency.exponent)),
                        ("v1", format!("{}", currency.iso_alpha_code)),
                    ],
                ));
            }
        }
        QuantityType::Integer | QuantityType::Decimal => {}
    }

    Ok(entry)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn entry(quantity_type: QuantityType, unit: &str, change: Decimal) -> PostQuantityEntry {
        PostQuantityEntry {
            profile_name: "company".to_string(),
            name: "stock".to_string(),
            quantity_type,
            unit: unit.to_string(),
            change: QuantityChange::Add(change),
        }
    }

    #[test]
    fn integer_requires_whole_change() {
        assert!(validate_entry(entry(QuantityType::Integer, "piece", dec!(2))).is_ok());
        assert!(validate_entry(entry(QuantityType::Integer, "piece", dec!(2.5))).is_err());
    }

    #[test]
    fn money_requires_currency_unit_and_currency_precision() {
        assert!(validate_entry(entry(QuantityType::Money, "EUR", dec!(2.50))).is_ok());
        assert!(validate_entry(entry(QuantityType::Money, "kg", dec!(2.50))).is_err());
        assert!(validate_entry(entry(QuantityType::Money, "EUR", dec!(2.501))).is_err());
    }

    #[test]
    fn change_must_be_positive() {
        assert!(validate_entry(entry(QuantityType::Decimal, "kg", Decimal::ZERO)).is_err());
        assert!(validate_entry(entry(QuantityType::Decimal, "kg", dec!(-1))).is_err());
    }

    #[test]
    fn quantity_type_uses_stable_numeric_codes() {
        for (quantity_type, code) in [
            (QuantityType::Integer, 1),
            (QuantityType::Decimal, 2),
            (QuantityType::Money, 3),
        ] {
            assert_eq!(quantity_type.code(), code);
            assert_eq!(QuantityType::from_code(code).unwrap(), quantity_type);
        }
        assert!(QuantityType::from_code(0).is_err());
    }
}
