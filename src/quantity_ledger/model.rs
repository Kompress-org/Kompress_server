use rust_decimal::Decimal;
use rusty_money::Round;
use tonic::Status;

use crate::column_types::money::{money_from_decimal, require_iso_currency_code};

const MAX_QUANTITY_NAME_LENGTH: usize = 128;
const MAX_QUANTITY_UNIT_LENGTH: usize = 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum QuantityOwner {
    InventoryValuation,
}

impl QuantityOwner {
    pub(crate) fn code(self) -> i16 {
        match self { Self::InventoryValuation => 1 }
    }

    pub(crate) fn from_code(code: i16) -> Result<Self, Status> {
        match code {
            1 => Ok(Self::InventoryValuation),
            _ => Err(Status::data_loss("Quantity ledger has an unknown managed owner")),
        }
    }
}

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
        return Err(Status::invalid_argument("Profile name cannot be empty"));
    }
    if entry.name.is_empty() || entry.name != entry.name.trim() {
        return Err(Status::invalid_argument(
            "Quantity name must be non-empty and cannot have surrounding whitespace",
        ));
    }
    if entry.name.chars().count() > MAX_QUANTITY_NAME_LENGTH {
        return Err(Status::invalid_argument(format!(
            "Quantity name cannot exceed {} characters",
            MAX_QUANTITY_NAME_LENGTH
        )));
    }
    if entry.unit.is_empty() || entry.unit != entry.unit.trim() {
        return Err(Status::invalid_argument(
            "Quantity unit must be non-empty and cannot have surrounding whitespace",
        ));
    }
    if entry.unit.chars().count() > MAX_QUANTITY_UNIT_LENGTH {
        return Err(Status::invalid_argument(format!(
            "Quantity unit cannot exceed {} characters",
            MAX_QUANTITY_UNIT_LENGTH
        )));
    }

    let amount = entry.change.amount();
    if amount <= Decimal::ZERO {
        return Err(Status::invalid_argument(
            "Quantity change must be greater than zero",
        ));
    }

    match entry.quantity_type {
        QuantityType::Integer if !amount.fract().is_zero() => {
            return Err(Status::invalid_argument(
                "Integer quantity changes must be whole numbers",
            ));
        }
        QuantityType::Money => {
            let currency =
                require_iso_currency_code(&entry.unit).map_err(Status::invalid_argument)?;
            let money =
                money_from_decimal(amount, &entry.unit).map_err(Status::invalid_argument)?;
            if money.round(currency.exponent, Round::HalfUp) != money {
                return Err(Status::invalid_argument(format!(
                    "Money quantity changes cannot contain more than {} decimal places for {}",
                    currency.exponent, currency.iso_alpha_code
                )));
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
