use rust_decimal::Decimal;
use rusty_money::Round;
use tonic::Status;

use crate::column_types::money::IsoMoney;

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
pub enum QuantityAmount {
    Quantity(Decimal),
    Money(IsoMoney),
}

impl QuantityAmount {
    pub(crate) fn storage_amount(self) -> Decimal {
        match self {
            Self::Quantity(amount) => amount,
            Self::Money(money) => *money.amount(),
        }
    }

    pub(crate) fn quantity(self) -> Result<Decimal, Status> {
        match self {
            Self::Quantity(amount) => Ok(amount),
            Self::Money(_) => Err(Status::invalid_argument("Expected a plain quantity")),
        }
    }

    pub(crate) fn validate(self, quantity_type: QuantityType, unit: &str) -> Result<(), Status> {
        match (self, quantity_type) {
            (Self::Money(money), QuantityType::Money)
                if money.currency().iso_alpha_code == unit => Ok(()),
            (Self::Quantity(_), QuantityType::Integer | QuantityType::Decimal) => Ok(()),
            _ => Err(Status::invalid_argument("Quantity amount type or currency mismatch")),
        }
    }

    pub(crate) fn zero(self) -> Self {
        match self {
            Self::Quantity(_) => Self::Quantity(Decimal::ZERO),
            Self::Money(money) => {
                Self::Money(IsoMoney::from_decimal(Decimal::ZERO, money.currency()))
            }
        }
    }

    pub(crate) fn is_zero(self) -> bool {
        match self {
            Self::Quantity(amount) => amount.is_zero(),
            Self::Money(money) => money.is_zero(),
        }
    }

    pub(crate) fn is_positive(self) -> bool {
        match self {
            Self::Quantity(amount) => amount > Decimal::ZERO,
            Self::Money(money) => money.is_positive(),
        }
    }

    pub(crate) fn negate(self) -> Self {
        match self {
            Self::Quantity(amount) => Self::Quantity(-amount),
            Self::Money(money) => Self::Money(-money),
        }
    }

    pub(crate) fn add(self, other: Self) -> Result<Self, Status> {
        match (self, other) {
            (Self::Money(left), Self::Money(right)) => {
                left.add(right).map(Self::Money).map_err(crate::error::money)
            }
            (Self::Quantity(left), Self::Quantity(right)) => {
                super::ledger::exact_quantity_add(left, right)
                    .map(Self::Quantity)
                    .ok_or_else(|| {
                        crate::i18n::status(tonic::Code::OutOfRange, "server-75167732b564")
                    })
            }
            _ => Err(Status::invalid_argument("Cannot combine money and a plain quantity")),
        }
    }

    pub(crate) fn subtract(self, other: Self) -> Result<Self, Status> {
        match (self, other) {
            (Self::Money(left), Self::Money(right)) => {
                left.sub(right).map(Self::Money).map_err(crate::error::money)
            }
            (Self::Quantity(left), Self::Quantity(right)) => {
                Self::Quantity(left).add(Self::Quantity(-right))
            }
            _ => Err(Status::invalid_argument("Cannot combine money and a plain quantity")),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuantityChange {
    Add(QuantityAmount),
    Subtract(QuantityAmount),
}

impl QuantityChange {
    pub fn amount(self) -> QuantityAmount {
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
    pub subtract: Option<QuantityAmount>,
    pub add: Option<QuantityAmount>,
    pub balance: QuantityAmount,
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
    amount.validate(entry.quantity_type, &entry.unit)?;
    let positive = amount.is_positive();
    if !positive {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-38d6de93f1b6",
        ));
    }

    match entry.quantity_type {
        QuantityType::Integer if !amount.quantity()?.fract().is_zero() => {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-30b823152c90",
            ));
        }
        QuantityType::Money => {
            let QuantityAmount::Money(money) = amount else { unreachable!() };
            let currency = money.currency();
            if !money
                .round(currency.exponent, Round::HalfUp)
                .eq(&money)
                .map_err(crate::error::money)?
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
    use crate::column_types::money::money_from_decimal;

    fn entry(quantity_type: QuantityType, unit: &str, change: Decimal) -> PostQuantityEntry {
        PostQuantityEntry {
            profile_name: "company".to_string(),
            name: "stock".to_string(),
            quantity_type,
            unit: unit.to_string(),
            change: QuantityChange::Add(if quantity_type == QuantityType::Money {
                QuantityAmount::Money(money_from_decimal(change, "EUR").unwrap())
            } else {
                QuantityAmount::Quantity(change)
            }),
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
        assert!(validate_entry(entry(QuantityType::Money, "USD", dec!(2.50))).is_err());
        let mut wrong_type = entry(QuantityType::Decimal, "EUR", dec!(2.50));
        wrong_type.change = QuantityChange::Add(QuantityAmount::Money(
            money_from_decimal(dec!(2.50), "EUR").unwrap(),
        ));
        assert!(validate_entry(wrong_type).is_err());
    }

    #[test]
    fn change_must_be_positive() {
        assert!(validate_entry(entry(QuantityType::Decimal, "kg", Decimal::ZERO)).is_err());
        assert!(validate_entry(entry(QuantityType::Decimal, "kg", dec!(-1))).is_err());
    }

    #[test]
    fn amounts_reject_mixed_types_and_currencies() {
        let eur = QuantityAmount::Money(money_from_decimal(dec!(2), "EUR").unwrap());
        let usd = QuantityAmount::Money(money_from_decimal(dec!(2), "USD").unwrap());
        let quantity = QuantityAmount::Quantity(dec!(2));
        for (left, right) in [(eur, usd), (eur, quantity), (quantity, eur)] {
            assert!(left.add(right).is_err());
            assert!(left.subtract(right).is_err());
        }
        assert!(eur.validate(QuantityType::Money, "USD").is_err());
        assert!(eur.validate(QuantityType::Decimal, "EUR").is_err());
        assert!(quantity.validate(QuantityType::Money, "EUR").is_err());
        assert!(QuantityAmount::Money(money_from_decimal(Decimal::ZERO, "USD").unwrap())
            .add(eur.zero()).is_err());
    }

    #[test]
    fn money_arithmetic_preserves_its_currency() {
        let amount = QuantityAmount::Money(money_from_decimal(dec!(2.50), "EUR").unwrap());
        assert_eq!(amount.add(amount).unwrap(),
            QuantityAmount::Money(money_from_decimal(dec!(5), "EUR").unwrap()));
        assert_eq!(amount.subtract(amount).unwrap(), amount.zero());
        assert_eq!(amount.negate(),
            QuantityAmount::Money(money_from_decimal(dec!(-2.50), "EUR").unwrap()));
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
