//! The quantity ledger's pure logic as it was before the money/quantity split
//! (commit 68d76375), frozen as a test oracle. Parity tests feed the same
//! inputs to this and to the split ledger and require identical outcomes.

use common::field_type::FieldType;
use crate::table_definition::models::ColumnDeclaration;
use rust_decimal::Decimal;
use rusty_money::Round;
use tonic::Status;

use super::ledger::exact_quantity_add;
use super::model::QuantityType;
use crate::column_types::money::IsoMoney;

const MAX_QUANTITY_NAME_LENGTH: usize = 128;
const MAX_QUANTITY_UNIT_LENGTH: usize = 32;

/// A result reduced to what a caller observes: the value, or the status code
/// and message.
pub(super) fn outcome<T>(result: Result<T, Status>) -> Result<T, (tonic::Code, String)> {
    result.map_err(|status| (status.code(), status.message().to_string()))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum QuantityAmount {
    Quantity(Decimal),
    Money(IsoMoney),
}

impl QuantityAmount {
    fn quantity(self) -> Result<Decimal, Status> {
        match self {
            Self::Quantity(amount) => Ok(amount),
            Self::Money(_) => Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-62fe0390bbd4")),
        }
    }

    fn validate(self, quantity_type: QuantityType, unit: &str) -> Result<(), Status> {
        match (self, quantity_type) {
            (Self::Money(money), QuantityType::Money)
                if money.currency().iso_alpha_code == unit =>
            {
                Ok(())
            }
            (Self::Quantity(_), QuantityType::Integer | QuantityType::Decimal) => Ok(()),
            _ => Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-1a4a7cc2d178",
            )),
        }
    }

    fn zero(self) -> Self {
        match self {
            Self::Quantity(_) => Self::Quantity(Decimal::ZERO),
            Self::Money(money) => {
                Self::Money(IsoMoney::from_decimal(Decimal::ZERO, money.currency()))
            }
        }
    }

    fn is_zero(self) -> bool {
        match self {
            Self::Quantity(amount) => amount.is_zero(),
            Self::Money(money) => money.is_zero(),
        }
    }

    fn is_positive(self) -> bool {
        match self {
            Self::Quantity(amount) => amount > Decimal::ZERO,
            Self::Money(money) => money.is_positive(),
        }
    }

    fn negate(self) -> Self {
        match self {
            Self::Quantity(amount) => Self::Quantity(-amount),
            Self::Money(money) => Self::Money(-money),
        }
    }

    fn add(self, other: Self) -> Result<Self, Status> {
        match (self, other) {
            (Self::Money(left), Self::Money(right)) => left
                .add(right)
                .map(Self::Money)
                .map_err(crate::error::money),
            (Self::Quantity(left), Self::Quantity(right)) => exact_quantity_add(left, right)
                .map(Self::Quantity)
                .ok_or_else(|| {
                    crate::i18n::status(tonic::Code::OutOfRange, "server-75167732b564")
                }),
            _ => Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-06ef36e91030",
            )),
        }
    }

    fn subtract(self, other: Self) -> Result<Self, Status> {
        match (self, other) {
            (Self::Money(left), Self::Money(right)) => left
                .sub(right)
                .map(Self::Money)
                .map_err(crate::error::money),
            (Self::Quantity(left), Self::Quantity(right)) => {
                Self::Quantity(left).add(Self::Quantity(-right))
            }
            _ => Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-06ef36e91030",
            )),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum QuantityChange {
    Add(QuantityAmount),
    Subtract(QuantityAmount),
}

impl QuantityChange {
    fn amount(self) -> QuantityAmount {
        match self {
            Self::Add(amount) | Self::Subtract(amount) => amount,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct PostQuantityEntry {
    pub(super) profile_name: String,
    pub(super) name: String,
    pub(super) quantity_type: QuantityType,
    pub(super) unit: String,
    pub(super) change: QuantityChange,
}

/// What a posting writes: type, unit, subtracted, added and the new balance.
pub(super) type Posted = (
    QuantityType,
    String,
    Option<QuantityAmount>,
    Option<QuantityAmount>,
    QuantityAmount,
);

fn validate_entry(entry: PostQuantityEntry) -> Result<PostQuantityEntry, Status> {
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
            let QuantityAmount::Money(money) = amount else {
                unreachable!()
            };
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

/// The pure part of the old `post_quantity_entry_in_transaction`: validation,
/// the starting balance and the amounts written. `previous` is the stored
/// balance of the same name, when there is one.
pub(super) fn post(
    previous: Option<QuantityAmount>,
    entry: PostQuantityEntry,
) -> Result<Posted, Status> {
    let entry = validate_entry(entry)?;
    let previous_balance = previous.unwrap_or_else(|| entry.change.amount().zero());
    let (subtract, add) = match entry.change {
        QuantityChange::Add(amount) => (None, Some(amount)),
        QuantityChange::Subtract(amount) => (Some(amount), None),
    };
    let balance = match entry.change {
        QuantityChange::Add(amount) => previous_balance.add(amount),
        QuantityChange::Subtract(amount) => previous_balance.subtract(amount),
    }?;
    Ok((entry.quantity_type, entry.unit, subtract, add, balance))
}

pub(super) fn quantity_metadata(
    column: &ColumnDeclaration,
    column_currency: Option<&str>,
    effect_amount: QuantityAmount,
) -> Result<(QuantityType, String), Status> {
    let field_type = &column.field_type;
    if field_type.is_integer() {
        if matches!(effect_amount, QuantityAmount::Money(_)) {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-d38fc7bae3cc",
            ));
        }
        return Ok((QuantityType::Integer, "unit".to_string()));
    }
    if *field_type == FieldType::Numeric {
        if matches!(effect_amount, QuantityAmount::Money(_)) {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-88550ac7f859",
            ));
        }
        return Ok((QuantityType::Decimal, "unit".to_string()));
    }
    if field_type.is_money() {
        let currency = column_currency.ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-1fe38155b1a7")
        })?;
        crate::column_types::money::require_iso_currency_code(currency)
            .map_err(Status::failed_precondition)?;
        if !matches!(
            effect_amount,
            QuantityAmount::Money(money) if money.currency().iso_alpha_code == currency
        ) {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-3be1318feacb",
                &[("v0", format!("{}", currency))],
            ));
        }
        return Ok((QuantityType::Money, currency.to_string()));
    }
    Err(crate::i18n::status_args(
        tonic::Code::FailedPrecondition,
        "server-template-586fb112ebc2",
        &[
            ("v0", format!("{}", column.name)),
            ("v1", format!("{}", column.field_type)),
        ],
    ))
}

pub(super) fn subtract(
    left: QuantityAmount,
    right: QuantityAmount,
    quantity_type: QuantityType,
    unit: &str,
) -> Result<QuantityAmount, Status> {
    left.validate(quantity_type, unit)?;
    right.validate(quantity_type, unit)?;
    left.subtract(right)
}

pub(super) fn negate(
    value: QuantityAmount,
    quantity_type: QuantityType,
    unit: &str,
) -> Result<QuantityAmount, Status> {
    value.validate(quantity_type, unit)?;
    Ok(value.negate())
}

/// The change the old `apply_delta` posted for a contribution delta; `None`
/// when it posted nothing.
pub(super) fn delta_change(
    delta: QuantityAmount,
    quantity_type: QuantityType,
    unit: &str,
) -> Result<Option<QuantityChange>, Status> {
    delta.validate(quantity_type, unit)?;
    if delta.is_zero() {
        return Ok(None);
    }
    let positive = delta.is_positive();
    let change = if positive {
        QuantityChange::Add(delta)
    } else {
        QuantityChange::Subtract(negate(delta, quantity_type, unit)?)
    };
    Ok(Some(change))
}
