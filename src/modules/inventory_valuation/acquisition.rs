use std::collections::BTreeSet;

use rust_decimal::Decimal;
use tonic::Status;

use crate::column_types::money::{IsoMoney, add_money};

use super::allocation::{distribute, positive, validate_amount};
use super::model::{EventId, LayerId};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum AcquisitionBasis {
    Quantity,
    AcceptedValue,
}

#[derive(Clone, Debug)]
pub(super) struct AcquisitionTarget {
    pub receipt_portion: LayerId,
    pub accepted_revision: Option<i64>,
    pub quantity: Decimal,
    pub accepted_total: IsoMoney,
}

#[derive(Clone, Debug)]
pub(super) enum ChargeAllocation {
    Proportional(AcquisitionBasis),
    Explicit(Vec<(LayerId, IsoMoney)>),
}

#[derive(Clone, Debug)]
pub(super) struct AcquisitionChange {
    pub receipt: EventId,
    pub portion: u32,
    pub accepted_revision: Option<i64>,
    pub delta: IsoMoney,
    pub corrected_total: IsoMoney,
}

pub(super) fn allocate_charge(
    amount: IsoMoney,
    targets: &[AcquisitionTarget],
    allocation: &ChargeAllocation,
) -> Result<Vec<AcquisitionChange>, Status> {
    validate_amount(amount.abs())?;
    if amount.is_zero() || targets.is_empty() {
        return Err(Status::invalid_argument(
            "Acquisition charge requires a nonzero amount and explicit receipt portions",
        ));
    }
    let mut targets = targets.iter().collect::<Vec<_>>();
    targets.sort_by_key(|target| target.receipt_portion);
    let mut ids = BTreeSet::new();
    for target in &targets {
        if target.receipt_portion.incoming.0 <= 0
            || !ids.insert(target.receipt_portion)
            || target
                .accepted_revision
                .is_some_and(|revision| revision <= 0)
        {
            return Err(Status::invalid_argument(
                "Acquisition allocation contains an invalid or duplicated receipt portion",
            ));
        }
        positive(target.quantity)?;
        validate_amount(target.accepted_total)?;
        if target.accepted_total.currency() != amount.currency() {
            return Err(Status::invalid_argument(
                "Acquisition allocations must use the profile valuation currency",
            ));
        }
    }
    let deltas = match allocation {
        ChargeAllocation::Proportional(basis) => {
            let weights = targets
                .iter()
                .map(|target| match basis {
                    AcquisitionBasis::Quantity => target.quantity,
                    AcquisitionBasis::AcceptedValue => *target.accepted_total.amount(),
                })
                .collect::<Vec<_>>();
            let positive_weights = weights
                .iter()
                .copied()
                .filter(|weight| *weight > Decimal::ZERO)
                .collect::<Vec<_>>();
            let allocated = distribute(amount.abs(), &positive_weights)?;
            let mut allocated = allocated.into_iter();
            weights
                .iter()
                .map(|weight| {
                    let magnitude = if weight.is_zero() {
                        IsoMoney::from_decimal(Decimal::ZERO, amount.currency())
                    } else {
                        allocated.next().ok_or_else(|| {
                            Status::internal("Acquisition allocation weight is missing")
                        })?
                    };
                    Ok(if *amount.amount() < Decimal::ZERO {
                        magnitude.negated()
                    } else {
                        magnitude
                    })
                })
                .collect::<Result<Vec<_>, Status>>()?
        }
        ChargeAllocation::Explicit(supplied) => {
            if supplied.len() != targets.len() {
                return Err(Status::invalid_argument(
                    "Explicit acquisition allocation must name each selected receipt portion exactly once",
                ));
            }
            let mut supplied_ids = BTreeSet::new();
            let mut total = IsoMoney::from_decimal(Decimal::ZERO, amount.currency());
            for (id, value) in supplied {
                if !ids.contains(id) || !supplied_ids.insert(*id) {
                    return Err(Status::invalid_argument(
                        "Explicit acquisition allocation has an unknown or repeated receipt portion",
                    ));
                }
                validate_amount(value.abs())?;
                if !value.is_zero()
                    && value.amount().is_sign_negative() != amount.amount().is_sign_negative()
                {
                    return Err(Status::invalid_argument(
                        "Explicit allocation amounts must have the charge's sign",
                    ));
                }
                total = add_money(total, *value).map_err(Status::invalid_argument)?;
            }
            if total.amount() != amount.amount() {
                return Err(Status::invalid_argument(
                    "Explicit acquisition allocations must equal the accepted charge exactly",
                ));
            }
            targets
                .iter()
                .map(|target| {
                    supplied
                        .iter()
                        .find(|(id, _)| *id == target.receipt_portion)
                        .map(|(_, amount)| *amount)
                        .ok_or_else(|| {
                            Status::invalid_argument("Explicit receipt allocation is missing")
                        })
                })
                .collect::<Result<Vec<_>, Status>>()?
        }
    };
    targets
        .iter()
        .zip(deltas)
        .map(|(target, delta)| {
            let corrected_total =
                add_money(target.accepted_total, delta).map_err(Status::out_of_range)?;
            validate_amount(corrected_total)?;
            Ok(AcquisitionChange {
                receipt: target.receipt_portion.incoming,
                portion: target.receipt_portion.portion,
                accepted_revision: target.accepted_revision,
                delta,
                corrected_total,
            })
        })
        .collect()
}
