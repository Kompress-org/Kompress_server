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
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-301d1e613001",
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
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-32e8ffbcf040",
            ));
        }
        positive(target.quantity)?;
        validate_amount(target.accepted_total)?;
        if target.accepted_total.currency() != amount.currency() {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-6639819e48bc",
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
            let scale = positive_weights
                .iter()
                .map(|value| value.normalize().scale())
                .max()
                .unwrap_or(0);
            let positive_weights = positive_weights
                .into_iter()
                .map(|value| {
                    let mut value = value.normalize();
                    value.rescale(scale);
                    u32::try_from(value.mantissa()).map_err(|_| {
                        Status::out_of_range("Allocation weight exceeds rusty-money u32 range")
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            let allocated = distribute(amount.abs(), &positive_weights)?;
            let mut allocated = allocated.into_iter();
            weights
                .iter()
                .map(|weight| {
                    let magnitude = if weight.is_zero() {
                        IsoMoney::from_decimal(Decimal::ZERO, amount.currency())
                    } else {
                        allocated.next().ok_or_else(|| {
                            crate::i18n::status(tonic::Code::Internal, "server-4ed969af47ab")
                        })?
                    };
                    Ok(if amount.is_negative() {
                        magnitude.negated()
                    } else {
                        magnitude
                    })
                })
                .collect::<Result<Vec<_>, Status>>()?
        }
        ChargeAllocation::Explicit(supplied) => {
            if supplied.len() != targets.len() {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-f7bba957f869",
                ));
            }
            let mut supplied_ids = BTreeSet::new();
            let mut total = IsoMoney::from_decimal(Decimal::ZERO, amount.currency());
            for (id, value) in supplied {
                if !ids.contains(id) || !supplied_ids.insert(*id) {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-e40ccbe8d51d",
                    ));
                }
                validate_amount(value.abs())?;
                if !value.is_zero() && value.is_negative() != amount.is_negative() {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-3c13c847f551",
                    ));
                }
                total = add_money(total, *value).map_err(Status::invalid_argument)?;
            }
            if !total.eq(&amount).map_err(Status::invalid_argument)? {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-d45ade90cd5d",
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
                            crate::i18n::status(tonic::Code::InvalidArgument, "server-2cb7f33063c3")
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
