use std::collections::BTreeSet;

use rust_decimal::Decimal;
use tonic::Status;

use crate::column_types::money::{IsoMoney, subtract_money};

use super::allocation::subtract;
use super::model::*;

#[derive(Clone, Debug)]
pub(super) struct CostSummary {
    pub acquisition: IsoMoney,
    pub carrying: IsoMoney,
    pub provisional: bool,
}

#[derive(Clone, Debug)]
pub(super) struct MovementImpact {
    pub event: EventId,
    pub before: Option<CostSummary>,
    pub after: Option<CostSummary>,
    pub acquisition_delta: IsoMoney,
    pub carrying_delta: IsoMoney,
    pub allocation_changed: bool,
}

#[derive(Clone, Debug)]
pub(super) struct PhysicalImpact {
    pub location: Location,
    pub before: Decimal,
    pub after: Decimal,
    pub delta: Decimal,
}

#[derive(Clone, Debug)]
pub(super) struct CorrectionImpact {
    pub movements: Vec<MovementImpact>,
    pub physical: Vec<PhysicalImpact>,
    pub remaining_before: CostSummary,
    pub remaining_after: CostSummary,
    pub remaining_acquisition_delta: IsoMoney,
    pub remaining_carrying_delta: IsoMoney,
}

pub(super) fn compare(
    before: &ReplayResult,
    after: &ReplayResult,
) -> Result<CorrectionImpact, Status> {
    if before.pool != after.pool {
        return Err(Status::invalid_argument(
            "Correction results must belong to the same profile/item pool and policy setup",
        ));
    }
    let zero = IsoMoney::from_decimal(Decimal::ZERO, before.pool.currency);
    let ids = before
        .outgoing
        .keys()
        .chain(after.outgoing.keys())
        .copied()
        .collect::<BTreeSet<_>>();
    let mut movements = Vec::new();
    for event in ids {
        let old = before.outgoing.get(&event);
        let new = after.outgoing.get(&event);
        let allocation_changed = match (old, new) {
            (Some(old), Some(new)) => !same_allocations(&old.allocations, &new.allocations),
            _ => true,
        };
        let acquisition_delta = subtract_money(
            new.map_or(zero, |cost| cost.acquisition),
            old.map_or(zero, |cost| cost.acquisition),
        )
        .map_err(Status::out_of_range)?;
        let carrying_delta = subtract_money(
            new.map_or(zero, |cost| cost.carrying),
            old.map_or(zero, |cost| cost.carrying),
        )
        .map_err(Status::out_of_range)?;
        if allocation_changed
            || !acquisition_delta.is_zero()
            || !carrying_delta.is_zero()
            || old.map(|cost| cost.provisional) != new.map(|cost| cost.provisional)
        {
            let summary = |cost: &MovementCost| CostSummary {
                acquisition: cost.acquisition,
                carrying: cost.carrying,
                provisional: cost.provisional,
            };
            movements.push(MovementImpact {
                event,
                before: old.map(summary),
                after: new.map(summary),
                acquisition_delta,
                carrying_delta,
                allocation_changed,
            });
        }
    }
    let locations = before
        .physical
        .keys()
        .chain(after.physical.keys())
        .copied()
        .collect::<BTreeSet<_>>();
    let mut physical = Vec::new();
    for location in locations {
        let old = before.physical.get(&location).copied().unwrap_or_default();
        let new = after.physical.get(&location).copied().unwrap_or_default();
        if old != new {
            physical.push(PhysicalImpact {
                location,
                before: old,
                after: new,
                delta: subtract(new, old)?,
            });
        }
    }
    Ok(CorrectionImpact {
        movements,
        physical,
        remaining_before: CostSummary {
            acquisition: before.acquisition,
            carrying: before.carrying,
            provisional: before.provisional,
        },
        remaining_after: CostSummary {
            acquisition: after.acquisition,
            carrying: after.carrying,
            provisional: after.provisional,
        },
        remaining_acquisition_delta: subtract_money(after.acquisition, before.acquisition)
            .map_err(Status::out_of_range)?,
        remaining_carrying_delta: subtract_money(after.carrying, before.carrying)
            .map_err(Status::out_of_range)?,
    })
}

fn same_allocations(left: &[Allocation], right: &[Allocation]) -> bool {
    left.len() == right.len()
        && left.iter().zip(right).all(|(left, right)| {
            left.layer == right.layer
                && left.receipt == right.receipt
                && left.finality == right.finality
                && left.quantity == right.quantity
                && left.acquisition.amount() == right.acquisition.amount()
                && left.carrying.amount() == right.carrying.amount()
                && left.adjustments.len() == right.adjustments.len()
                && left.adjustments.iter().all(|(event, amount)| {
                    right
                        .adjustments
                        .get(event)
                        .is_some_and(|other| amount.amount() == other.amount())
                })
        })
}
