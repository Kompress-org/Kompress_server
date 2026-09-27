use std::collections::BTreeMap;

use common::proto::komp_ac::table_definition::MoneyRounding;
use rust_decimal::Decimal;
use tonic::Status;

use super::model::EventId;
use crate::column_types::money::{IsoMoney, MoneyCalculation, add_money, subtract_money};
use crate::column_types::money_calculation::ExactDecimalArithmetic;

#[derive(Clone, Debug)]
pub(super) struct ValueBalance {
    original_quantity: Decimal,
    original: IsoMoney,
    remaining: IsoMoney,
}

impl ValueBalance {
    pub fn new(quantity: Decimal, total: IsoMoney) -> Result<Self, Status> {
        positive(quantity)?;
        validate_amount(total)?;
        Ok(Self {
            original_quantity: quantity,
            original: total,
            remaining: total,
        })
    }

    pub fn remaining(&self) -> IsoMoney {
        self.remaining
    }

    fn portion(&self, quantity: Decimal, available: Decimal) -> Result<IsoMoney, Status> {
        Ok(if quantity == available {
            self.remaining
        } else {
            let proportional = MoneyCalculation::from(self.original)
                .mul(quantity)
                .and_then(|value| value.div(self.original_quantity))
                .and_then(|value| value.finish(MoneyRounding::HalfUp))
                .map_err(Status::out_of_range)?;
            IsoMoney::from_decimal(
                (*proportional.amount()).min(*self.remaining.amount()),
                self.original.currency(),
            )
        })
    }

    fn debit(&mut self, allocated: IsoMoney) -> Result<(), Status> {
        if *allocated.amount() < Decimal::ZERO || allocated.amount() > self.remaining.amount() {
            return Err(Status::internal(
                "Cost component allocation exceeds its remaining amount",
            ));
        }
        self.remaining = subtract_money(self.remaining, allocated).map_err(Status::out_of_range)?;
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Direction {
    Increase,
    Decrease,
}

#[derive(Clone, Debug)]
struct Component {
    direction: Direction,
    value: ValueBalance,
}

impl Component {
    fn signed(&self, magnitude: IsoMoney) -> IsoMoney {
        match self.direction {
            Direction::Increase => magnitude,
            Direction::Decrease => magnitude.negated(),
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct CostSlice {
    pub acquisition: IsoMoney,
    pub carrying: IsoMoney,
    pub adjustments: BTreeMap<EventId, IsoMoney>,
}

#[derive(Clone, Debug)]
pub(super) struct CostBalance {
    available: Decimal,
    acquisition: ValueBalance,
    carrying: ValueBalance,
    adjustments: BTreeMap<EventId, Component>,
}

impl CostBalance {
    pub fn new(
        quantity: Decimal,
        acquisition: IsoMoney,
        carrying: IsoMoney,
    ) -> Result<Self, Status> {
        if acquisition.currency() != carrying.currency() {
            return Err(Status::invalid_argument(
                "Acquisition and carrying currencies must match",
            ));
        }
        if acquisition.amount() != carrying.amount() {
            return Err(Status::invalid_argument(
                "Different carrying value requires explicit adjustment evidence",
            ));
        }
        Ok(Self {
            available: quantity,
            acquisition: ValueBalance::new(quantity, acquisition)?,
            carrying: ValueBalance::new(quantity, carrying)?,
            adjustments: BTreeMap::new(),
        })
    }

    pub fn from_slice(quantity: Decimal, cost: &CostSlice) -> Result<Self, Status> {
        let mut result = Self::new(quantity, cost.acquisition, cost.acquisition)?;
        for (event, amount) in cost
            .adjustments
            .iter()
            .filter(|(_, amount)| *amount.amount() >= Decimal::ZERO)
            .chain(
                cost.adjustments
                    .iter()
                    .filter(|(_, amount)| *amount.amount() < Decimal::ZERO),
            )
        {
            result.adjust(*event, *amount)?;
        }
        if result.carrying().currency() != cost.carrying.currency()
            || result.carrying().amount() != cost.carrying.amount()
        {
            return Err(Status::invalid_argument(
                "Restored cost components do not reconcile to carrying value",
            ));
        }
        Ok(result)
    }

    pub fn available(&self) -> Decimal {
        self.available
    }
    pub fn acquisition(&self) -> IsoMoney {
        self.acquisition.remaining()
    }
    pub fn carrying(&self) -> IsoMoney {
        self.carrying.remaining()
    }

    pub fn remaining_adjustments(&self) -> BTreeMap<EventId, IsoMoney> {
        self.adjustments
            .iter()
            .map(|(event, component)| (*event, component.signed(component.value.remaining())))
            .collect()
    }

    pub fn take(&mut self, quantity: Decimal) -> Result<(IsoMoney, IsoMoney), Status> {
        let allocated = self.take_with_evidence(quantity)?;
        Ok((allocated.acquisition, allocated.carrying))
    }

    pub fn take_with_evidence(&mut self, quantity: Decimal) -> Result<CostSlice, Status> {
        positive(quantity)?;
        if quantity > self.available {
            return Err(Status::failed_precondition(
                "Allocation exceeds remaining layer quantity",
            ));
        }
        let mut next = self.clone();
        let carrying = next.carrying.portion(quantity, next.available)?;
        let ideal_acquisition = next.acquisition.portion(quantity, next.available)?;
        let mut increases = Decimal::ZERO;
        let mut decreases = Decimal::ZERO;
        let mut adjustments = BTreeMap::new();
        let mut adjustment_total = Decimal::ZERO;
        for (id, component) in &next.adjustments {
            let magnitude = *component.value.remaining().amount();
            match component.direction {
                Direction::Increase => increases = add(increases, magnitude)?,
                Direction::Decrease => decreases = add(decreases, magnitude)?,
            }
            let allocated = component.signed(component.value.portion(quantity, next.available)?);
            adjustment_total = add(adjustment_total, *allocated.amount())?;
            adjustments.insert(*id, allocated);
        }
        let minimum = subtract(*carrying.amount(), increases)?.max(Decimal::ZERO);
        let maximum = add(*carrying.amount(), decreases)?.min(*next.acquisition().amount());
        if minimum > maximum {
            return Err(Status::internal(
                "Carrying allocation cannot reconcile its cost components",
            ));
        }
        let acquisition = IsoMoney::from_decimal(
            (*ideal_acquisition.amount()).clamp(minimum, maximum),
            carrying.currency(),
        );
        let required = subtract(*carrying.amount(), *acquisition.amount())?;
        let mut delta = subtract(required, adjustment_total)?;
        for (id, allocated) in &mut adjustments {
            let component = &next.adjustments[id];
            let remaining = *component.value.remaining().amount();
            let (minimum, maximum) = match component.direction {
                Direction::Increase => (Decimal::ZERO, remaining),
                Direction::Decrease => (-remaining, Decimal::ZERO),
            };
            let current = *allocated.amount();
            let change = if delta >= Decimal::ZERO {
                delta.min(subtract(maximum, current)?)
            } else {
                delta.max(subtract(minimum, current)?)
            };
            *allocated = IsoMoney::from_decimal(add(current, change)?, carrying.currency());
            delta = subtract(delta, change)?;
        }
        if !delta.is_zero() {
            return Err(Status::internal(
                "Cost adjustment rounding did not conserve value",
            ));
        }
        next.acquisition.debit(acquisition)?;
        next.carrying.debit(carrying)?;
        for (id, amount) in &adjustments {
            next.adjustments
                .get_mut(id)
                .ok_or_else(|| Status::internal("Cost component missing"))?
                .value
                .debit(amount.abs())?;
        }
        next.available = subtract(next.available, quantity)?;
        *self = next;
        Ok(CostSlice {
            acquisition,
            carrying,
            adjustments,
        })
    }

    pub fn adjust(&mut self, event: EventId, amount: IsoMoney) -> Result<(), Status> {
        if event.0 <= 0 || self.adjustments.contains_key(&event) {
            return Err(Status::invalid_argument(
                "Carrying adjustment requires a unique positive event identity",
            ));
        }
        validate_amount(amount.abs())?;
        let total = add_money(self.carrying(), amount).map_err(Status::invalid_argument)?;
        let carrying = ValueBalance::new(self.available, total)?;
        let component = Component {
            direction: if *amount.amount() < Decimal::ZERO {
                Direction::Decrease
            } else {
                Direction::Increase
            },
            value: ValueBalance::new(self.available, amount.abs())?,
        };
        self.carrying = carrying;
        self.adjustments.insert(event, component);
        Ok(())
    }

    pub fn remaining_reduction(&self, event: EventId) -> IsoMoney {
        self.adjustments
            .get(&event)
            .filter(|component| component.direction == Direction::Decrease)
            .map(|component| component.value.remaining())
            .unwrap_or_else(|| IsoMoney::from_decimal(Decimal::ZERO, self.carrying().currency()))
    }

    pub fn reverse_reduction(&mut self, event: EventId, amount: IsoMoney) -> Result<(), Status> {
        validate_amount(amount)?;
        if amount.currency() != self.carrying().currency()
            || amount.amount() > self.remaining_reduction(event).amount()
        {
            return Err(Status::failed_precondition(
                "Reversal exceeds the unconsumed write-down",
            ));
        }
        let carrying = ValueBalance::new(
            self.available,
            add_money(self.carrying(), amount).map_err(Status::out_of_range)?,
        )?;
        let component = self.adjustments.get_mut(&event).ok_or_else(|| {
            Status::invalid_argument("Original write-down does not affect this layer")
        })?;
        let remaining =
            subtract_money(component.value.remaining(), amount).map_err(Status::out_of_range)?;
        component.value = ValueBalance::new(self.available, remaining)?;
        self.carrying = carrying;
        Ok(())
    }
}

pub(super) fn positive(quantity: Decimal) -> Result<(), Status> {
    if quantity <= Decimal::ZERO {
        return Err(Status::invalid_argument(
            "Inventory quantity must be greater than zero",
        ));
    }
    Ok(())
}

pub(super) fn validate_amount(amount: IsoMoney) -> Result<(), Status> {
    if *amount.amount() < Decimal::ZERO {
        return Err(Status::invalid_argument(
            "Inventory cost cannot be negative",
        ));
    }
    let rounded = MoneyCalculation::from(amount)
        .finish(MoneyRounding::HalfUp)
        .map_err(Status::out_of_range)?;
    if rounded.amount() != amount.amount() {
        return Err(Status::invalid_argument(
            "Inventory total exceeds currency precision",
        ));
    }
    Ok(())
}

pub(super) fn add(left: Decimal, right: Decimal) -> Result<Decimal, Status> {
    left.exact_add(right)
        .ok_or_else(|| Status::out_of_range("Inventory quantity overflow"))
}

pub(super) fn subtract(left: Decimal, right: Decimal) -> Result<Decimal, Status> {
    left.exact_sub(right)
        .ok_or_else(|| Status::out_of_range("Inventory quantity overflow"))
}

pub(super) fn distribute(total: IsoMoney, weights: &[Decimal]) -> Result<Vec<IsoMoney>, Status> {
    if weights.is_empty() {
        return Err(Status::invalid_argument(
            "Cost allocation requires at least one positive weight",
        ));
    }
    let sum = weights.iter().try_fold(Decimal::ZERO, |sum, weight| {
        positive(*weight)?;
        add(sum, *weight)
    })?;
    let mut balance = CostBalance::new(sum, total, total)?;
    weights
        .iter()
        .map(|weight| balance.take(*weight).map(|(amount, _)| amount))
        .collect()
}
