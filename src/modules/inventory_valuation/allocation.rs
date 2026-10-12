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
            let weights = vec![quantity, subtract(self.original_quantity, quantity)?];
            let scale = weights
                .iter()
                .map(|value| value.normalize().scale())
                .max()
                .unwrap_or(0);
            let weights = weights
                .into_iter()
                .map(|value| {
                    let mut value = value.normalize();
                    value.rescale(scale);
                    u32::try_from(value.mantissa()).map_err(|_| {
                        Status::out_of_range("Allocation weight exceeds rusty-money u32 range")
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            let first = self
                .original
                .allocate(weights)
                .map_err(Status::out_of_range)?[0];
            if first.lte(&self.remaining).map_err(Status::out_of_range)? {
                first
            } else {
                self.remaining
            }
        })
    }

    fn debit(&mut self, allocated: IsoMoney) -> Result<(), Status> {
        if allocated.is_negative()
            || allocated
                .gt(&self.remaining)
                .map_err(Status::out_of_range)?
        {
            return Err(crate::i18n::status(
                tonic::Code::Internal,
                "server-3cb742e0d4a1",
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
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-03bbe9bb3fe6",
            ));
        }
        if !acquisition.eq(&carrying).map_err(Status::out_of_range)? {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-2fedaa71a220",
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
            .filter(|(_, amount)| !amount.is_negative())
            .chain(
                cost.adjustments
                    .iter()
                    .filter(|(_, amount)| amount.is_negative()),
            )
        {
            result.adjust(*event, *amount)?;
        }
        if result.carrying().currency() != cost.carrying.currency()
            || !result
                .carrying()
                .eq(&cost.carrying)
                .map_err(Status::out_of_range)?
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-84ce2bba31dc",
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
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-a33a36ab9beb",
            ));
        }
        let mut next = self.clone();
        let carrying = next.carrying.portion(quantity, next.available)?;
        let ideal_acquisition = next.acquisition.portion(quantity, next.available)?;
        let zero = IsoMoney::from_decimal(Decimal::ZERO, carrying.currency());
        let mut increases = zero;
        let mut decreases = zero;
        let mut adjustments = BTreeMap::new();
        let mut adjustment_total = zero;
        for (id, component) in &next.adjustments {
            let magnitude = component.value.remaining();
            match component.direction {
                Direction::Increase => {
                    increases = increases.add(magnitude).map_err(Status::out_of_range)?
                }
                Direction::Decrease => {
                    decreases = decreases.add(magnitude).map_err(Status::out_of_range)?
                }
            }
            let allocated = component.signed(component.value.portion(quantity, next.available)?);
            adjustment_total = adjustment_total
                .add(allocated)
                .map_err(Status::out_of_range)?;
            adjustments.insert(*id, allocated);
        }
        let minimum = carrying.sub(increases).map_err(Status::out_of_range)?;
        let minimum = if minimum.is_negative() { zero } else { minimum };
        let maximum = carrying.add(decreases).map_err(Status::out_of_range)?;
        let maximum = if maximum
            .gt(&next.acquisition())
            .map_err(Status::out_of_range)?
        {
            next.acquisition()
        } else {
            maximum
        };
        if minimum.gt(&maximum).map_err(Status::out_of_range)? {
            return Err(crate::i18n::status(
                tonic::Code::Internal,
                "server-5a47d76b16da",
            ));
        }
        let acquisition = if ideal_acquisition
            .lt(&minimum)
            .map_err(Status::out_of_range)?
        {
            minimum
        } else if ideal_acquisition
            .gt(&maximum)
            .map_err(Status::out_of_range)?
        {
            maximum
        } else {
            ideal_acquisition
        };
        let required = carrying.sub(acquisition).map_err(Status::out_of_range)?;
        let mut delta = required
            .sub(adjustment_total)
            .map_err(Status::out_of_range)?;
        for (id, allocated) in &mut adjustments {
            let component = &next.adjustments[id];
            let remaining = component.value.remaining();
            let (minimum, maximum) = match component.direction {
                Direction::Increase => (zero, remaining),
                Direction::Decrease => (remaining.negated(), zero),
            };
            let change = if !delta.is_negative() {
                let capacity = maximum.sub(*allocated).map_err(Status::out_of_range)?;
                if delta.lte(&capacity).map_err(Status::out_of_range)? {
                    delta
                } else {
                    capacity
                }
            } else {
                let capacity = minimum.sub(*allocated).map_err(Status::out_of_range)?;
                if delta.gte(&capacity).map_err(Status::out_of_range)? {
                    delta
                } else {
                    capacity
                }
            };
            *allocated = allocated.add(change).map_err(Status::out_of_range)?;
            delta = delta.sub(change).map_err(Status::out_of_range)?;
        }
        if !delta.is_zero() {
            return Err(crate::i18n::status(
                tonic::Code::Internal,
                "server-dea0a26cdce7",
            ));
        }
        next.acquisition.debit(acquisition)?;
        next.carrying.debit(carrying)?;
        for (id, amount) in &adjustments {
            next.adjustments
                .get_mut(id)
                .ok_or_else(|| crate::i18n::status(tonic::Code::Internal, "server-6720cb2fff9e"))?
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
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-f69f1bac8808",
            ));
        }
        validate_amount(amount.abs())?;
        let total = add_money(self.carrying(), amount).map_err(Status::invalid_argument)?;
        let carrying = ValueBalance::new(self.available, total)?;
        let component = Component {
            direction: if amount.is_negative() {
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
            || amount
                .gt(&self.remaining_reduction(event))
                .map_err(Status::out_of_range)?
        {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-3dcb04748f79",
            ));
        }
        let carrying = ValueBalance::new(
            self.available,
            add_money(self.carrying(), amount).map_err(Status::out_of_range)?,
        )?;
        let component = self.adjustments.get_mut(&event).ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-78806fe4dec3")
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
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-0bcb77b03712",
        ));
    }
    Ok(())
}

pub(super) fn validate_amount(amount: IsoMoney) -> Result<(), Status> {
    if amount.is_negative() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-7805a83b31d0",
        ));
    }
    let rounded = MoneyCalculation::from(amount)
        .finish(MoneyRounding::HalfUp)
        .map_err(Status::out_of_range)?;
    if !rounded.eq(&amount).map_err(Status::out_of_range)? {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-af5e02e96f1e",
        ));
    }
    Ok(())
}

pub(super) fn add(left: Decimal, right: Decimal) -> Result<Decimal, Status> {
    left.exact_add(right)
        .ok_or_else(|| crate::i18n::status(tonic::Code::OutOfRange, "server-d85f70af97a5"))
}

pub(super) fn subtract(left: Decimal, right: Decimal) -> Result<Decimal, Status> {
    left.exact_sub(right)
        .ok_or_else(|| crate::i18n::status(tonic::Code::OutOfRange, "server-d85f70af97a5"))
}

pub(super) fn distribute(total: IsoMoney, weights: &[u32]) -> Result<Vec<IsoMoney>, Status> {
    total
        .allocate(weights.to_vec())
        .map_err(Status::out_of_range)
}

#[cfg(test)]
mod native_money_tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn native_inventory_distribution_preserves_indivisible_cents() {
        let total = IsoMoney::from_decimal(dec!(0.03), rusty_money::iso::EUR);
        assert_eq!(
            distribute(total, &[1, 1]).unwrap(),
            total.allocate(vec![1, 1]).unwrap()
        );
        let mut balance = ValueBalance::new(dec!(2), total).unwrap();
        let first = balance.portion(dec!(1), dec!(2)).unwrap();
        balance.debit(first).unwrap();
        let last = balance.portion(dec!(1), dec!(1)).unwrap();
        assert_eq!(first.add(last).unwrap(), total);
        assert_eq!(*first.amount(), dec!(0.02));
        assert_eq!(*last.amount(), dec!(0.01));
    }
}
