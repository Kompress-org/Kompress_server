use std::collections::{BTreeMap, BTreeSet};

use rust_decimal::Decimal;
use tonic::Status;

use crate::column_types::money::{IsoMoney, add_money, subtract_money};

use super::allocation::{
    CostBalance, CostSlice, add, distribute, positive, subtract, validate_amount,
};
use super::model::*;

pub(super) const CALCULATION_POLICY_VERSION: u32 = 2;

struct Returnable {
    receipt: EventId,
    finality: CostFinality,
    balance: CostBalance,
}

struct Replay<'a> {
    pool: &'a Pool,
    failure_reason: &'a mut ReplayFailureReason,
    layers: Vec<Layer>,
    outgoing: BTreeMap<EventId, MovementCost>,
    returnable: BTreeMap<EventId, Vec<Returnable>>,
    physical: BTreeMap<Location, Decimal>,
    dispatches: BTreeMap<EventId, Location>,
    adjustments: Vec<AdjustmentResult>,
    write_downs: BTreeSet<EventId>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ReplayFailureReason {
    InvalidValuation,
    InsufficientStock,
    ExcessReturn,
}

#[derive(Debug)]
pub(super) struct ReplayFailure {
    pub status: Status,
    pub event: Option<EventId>,
    pub reason: ReplayFailureReason,
}

impl From<Status> for ReplayFailure {
    fn from(status: Status) -> Self {
        Self {
            status,
            event: None,
            reason: ReplayFailureReason::InvalidValuation,
        }
    }
}

pub(super) fn replay_attributed(
    pool: &Pool,
    events: &[Event],
    cost_revisions: &[ReceiptCostRevision],
) -> Result<ReplayResult, ReplayFailure> {
    let mut event = None;
    let mut reason = ReplayFailureReason::InvalidValuation;
    replay_inner(pool, events, cost_revisions, &mut event, &mut reason).map_err(|status| {
        ReplayFailure {
            status,
            event,
            reason,
        }
    })
}

pub(super) fn replay(
    pool: &Pool,
    events: &[Event],
    cost_revisions: &[ReceiptCostRevision],
) -> Result<ReplayResult, Status> {
    replay_attributed(pool, events, cost_revisions).map_err(|error| error.status)
}

fn replay_inner(
    pool: &Pool,
    events: &[Event],
    cost_revisions: &[ReceiptCostRevision],
    current_event: &mut Option<EventId>,
    failure_reason: &mut ReplayFailureReason,
) -> Result<ReplayResult, Status> {
    if pool.profile_id <= 0 || pool.item.table_id <= 0 || pool.item.row_id <= 0 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-668979fd1daf",
        ));
    }
    if pool.unit.is_empty() || pool.unit != pool.unit.trim() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-62e43cf665bc",
        ));
    }
    let mut ids = BTreeSet::new();
    let mut receipts = BTreeMap::new();
    for event in events {
        *current_event = Some(event.id);
        if event.id.0 <= 0 || event.order.event != event.id || !ids.insert(event.id) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-d208228248b9",
            ));
        }
        if !pool.cutover.same_precision(event.order.time) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-1022c2347bbc",
            ));
        }
        if event.order.time < pool.cutover {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-d7e376fb9889",
            ));
        }
        match &event.movement {
            Movement::Receipt { portions, .. } => {
                validate_portions(pool, portions)?;
                receipts.insert(event.id, (portions.as_slice(), false));
            }
            Movement::Opening {
                portions,
                acquisition_order,
                ..
            } => {
                validate_portions(pool, portions)?;
                if event.order.time != pool.cutover
                    || !pool.cutover.same_precision(acquisition_order.time)
                    || *acquisition_order > event.order
                {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-f2662e7fcc7a",
                    ));
                }
                receipts.insert(event.id, (portions.as_slice(), true));
            }
            _ => {}
        }
    }
    let mut accepted_cost_revisions = BTreeMap::new();
    let mut revision_ids = BTreeSet::new();
    for revision in cost_revisions {
        *current_event = Some(revision.receipt);
        if revision.id <= 0
            || !revision_ids.insert(revision.id)
            || revision.reason.trim().is_empty()
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-2782ed53a118",
            ));
        }
        let (portions, opening) = receipts.get_mut(&revision.receipt).ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-69af99ff24dd")
        })?;
        let required_mode = if *opening {
            CorrectionMode::CorrectOpening
        } else {
            CorrectionMode::RestateHistory
        };
        if revision.mode != required_mode {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-82f2fa7d1edc",
            ));
        }
        if accepted_cost_revisions.get(&revision.receipt).copied() != revision.previous_revision {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-af86af87de50",
            ));
        }
        if validate_portions(pool, &revision.portions)? != quantity_total(portions)? {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-f2a0373c15f5",
            ));
        }
        *portions = &revision.portions;
        accepted_cost_revisions.insert(revision.receipt, revision.id);
    }

    let mut ordered = events.iter().collect::<Vec<_>>();
    ordered.sort_by_key(|event| event.order);
    let mut state = Replay {
        pool,
        failure_reason,
        layers: Vec::new(),
        outgoing: BTreeMap::new(),
        returnable: BTreeMap::new(),
        physical: BTreeMap::new(),
        dispatches: BTreeMap::new(),
        adjustments: Vec::new(),
        write_downs: BTreeSet::new(),
    };
    let mut supplier_returned = BTreeMap::<EventId, Decimal>::new();
    let mut quantity_effects = BTreeMap::new();
    let mut value_effects = BTreeMap::new();
    let mut acquisition = zero(pool);
    let mut carrying = zero(pool);
    for event in ordered {
        *current_event = Some(event.id);
        let physical_before = state.physical.clone();
        match &event.movement {
            Movement::ValueAdjustment { adjustment, reason } => {
                if reason.trim().is_empty() {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-40363c92ef14",
                    ));
                }
                state.adjust_value(event, adjustment)?;
            }
            Movement::Receipt { location, .. } | Movement::Opening { location, .. } => {
                validate_physical_location(*location)?;
                let portions = receipts
                    .get(&event.id)
                    .ok_or_else(|| {
                        crate::i18n::status(tonic::Code::Internal, "server-fafcc9a5c608")
                    })?
                    .0;
                let order = match &event.movement {
                    Movement::Opening {
                        acquisition_order, ..
                    } => *acquisition_order,
                    _ => event.order,
                };
                state.receive(event, *location, portions, order)?;
            }
            Movement::Issue {
                location,
                quantity,
                kind,
            } => {
                if !matches!(kind, OutgoingKind::Delivery | OutgoingKind::Scrap) {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-4581498f92a9",
                    ));
                }
                state.issue(event, *location, *quantity, *kind, None)?;
            }
            Movement::CustomerReturn {
                location,
                quantity,
                issue,
            } => {
                state.customer_return(event, *location, *quantity, *issue)?;
            }
            Movement::SupplierReturn {
                location,
                quantity,
                receipt,
                policy,
            } => {
                if !receipts.contains_key(receipt)
                    || !events
                        .iter()
                        .any(|original| original.id == *receipt && original.order < event.order)
                {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-c66293412c54",
                    ));
                }
                positive(*quantity)?;
                let returned = add(
                    supplier_returned.get(receipt).copied().unwrap_or_default(),
                    *quantity,
                )?;
                if returned > quantity_total(receipts[receipt].0)? {
                    return Err(crate::i18n::status(
                        tonic::Code::FailedPrecondition,
                        "server-c43beaea1c91",
                    ));
                }
                supplier_returned.insert(*receipt, returned);
                let origin = match policy {
                    SupplierReturnPolicy::OriginalReceiptAvailableCost => Some(*receipt),
                    SupplierReturnPolicy::PoolFifo => None,
                };
                state.issue(
                    event,
                    *location,
                    *quantity,
                    OutgoingKind::SupplierReturn,
                    origin,
                )?;
            }
            Movement::Transfer { from, to, quantity } => {
                validate_physical_location(*from)?;
                validate_physical_location(*to)?;
                state.transfer(event, *from, *to, *quantity)?;
            }
            Movement::Dispatch { from, to, quantity } => {
                validate_physical_location(*from)?;
                validate_physical_location(*to)?;
                if from == to {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-07fd4bc5a307",
                    ));
                }
                state.transfer(event, *from, Location::InTransit(event.id), *quantity)?;
                state.dispatches.insert(event.id, *to);
            }
            Movement::Arrival { dispatch, quantity } => {
                let destination = state.dispatches.get(dispatch).copied().ok_or_else(|| {
                    crate::i18n::status(tonic::Code::InvalidArgument, "server-a74a1599bf76")
                })?;
                state.transfer(
                    event,
                    Location::InTransit(*dispatch),
                    destination,
                    *quantity,
                )?;
            }
            Movement::StockCount {
                location,
                counted,
                surplus,
            } => {
                validate_physical_location(*location)?;
                if *counted < Decimal::ZERO {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-dddf99f6a55d",
                    ));
                }
                let before = state.physical.get(location).copied().unwrap_or_default();
                if *counted < before {
                    if surplus.is_some() {
                        return Err(crate::i18n::status(
                            tonic::Code::InvalidArgument,
                            "server-5aaa012f2766",
                        ));
                    }
                    state.issue(
                        event,
                        *location,
                        subtract(before, *counted)?,
                        OutgoingKind::CountShortage,
                        None,
                    )?;
                } else if *counted > before {
                    let cost = surplus.as_ref().ok_or_else(|| {
                        crate::i18n::status(tonic::Code::FailedPrecondition, "server-a2841f9228ed")
                    })?;
                    if cost.quantity != subtract(*counted, before)? {
                        return Err(crate::i18n::status(
                            tonic::Code::FailedPrecondition,
                            "server-ceb7c5c2f054",
                        ));
                    }
                    validate_portions(pool, std::slice::from_ref(cost))?;
                    state.receive(event, *location, std::slice::from_ref(cost), event.order)?;
                } else if surplus.is_some() {
                    return Err(crate::i18n::status(
                        tonic::Code::FailedPrecondition,
                        "server-261c2b7da58f",
                    ));
                }
            }
        }
        state.validate_conservation()?;
        let mut effects = BTreeMap::new();
        for location in physical_before
            .keys()
            .chain(state.physical.keys())
            .copied()
            .collect::<BTreeSet<_>>()
        {
            let delta = subtract(
                state.physical.get(&location).copied().unwrap_or_default(),
                physical_before.get(&location).copied().unwrap_or_default(),
            )?;
            if !delta.is_zero() {
                effects.insert(location, delta);
            }
        }
        quantity_effects.insert(event.id, effects);
        let mut acquisition_after = zero(pool);
        let mut carrying_after = zero(pool);
        let adjusted = state
            .adjustments
            .iter()
            .find(|adjustment| adjustment.event == event.id);
        let mut provisional = state
            .outgoing
            .get(&event.id)
            .is_some_and(|cost| cost.provisional);
        for layer in &state.layers {
            acquisition_after = add_money(acquisition_after, layer.balance.acquisition())
                .map_err(Status::out_of_range)?;
            carrying_after = add_money(carrying_after, layer.balance.carrying())
                .map_err(Status::out_of_range)?;
            if layer.id.incoming == event.id
                || adjusted.is_some_and(|adjustment| {
                    adjustment
                        .layers
                        .iter()
                        .any(|changed| changed.layer == layer.id)
                })
            {
                provisional |= layer.finality.is_provisional();
            }
        }
        value_effects.insert(
            event.id,
            ValueEffect {
                acquisition: subtract_money(acquisition_after, acquisition)
                    .map_err(Status::out_of_range)?,
                carrying: subtract_money(carrying_after, carrying).map_err(Status::out_of_range)?,
                provisional,
            },
        );
        acquisition = acquisition_after;
        carrying = carrying_after;
    }
    *current_event = None;
    let mut provisional = false;
    for layer in &state.layers {
        provisional |= layer.balance.available() > Decimal::ZERO && layer.finality.is_provisional();
    }
    Ok(ReplayResult {
        pool: pool.clone(),
        layers: state.layers,
        outgoing: state.outgoing,
        physical: state.physical,
        quantity_effects,
        value_effects,
        acquisition,
        carrying,
        provisional,
        accepted_cost_revisions,
        adjustments: state.adjustments,
    })
}

impl Replay<'_> {
    fn receive(
        &mut self,
        event: &Event,
        location: Location,
        portions: &[CostPortion],
        order: EffectiveOrder,
    ) -> Result<(), Status> {
        self.increase(location, quantity_total(portions)?)?;
        for (index, portion) in portions.iter().enumerate() {
            self.layers.push(Layer {
                id: layer_id(event.id, index)?,
                receipt: event.id,
                order,
                available_from: event.order,
                finality: portion.finality.clone(),
                balance: CostBalance::new(portion.quantity, portion.total, portion.total)?,
            });
        }
        Ok(())
    }

    fn issue(
        &mut self,
        event: &Event,
        location: Location,
        quantity: Decimal,
        kind: OutgoingKind,
        receipt: Option<EventId>,
    ) -> Result<(), Status> {
        validate_physical_location(location)?;
        positive(quantity)?;
        self.decrease(event, location, quantity)?;
        self.layers.sort_by_key(|layer| (layer.order, layer.id));
        let mut remaining = quantity;
        let mut allocations = Vec::new();
        let mut acquisition = zero(self.pool);
        let mut carrying = zero(self.pool);
        let mut provisional = false;
        for layer in &mut self.layers {
            if remaining.is_zero() {
                break;
            }
            if layer.balance.available().is_zero()
                || layer.available_from > event.order
                || receipt.is_some_and(|receipt| layer.receipt != receipt)
            {
                continue;
            }
            let taken = remaining.min(layer.balance.available());
            let cost = layer.balance.take_with_evidence(taken)?;
            let acquisition_cost = cost.acquisition;
            let carrying_cost = cost.carrying;
            remaining = subtract(remaining, taken)?;
            acquisition = add_money(acquisition, acquisition_cost).map_err(Status::out_of_range)?;
            carrying = add_money(carrying, carrying_cost).map_err(Status::out_of_range)?;
            provisional |= layer.finality.is_provisional();
            allocations.push(Allocation {
                layer: layer.id,
                receipt: layer.receipt,
                finality: layer.finality.clone(),
                quantity: taken,
                acquisition: acquisition_cost,
                carrying: carrying_cost,
                adjustments: cost.adjustments,
            });
        }
        if !remaining.is_zero() {
            *self.failure_reason = ReplayFailureReason::InsufficientStock;
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-11842a01df69",
                &[
                    ("v0", format!("{}", self.pool.item.table_id)),
                    ("v1", format!("{}", self.pool.item.row_id)),
                    ("v2", format!("{}", event.order.time)),
                    ("v3", format!("{}", remaining)),
                    ("v4", format!("{}", self.pool.unit)),
                ],
            ));
        }
        if kind == OutgoingKind::Delivery {
            let returnable = allocations
                .iter()
                .map(|allocation| {
                    Ok(Returnable {
                        receipt: allocation.receipt,
                        finality: allocation.finality.clone(),
                        balance: CostBalance::from_slice(
                            allocation.quantity,
                            &CostSlice {
                                acquisition: allocation.acquisition,
                                carrying: allocation.carrying,
                                adjustments: allocation.adjustments.clone(),
                            },
                        )?,
                    })
                })
                .collect::<Result<Vec<_>, Status>>()?;
            self.returnable.insert(event.id, returnable);
        }
        self.outgoing.insert(
            event.id,
            MovementCost {
                event: event.id,
                kind,
                allocations,
                acquisition,
                carrying,
                provisional,
            },
        );
        Ok(())
    }

    fn customer_return(
        &mut self,
        event: &Event,
        location: Location,
        quantity: Decimal,
        issue: EventId,
    ) -> Result<(), Status> {
        validate_physical_location(location)?;
        positive(quantity)?;
        let allocations = self.returnable.get_mut(&issue).ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-8e870827e371")
        })?;
        let mut remaining = quantity;
        let mut restored = Vec::new();
        for allocation in allocations {
            if remaining.is_zero() {
                break;
            }
            if allocation.balance.available().is_zero() {
                continue;
            }
            let taken = remaining.min(allocation.balance.available());
            let cost = allocation.balance.take_with_evidence(taken)?;
            restored.push(Layer {
                id: layer_id(event.id, restored.len())?,
                receipt: allocation.receipt,
                order: event.order,
                available_from: event.order,
                finality: allocation.finality.clone(),
                balance: CostBalance::from_slice(taken, &cost)?,
            });
            remaining = subtract(remaining, taken)?;
        }
        if !remaining.is_zero() {
            *self.failure_reason = ReplayFailureReason::ExcessReturn;
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-794b08323520",
                &[
                    ("v0", format!("{}", issue.0)),
                    ("v1", format!("{}", remaining)),
                    ("v2", format!("{}", self.pool.unit)),
                ],
            ));
        }
        self.increase(location, quantity)?;
        self.layers.extend(restored);
        Ok(())
    }

    fn adjust_value(&mut self, event: &Event, adjustment: &ValueAdjustment) -> Result<(), Status> {
        let (amount, target, basis, reversal) = match adjustment {
            ValueAdjustment::Change {
                target,
                delta,
                basis,
            } => (*delta, *target, *basis, None),
            ValueAdjustment::WriteDown { target, amount } => {
                validate_amount(*amount)?;
                (
                    amount.negated(),
                    *target,
                    AllocationBasis::CarryingValue,
                    None,
                )
            }
            ValueAdjustment::ReverseWriteDown { original, amount } => {
                validate_amount(*amount)?;
                if !self.write_downs.contains(original) {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-5ba964500b90",
                    ));
                }
                (
                    *amount,
                    ValueTarget::Pool,
                    AllocationBasis::CarryingValue,
                    Some(*original),
                )
            }
        };
        validate_amount(amount.abs())?;
        if amount.is_zero() || amount.currency() != self.pool.currency {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-c6bb36c9954c",
            ));
        }
        self.layers.sort_by_key(|layer| (layer.order, layer.id));
        let mut selected = Vec::new();
        let mut weights = Vec::new();
        for (index, layer) in self.layers.iter().enumerate() {
            if layer.balance.available().is_zero()
                || matches!(target, ValueTarget::Receipt(receipt) if layer.receipt != receipt)
            {
                continue;
            }
            let weight = if let Some(original) = reversal {
                *layer.balance.remaining_reduction(original).amount()
            } else {
                match basis {
                    AllocationBasis::Quantity => layer.balance.available(),
                    AllocationBasis::CarryingValue => *layer.balance.carrying().amount(),
                }
            };
            if weight > Decimal::ZERO {
                selected.push(index);
                weights.push(weight);
            }
        }
        if reversal.is_some() {
            let reversible = weights.iter().try_fold(
                IsoMoney::from_decimal(Decimal::ZERO, amount.currency()),
                |sum, value| {
                    sum.add(IsoMoney::from_decimal(*value, amount.currency()))
                        .map_err(Status::out_of_range)
                },
            )?;
            if amount.gt(&reversible).map_err(Status::out_of_range)? {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-871d1561522a",
                ));
            }
        }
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
        let allocated = distribute(amount.abs(), &weights)?;
        let mut layers = Vec::new();
        for (index, magnitude) in selected.into_iter().zip(allocated) {
            if magnitude.is_zero() {
                continue;
            }
            let layer = &mut self.layers[index];
            let delta = if amount.is_negative() {
                magnitude.negated()
            } else {
                magnitude
            };
            if let Some(original) = reversal {
                layer.balance.reverse_reduction(original, delta)?;
            } else {
                layer.balance.adjust(event.id, delta)?;
            }
            layers.push(LayerAdjustment {
                layer: layer.id,
                delta,
            });
        }
        if matches!(adjustment, ValueAdjustment::WriteDown { .. }) {
            self.write_downs.insert(event.id);
        }
        self.adjustments.push(AdjustmentResult {
            event: event.id,
            reverses: reversal,
            layers,
        });
        Ok(())
    }

    fn transfer(
        &mut self,
        event: &Event,
        from: Location,
        to: Location,
        quantity: Decimal,
    ) -> Result<(), Status> {
        positive(quantity)?;
        if from == to {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-a7d05f13afea",
            ));
        }
        self.decrease(event, from, quantity)?;
        self.increase(to, quantity)
    }

    fn increase(&mut self, location: Location, quantity: Decimal) -> Result<(), Status> {
        let current = self.physical.entry(location).or_default();
        *current = add(*current, quantity)?;
        Ok(())
    }

    fn decrease(
        &mut self,
        event: &Event,
        location: Location,
        quantity: Decimal,
    ) -> Result<(), Status> {
        let current = self.physical.entry(location).or_default();
        if *current < quantity {
            *self.failure_reason = ReplayFailureReason::InsufficientStock;
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-183490bf9e34",
                &[
                    ("v0", format!("{}", self.pool.item.table_id)),
                    ("v1", format!("{}", self.pool.item.row_id)),
                    ("v2", format!("{}", event.order.time)),
                    ("v3", format!("{:?}", location)),
                    ("v4", format!("{}", subtract(quantity, *current)?)),
                    ("v5", format!("{}", self.pool.unit)),
                    ("v6", format!("{}", event.id.0)),
                ],
            ));
        }
        *current = subtract(*current, quantity)?;
        Ok(())
    }

    fn validate_conservation(&self) -> Result<(), Status> {
        let physical = self
            .physical
            .values()
            .try_fold(Decimal::ZERO, |sum, quantity| add(sum, *quantity))?;
        let financial = self.layers.iter().try_fold(Decimal::ZERO, |sum, layer| {
            add(sum, layer.balance.available())
        })?;
        if physical != financial {
            return Err(crate::i18n::status(
                tonic::Code::Internal,
                "server-78a96bad789c",
            ));
        }
        Ok(())
    }
}

fn zero(pool: &Pool) -> IsoMoney {
    IsoMoney::from_decimal(Decimal::ZERO, pool.currency)
}

fn layer_id(incoming: EventId, index: usize) -> Result<LayerId, Status> {
    Ok(LayerId {
        incoming,
        portion: u32::try_from(index)
            .map_err(|_| crate::i18n::status(tonic::Code::OutOfRange, "server-de37581c9685"))?,
    })
}

fn validate_physical_location(location: Location) -> Result<(), Status> {
    match location {
        Location::Unlocated => Ok(()),
        Location::Site(record) if record.table_id > 0 && record.row_id > 0 => Ok(()),
        _ => Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-2c1163a2dc4a",
        )),
    }
}

fn quantity_total(portions: &[CostPortion]) -> Result<Decimal, Status> {
    portions
        .iter()
        .try_fold(Decimal::ZERO, |sum, portion| add(sum, portion.quantity))
}

fn validate_portions(pool: &Pool, portions: &[CostPortion]) -> Result<Decimal, Status> {
    if portions.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-8869fbb58126",
        ));
    }
    for portion in portions {
        positive(portion.quantity)?;
        validate_amount(portion.total)?;
        if portion.total.currency() != pool.currency {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-15403abf8415",
            ));
        }
        if let CostFinality::Provisional { reason, .. } = &portion.finality {
            if reason.trim().is_empty() {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-ba23c526fa30",
                ));
            }
        }
    }
    quantity_total(portions)
}
