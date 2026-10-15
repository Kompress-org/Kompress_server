use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use tonic::Status;

use crate::column_types::money::{IsoMoney, subtract_money};

use super::model::*;
use super::snapshot_codec::money;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum EffectKind {
    Receipt,
    Opening,
    Delivery,
    CustomerReturn,
    SupplierReturn,
    Scrap,
    CountSurplus,
    CountShortage,
    ValueChange,
    WriteDown,
    WriteDownReversal,
}

impl EffectKind {
    pub const VALUES: &'static [&'static str] = &[
        "receipt",
        "opening",
        "delivery",
        "customer_return",
        "supplier_return",
        "scrap",
        "count_surplus",
        "count_shortage",
        "value_change",
        "write_down",
        "write_down_reversal",
    ];

    pub fn parse(value: &str) -> Result<Self, Status> {
        serde_json::from_value(serde_json::Value::String(value.into()))
            .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-cf4468a1de9d"))
    }

    pub fn storage(self) -> &'static str {
        match self {
            Self::Receipt => "receipt",
            Self::Opening => "opening",
            Self::Delivery => "delivery",
            Self::CustomerReturn => "customer_return",
            Self::SupplierReturn => "supplier_return",
            Self::Scrap => "scrap",
            Self::CountSurplus => "count_surplus",
            Self::CountShortage => "count_shortage",
            Self::ValueChange => "value_change",
            Self::WriteDown => "write_down",
            Self::WriteDownReversal => "write_down_reversal",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FinancialEffect {
    pub effective: EffectiveTime,
    #[serde(with = "money")]
    pub acquisition: IsoMoney,
    #[serde(with = "money")]
    pub carrying: IsoMoney,
    pub provisional: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct EffectChange {
    pub event: EventId,
    pub kind: EffectKind,
    pub before: Option<FinancialEffect>,
    pub after: Option<FinancialEffect>,
    #[serde(with = "money")]
    pub acquisition_delta: IsoMoney,
    #[serde(with = "money")]
    pub carrying_delta: IsoMoney,
}

pub(super) fn classify(event: &Event, replay: &ReplayResult) -> Result<Option<EffectKind>, Status> {
    Ok(Some(match &event.movement {
        Movement::Receipt { .. } => EffectKind::Receipt,
        Movement::Opening { .. } => EffectKind::Opening,
        Movement::Issue {
            kind: OutgoingKind::Delivery,
            ..
        } => EffectKind::Delivery,
        Movement::Issue {
            kind: OutgoingKind::Scrap,
            ..
        } => EffectKind::Scrap,
        Movement::Issue { .. } => {
            return Err(crate::i18n::status(
                tonic::Code::DataLoss,
                "server-6dde463bedb6",
            ));
        }
        Movement::CustomerReturn { .. } => EffectKind::CustomerReturn,
        Movement::SupplierReturn { .. } => EffectKind::SupplierReturn,
        Movement::StockCount { location, .. } => {
            let quantity = replay
                .quantity_effects
                .get(&event.id)
                .and_then(|effects| effects.get(location))
                .copied()
                .unwrap_or_default();
            if quantity.is_zero() {
                return Ok(None);
            }
            if quantity.is_sign_positive() {
                EffectKind::CountSurplus
            } else {
                EffectKind::CountShortage
            }
        }
        Movement::ValueAdjustment { adjustment, .. } => match adjustment {
            ValueAdjustment::Change { .. } => EffectKind::ValueChange,
            ValueAdjustment::WriteDown { .. } => EffectKind::WriteDown,
            ValueAdjustment::ReverseWriteDown { .. } => EffectKind::WriteDownReversal,
        },
        Movement::Transfer { .. } | Movement::Dispatch { .. } | Movement::Arrival { .. } => {
            return Ok(None);
        }
    }))
}

pub(super) fn effects(
    events: &[Event],
    replay: &ReplayResult,
) -> Result<BTreeMap<(EventId, EffectKind), FinancialEffect>, Status> {
    if events.len() != replay.value_effects.len() {
        return Err(crate::i18n::status(
            tonic::Code::DataLoss,
            "server-1681718b4dc1",
        ));
    }
    let mut result = BTreeMap::new();
    for event in events {
        let value = replay
            .value_effects
            .get(&event.id)
            .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-94807693c13f"))?;
        let Some(kind) = classify(event, replay)? else {
            if !value.acquisition.is_zero() || !value.carrying.is_zero() {
                return Err(crate::i18n::status(
                    tonic::Code::DataLoss,
                    "server-2079ead90711",
                ));
            }
            continue;
        };
        if result
            .insert(
                (event.id, kind),
                FinancialEffect {
                    effective: event.order.time,
                    acquisition: value.acquisition,
                    carrying: value.carrying,
                    provisional: value.provisional,
                },
            )
            .is_some()
        {
            return Err(crate::i18n::status(
                tonic::Code::DataLoss,
                "server-f8d556d79bed",
            ));
        }
    }
    Ok(result)
}

pub(super) fn changes(
    before_events: &[Event],
    before: &ReplayResult,
    after_events: &[Event],
    after: &ReplayResult,
) -> Result<Vec<EffectChange>, Status> {
    if before.pool != after.pool {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-0c7110c39f3e",
        ));
    }
    let before = effects(before_events, before)?;
    let after = effects(after_events, after)?;
    let keys = before
        .keys()
        .chain(after.keys())
        .copied()
        .collect::<BTreeSet<_>>();
    let mut changes = Vec::new();
    for (event, kind) in keys {
        let old = before.get(&(event, kind));
        let new = after.get(&(event, kind));
        let currency = old
            .or(new)
            .ok_or_else(|| crate::i18n::status(tonic::Code::Internal, "server-d73d2da68598"))?
            .carrying
            .currency();
        let zero = IsoMoney::from_decimal(rust_decimal::Decimal::ZERO, currency);
        let acquisition_delta = subtract_money(
            new.map_or(zero, |value| value.acquisition),
            old.map_or(zero, |value| value.acquisition),
        )
        .map_err(Status::out_of_range)?;
        let carrying_delta = subtract_money(
            new.map_or(zero, |value| value.carrying),
            old.map_or(zero, |value| value.carrying),
        )
        .map_err(Status::out_of_range)?;
        if old.is_some()
            && new.is_some()
            && acquisition_delta.is_zero()
            && carrying_delta.is_zero()
            && old.map(|value| (value.effective, value.provisional))
                == new.map(|value| (value.effective, value.provisional))
        {
            continue;
        }
        if let (Some(old), Some(new)) = (old, new) {
            if old.effective != new.effective {
                changes.push(EffectChange {
                    event,
                    kind,
                    before: Some(old.clone()),
                    after: None,
                    acquisition_delta: subtract_money(zero, old.acquisition)
                        .map_err(Status::out_of_range)?,
                    carrying_delta: subtract_money(zero, old.carrying)
                        .map_err(Status::out_of_range)?,
                });
                changes.push(EffectChange {
                    event,
                    kind,
                    before: None,
                    after: Some(new.clone()),
                    acquisition_delta: new.acquisition,
                    carrying_delta: new.carrying,
                });
                continue;
            }
        }
        changes.push(EffectChange {
            event,
            kind,
            before: old.cloned(),
            after: new.cloned(),
            acquisition_delta,
            carrying_delta,
        });
    }
    Ok(changes)
}
