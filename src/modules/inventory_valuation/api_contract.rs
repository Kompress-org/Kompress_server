use common::proto::komp_ac::inventory_valuation as api;
use jiff::{Timestamp, civil::Date};
use rust_decimal::Decimal;
use tonic::Status;
use uuid::Uuid;

use super::{accounting, model::*, operation_model as operation};
use crate::column_types::money::{IsoMoney, require_iso_currency_code};

pub(super) fn id(value: &str) -> Result<i64, Status> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-d6aed7bec638",
        ));
    }
    value
        .parse::<i64>()
        .ok()
        .filter(|id| *id > 0)
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-4fe0952fda2b"))
}

pub(super) fn key(value: &str) -> Result<Uuid, Status> {
    Uuid::parse_str(value)
        .ok()
        .filter(|key| !key.is_nil())
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-5485f6c23a77"))
}

pub(super) fn decimal(value: &str) -> Result<Decimal, Status> {
    crate::column_types::money::parse_decimal_exact(value)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-89e41c74c62d"))
}

fn sequence(value: &str) -> Result<u64, Status> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-38fbd98d7358",
        ));
    }
    value
        .parse::<u64>()
        .ok()
        .filter(|value| *value <= i64::MAX as u64)
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-693377ead24b"))
}

fn date(value: &str) -> Result<Date, Status> {
    let date: Date = value
        .parse()
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-dc79529ebf37"))?;
    if date.to_string() != value {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-dc79529ebf37",
        ));
    }
    Ok(date)
}

pub(super) fn time(value: api::EffectiveTime) -> Result<EffectiveTime, Status> {
    match api::TimeKind::try_from(value.kind) {
        Ok(api::TimeKind::Date) => date(&value.value).map(EffectiveTime::Date),
        Ok(api::TimeKind::Instant) => value
            .value
            .parse::<Timestamp>()
            .map(EffectiveTime::Instant)
            .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-4346d72f1fd6")),
        _ => Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-5a4e3f5e6ca3",
        )),
    }
}

pub(super) fn time_value(value: EffectiveTime) -> api::EffectiveTime {
    api::EffectiveTime {
        kind: match value {
            EffectiveTime::Date(_) => api::TimeKind::Date,
            EffectiveTime::Instant(_) => api::TimeKind::Instant,
        } as i32,
        value: value.to_string(),
    }
}

pub(super) fn mode(value: i32) -> Result<OpeningMode, Status> {
    match api::OpeningMode::try_from(value) {
        Ok(api::OpeningMode::CreateQuantity) => Ok(OpeningMode::CreateQuantity),
        Ok(api::OpeningMode::AttachExisting) => Ok(OpeningMode::AttachExistingQuantity),
        _ => Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-9b849684b4d3",
        )),
    }
}

fn portions(values: Vec<api::CostPortion>) -> Result<Vec<CostPortion>, Status> {
    values
        .into_iter()
        .map(|value| {
            require_iso_currency_code(&value.currency).map_err(Status::invalid_argument)?;
            let currency = rusty_money::iso::find(&value.currency).ok_or_else(|| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-b5fff556a4b6")
            })?;
            let finality = match api::Finality::try_from(value.finality) {
                Ok(api::Finality::Final)
                    if value.estimate_reason.is_empty() && value.estimated_on.is_empty() =>
                {
                    CostFinality::Final
                }
                Ok(api::Finality::Provisional) => CostFinality::Provisional {
                    reason: value.estimate_reason,
                    estimated_on: date(&value.estimated_on)?,
                },
                _ => {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-d77da49bb20f",
                    ));
                }
            };
            Ok(CostPortion {
                quantity: decimal(&value.quantity)?,
                total: IsoMoney::from_decimal(decimal(&value.amount)?, currency),
                finality,
            })
        })
        .collect()
}

pub(super) fn location(value: Option<api::StockLocation>) -> Result<Location, Status> {
    let Some(value) = value else {
        return Ok(Location::Unlocated);
    };
    match api::LocationKind::try_from(value.kind) {
        Ok(api::LocationKind::Unlocated)
            if value.record.is_none() && value.dispatch_event_id.is_empty() =>
        {
            Ok(Location::Unlocated)
        }
        Ok(api::LocationKind::Site) if value.dispatch_event_id.is_empty() => {
            let record = value.record.ok_or_else(|| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-401370ad7a68")
            })?;
            Ok(Location::Site(RecordIdentity {
                table_id: id(&record.table_id)?,
                row_id: id(&record.row_id)?,
            }))
        }
        _ => Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-bfb88866e52a",
        )),
    }
}

pub(super) fn location_value(value: Location) -> api::StockLocation {
    match value {
        Location::Unlocated => api::StockLocation {
            kind: api::LocationKind::Unlocated as i32,
            record: None,
            dispatch_event_id: String::new(),
        },
        Location::Site(record) => api::StockLocation {
            kind: api::LocationKind::Site as i32,
            record: Some(api::RecordReference {
                table_id: record.table_id.to_string(),
                row_id: record.row_id.to_string(),
            }),
            dispatch_event_id: String::new(),
        },
        Location::InTransit(event) => api::StockLocation {
            kind: api::LocationKind::InTransit as i32,
            record: None,
            dispatch_event_id: event.0.to_string(),
        },
    }
}

fn entry(value: api::Entry) -> Result<operation::EventDraft, Status> {
    let location = location(value.location)?;
    let effective = time(value.effective.ok_or_else(|| {
        crate::i18n::status(tonic::Code::InvalidArgument, "server-9c858fee6e9c")
    })?)?;
    let kind = api::EntryKind::try_from(value.kind)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-72b768a13ff3"))?;
    if kind == api::EntryKind::Arrival && location != Location::Unlocated {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-fea440e536ae",
        ));
    }
    if kind != api::EntryKind::Opening
        && (value.acquisition_time.is_some()
            || !value.acquisition_sequence.is_empty()
            || value.opening_mode != 0)
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-d1f14aab6813",
        ));
    }
    let linked = matches!(
        kind,
        api::EntryKind::CustomerReturn | api::EntryKind::SupplierReturn | api::EntryKind::Arrival
    );
    if !linked && !value.original_event_id.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-925e81222d50",
        ));
    }
    if !matches!(kind, api::EntryKind::Transfer | api::EntryKind::Dispatch)
        && value.destination.is_some()
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-3165eb28c394",
        ));
    }
    let movement = match kind {
        api::EntryKind::Receipt | api::EntryKind::Opening => {
            if !value.quantity.is_empty() {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-9951c27447d5",
                ));
            }
            let portions = portions(value.portions)?;
            if kind == api::EntryKind::Receipt {
                Movement::Receipt { location, portions }
            } else {
                Movement::Opening {
                    location,
                    portions,
                    mode: mode(value.opening_mode)?,
                    acquisition_order: EffectiveOrder {
                        time: time(value.acquisition_time.ok_or_else(|| {
                            crate::i18n::status(tonic::Code::InvalidArgument, "server-0b88f2b80145")
                        })?)?,
                        sequence: sequence(&value.acquisition_sequence)?,
                        event: EventId(0),
                    },
                }
            }
        }
        api::EntryKind::Delivery | api::EntryKind::Scrap => {
            if !value.portions.is_empty() {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-e0f5b5cfffac",
                ));
            }
            Movement::Issue {
                location,
                quantity: decimal(&value.quantity)?,
                kind: if kind == api::EntryKind::Delivery {
                    OutgoingKind::Delivery
                } else {
                    OutgoingKind::Scrap
                },
            }
        }
        api::EntryKind::CustomerReturn
        | api::EntryKind::SupplierReturn
        | api::EntryKind::Arrival
        | api::EntryKind::Transfer
        | api::EntryKind::Dispatch => {
            if !value.portions.is_empty() {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-b63c65977a1c",
                ));
            }
            let quantity = decimal(&value.quantity)?;
            match kind {
                api::EntryKind::CustomerReturn => Movement::CustomerReturn {
                    location,
                    quantity,
                    issue: EventId(id(&value.original_event_id)?),
                },
                api::EntryKind::SupplierReturn => Movement::SupplierReturn {
                    location,
                    quantity,
                    receipt: EventId(id(&value.original_event_id)?),
                    policy: SupplierReturnPolicy::OriginalReceiptAvailableCost,
                },
                api::EntryKind::Arrival => Movement::Arrival {
                    dispatch: EventId(id(&value.original_event_id)?),
                    quantity,
                },
                api::EntryKind::Transfer => Movement::Transfer {
                    from: location,
                    to: self::location(value.destination)?,
                    quantity,
                },
                api::EntryKind::Dispatch => Movement::Dispatch {
                    from: location,
                    to: self::location(value.destination)?,
                    quantity,
                },
                _ => unreachable!(),
            }
        }
        api::EntryKind::StockCount => {
            let mut portions = portions(value.portions)?;
            if portions.len() > 1 {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-0bdb1f2c86f9",
                ));
            }
            Movement::StockCount {
                location,
                counted: decimal(&value.quantity)?,
                surplus: portions.pop(),
            }
        }
        api::EntryKind::Unspecified => {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-0715bbc908f5",
            ));
        }
    };
    Ok(operation::EventDraft {
        reserved_id: None,
        replaces: if value.replaces_event_id.is_empty() {
            None
        } else {
            Some(EventId(id(&value.replaces_event_id)?))
        },
        effective,
        sequence: sequence(&value.sequence)?,
        movement,
        external_identity: (!value.external_identity.is_empty()).then_some(value.external_identity),
        accounting_date: if value.accounting_date.is_empty() {
            None
        } else {
            Some(accounting::BusinessDate(date(&value.accounting_date)?))
        },
    })
}

pub(super) fn request(value: api::PreviewRequest) -> Result<operation::ManualRequest, Status> {
    let kind = match api::OperationKind::try_from(value.kind) {
        Ok(api::OperationKind::Movements) => operation::OperationKind::PostMovements,
        Ok(api::OperationKind::Opening) => operation::OperationKind::Opening,
        Ok(api::OperationKind::AcceptCosts) => operation::OperationKind::AcceptCosts,
        Ok(api::OperationKind::CorrectMovements) => operation::OperationKind::CorrectMovements,
        _ => {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-815c4c69257d",
            ));
        }
    };
    let pools = value
        .pools
        .into_iter()
        .map(|pool| {
            Ok(operation::PoolChange {
                pool_id: id(&pool.pool_id)?,
                corrections: pool
                    .corrections
                    .into_iter()
                    .map(|correction| {
                        let change =
                            match api::MovementCorrectionAction::try_from(correction.action) {
                                Ok(api::MovementCorrectionAction::Replace) => {
                                    operation::MovementChange::Replace {
                                        replacement: entry(correction.replacement.ok_or_else(
                                            || {
                                                crate::i18n::status(
                                                    tonic::Code::InvalidArgument,
                                                    "server-d410d3d709e6",
                                                )
                                            },
                                        )?)?,
                                    }
                                }
                                Ok(api::MovementCorrectionAction::Void)
                                    if correction.replacement.is_none() =>
                                {
                                    operation::MovementChange::Void
                                }
                                _ => {
                                    return Err(crate::i18n::status(
                                        tonic::Code::InvalidArgument,
                                        "server-56ba3093bdd2",
                                    ));
                                }
                            };
                        Ok(operation::MovementCorrection {
                            event: EventId(id(&correction.event_id)?),
                            expected_calculation: id(&correction.expected_calculation_id)?,
                            change,
                        })
                    })
                    .collect::<Result<_, Status>>()?,
                events: pool
                    .entries
                    .into_iter()
                    .map(entry)
                    .collect::<Result<_, _>>()?,
                costs: pool
                    .costs
                    .into_iter()
                    .map(|cost| {
                        Ok(operation::CostDraft {
                            receipt: EventId(id(&cost.receipt_event_id)?),
                            previous_revision: if cost.previous_revision_id.is_empty() {
                                None
                            } else {
                                Some(id(&cost.previous_revision_id)?)
                            },
                            portions: portions(cost.portions)?,
                            reason: cost.reason,
                            mode: match api::CorrectionMode::try_from(cost.mode) {
                                Ok(api::CorrectionMode::RestateHistory) => {
                                    CorrectionMode::RestateHistory
                                }
                                Ok(api::CorrectionMode::CorrectOpening) => {
                                    CorrectionMode::CorrectOpening
                                }
                                _ => {
                                    return Err(crate::i18n::status(
                                        tonic::Code::InvalidArgument,
                                        "server-c7ca76ac79c4",
                                    ));
                                }
                            },
                        })
                    })
                    .collect::<Result<_, Status>>()?,
            })
        })
        .collect::<Result<_, Status>>()?;
    let accounting = value
        .accounting
        .map(|options| {
            let opening = match api::OpeningAccounting::try_from(options.opening) {
                Ok(api::OpeningAccounting::Unspecified) => None,
                Ok(api::OpeningAccounting::Post) => {
                    Some(accounting::OpeningRecognition::PostOpening)
                }
                Ok(api::OpeningAccounting::ReconcileExisting) => {
                    Some(accounting::OpeningRecognition::ReconcileExisting)
                }
                _ => {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-14176249747d",
                    ));
                }
            };
            let adjustment =
                if options.adjustment_date.is_empty() && options.adjustment_reason.is_empty() {
                    None
                } else {
                    Some(accounting::OpenAdjustment {
                        date: accounting::BusinessDate(date(&options.adjustment_date)?),
                        reason: options.adjustment_reason,
                    })
                };
            Ok(accounting::AccountingOptions {
                opening,
                adjustment,
            })
        })
        .transpose()?;
    Ok(operation::ManualRequest {
        kind,
        reason: value.reason,
        pools,
        accounting,
    })
}

pub(super) fn amounts(
    acquisition: IsoMoney,
    carrying: IsoMoney,
    provisional: bool,
) -> api::Amounts {
    api::Amounts {
        acquisition: acquisition.amount().normalize().to_string(),
        carrying: carrying.amount().normalize().to_string(),
        currency: carrying.currency().iso_alpha_code.into(),
        provisional,
    }
}

pub(super) fn movements(events: &[Event], result: &ReplayResult) -> Vec<api::Movement> {
    events
        .iter()
        .map(|event| api::Movement {
            evidence: None,
            entry: editable_entry(event),
            cost_revision_reason: String::new(),
            event_id: event.id.0.to_string(),
            effective: Some(time_value(event.order.time)),
            sequence: event.order.sequence.to_string(),
            kind: match &event.movement {
                Movement::Receipt { .. } => api::MovementKind::Receipt,
                Movement::Opening { .. } => api::MovementKind::Opening,
                Movement::Issue {
                    kind: OutgoingKind::Scrap,
                    ..
                } => api::MovementKind::Scrap,
                Movement::Issue { .. } => api::MovementKind::Delivery,
                Movement::CustomerReturn { .. } => api::MovementKind::CustomerReturn,
                Movement::SupplierReturn { .. } => api::MovementKind::SupplierReturn,
                Movement::Transfer { .. } => api::MovementKind::Transfer,
                Movement::Dispatch { .. } => api::MovementKind::Dispatch,
                Movement::Arrival { .. } => api::MovementKind::Arrival,
                Movement::StockCount { .. } => api::MovementKind::StockCount,
                Movement::ValueAdjustment { .. } => api::MovementKind::ValueAdjustment,
            } as i32,
            effect: result
                .value_effects
                .get(&event.id)
                .map(|value| amounts(value.acquisition, value.carrying, value.provisional)),
            allocations: result
                .outgoing
                .get(&event.id)
                .into_iter()
                .flat_map(|cost| &cost.allocations)
                .map(|allocation| api::CostAllocation {
                    incoming_event_id: allocation.layer.incoming.0.to_string(),
                    portion: allocation.layer.portion,
                    receipt_event_id: allocation.receipt.0.to_string(),
                    quantity: allocation.quantity.normalize().to_string(),
                    amounts: Some(amounts(
                        allocation.acquisition,
                        allocation.carrying,
                        allocation.finality.is_provisional(),
                    )),
                })
                .collect(),
            accepted_cost_revision_id: result
                .accepted_cost_revisions
                .get(&event.id)
                .map(ToString::to_string)
                .unwrap_or_default(),
            physical: result
                .quantity_effects
                .get(&event.id)
                .into_iter()
                .flat_map(|effects| effects.iter())
                .map(|(location, quantity)| api::PhysicalQuantity {
                    location: Some(location_value(*location)),
                    quantity: quantity.normalize().to_string(),
                })
                .collect(),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inventory_boundary_preserves_large_id_and_exact_amount_and_rejects_unknown_choices() {
        assert_eq!(id("9007199254740993").unwrap(), 9007199254740993);
        assert_eq!(
            decimal("123456789012345678.123456789").unwrap().to_string(),
            "123456789012345678.123456789"
        );
        for input in ["", "-1", "0", "1.0", "1e2", "9223372036854775808"] {
            assert!(id(input).is_err());
        }
        for value in [0, -1, 99] {
            assert!(mode(value).is_err());
            assert!(
                time(api::EffectiveTime {
                    kind: value,
                    value: "2026-01-01".into()
                })
                .is_err()
            );
            assert!(
                request(api::PreviewRequest {
                    kind: value,
                    ..Default::default()
                })
                .is_err()
            );
        }
        assert!(
            time(api::EffectiveTime {
                kind: api::TimeKind::Instant as i32,
                value: "2026-01-01T12:00:00".into()
            })
            .is_err()
        );
        assert!(decimal("").is_err());
        assert_eq!(decimal("0").unwrap(), Decimal::ZERO);
        for loose in ["+1", "1_000", "1e2", " 1", "1."] {
            assert!(decimal(loose).is_err(), "unexpectedly accepted {loose:?}");
        }
    }

    #[test]
    fn provisional_cost_evidence_and_receipt_quantity_semantics_are_required() {
        let portion = api::CostPortion {
            quantity: "3".into(),
            amount: "10".into(),
            currency: "EUR".into(),
            finality: api::Finality::Provisional as i32,
            estimate_reason: "Supplier quote".into(),
            estimated_on: "2026-01-01".into(),
        };
        assert!(
            portions(vec![portion.clone()]).unwrap()[0]
                .finality
                .is_provisional()
        );
        let mut missing = portion.clone();
        missing.estimated_on.clear();
        assert!(portions(vec![missing]).is_err());
        let mut receipt = api::Entry {
            kind: api::EntryKind::Receipt as i32,
            effective: Some(api::EffectiveTime {
                kind: api::TimeKind::Date as i32,
                value: "2026-01-01".into(),
            }),
            sequence: "1".into(),
            portions: vec![portion],
            ..Default::default()
        };
        assert!(entry(receipt.clone()).is_ok());
        receipt.quantity = "6".into();
        assert!(entry(receipt).is_err());
    }
}

pub(super) fn cost_portion(value: &CostPortion) -> api::CostPortion {
    let (finality, estimate_reason, estimated_on) = match &value.finality {
        CostFinality::Final => (api::Finality::Final, String::new(), String::new()),
        CostFinality::Provisional {
            reason,
            estimated_on,
        } => (
            api::Finality::Provisional,
            reason.clone(),
            estimated_on.to_string(),
        ),
    };
    api::CostPortion {
        quantity: value.quantity.normalize().to_string(),
        amount: value.total.amount().normalize().to_string(),
        currency: value.total.currency().iso_alpha_code.into(),
        finality: finality as i32,
        estimate_reason,
        estimated_on,
    }
}

pub(super) fn editable_entry(event: &Event) -> Option<api::Entry> {
    let mut entry = api::Entry {
        effective: Some(time_value(event.order.time)),
        sequence: event.order.sequence.to_string(),
        ..Default::default()
    };
    let (kind, location, quantity) = match &event.movement {
        Movement::Receipt { location, portions } => {
            entry.portions = portions.iter().map(cost_portion).collect();
            (api::EntryKind::Receipt, Some(*location), None)
        }
        Movement::Opening {
            location,
            portions,
            acquisition_order,
            mode,
        } => {
            entry.portions = portions.iter().map(cost_portion).collect();
            entry.acquisition_time = Some(time_value(acquisition_order.time));
            entry.acquisition_sequence = acquisition_order.sequence.to_string();
            entry.opening_mode = match mode {
                OpeningMode::CreateQuantity => api::OpeningMode::CreateQuantity,
                OpeningMode::AttachExistingQuantity => api::OpeningMode::AttachExisting,
            } as i32;
            (api::EntryKind::Opening, Some(*location), None)
        }
        Movement::Issue {
            location,
            quantity,
            kind,
        } => (
            if *kind == OutgoingKind::Scrap {
                api::EntryKind::Scrap
            } else {
                api::EntryKind::Delivery
            },
            Some(*location),
            Some(*quantity),
        ),
        Movement::CustomerReturn {
            location,
            quantity,
            issue,
        } => {
            entry.original_event_id = issue.0.to_string();
            (
                api::EntryKind::CustomerReturn,
                Some(*location),
                Some(*quantity),
            )
        }
        Movement::SupplierReturn {
            location,
            quantity,
            receipt,
            policy: SupplierReturnPolicy::OriginalReceiptAvailableCost,
        } => {
            entry.original_event_id = receipt.0.to_string();
            (
                api::EntryKind::SupplierReturn,
                Some(*location),
                Some(*quantity),
            )
        }
        Movement::Transfer { from, to, quantity } | Movement::Dispatch { from, to, quantity } => {
            entry.destination = Some(location_value(*to));
            (
                if matches!(event.movement, Movement::Dispatch { .. }) {
                    api::EntryKind::Dispatch
                } else {
                    api::EntryKind::Transfer
                },
                Some(*from),
                Some(*quantity),
            )
        }
        Movement::Arrival { dispatch, quantity } => {
            entry.original_event_id = dispatch.0.to_string();
            (api::EntryKind::Arrival, None, Some(*quantity))
        }
        Movement::StockCount {
            location,
            counted,
            surplus,
        } => {
            entry.portions = surplus.iter().map(cost_portion).collect();
            (api::EntryKind::StockCount, Some(*location), Some(*counted))
        }
        Movement::ValueAdjustment { .. } | Movement::SupplierReturn { .. } => return None,
    };
    entry.kind = kind as i32;
    entry.location = location.map(location_value);
    entry.quantity = quantity
        .map(|value| value.normalize().to_string())
        .unwrap_or_default();
    Some(entry)
}

pub(super) fn movement_revision(
    operation: i64,
    calculation: i64,
    reason: &str,
    correction: &operation::PreparedCorrection,
) -> api::MovementRevision {
    api::MovementRevision {
        event_id: correction.before.id.0.to_string(),
        operation_id: operation.to_string(),
        calculation_id: calculation.to_string(),
        reason: reason.into(),
        before: editable_entry(&correction.before),
        after: correction.after.as_ref().and_then(editable_entry),
    }
}

pub(super) fn quantity_target(
    column: Option<&api::QuantityColumnTarget>,
    ledger: &str,
    quantity_type: i32,
) -> Result<super::quantity_target::TargetSpec, Status> {
    if let Some(column) = column {
        let record = column.record.as_ref().ok_or_else(|| {
            Status::invalid_argument(crate::i18n::text("server-extra-6e953119fd7c"))
        })?;
        return Ok(super::quantity_target::TargetSpec::Column(
            super::quantity_target::ColumnTarget {
                row: RecordIdentity {
                    table_id: id(&record.table_id)?,
                    row_id: id(&record.row_id)?,
                },
                column_id: id(&column.column_id)?,
            },
        ));
    }
    let quantity_type = match api::StockQuantityType::try_from(quantity_type) {
        Ok(api::StockQuantityType::Integer) => crate::quantity_ledger::QuantityType::Integer,
        Ok(api::StockQuantityType::Decimal) => crate::quantity_ledger::QuantityType::Decimal,
        _ => {
            return Err(Status::invalid_argument(crate::i18n::text(
                "server-extra-4f6485c0acfb",
            )));
        }
    };
    Ok(super::quantity_target::TargetSpec::Ledger {
        name: ledger.to_owned(),
        quantity_type,
    })
}
