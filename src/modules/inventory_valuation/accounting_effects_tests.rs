use jiff::civil::Date;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use rusty_money::iso;

use crate::column_types::money::IsoMoney;

use super::accounting_effects::{self, EffectKind};
use super::engine::replay;
use super::model::*;

fn date(day: i8) -> EffectiveTime {
    EffectiveTime::Date(Date::new(2026, 1, day).unwrap())
}
fn pool() -> Pool {
    Pool {
        profile_id: 1,
        item: RecordIdentity {
            table_id: 2,
            row_id: 3,
        },
        unit: "kg".into(),
        currency: iso::EUR,
        cutover: date(1),
    }
}
fn money(amount: Decimal) -> IsoMoney {
    IsoMoney::from_decimal(amount, iso::EUR)
}
fn portion(quantity: Decimal, amount: Decimal) -> CostPortion {
    CostPortion {
        quantity,
        total: money(amount),
        finality: CostFinality::Final,
    }
}
fn event(id: i64, day: i8, movement: Movement) -> Event {
    Event {
        id: EventId(id),
        order: EffectiveOrder {
            time: date(day),
            sequence: id as u64,
            event: EventId(id),
        },
        movement,
    }
}
fn receipt(id: i64, day: i8, amount: Decimal) -> Event {
    event(
        id,
        day,
        Movement::Receipt {
            location: Location::Unlocated,
            portions: vec![portion(dec!(10), amount)],
        },
    )
}
fn issue(id: i64, day: i8, quantity: Decimal) -> Event {
    event(
        id,
        day,
        Movement::Issue {
            location: Location::Unlocated,
            quantity,
            kind: OutgoingKind::Delivery,
        },
    )
}
fn revision(amount: Decimal) -> ReceiptCostRevision {
    ReceiptCostRevision {
        id: 1,
        receipt: EventId(1),
        previous_revision: None,
        portions: vec![portion(dec!(10), amount)],
        reason: "Final cost".into(),
        mode: CorrectionMode::RestateHistory,
    }
}
fn assert_conserved(replay: &ReplayResult) {
    let sum = replay
        .value_effects
        .values()
        .try_fold(
            (money(Decimal::ZERO), money(Decimal::ZERO)),
            |(acquisition, carrying), effect| {
                Ok::<_, rusty_money::MoneyError>((
                    acquisition.add(effect.acquisition)?,
                    carrying.add(effect.carrying)?,
                ))
            },
        )
        .unwrap();
    assert_eq!(sum, (replay.acquisition, replay.carrying));
}

#[test]
fn neutral_results_include_quantity_only_changes_and_separate_date_corrections() {
    let original = vec![receipt(1, 2, dec!(0))];
    let empty = replay(&pool(), &[], &[]).unwrap();
    let before = replay(&pool(), &original, &[]).unwrap();
    let initial =
        super::integration::InventoryResult::between(&[], &empty, &original, &before).unwrap();
    assert_eq!(initial.len(), 1);
    assert_eq!(initial[0].quantity, dec!(10));
    assert_eq!(*initial[0].carrying.amount(), dec!(0));
    let changed = vec![event(
        1,
        3,
        Movement::Receipt {
            location: Location::Unlocated,
            portions: vec![portion(dec!(12), dec!(0))],
        },
    )];
    let after = replay(&pool(), &changed, &[]).unwrap();
    let changes =
        super::integration::InventoryResult::between(&original, &before, &changed, &after).unwrap();
    assert_eq!(changes.len(), 2);
    assert_eq!(
        (changes[0].effective, changes[0].quantity),
        (date(2), dec!(-10))
    );
    assert_eq!(
        (changes[1].effective, changes[1].quantity),
        (date(3), dec!(12))
    );
    assert!(
        super::integration::InventoryResult::between(&changed, &after, &changed, &after)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn neutral_results_restate_consumed_cost_without_repeating_quantities() {
    let events = vec![receipt(1, 1, dec!(50)), issue(2, 2, dec!(6))];
    let before = replay(&pool(), &events, &[]).unwrap();
    let after = replay(&pool(), &events, &[revision(dec!(60))]).unwrap();
    let changes =
        super::integration::InventoryResult::between(&events, &before, &events, &after).unwrap();
    assert_eq!(changes.len(), 2);
    assert!(changes.iter().all(|change| change.quantity.is_zero()));
    assert_eq!(*changes[0].carrying.amount(), dec!(10));
    assert_eq!(*changes[1].carrying.amount(), dec!(-6));
    assert_eq!(
        changes
            .iter()
            .map(|change| *change.carrying.amount())
            .sum::<Decimal>(),
        dec!(4)
    );
}

#[test]
fn neutral_results_retain_finalization_without_inventing_a_value_change() {
    let events = vec![event(
        1,
        1,
        Movement::Receipt {
            location: Location::Unlocated,
            portions: vec![CostPortion {
                quantity: dec!(10),
                total: money(dec!(50)),
                finality: CostFinality::Provisional {
                    reason: "Estimate".into(),
                    estimated_on: Date::new(2026, 1, 1).unwrap(),
                },
            }],
        },
    )];
    let before = replay(&pool(), &events, &[]).unwrap();
    let after = replay(&pool(), &events, &[revision(dec!(50))]).unwrap();
    let changes =
        super::integration::InventoryResult::between(&events, &before, &events, &after).unwrap();
    assert_eq!(changes.len(), 1);
    assert!(!changes[0].provisional);
    assert!(changes[0].quantity.is_zero() && changes[0].carrying.is_zero());
}

#[test]
fn acquisition_correction_routes_receipt_issue_and_return_deltas_separately() {
    let events = vec![
        receipt(1, 1, dec!(50)),
        issue(2, 2, dec!(6)),
        event(
            3,
            3,
            Movement::CustomerReturn {
                location: Location::Unlocated,
                quantity: dec!(2),
                issue: EventId(2),
            },
        ),
    ];
    let before = replay(&pool(), &events, &[]).unwrap();
    let after = replay(&pool(), &events, &[revision(dec!(60))]).unwrap();
    let changes = accounting_effects::changes(&events, &before, &events, &after).unwrap();
    assert_eq!(changes.len(), 3);
    assert_eq!(
        (changes[0].kind, *changes[0].carrying_delta.amount()),
        (EffectKind::Receipt, dec!(10))
    );
    assert_eq!(
        (changes[1].kind, *changes[1].carrying_delta.amount()),
        (EffectKind::Delivery, dec!(-6))
    );
    assert_eq!(
        (changes[2].kind, *changes[2].carrying_delta.amount()),
        (EffectKind::CustomerReturn, dec!(2))
    );
    assert_eq!(*after.carrying.amount(), dec!(36));
    assert_conserved(&before);
    assert_conserved(&after);
    assert!(
        accounting_effects::changes(&events, &after, &events, &after)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn backdating_reverses_only_the_changed_part_of_the_old_issue_cost() {
    let original = vec![receipt(1, 10, dec!(70)), issue(2, 12, dec!(5))];
    let mut corrected = original.clone();
    corrected.push(receipt(3, 5, dec!(50)));
    let before = replay(&pool(), &original, &[]).unwrap();
    let after = replay(&pool(), &corrected, &[]).unwrap();
    let changes = accounting_effects::changes(&original, &before, &corrected, &after).unwrap();
    assert_eq!(changes.len(), 2);
    assert_eq!(changes[0].event, EventId(2));
    assert_eq!(*changes[0].carrying_delta.amount(), dec!(10));
    assert_eq!(*changes[1].carrying_delta.amount(), dec!(50));
    assert_eq!(
        *after.carrying.amount() - *before.carrying.amount(),
        dec!(60)
    );
    assert_conserved(&after);
}

#[test]
fn zero_cost_finalization_retains_finality_evidence_without_a_monetary_effect() {
    let mut events = vec![receipt(1, 1, Decimal::ZERO), issue(2, 2, dec!(6))];
    if let Movement::Receipt { portions, .. } = &mut events[0].movement {
        portions[0].finality = CostFinality::Provisional {
            reason: "Explicit zero estimate".into(),
            estimated_on: Date::new(2026, 1, 1).unwrap(),
        };
    }
    let before = replay(&pool(), &events, &[]).unwrap();
    let after = replay(&pool(), &events, &[revision(Decimal::ZERO)]).unwrap();
    let changes = accounting_effects::changes(&events, &before, &events, &after).unwrap();
    assert_eq!(changes.len(), 2);
    for change in changes {
        assert!(change.carrying_delta.is_zero());
        assert!(change.before.unwrap().provisional);
        assert!(!change.after.unwrap().provisional);
    }
}

#[test]
fn write_down_consumption_return_and_reversal_keep_acquisition_separate() {
    let events = vec![
        receipt(1, 1, dec!(50)),
        event(
            2,
            2,
            Movement::ValueAdjustment {
                adjustment: ValueAdjustment::WriteDown {
                    target: ValueTarget::Pool,
                    amount: money(dec!(10)),
                },
                reason: "Damaged stock".into(),
            },
        ),
        issue(3, 3, dec!(3)),
        event(
            4,
            4,
            Movement::CustomerReturn {
                location: Location::Unlocated,
                quantity: dec!(1),
                issue: EventId(3),
            },
        ),
        event(
            5,
            5,
            Movement::ValueAdjustment {
                adjustment: ValueAdjustment::ReverseWriteDown {
                    original: EventId(2),
                    amount: money(dec!(3)),
                },
                reason: "Accepted value recovery".into(),
            },
        ),
    ];
    let result = replay(&pool(), &events, &[]).unwrap();
    let effects = accounting_effects::effects(&events, &result).unwrap();
    assert_eq!(
        *effects[&(EventId(2), EffectKind::WriteDown)]
            .acquisition
            .amount(),
        Decimal::ZERO
    );
    assert_eq!(
        *effects[&(EventId(3), EffectKind::Delivery)]
            .carrying
            .amount(),
        dec!(-12)
    );
    assert_eq!(
        *effects[&(EventId(4), EffectKind::CustomerReturn)]
            .carrying
            .amount(),
        dec!(4)
    );
    assert_eq!(
        *effects[&(EventId(5), EffectKind::WriteDownReversal)]
            .carrying
            .amount(),
        dec!(3)
    );
    assert_eq!(
        (*result.acquisition.amount(), *result.carrying.amount()),
        (dec!(40), dec!(35))
    );
    assert_conserved(&result);
}

#[test]
fn transfers_preserve_value_and_count_direction_changes_reverse_the_old_effect_kind() {
    let site = Location::Site(RecordIdentity {
        table_id: 5,
        row_id: 6,
    });
    let original = vec![
        receipt(1, 1, dec!(50)),
        event(
            2,
            2,
            Movement::Transfer {
                from: Location::Unlocated,
                to: site,
                quantity: dec!(10),
            },
        ),
        event(
            3,
            4,
            Movement::StockCount {
                location: site,
                counted: dec!(8),
                surplus: None,
            },
        ),
    ];
    let mut corrected = original.clone();
    corrected[2].movement = Movement::StockCount {
        location: site,
        counted: dec!(8),
        surplus: Some(portion(dec!(3), dec!(15))),
    };
    corrected.push(event(
        4,
        3,
        Movement::Issue {
            location: site,
            quantity: dec!(5),
            kind: OutgoingKind::Delivery,
        },
    ));
    let before = replay(&pool(), &original, &[]).unwrap();
    let after = replay(&pool(), &corrected, &[]).unwrap();
    let changes = accounting_effects::changes(&original, &before, &corrected, &after).unwrap();
    assert_eq!(changes.len(), 3);
    assert!(changes.iter().all(|change| change.event != EventId(2)));
    let old = changes
        .iter()
        .find(|change| change.kind == EffectKind::CountShortage)
        .unwrap();
    assert!(old.after.is_none());
    assert_eq!(*old.carrying_delta.amount(), dec!(10));
    let new = changes
        .iter()
        .find(|change| change.kind == EffectKind::CountSurplus)
        .unwrap();
    assert!(new.before.is_none());
    assert_eq!(*new.carrying_delta.amount(), dec!(15));
    assert_eq!(before.carrying, after.carrying);
    assert_conserved(&after);
}

#[test]
fn effect_kinds_offer_parse_and_store_the_same_names() {
    assert_eq!(
        EffectKind::VALUES,
        [
            "receipt", "opening", "delivery", "customer_return", "supplier_return", "scrap",
            "count_surplus", "count_shortage", "value_change", "write_down",
            "write_down_reversal",
        ]
    );
    for name in EffectKind::VALUES {
        let kind = EffectKind::parse(name).unwrap();
        assert_eq!(kind.storage(), *name);
        assert_eq!(serde_json::to_value(kind).unwrap(), *name);
    }
    for invalid in ["", "Receipt", " receipt", "writedown"] {
        let refused = EffectKind::parse(invalid).unwrap_err();
        assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    }
}
