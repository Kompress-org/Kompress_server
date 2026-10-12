use jiff::civil::Date;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use rusty_money::iso;
use serde_json::json;

use super::model::*;
use super::snapshot::{Inputs, Snapshot, impact_projection, projection};
use crate::column_types::money::IsoMoney;

fn day(day: i8) -> EffectiveTime {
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
        cutover: day(1),
    }
}

fn portion(quantity: Decimal, total: Decimal) -> CostPortion {
    CostPortion {
        quantity,
        total: IsoMoney::from_decimal(total, iso::EUR),
        finality: CostFinality::Final,
    }
}

fn event(id: i64, date: i8, movement: Movement) -> Event {
    Event {
        id: EventId(id),
        order: EffectiveOrder {
            time: day(date),
            sequence: id as u64,
            event: EventId(id),
        },
        movement,
    }
}

fn events() -> Vec<Event> {
    vec![
        event(
            1,
            10,
            Movement::Receipt {
                location: Location::Unlocated,
                portions: vec![portion(dec!(10), dec!(70))],
            },
        ),
        event(
            2,
            12,
            Movement::Issue {
                location: Location::Unlocated,
                quantity: dec!(5),
                kind: OutgoingKind::Delivery,
            },
        ),
    ]
}

fn round_trip(snapshot: &Snapshot) -> Snapshot {
    let (inputs, evidence) = snapshot.encode().unwrap();
    Snapshot::decode(inputs, evidence).unwrap()
}

#[test]
fn retained_backdating_results_keep_both_allocations_and_costs() {
    let (original, _) = Snapshot::calculate(Inputs::new(pool(), events(), vec![])).unwrap();
    let mut corrected = events();
    corrected.push(event(
        3,
        5,
        Movement::Receipt {
            location: Location::Unlocated,
            portions: vec![portion(dec!(10), dec!(50))],
        },
    ));
    let (corrected, _) = Snapshot::calculate(Inputs::new(pool(), corrected, vec![])).unwrap();
    let original = round_trip(&original);
    let corrected = round_trip(&corrected);
    let before = original.verify().unwrap();
    let after = corrected.verify().unwrap();
    assert_eq!(*before.outgoing[&EventId(2)].carrying.amount(), dec!(35));
    assert_eq!(*after.outgoing[&EventId(2)].carrying.amount(), dec!(25));
    assert_eq!(
        *before.value_effects[&EventId(2)].carrying.amount(),
        dec!(-35)
    );
    assert_eq!(
        *after.value_effects[&EventId(2)].carrying.amount(),
        dec!(-25)
    );
    assert_eq!(
        corrected.saved_projection()["value_effects"][1]["carrying"]["amount"],
        "-25"
    );
    assert_ne!(original.input_fingerprint(), corrected.input_fingerprint());
    let impact = impact_projection(&super::impact::compare(&before, &after).unwrap());
    assert_eq!(impact["movements"][0]["carrying_delta"]["amount"], "-10");
    assert_eq!(
        original.saved_projection()["outgoing"][0]["allocations"][0]["receipt"],
        1
    );
    assert_eq!(
        corrected.saved_projection()["outgoing"][0]["allocations"][0]["receipt"],
        3
    );
}

#[test]
fn fingerprint_ignores_input_order_and_decimal_scale_but_tracks_finality() {
    let (first, _) = Snapshot::calculate(Inputs::new(pool(), events(), vec![])).unwrap();
    let mut reordered = events();
    reordered.reverse();
    if let Movement::Receipt { portions, .. } = &mut reordered[1].movement {
        portions[0] = portion(dec!(10.000), dec!(70.00));
    }
    let (second, _) = Snapshot::calculate(Inputs::new(pool(), reordered.clone(), vec![])).unwrap();
    assert_eq!(first.input_fingerprint(), second.input_fingerprint());
    assert_eq!(first.saved_projection(), second.saved_projection());
    if let Movement::Receipt { portions, .. } = &mut reordered[1].movement {
        portions[0].finality = CostFinality::Provisional {
            reason: "Supplier estimate".into(),
            estimated_on: Date::new(2026, 1, 10).unwrap(),
        };
    }
    let (provisional, _) = Snapshot::calculate(Inputs::new(pool(), reordered, vec![])).unwrap();
    assert_ne!(first.input_fingerprint(), provisional.input_fingerprint());
    assert!(round_trip(&provisional).verify().unwrap().provisional);
}

#[test]
fn snapshot_rejects_inexact_numbers_unknown_fields_and_tampering() {
    let (snapshot, _) = Snapshot::calculate(Inputs::new(pool(), events(), vec![])).unwrap();
    let (inputs, evidence) = snapshot.encode().unwrap();
    assert!(inputs["events"][0]["movement"]["value"]["portions"][0]["quantity"].is_string());
    for invalid in [
        json!(10),
        json!("1e1"),
        json!("0.00000000000000000000000000001"),
    ] {
        let mut changed = inputs.clone();
        changed["events"][0]["movement"]["value"]["portions"][0]["quantity"] = invalid;
        assert!(Snapshot::decode(changed, evidence.clone()).is_err());
    }
    let mut changed = inputs.clone();
    changed["unexpected"] = json!(true);
    assert!(Snapshot::decode(changed, evidence.clone()).is_err());
    let mut changed = inputs.clone();
    changed["events"][0]["movement"]["value"]["portions"][0]["total"]["amount"] = json!("80");
    assert!(Snapshot::decode(changed, evidence.clone()).is_err());
    let mut corrupt = evidence;
    corrupt["projection"]["carrying"]["amount"] = json!("999");
    assert!(Snapshot::decode(inputs, corrupt).is_err());
}

#[test]
fn historical_cutoff_uses_the_selected_recorded_revision() {
    let (original, _) = Snapshot::calculate(Inputs::new(pool(), events(), vec![])).unwrap();
    let mut revised_events = events();
    revised_events.push(event(
        3,
        20,
        Movement::Receipt {
            location: Location::Unlocated,
            portions: vec![portion(dec!(1), dec!(9))],
        },
    ));
    let revisions = vec![
        ReceiptCostRevision {
            id: 1,
            receipt: EventId(1),
            previous_revision: None,
            portions: vec![portion(dec!(10), dec!(80))],
            reason: "Final invoice".into(),
            mode: CorrectionMode::RestateHistory,
        },
        ReceiptCostRevision {
            id: 2,
            receipt: EventId(3),
            previous_revision: None,
            portions: vec![portion(dec!(1), dec!(10))],
            reason: "Final invoice".into(),
            mode: CorrectionMode::RestateHistory,
        },
    ];
    let (latest, _) = Snapshot::calculate(Inputs::new(pool(), revised_events, revisions)).unwrap();
    assert_eq!(
        *original.inputs().at(day(12)).unwrap().outgoing[&EventId(2)]
            .carrying
            .amount(),
        dec!(35)
    );
    let corrected = latest.inputs().at(day(12)).unwrap();
    assert_eq!(*corrected.outgoing[&EventId(2)].carrying.amount(), dec!(40));
    assert_eq!(corrected.accepted_cost_revisions.len(), 1);
    assert_eq!(corrected.physical[&Location::Unlocated], dec!(5));
    assert_eq!(
        *latest.inputs().at(day(9)).unwrap().carrying.amount(),
        Decimal::ZERO
    );
    assert!(
        latest
            .inputs()
            .at(EffectiveTime::Instant(
                "2026-01-12T00:00:00Z".parse().unwrap()
            ))
            .is_err()
    );
    assert!(
        latest
            .inputs()
            .at(EffectiveTime::Date(Date::new(2025, 12, 31).unwrap()))
            .is_err()
    );
}

#[test]
fn retained_results_remain_readable_when_replay_policy_is_unsupported() {
    let inputs = json!({ "format_version": 1, "calculation_policy_version": 999,
        "pool": pool(), "events": [], "cost_revisions": [] });
    let projection = json!({ "historical": "saved result" });
    let evidence = json!({ "format_version": 1, "input_fingerprint": super::snapshot::fingerprint(&inputs).unwrap(),
        "projection_fingerprint": super::snapshot::fingerprint(&projection).unwrap(), "projection": projection });
    let snapshot = Snapshot::decode(inputs, evidence).unwrap();
    assert_eq!(snapshot.saved_projection()["historical"], "saved result");
    assert_eq!(
        snapshot.verify().unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
}

#[test]
fn remaining_and_consumed_adjustment_components_survive_storage() {
    let mut source = events();
    source.insert(
        1,
        event(
            3,
            11,
            Movement::ValueAdjustment {
                adjustment: ValueAdjustment::WriteDown {
                    target: ValueTarget::Receipt(EventId(1)),
                    amount: IsoMoney::from_decimal(dec!(20), iso::EUR),
                },
                reason: "Accepted damage assessment".into(),
            },
        ),
    );
    source.push(event(
        4,
        13,
        Movement::CustomerReturn {
            location: Location::Unlocated,
            quantity: dec!(2),
            issue: EventId(2),
        },
    ));
    let (snapshot, result) = Snapshot::calculate(Inputs::new(pool(), source, vec![])).unwrap();
    let restored = round_trip(&snapshot).verify().unwrap();
    assert_eq!(projection(&result), projection(&restored));
    assert_eq!(
        snapshot.saved_projection()["outgoing"][0]["allocations"][0]["adjustments"][0]["delta"]["amount"],
        "-10"
    );
    assert_eq!(*restored.acquisition.amount(), dec!(49));
    assert_eq!(*restored.carrying.amount(), dec!(35));
    assert!(snapshot.saved_projection()["physical"].is_array());
}

#[test]
fn instant_precision_and_large_exact_quantities_survive_storage() {
    let instant = EffectiveTime::Instant("2026-01-01T00:00:00.123456789Z".parse().unwrap());
    let mut setup = pool();
    setup.cutover = instant;
    let mut receipt = event(
        1,
        1,
        Movement::Receipt {
            location: Location::Unlocated,
            portions: vec![portion(Decimal::MAX, dec!(0))],
        },
    );
    receipt.order.time = instant;
    let (snapshot, _) = Snapshot::calculate(Inputs::new(setup, vec![receipt], vec![])).unwrap();
    let restored = round_trip(&snapshot).verify().unwrap();
    assert_eq!(restored.pool.cutover, instant);
    assert_eq!(restored.physical[&Location::Unlocated], Decimal::MAX);
}
