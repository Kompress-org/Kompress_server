use jiff::civil::Date;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use rusty_money::iso;

use super::allocation::{CostBalance, distribute};
use super::engine::replay;
use super::model::*;
use crate::column_types::money::IsoMoney;

fn date(day: i8) -> EffectiveTime {
    EffectiveTime::Date(Date::new(2026, 1, day).unwrap())
}

fn pool() -> Pool {
    Pool {
        profile_id: 1,
        item: RecordIdentity {
            table_id: 10,
            row_id: 20,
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

fn receipt(id: i64, day: i8, quantity: Decimal, amount: Decimal) -> Event {
    event(
        id,
        day,
        Movement::Receipt {
            location: Location::Unlocated,
            portions: vec![portion(quantity, amount)],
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

fn returned(id: i64, day: i8, quantity: Decimal, original: i64) -> Event {
    event(
        id,
        day,
        Movement::CustomerReturn {
            location: Location::Unlocated,
            quantity,
            issue: EventId(original),
        },
    )
}

fn correction(id: i64, receipt: i64, quantity: Decimal, amount: Decimal) -> ReceiptCostRevision {
    ReceiptCostRevision {
        id,
        receipt: EventId(receipt),
        previous_revision: None,
        portions: vec![portion(quantity, amount)],
        reason: "Accepted supplier invoice".into(),
        mode: CorrectionMode::RestateHistory,
    }
}

#[test]
fn fifo_baseline_uses_accepted_totals() {
    let result = replay(
        &pool(),
        &[
            receipt(1, 1, dec!(10), dec!(50)),
            receipt(2, 2, dec!(10), dec!(70)),
            issue(3, 3, dec!(12)),
        ],
        &[],
    )
    .unwrap();
    assert_eq!(*result.outgoing[&EventId(3)].carrying.amount(), dec!(64));
    assert_eq!(*result.carrying.amount(), dec!(56));
    assert_eq!(result.physical[&Location::Unlocated], dec!(8));
    assert_eq!(result.outgoing[&EventId(3)].allocations.len(), 2);
}

#[test]
fn rounding_conserves_every_cent_and_caps_intermediate_allocations() {
    let amounts = distribute(money(dec!(10)), &[1, 1, 1]).unwrap();
    assert_eq!(
        amounts
            .iter()
            .map(|money| *money.amount())
            .collect::<Vec<_>>(),
        vec![dec!(3.34), dec!(3.33), dec!(3.33)]
    );
    let tiny = distribute(money(dec!(0.02)), &[1, 1, 1, 1]).unwrap();
    assert_eq!(
        tiny.iter().map(|money| *money.amount()).collect::<Vec<_>>(),
        vec![dec!(0.01), dec!(0.01), dec!(0), dec!(0)]
    );
    for currency in [iso::JPY, iso::KWD] {
        let unit = if currency == iso::JPY {
            dec!(1)
        } else {
            dec!(0.001)
        };
        let amounts = distribute(IsoMoney::from_decimal(unit, currency), &[1, 1, 1]).unwrap();
        assert_eq!(
            amounts.iter().map(|value| *value.amount()).sum::<Decimal>(),
            unit
        );
    }
}

#[test]
fn fractional_quantities_and_exhaustion_are_exact() {
    let mut balance = CostBalance::new(dec!(0.3), money(dec!(10)), money(dec!(10))).unwrap();
    balance.adjust(EventId(1), money(dec!(-1))).unwrap();
    assert_eq!(*balance.take(dec!(0.1)).unwrap().0.amount(), dec!(3.34));
    assert_eq!(*balance.take(dec!(0.1)).unwrap().1.amount(), dec!(3));
    let last = balance.take(dec!(0.1)).unwrap();
    assert_eq!(*last.0.amount(), dec!(3.32));
    assert!(balance.available().is_zero());
    assert!(balance.carrying().is_zero());
    assert!(balance.acquisition().is_zero());
    assert!(balance.take(dec!(0.1)).is_err());
}

#[test]
fn large_money_allocations_use_exact_intermediates() {
    let maximum = money(Decimal::MAX);
    let mut balance = CostBalance::new(Decimal::MAX, maximum, maximum).unwrap();
    let taken = balance.take(Decimal::MAX).unwrap();
    assert_eq!(*taken.0.amount(), Decimal::MAX);
    assert!(balance.acquisition().is_zero());
    let overflow = replay(
        &pool(),
        &[
            receipt(1, 1, Decimal::MAX, dec!(1)),
            receipt(2, 2, Decimal::ONE, dec!(1)),
        ],
        &[],
    )
    .unwrap_err();
    assert_eq!(overflow.code(), tonic::Code::OutOfRange);
}

#[test]
fn late_receipt_replaces_allocations_and_preserves_original_input() {
    let original = vec![receipt(1, 10, dec!(10), dec!(70)), issue(2, 12, dec!(5))];
    let old = replay(&pool(), &original, &[]).unwrap();
    let mut corrected = original.clone();
    corrected.push(receipt(3, 5, dec!(10), dec!(50)));
    let new = replay(&pool(), &corrected, &[]).unwrap();
    assert_eq!(*old.outgoing[&EventId(2)].carrying.amount(), dec!(35));
    assert_eq!(*new.outgoing[&EventId(2)].carrying.amount(), dec!(25));
    assert_eq!(new.outgoing[&EventId(2)].allocations[0].receipt, EventId(3));
    assert_eq!(*new.carrying.amount(), dec!(95));
    assert_eq!(
        *replay(&pool(), &original, &[]).unwrap().carrying.amount(),
        dec!(35)
    );
}

#[test]
fn acquisition_cost_correction_reaches_consumed_and_remaining_units() {
    let events = [receipt(1, 1, dec!(10), dec!(50)), issue(2, 2, dec!(6))];
    let revisions = [correction(1, 1, dec!(10), dec!(60))];
    let result = replay(&pool(), &events, &revisions).unwrap();
    assert_eq!(*result.outgoing[&EventId(2)].carrying.amount(), dec!(36));
    assert_eq!(*result.carrying.amount(), dec!(24));
    let repeated = replay(&pool(), &events, &revisions).unwrap();
    assert_eq!(*repeated.carrying.amount(), dec!(24));
    assert_eq!(result.accepted_cost_revisions[&EventId(1)], 1);
}

#[test]
fn partial_finalization_keeps_unrelated_costs_provisional() {
    let estimated = CostPortion {
        quantity: dec!(10),
        total: money(dec!(50)),
        finality: CostFinality::Provisional {
            reason: "Purchase order estimate".into(),
            estimated_on: Date::new(2026, 1, 1).unwrap(),
        },
    };
    let events = [
        event(
            1,
            1,
            Movement::Receipt {
                location: Location::Unlocated,
                portions: vec![estimated.clone()],
            },
        ),
        issue(2, 2, dec!(6)),
    ];
    let old = replay(&pool(), &events, &[]).unwrap();
    assert!(old.provisional);
    assert!(old.outgoing[&EventId(2)].provisional);
    let mut revision = correction(1, 1, dec!(10), dec!(50));
    revision.portions = vec![
        portion(dec!(6), dec!(30)),
        CostPortion {
            quantity: dec!(4),
            total: money(dec!(20)),
            ..estimated
        },
    ];
    let partially_final = replay(&pool(), &events, &[revision.clone()]).unwrap();
    assert!(partially_final.provisional);
    assert!(!partially_final.outgoing[&EventId(2)].provisional);
    assert_eq!(*partially_final.carrying.amount(), dec!(20));
    let mut final_revision = correction(2, 1, dec!(10), dec!(50));
    final_revision.previous_revision = Some(1);
    let finalized = replay(&pool(), &events, &[revision, final_revision]).unwrap();
    assert!(!finalized.provisional);
    assert!(!finalized.outgoing[&EventId(2)].provisional);
    assert_eq!(*finalized.outgoing[&EventId(2)].carrying.amount(), dec!(30));
}

#[test]
fn stale_duplicate_and_quantity_changing_cost_revisions_fail() {
    let events = [receipt(1, 1, dec!(10), dec!(50))];
    let revision = correction(1, 1, dec!(10), dec!(60));
    assert!(replay(&pool(), &events, &[revision.clone(), revision.clone()]).is_err());
    let mut stale = correction(2, 1, dec!(10), dec!(70));
    stale.previous_revision = Some(9);
    assert!(replay(&pool(), &events, &[revision, stale]).is_err());
    assert!(replay(&pool(), &events, &[correction(1, 1, dec!(11), dec!(60))]).is_err());
}

#[test]
fn return_tracks_replaced_delivery_allocations_after_backdating() {
    let mut events = vec![
        receipt(1, 10, dec!(10), dec!(70)),
        issue(2, 12, dec!(5)),
        returned(3, 15, dec!(2), 2),
    ];
    let old = replay(&pool(), &events, &[]).unwrap();
    assert_eq!(*old.carrying.amount(), dec!(49));
    events.push(receipt(4, 5, dec!(10), dec!(50)));
    let corrected = replay(&pool(), &events, &[]).unwrap();
    let returned = corrected
        .layers
        .iter()
        .find(|layer| layer.id.incoming == EventId(3))
        .unwrap();
    assert_eq!(returned.receipt, EventId(4));
    assert_eq!(*returned.balance.carrying().amount(), dec!(10));
    assert_eq!(returned.available_from.time, date(15));
}

#[test]
fn returns_restore_corrected_cost_and_cannot_exceed_original_delivery() {
    let mut events = vec![
        receipt(1, 1, dec!(10), dec!(50)),
        issue(2, 2, dec!(6)),
        returned(3, 3, dec!(2), 2),
    ];
    let corrected = replay(&pool(), &events, &[correction(1, 1, dec!(10), dec!(60))]).unwrap();
    assert_eq!(*corrected.carrying.amount(), dec!(36));
    events.push(returned(4, 4, dec!(5), 2));
    assert!(
        replay(&pool(), &events, &[])
            .unwrap_err()
            .message()
            .contains("net returnable")
    );
}

#[test]
fn return_fifo_age_is_the_return_date() {
    let result = replay(
        &pool(),
        &[
            receipt(1, 1, dec!(1), dec!(5)),
            issue(2, 2, dec!(1)),
            receipt(3, 3, dec!(1), dec!(9)),
            returned(4, 4, dec!(1), 2),
            issue(5, 5, dec!(1)),
        ],
        &[],
    )
    .unwrap();
    assert_eq!(*result.outgoing[&EventId(5)].carrying.amount(), dec!(9));
    assert_eq!(*result.carrying.amount(), dec!(5));
}

#[test]
fn returned_stock_does_not_exist_before_the_return() {
    let error = replay(
        &pool(),
        &[
            receipt(1, 1, dec!(1), dec!(5)),
            issue(2, 2, dec!(1)),
            returned(3, 4, dec!(1), 2),
            issue(4, 3, dec!(1)),
        ],
        &[],
    )
    .unwrap_err();
    assert!(error.message().contains("2026-01-03"));
    assert!(error.message().contains("missing 1 kg"));
}

fn site(row_id: i64) -> Location {
    Location::Site(RecordIdentity {
        table_id: 30,
        row_id,
    })
}

#[test]
fn transfer_preserves_fifo_and_partial_arrival_conserves_stock() {
    let events = [
        event(
            1,
            1,
            Movement::Receipt {
                location: site(1),
                portions: vec![portion(dec!(10), dec!(50))],
            },
        ),
        event(
            2,
            2,
            Movement::Dispatch {
                from: site(1),
                to: site(2),
                quantity: dec!(8),
            },
        ),
        event(
            3,
            3,
            Movement::Arrival {
                dispatch: EventId(2),
                quantity: dec!(3),
            },
        ),
        event(
            4,
            4,
            Movement::Issue {
                location: site(2),
                quantity: dec!(2),
                kind: OutgoingKind::Delivery,
            },
        ),
    ];
    let result = replay(&pool(), &events, &[]).unwrap();
    assert_eq!(result.physical[&site(1)], dec!(2));
    assert_eq!(result.physical[&site(2)], dec!(1));
    assert_eq!(result.physical[&Location::InTransit(EventId(2))], dec!(5));
    assert_eq!(*result.carrying.amount(), dec!(40));
    assert_eq!(
        result.outgoing[&EventId(4)].allocations[0].receipt,
        EventId(1)
    );
    let mut excess = events.to_vec();
    excess.push(event(
        5,
        5,
        Movement::Arrival {
            dispatch: EventId(2),
            quantity: dec!(6),
        },
    ));
    assert!(replay(&pool(), &excess, &[]).is_err());
}

#[test]
fn financial_pool_is_shared_but_physical_availability_is_local() {
    let mut events = vec![
        event(
            1,
            1,
            Movement::Receipt {
                location: site(1),
                portions: vec![portion(dec!(10), dec!(50))],
            },
        ),
        event(
            2,
            2,
            Movement::Receipt {
                location: site(2),
                portions: vec![portion(dec!(10), dec!(70))],
            },
        ),
        event(
            3,
            3,
            Movement::Issue {
                location: site(2),
                quantity: dec!(5),
                kind: OutgoingKind::Delivery,
            },
        ),
    ];
    let result = replay(&pool(), &events, &[]).unwrap();
    assert_eq!(*result.outgoing[&EventId(3)].carrying.amount(), dec!(25));
    events.push(event(
        4,
        4,
        Movement::Issue {
            location: site(2),
            quantity: dec!(6),
            kind: OutgoingKind::Delivery,
        },
    ));
    assert!(
        replay(&pool(), &events, &[])
            .unwrap_err()
            .message()
            .contains("physical shortage")
    );
}

#[test]
fn supplier_return_cannot_remove_an_exhausted_original_layer() {
    let mut events = vec![
        receipt(1, 1, dec!(1), dec!(5)),
        issue(2, 2, dec!(1)),
        receipt(3, 3, dec!(3), dec!(21)),
    ];
    events.push(event(
        4,
        4,
        Movement::SupplierReturn {
            location: Location::Unlocated,
            quantity: dec!(1),
            receipt: EventId(1),
            policy: SupplierReturnPolicy::OriginalReceiptAvailableCost,
        },
    ));
    assert!(
        replay(&pool(), &events, &[])
            .unwrap_err()
            .message()
            .contains("eligible cost layers")
    );
    events[3].movement = Movement::SupplierReturn {
        location: Location::Unlocated,
        quantity: dec!(1),
        receipt: EventId(1),
        policy: SupplierReturnPolicy::PoolFifo,
    };
    assert_eq!(
        *replay(&pool(), &events, &[]).unwrap().outgoing[&EventId(4)]
            .carrying
            .amount(),
        dec!(7)
    );
    events.push(event(5, 5, events[3].movement.clone()));
    assert!(
        replay(&pool(), &events, &[])
            .unwrap_err()
            .message()
            .contains("original received quantity")
    );
}

#[test]
fn count_uses_effective_quantity_and_requires_a_surplus_cost() {
    let mut events = vec![
        receipt(1, 1, dec!(10), dec!(50)),
        event(
            2,
            3,
            Movement::StockCount {
                location: Location::Unlocated,
                counted: dec!(8),
                surplus: None,
            },
        ),
    ];
    let result = replay(&pool(), &events, &[]).unwrap();
    assert_eq!(*result.outgoing[&EventId(2)].carrying.amount(), dec!(10));
    events.push(issue(3, 2, dec!(4)));
    assert!(
        replay(&pool(), &events, &[])
            .unwrap_err()
            .message()
            .contains("explicit accepted cost")
    );
    events[1].movement = Movement::StockCount {
        location: Location::Unlocated,
        counted: dec!(8),
        surplus: Some(portion(dec!(2), dec!(12))),
    };
    let corrected = replay(&pool(), &events, &[]).unwrap();
    assert_eq!(*corrected.carrying.amount(), dec!(42));
    assert_eq!(corrected.physical[&Location::Unlocated], dec!(8));
}

#[test]
fn opening_retains_old_order_but_starts_at_cutover() {
    let mut settings = pool();
    settings.cutover = date(10);
    let events = [
        event(
            2,
            10,
            Movement::Opening {
                location: Location::Unlocated,
                portions: vec![portion(dec!(5), dec!(25))],
                acquisition_order: EffectiveOrder {
                    time: date(2),
                    sequence: 1,
                    event: EventId(2),
                },
                mode: OpeningMode::AttachExistingQuantity,
            },
        ),
        receipt(1, 10, dec!(5), dec!(35)),
        issue(3, 11, dec!(5)),
    ];
    let result = replay(&settings, &events, &[]).unwrap();
    assert_eq!(*result.outgoing[&EventId(3)].carrying.amount(), dec!(25));
    let revision = correction(1, 2, dec!(5), dec!(30));
    assert!(replay(&settings, &events, &[revision.clone()]).is_err());
    let revised = ReceiptCostRevision {
        mode: CorrectionMode::CorrectOpening,
        ..revision
    };
    assert_eq!(
        *replay(&settings, &events, &[revised]).unwrap().outgoing[&EventId(3)]
            .carrying
            .amount(),
        dec!(30)
    );
    assert!(replay(&settings, &[receipt(1, 9, dec!(1), dec!(1))], &[]).is_err());
}

#[test]
fn zero_cost_is_explicit_missing_and_invalid_costs_fail() {
    let result = replay(
        &pool(),
        &[receipt(1, 1, dec!(1), dec!(0)), issue(2, 2, dec!(1))],
        &[],
    )
    .unwrap();
    assert!(result.outgoing[&EventId(2)].carrying.is_zero());
    assert!(!result.outgoing[&EventId(2)].provisional);
    assert!(
        replay(
            &pool(),
            &[event(
                1,
                1,
                Movement::Receipt {
                    location: Location::Unlocated,
                    portions: vec![]
                }
            )],
            &[]
        )
        .is_err()
    );
    assert!(replay(&pool(), &[receipt(1, 1, dec!(1), dec!(-1))], &[]).is_err());
    let foreign = portion(dec!(1), dec!(1));
    assert!(
        replay(
            &pool(),
            &[event(
                1,
                1,
                Movement::Receipt {
                    location: Location::Unlocated,
                    portions: vec![CostPortion {
                        total: IsoMoney::from_decimal(dec!(1), iso::USD),
                        ..foreign
                    }]
                }
            )],
            &[]
        )
        .is_err()
    );
}

#[test]
fn fractional_minor_unit_cost_is_preserved_when_stock_is_exhausted() {
    let result = replay(
        &pool(),
        &[receipt(1, 1, dec!(1), dec!(1.001)), issue(2, 2, dec!(1))],
        &[],
    )
    .unwrap();
    assert_eq!(result.outgoing[&EventId(2)].carrying, money(dec!(1.001)));
}

#[test]
fn effective_order_is_stable_independent_of_input_order() {
    let mut events = vec![
        receipt(1, 1, dec!(2), dec!(10)),
        receipt(2, 1, dec!(2), dec!(14)),
        issue(3, 1, dec!(3)),
    ];
    events[0].order.sequence = 2;
    events[1].order.sequence = 1;
    let first = replay(&pool(), &events, &[]).unwrap();
    events.reverse();
    let second = replay(&pool(), &events, &[]).unwrap();
    assert_eq!(*first.outgoing[&EventId(3)].carrying.amount(), dec!(19));
    assert_eq!(
        first.outgoing[&EventId(3)].carrying.amount(),
        second.outgoing[&EventId(3)].carrying.amount()
    );
}

#[test]
fn timestamp_precision_is_preserved_and_never_inferred_from_dates() {
    let mut settings = pool();
    settings.cutover = EffectiveTime::Instant("2026-01-01T08:00:00Z".parse().unwrap());
    assert!(replay(&settings, &[receipt(1, 1, dec!(1), dec!(5))], &[]).is_err());
    let mut incoming = receipt(1, 1, dec!(1), dec!(5));
    incoming.order.time = settings.cutover;
    let mut outgoing = issue(2, 1, dec!(1));
    outgoing.order.time = EffectiveTime::Instant("2026-01-01T08:00:00.000000001Z".parse().unwrap());
    assert!(
        replay(&settings, &[outgoing, incoming], &[])
            .unwrap()
            .carrying
            .is_zero()
    );
}

fn write_down(id: i64, day: i8, amount: Decimal) -> Event {
    event(
        id,
        day,
        Movement::ValueAdjustment {
            adjustment: ValueAdjustment::WriteDown {
                target: ValueTarget::Pool,
                amount: money(amount),
            },
            reason: "Accepted damage assessment".into(),
        },
    )
}

fn reverse_write_down(id: i64, day: i8, original: i64, amount: Decimal) -> Event {
    event(
        id,
        day,
        Movement::ValueAdjustment {
            adjustment: ValueAdjustment::ReverseWriteDown {
                original: EventId(original),
                amount: money(amount),
            },
            reason: "Accepted reversal of prior assessment".into(),
        },
    )
}

#[test]
fn write_down_changes_carrying_value_without_changing_quantity_or_acquisition() {
    let events = [
        receipt(1, 1, dec!(10), dec!(50)),
        write_down(2, 2, dec!(10)),
        issue(3, 3, dec!(6)),
    ];
    let result = replay(&pool(), &events, &[]).unwrap();
    assert_eq!(*result.outgoing[&EventId(3)].acquisition.amount(), dec!(30));
    assert_eq!(*result.outgoing[&EventId(3)].carrying.amount(), dec!(24));
    assert_eq!(*result.acquisition.amount(), dec!(20));
    assert_eq!(*result.carrying.amount(), dec!(16));
    assert_eq!(result.physical[&Location::Unlocated], dec!(4));
    assert_eq!(
        *result.outgoing[&EventId(3)].allocations[0].adjustments[&EventId(2)].amount(),
        dec!(-6)
    );
}

#[test]
fn write_down_reversal_is_limited_to_unconsumed_amount() {
    let mut events = vec![
        receipt(1, 1, dec!(10), dec!(50)),
        write_down(2, 2, dec!(10)),
        issue(3, 3, dec!(6)),
    ];
    events.push(reverse_write_down(4, 4, 2, dec!(5)));
    assert!(
        replay(&pool(), &events, &[])
            .unwrap_err()
            .message()
            .contains("remaining in available stock")
    );
    events[3] = reverse_write_down(4, 4, 2, dec!(4));
    let result = replay(&pool(), &events, &[]).unwrap();
    assert_eq!(*result.carrying.amount(), dec!(20));
    assert_eq!(*result.outgoing[&EventId(3)].carrying.amount(), dec!(24));
    events.push(reverse_write_down(5, 5, 2, dec!(0.01)));
    assert!(replay(&pool(), &events, &[]).is_err());
}

#[test]
fn customer_return_preserves_write_down_and_restores_its_reversible_amount() {
    let result = replay(
        &pool(),
        &[
            receipt(1, 1, dec!(10), dec!(50)),
            write_down(2, 2, dec!(10)),
            issue(3, 3, dec!(10)),
            returned(4, 4, dec!(2), 3),
            reverse_write_down(5, 5, 2, dec!(2)),
        ],
        &[],
    )
    .unwrap();
    assert_eq!(*result.carrying.amount(), dec!(10));
    assert_eq!(*result.acquisition.amount(), dec!(10));
    assert_eq!(result.physical[&Location::Unlocated], dec!(2));
}

#[test]
fn cost_component_rounding_conserves_value_for_small_adjusted_layers() {
    for acquisition_cents in 0..=8 {
        for increase_cents in 0..=4 {
            for decrease_cents in 0..=acquisition_cents + increase_cents {
                let acquired = Decimal::new(acquisition_cents, 2);
                let increase = Decimal::new(increase_cents, 2);
                let decrease = Decimal::new(decrease_cents, 2);
                // Add gains first so every accepted intermediate carrying amount is valid.
                let mut balance =
                    CostBalance::new(dec!(3), money(acquired), money(acquired)).unwrap();
                balance.adjust(EventId(2), money(increase)).unwrap();
                balance.adjust(EventId(1), money(-decrease)).unwrap();
                let mut acquired_sum = Decimal::ZERO;
                let mut carrying_sum = Decimal::ZERO;
                for _ in 0..3 {
                    let cost = balance.take_with_evidence(dec!(1)).unwrap();
                    let adjustment = cost
                        .adjustments
                        .values()
                        .map(|amount| *amount.amount())
                        .sum::<Decimal>();
                    assert_eq!(
                        *cost.acquisition.amount() + adjustment,
                        *cost.carrying.amount()
                    );
                    assert!(*cost.carrying.amount() >= Decimal::ZERO);
                    let restored = CostBalance::from_slice(dec!(1), &cost).unwrap();
                    assert_eq!(restored.carrying().amount(), cost.carrying.amount());
                    acquired_sum += *cost.acquisition.amount();
                    carrying_sum += *cost.carrying.amount();
                }
                assert_eq!(acquired_sum, acquired);
                assert_eq!(carrying_sum, acquired + increase - decrease);
                assert!(balance.carrying().is_zero());
                assert!(balance.remaining_reduction(EventId(1)).is_zero());
            }
        }
    }
}

#[test]
fn value_adjustment_rejects_negative_carrying_value_and_currency_mismatch() {
    assert!(
        replay(
            &pool(),
            &[receipt(1, 1, dec!(1), dec!(5)), write_down(2, 2, dec!(6))],
            &[]
        )
        .is_err()
    );
    let foreign = event(
        2,
        2,
        Movement::ValueAdjustment {
            adjustment: ValueAdjustment::Change {
                target: ValueTarget::Pool,
                delta: IsoMoney::from_decimal(dec!(1), iso::USD),
                basis: AllocationBasis::Quantity,
            },
            reason: "Explicit value change".into(),
        },
    );
    assert!(replay(&pool(), &[receipt(1, 1, dec!(1), dec!(5)), foreign], &[]).is_err());
}

#[test]
fn correction_impact_reports_cost_delta_without_reposting_quantity() {
    let events = [receipt(1, 1, dec!(10), dec!(50)), issue(2, 2, dec!(6))];
    let before = replay(&pool(), &events, &[]).unwrap();
    let after = replay(&pool(), &events, &[correction(1, 1, dec!(10), dec!(60))]).unwrap();
    let impact = super::impact::compare(&before, &after).unwrap();
    assert!(impact.physical.is_empty());
    assert_eq!(impact.movements.len(), 1);
    assert_eq!(*impact.movements[0].carrying_delta.amount(), dec!(6));
    assert_eq!(*impact.remaining_carrying_delta.amount(), dec!(4));
    assert_eq!(*impact.remaining_before.carrying.amount(), dec!(20));
    assert_eq!(*impact.remaining_after.carrying.amount(), dec!(24));
}

#[test]
fn correction_impact_keeps_equal_cost_allocation_changes_visible() {
    let mut events = vec![receipt(1, 10, dec!(10), dec!(50)), issue(2, 12, dec!(5))];
    let before = replay(&pool(), &events, &[]).unwrap();
    events.push(receipt(3, 5, dec!(10), dec!(50)));
    let after = replay(&pool(), &events, &[]).unwrap();
    let impact = super::impact::compare(&before, &after).unwrap();
    assert_eq!(impact.movements.len(), 1);
    assert!(impact.movements[0].allocation_changed);
    assert!(impact.movements[0].carrying_delta.is_zero());
    assert_eq!(impact.physical[0].delta, dec!(10));
    let mut other_profile = pool();
    other_profile.profile_id = 2;
    let foreign = replay(&other_profile, &events, &[]).unwrap();
    assert!(super::impact::compare(&before, &foreign).is_err());
}

#[test]
fn acquisition_charge_allocation_conserves_total_and_records_selected_basis() {
    use super::acquisition::{
        AcquisitionBasis, AcquisitionTarget, ChargeAllocation, allocate_charge,
    };
    let targets = vec![
        AcquisitionTarget {
            receipt_portion: LayerId {
                incoming: EventId(2),
                portion: 0,
            },
            accepted_revision: Some(4),
            quantity: dec!(1),
            accepted_total: money(dec!(30)),
        },
        AcquisitionTarget {
            receipt_portion: LayerId {
                incoming: EventId(1),
                portion: 0,
            },
            accepted_revision: None,
            quantity: dec!(3),
            accepted_total: money(dec!(10)),
        },
    ];
    let quantity = allocate_charge(
        money(dec!(8)),
        &targets,
        &ChargeAllocation::Proportional(AcquisitionBasis::Quantity),
    )
    .unwrap();
    assert_eq!(quantity[0].receipt, EventId(1));
    assert_eq!(*quantity[0].delta.amount(), dec!(6));
    assert_eq!(*quantity[1].delta.amount(), dec!(2));
    assert_eq!(*quantity[0].corrected_total.amount(), dec!(16));
    let value = allocate_charge(
        money(dec!(-8)),
        &targets,
        &ChargeAllocation::Proportional(AcquisitionBasis::AcceptedValue),
    )
    .unwrap();
    assert_eq!(*value[0].delta.amount(), dec!(-2));
    assert_eq!(*value[1].delta.amount(), dec!(-6));
    assert_eq!(*value[1].corrected_total.amount(), dec!(24));
    let reversed = targets.into_iter().rev().collect::<Vec<_>>();
    let again = allocate_charge(
        money(dec!(8)),
        &reversed,
        &ChargeAllocation::Proportional(AcquisitionBasis::Quantity),
    )
    .unwrap();
    assert_eq!(again[0].delta.amount(), quantity[0].delta.amount());
}

#[test]
fn acquisition_charge_consumes_zero_weight_allocations_in_target_order() {
    use super::acquisition::{
        AcquisitionBasis, AcquisitionTarget, ChargeAllocation, allocate_charge,
    };
    let targets = [dec!(0), dec!(1), dec!(1)]
        .into_iter()
        .enumerate()
        .map(|(index, value)| AcquisitionTarget {
            receipt_portion: LayerId {
                incoming: EventId(index as i64 + 1),
                portion: 0,
            },
            accepted_revision: None,
            quantity: dec!(1),
            accepted_total: money(value),
        })
        .collect::<Vec<_>>();
    let changes = allocate_charge(
        money(dec!(10)),
        &targets,
        &ChargeAllocation::Proportional(AcquisitionBasis::AcceptedValue),
    )
    .unwrap();
    assert_eq!(
        changes.iter().map(|change| *change.delta.amount()).collect::<Vec<_>>(),
        vec![dec!(0), dec!(5), dec!(5)]
    );
}

#[test]
fn explicit_acquisition_charge_rejects_unbalanced_duplicate_and_excess_reductions() {
    use super::acquisition::{
        AcquisitionBasis, AcquisitionTarget, ChargeAllocation, allocate_charge,
    };
    let id = LayerId {
        incoming: EventId(1),
        portion: 0,
    };
    let target = AcquisitionTarget {
        receipt_portion: id,
        accepted_revision: None,
        quantity: dec!(10),
        accepted_total: money(dec!(50)),
    };
    let supplied = ChargeAllocation::Explicit(vec![(id, money(dec!(10)))]);
    let accepted = allocate_charge(money(dec!(10)), &[target.clone()], &supplied).unwrap();
    assert_eq!(*accepted[0].corrected_total.amount(), dec!(60));
    assert!(allocate_charge(money(dec!(9)), &[target.clone()], &supplied).is_err());
    assert!(
        allocate_charge(
            money(dec!(10)),
            &[target.clone(), target.clone()],
            &ChargeAllocation::Explicit(vec![(id, money(dec!(5))), (id, money(dec!(5)))])
        )
        .is_err()
    );
    assert!(
        allocate_charge(
            money(dec!(-51)),
            &[target],
            &ChargeAllocation::Proportional(AcquisitionBasis::Quantity)
        )
        .is_err()
    );
}

#[test]
fn replay_failure_carries_the_failing_event_identity() {
    let events = vec![receipt(41, 1, dec!(2), dec!(10)), issue(73, 2, dec!(3))];
    let error = super::engine::replay_attributed(&pool(), &events, &[]).unwrap_err();
    assert_eq!(error.event, Some(EventId(73)));
    assert_eq!(
        error.reason,
        super::engine::ReplayFailureReason::InsufficientStock
    );
    assert!(error.status.message().contains("physical shortage"));
    let warning = super::api::visible_warning(
        error.reason.into(),
        vec![common::proto::kompress::inventory_valuation::WarningTarget {
            role: common::proto::kompress::inventory_valuation::WarningTargetRole::FailedDocument
                as i32,
            availability:
                common::proto::kompress::inventory_valuation::WarningTargetAvailability::Available
                    as i32,
            record: Some(common::proto::kompress::inventory_valuation::SourceRecord {
                table: Some(
                    common::proto::kompress::inventory_valuation::TableReference {
                        id: "30".into(),
                        profile_name: "erp".into(),
                        name: "deliveries".into(),
                    },
                ),
                row_id: "40".into(),
                accepted_revision: "1".into(),
            }),
        }],
    );
    assert!(error.status.message().contains("10/20"));
    assert_eq!(
        warning.problem,
        "This movement exceeds the available stock with eligible costs."
    );
    assert!(!serde_json::to_string(&warning).unwrap().contains("10/20"));
}
