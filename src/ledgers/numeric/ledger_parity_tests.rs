//! Parity with the ledger before the money/quantity split: every posting gives
//! the same validation result, written amounts and balance as `legacy_oracle`.

use super::*;
use crate::column_types::money::money_from_decimal;
use crate::ledgers::numeric::QuantityKind;
use crate::ledgers::numeric::legacy_oracle::{self as old, QuantityAmount, outcome};
use rust_decimal_macros::dec;

/// The pure part of `post_in_transaction` for an already prepared posting.
fn posted<A: LedgerValue>(
    post: LedgerPost<A>,
    previous: Option<A>,
    wrap: fn(A) -> QuantityAmount,
) -> Result<old::Posted, Status> {
    let previous = previous.unwrap_or_else(|| post.change.amount().zero());
    let (subtract, add, balance) = apply_change(previous, post.change)?;
    Ok((
        post.quantity_type,
        post.unit,
        subtract.map(wrap),
        add.map(wrap),
        wrap(balance),
    ))
}

/// Posts one quantity change through the split ledger and the old one.
fn same_quantity_post(
    (profile, name, unit): (&str, &str, &str),
    kind: QuantityKind,
    add: bool,
    amount: Decimal,
    before: Option<Decimal>,
) {
    let change = if add {
        QuantityChange::Add(amount)
    } else {
        QuantityChange::Subtract(amount)
    };
    let new = quantity_post(QuantityEntry {
        source: None,
        corrects_entry_id: None,
        profile_name: profile.to_string(),
        name: name.to_string(),
        kind,
        unit: unit.to_string(),
        change,
    })
    .and_then(|post| posted(post, before, QuantityAmount::Quantity));
    let amount = QuantityAmount::Quantity(amount);
    let old = old::post(
        before.map(QuantityAmount::Quantity),
        old::PostQuantityEntry {
            profile_name: profile.to_string(),
            name: name.to_string(),
            quantity_type: QuantityType::from_code(kind.code()).unwrap(),
            unit: unit.to_string(),
            change: if add {
                old::QuantityChange::Add(amount)
            } else {
                old::QuantityChange::Subtract(amount)
            },
        },
    );
    assert_eq!(
        outcome(new),
        outcome(old),
        "{profile:?} {name:?} {unit:?} {kind:?} add={add} {amount:?} {before:?}"
    );
}

/// Posts one money change through the split ledger and the old one.
fn same_money_post(
    (profile, name): (&str, &str),
    add: bool,
    amount: IsoMoney,
    before: Option<IsoMoney>,
) {
    let change = if add {
        MoneyChange::Add(amount)
    } else {
        MoneyChange::Subtract(amount)
    };
    let new = money_post(MoneyEntry {
        source: None,
        corrects_entry_id: None,
        profile_name: profile.to_string(),
        name: name.to_string(),
        change,
    })
    .and_then(|post| posted(post, before, QuantityAmount::Money));
    let unit = amount.currency().iso_alpha_code.to_string();
    let amount = QuantityAmount::Money(amount);
    let old = old::post(
        before.map(QuantityAmount::Money),
        old::PostQuantityEntry {
            profile_name: profile.to_string(),
            name: name.to_string(),
            quantity_type: QuantityType::Money,
            unit,
            change: if add {
                old::QuantityChange::Add(amount)
            } else {
                old::QuantityChange::Subtract(amount)
            },
        },
    );
    assert_eq!(
        outcome(new),
        outcome(old),
        "{profile:?} {name:?} add={add} {amount:?} {before:?}"
    );
}

fn money_amounts() -> Vec<(&'static str, Decimal)> {
    let mut amounts = Vec::new();
    for currency in ["EUR", "JPY", "KWD"] {
        for amount in [
            dec!(0),
            dec!(-1),
            dec!(2),
            dec!(2.5),
            dec!(2.50),
            dec!(2.501),
            dec!(2.5011),
            dec!(0.001),
        ] {
            amounts.push((currency, amount));
        }
    }
    amounts
}

#[test]
fn quantity_validation_matches_the_previous_ledger() {
    let long_name = "n".repeat(129);
    let long_unit = "u".repeat(33);
    for profile in ["", "profile"] {
        for name in ["stock", "", " stock", long_name.as_str()] {
            for unit in ["kg", "", "kg ", long_unit.as_str()] {
                for kind in [QuantityKind::Integer, QuantityKind::Decimal] {
                    for amount in [dec!(0), dec!(-1), dec!(1), dec!(2.5), dec!(0.001)] {
                        same_quantity_post((profile, name, unit), kind, true, amount, None);
                    }
                }
            }
        }
    }
}

#[test]
fn quantity_balances_match_the_previous_ledger() {
    let large = dec!(792281625142643375935439503.35);
    for kind in [QuantityKind::Integer, QuantityKind::Decimal] {
        for amount in [dec!(1), dec!(2.5), dec!(0.001), dec!(0.01), large] {
            for add in [true, false] {
                for before in [None, Some(dec!(10)), Some(dec!(-3.25)), Some(large)] {
                    same_quantity_post(("profile", "stock", "kg"), kind, add, amount, before);
                }
            }
        }
    }
}

#[test]
fn money_validation_matches_the_previous_ledger() {
    let long_name = "n".repeat(129);
    for profile in ["", "profile"] {
        for name in ["cash", "", " cash", long_name.as_str()] {
            for (currency, amount) in money_amounts() {
                let amount = money_from_decimal(amount, currency).unwrap();
                same_money_post((profile, name), true, amount, None);
            }
        }
    }
}

#[test]
fn money_balances_match_the_previous_ledger() {
    let large = dec!(792281625142643375935439503.35);
    for (currency, amount) in money_amounts() {
        let money = |value| money_from_decimal(value, currency).unwrap();
        for add in [true, false] {
            for before in [None, Some(dec!(10)), Some(dec!(-3.25)), Some(large)] {
                same_money_post(("profile", "cash"), add, money(amount), before.map(money));
            }
        }
    }
}
