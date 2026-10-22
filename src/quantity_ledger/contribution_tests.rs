use super::*;
use crate::column_types::money::money_from_decimal;
use crate::quantity_ledger::legacy_oracle::{self as old, outcome};
use rust_decimal_macros::dec;

fn old_amount(amount: ScriptLedgerAmount) -> old::QuantityAmount {
    match amount {
        ScriptLedgerAmount::Quantity(value) => old::QuantityAmount::Quantity(value),
        ScriptLedgerAmount::Money(money) => old::QuantityAmount::Money(money),
    }
}

fn old_contribution(contribution: &Contribution) -> old::QuantityAmount {
    match contribution {
        Contribution::Money(money) => old::QuantityAmount::Money(*money),
        Contribution::Quantity { amount, .. } => old::QuantityAmount::Quantity(*amount),
    }
}

/// The change `apply_delta` posts for `delta`, in the old representation;
/// `None` when it posts nothing.
fn posted_change(delta: &Contribution) -> Option<old::QuantityChange> {
    if delta.is_zero() {
        return None;
    }
    Some(match delta {
        Contribution::Money(amount) => match MoneyChange::from_signed(*amount) {
            MoneyChange::Add(money) => {
                old::QuantityChange::Add(old::QuantityAmount::Money(money))
            }
            MoneyChange::Subtract(money) => {
                old::QuantityChange::Subtract(old::QuantityAmount::Money(money))
            }
        },
        Contribution::Quantity { amount, .. } => match QuantityChange::from_signed(*amount) {
            QuantityChange::Add(value) => {
                old::QuantityChange::Add(old::QuantityAmount::Quantity(value))
            }
            QuantityChange::Subtract(value) => {
                old::QuantityChange::Subtract(old::QuantityAmount::Quantity(value))
            }
        },
    })
}

#[test]
fn script_targets_match_the_previous_resolution() {
    let eur = money_from_decimal(dec!(2.50), "EUR").unwrap();
    let usd = money_from_decimal(dec!(2.50), "USD").unwrap();
    let amounts = [
        ScriptLedgerAmount::Quantity(dec!(2)),
        ScriptLedgerAmount::Quantity(dec!(0.5)),
        ScriptLedgerAmount::Money(eur),
        ScriptLedgerAmount::Money(usd),
    ];
    for field_type in [
        FieldType::Int, FieldType::BigInt, FieldType::Numeric, FieldType::Money, FieldType::Text,
    ] {
        for currency in [None, Some("EUR"), Some("USD"), Some("kg")] {
            for amount in amounts {
                let new = quantity_metadata(&column(field_type.clone()), currency, amount).map(
                    |contribution| {
                        (
                            contribution.quantity_type(),
                            contribution.unit().to_string(),
                            old_contribution(&contribution),
                        )
                    },
                );
                let old =
                    old::quantity_metadata(&column(field_type.clone()), currency, old_amount(amount))
                        .map(|(quantity_type, unit)| (quantity_type, unit, old_amount(amount)));
                assert_eq!(
                    outcome(new),
                    outcome(old),
                    "{field_type} {currency:?} {amount:?}"
                );
            }
        }
    }
}

#[test]
fn reconciliation_matches_the_previous_contributions() {
    let values = [dec!(-2.5), dec!(-1), dec!(0), dec!(1), dec!(2.5), dec!(3)];
    for (field_type, currency) in [
        (FieldType::Money, Some("EUR")), (FieldType::Numeric, None), (FieldType::Int, None),
    ] {
        let script_amount = |value| match currency {
            Some(code) => ScriptLedgerAmount::Money(money_from_decimal(value, code).unwrap()),
            None => ScriptLedgerAmount::Quantity(value),
        };
        let resolve = |value| {
            quantity_metadata(&column(field_type.clone()), currency, script_amount(value)).unwrap()
        };
        for value in values {
            // The previous run's stored signed amount, for either operation.
            for previous in values {
                let (target, stored) = (resolve(value), resolve(previous));
                let quantity_type = target.quantity_type();
                let unit = target.unit().to_string();
                let (old_value, old_stored) =
                    (old_amount(script_amount(value)), old_amount(script_amount(previous)));
                for subtract in [false, true] {
                    let signed = if subtract {
                        target.negate()
                    } else {
                        target.clone()
                    };
                    let new = signed.subtract(&stored).map(|delta| posted_change(&delta));
                    let old = if subtract {
                        old::negate(old_value, quantity_type, &unit)
                    } else {
                        Ok(old_value)
                    }
                    .and_then(|signed| old::subtract(signed, old_stored, quantity_type, &unit))
                    .and_then(|delta| old::delta_change(delta, quantity_type, &unit));
                    assert_eq!(
                        outcome(new),
                        outcome(old),
                        "{field_type} {value} after {previous} subtract={subtract}"
                    );
                }
                let old_reversal = old::negate(old_stored, quantity_type, &unit)
                    .and_then(|delta| old::delta_change(delta, quantity_type, &unit));
                assert_eq!(
                    Ok(posted_change(&stored.negate())),
                    outcome(old_reversal),
                    "{field_type} reversing {previous}"
                );
            }
        }
    }
}

fn column(field_type: FieldType) -> ColumnDeclaration {
    ColumnDeclaration::new("stock", field_type)
}

#[test]
fn script_boundary_selects_one_typed_ledger() {
    let money = money_from_decimal(dec!(2.50), "EUR").unwrap();
    for field_type in [FieldType::Int, FieldType::BigInt, FieldType::Numeric] {
        assert!(
            quantity_metadata(
                &column(field_type.clone()),
                None,
                ScriptLedgerAmount::Money(money),
            )
            .is_err()
        );
        let contribution = quantity_metadata(
            &column(field_type.clone()),
            None,
            ScriptLedgerAmount::Quantity(dec!(2)),
        )
        .unwrap();
        assert!(matches!(
            contribution,
            Contribution::Quantity { amount, .. } if amount == dec!(2)
        ));
    }
    let contribution = quantity_metadata(
        &column(FieldType::Money),
        Some("EUR"),
        ScriptLedgerAmount::Money(money),
    )
    .unwrap();
    assert!(matches!(contribution, Contribution::Money(value) if value == money));
    for currency in [None, Some("USD"), Some("kg")] {
        assert!(
            quantity_metadata(
                &column(FieldType::Money),
                currency,
                ScriptLedgerAmount::Money(money),
            )
            .is_err()
        );
    }
    assert!(
        quantity_metadata(
            &column(FieldType::Money),
            Some("EUR"),
            ScriptLedgerAmount::Quantity(dec!(2)),
        )
        .is_err()
    );
}

#[test]
fn contribution_deltas_keep_typed_arithmetic() {
    let money = money_from_decimal(dec!(2.50), "EUR").unwrap();
    let contribution = Contribution::Money(money);
    assert!(matches!(contribution.negate(), Contribution::Money(value) if value == -money));
    assert!(contribution.subtract(&contribution).unwrap().is_zero());
    let quantity = Contribution::Quantity {
        kind: QuantityKind::Decimal,
        unit: "unit".to_string(),
        amount: dec!(2.50),
    };
    assert!(quantity.subtract(&quantity).unwrap().is_zero());
    assert!(quantity.subtract(&contribution).is_err());
    let other_currency = Contribution::Money(money_from_decimal(dec!(2.50), "USD").unwrap());
    assert!(contribution.subtract(&other_currency).is_err());
    let large = Contribution::Quantity {
        kind: QuantityKind::Decimal,
        unit: "unit".to_string(),
        amount: dec!(792281625142643375935439503.35),
    };
    let small = Contribution::Quantity {
        kind: QuantityKind::Decimal,
        unit: "unit".to_string(),
        amount: dec!(-0.01),
    };
    assert!(large.subtract(&small).is_err());
}
