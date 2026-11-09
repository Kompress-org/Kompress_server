use super::*;
use crate::column_types::money::money_from_decimal;
use crate::ledgers::numeric::legacy_oracle::{self as old, outcome};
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
fn reversals_match_the_previous_contributions() {
    let values = [dec!(-2.5), dec!(-1), dec!(0), dec!(1), dec!(2.5), dec!(3)];
    for (field_type, currency) in [
        (FieldType::Money, Some("EUR")), (FieldType::Numeric, None), (FieldType::Int, None),
    ] {
        for previous in values {
            let amount = match currency {
                Some(code) => ScriptLedgerAmount::Money(money_from_decimal(previous, code).unwrap()),
                None => ScriptLedgerAmount::Quantity(previous),
            };
            let stored = quantity_metadata(&column(field_type.clone()), currency, amount).unwrap();
            let quantity_type = stored.quantity_type();
            let unit = stored.unit().to_string();
            let old_reversal = old::negate(old_amount(amount), quantity_type, &unit)
                .and_then(|delta| old::delta_change(delta, quantity_type, &unit));
            assert_eq!(
                Ok(posted_change(&stored.negate())),
                outcome(old_reversal),
                "{field_type} reversing {previous}"
            );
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
fn contribution_reversals_preserve_typed_amounts() {
    let money = money_from_decimal(dec!(2.50), "EUR").unwrap();
    let contribution = Contribution::Money(money);
    assert!(matches!(contribution.negate(), Contribution::Money(value) if value == -money));
    let quantity = Contribution::Quantity {
        kind: QuantityKind::Decimal,
        unit: "unit".to_string(),
        amount: dec!(2.50),
    };
    assert_eq!(quantity.negate().storage_amount(), dec!(-2.50));
}
