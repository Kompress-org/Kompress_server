use super::*;
use VatCategory::*;
use rust_decimal_macros::dec;

fn line(net: Decimal, rate: Decimal) -> Line {
    Line {
        net: Amount::from_decimal(net, iso::EUR),
        category: Standard,
        rate: Some(rate),
    }
}

#[test]
fn rounds_after_grouping_equivalent_rates() {
    let result = calculate(
        iso::EUR,
        [
            line(dec!(0.02), dec!(23)),
            line(dec!(0.02), dec!(23.00)),
            line(dec!(1), dec!(19)),
            line(dec!(0.10), dec!(5)),
        ],
    )
    .unwrap();
    assert_eq!(result.groups.len(), 3);
    assert_eq!(result.groups[2].exact_tax.to_plain_string(), "0.0092");
    assert_eq!(*result.groups[2].base.amount(), dec!(0.04));
    assert_eq!(*result.net.amount(), dec!(1.14));
    assert_eq!(*result.vat.amount(), dec!(0.21));
    assert_eq!(*result.gross.amount(), dec!(1.35));
}
#[test]
fn credits_and_half_units() {
    for (net, due) in [
        (dec!(0.05), dec!(0.01)),
        (dec!(-0.05), dec!(-0.01)),
        (dec!(-0.04), dec!(0)),
        (dec!(0.04), dec!(0)),
    ] {
        let result = calculate(iso::EUR, [line(net, dec!(10))]).unwrap();
        assert_eq!(*result.vat.amount(), due);
        assert_eq!(*result.gross.amount(), net + due);
    }
    let result = calculate(
        iso::EUR,
        [line(dec!(1), dec!(23)), line(dec!(-1), dec!(23))],
    )
    .unwrap();
    assert_eq!(*result.gross.amount(), Decimal::ZERO);
}
#[test]
fn separates_categories_without_tax() {
    let lines = [
        Zero,
        Exempt,
        ReverseCharge,
        OutsideScope,
        IntraCommunity,
        Export,
        Igic,
        Ipsi,
    ]
    .map(|category| Line {
        category,
        rate: (category != OutsideScope).then_some(Decimal::ZERO),
        ..line(dec!(1), dec!(0))
    });
    let result = calculate(iso::EUR, lines).unwrap();
    assert_eq!(result.groups.len(), 8);
    assert_eq!(*result.gross.amount(), dec!(8));
}
#[test]
fn rejects_inconsistent_inputs() {
    for (category, rate) in [
        (Standard, Some(dec!(0))),
        (Standard, None),
        (Exempt, Some(dec!(1))),
        (ReverseCharge, None),
        (Igic, Some(dec!(-1))),
        (OutsideScope, Some(dec!(0))),
    ] {
        assert_eq!(
            calculate(
                iso::EUR,
                [Line {
                    category,
                    rate,
                    ..line(dec!(1), dec!(1))
                }]
            ),
            Err(Error::Rate { category, rate })
        );
    }
    assert_eq!(
        calculate(iso::JPY, [line(dec!(1), dec!(5))]),
        Err(Error::Currency)
    );
    assert_eq!(
        calculate(iso::EUR, [line(dec!(0.001), dec!(5))]),
        Err(Error::Precision)
    );
    assert_eq!(
        calculate(iso::EUR, [line(Decimal::MAX, dec!(5))]),
        Err(Error::Overflow)
    );
}
#[test]
fn rounds_to_currency_exponent() {
    for (currency, base, expected) in [
        (iso::JPY, dec!(5), dec!(1)),
        (iso::KWD, dec!(-0.005), dec!(-0.001)),
    ] {
        let result = calculate(
            currency,
            [Line {
                net: Amount::from_decimal(base, currency),
                ..line(base, dec!(10))
            }],
        )
        .unwrap();
        assert_eq!(*result.vat.amount(), expected);
    }
}
#[test]
fn exact_product_just_below_midpoint() {
    assert_eq!(
        *calculate(
            iso::EUR,
            [line(dec!(0.01), dec!(49.999999999999999999999999999))]
        )
        .unwrap()
        .vat
        .amount(),
        Decimal::ZERO
    );
    assert!(calculate(iso::EUR, []).unwrap().groups.is_empty());
}

#[test]
fn large_whole_taxes_and_long_rates_round_once() {
    for (base, rate, due) in [
        (dec!(100), dec!(10), dec!(10)),
        (dec!(1000), dec!(10), dec!(100)),
        (dec!(100000000000000000000000000), dec!(90), dec!(90000000000000000000000000)),
        (dec!(-0.01), dec!(49.999999999999999999999999999), dec!(0)),
        (dec!(0.01), dec!(50.000000000000000000000000001), dec!(0.01)),
    ] {
        let result = calculate(iso::EUR, [line(base, rate)]).unwrap();
        assert_eq!(*result.vat.amount(), due);
    }
}
