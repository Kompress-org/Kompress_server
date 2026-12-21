use rust_decimal::Decimal;

use crate::*;
use Field as F;

fn values<const N: usize>(entries: [(Field, &str); N]) -> Values {
    entries.into_iter().map(|(field, value)| (field, value.to_owned())).collect()
}

fn party(name: &str, tax_id: &str, vat_id: &str) -> Values {
    values([
        (F::Name, name), (F::Country, "SK"), (F::TaxId, tax_id), (F::VatId, vat_id),
        (F::Street, "Hlavná 1"), (F::City, "Košice"), (F::PostalCode, "04001"),
    ])
}

fn line() -> DraftLine {
    DraftLine {
        values: values([
            (F::Item, "Stolička"), (F::Quantity, "2"), (F::Unit, "H87"), (F::UnitPrice, "10"),
            (F::VatCategory, "S"), (F::VatRate, "23.00"),
        ]),
        adjustments: Vec::new(),
    }
}

fn line_with<const N: usize>(changes: [(Field, &str); N]) -> DraftLine {
    let mut line = line();
    line.values.extend(values(changes));
    line
}

fn adjustment<const N: usize>(kind: AdjustmentKind, entries: [(Field, &str); N]) -> DraftAdjustment {
    DraftAdjustment { kind, values: values(entries) }
}

fn example() -> Draft {
    Draft {
        header: values([
            (F::Number, "VF1"), (F::BuyerReference, "ABC"), (F::IssueDate, "2026-12-01"),
            (F::DueDate, "2026-12-15"), (F::CurrencyCode, "EUR"),
        ]),
        seller: party("A", "1234567890", "SK1234567890"),
        buyer: party("B", "9876543210", ""),
        lines: vec![line()],
        ..Draft::default()
    }
}

fn set(values: &mut Values, field: Field, value: &str) {
    values.insert(field, value.to_owned());
}

fn problem(draft: &Draft) -> Problem {
    calculate(draft).unwrap_err()
}

fn dec(text: &str) -> Decimal {
    text.parse().unwrap()
}

#[test]
fn the_preset_chairs_give_the_expected_totals() {
    let invoice = calculate(&example()).unwrap();
    assert_eq!(invoice.totals.payable.to_string(), "24.60");
    assert_eq!(invoice.totals.lines.to_string(), "20.00");
    assert!(invoice.payments.is_empty());
    assert_eq!(invoice.vat, [VatPart {
        category: VatCategory::Standard,
        rate: Some(dec("23")),
        taxable: dec("20.00"),
        tax: dec("4.60"),
        exemption: None,
    }]);
    assert_eq!(invoice.seller_tax_registration, None);
}

#[test]
fn lines_round_once_vat_groups_by_rate_and_adjustments_apply_once() {
    let mut draft = example();
    draft.lines.push(line_with([(F::VatRate, "23"), (F::Quantity, "3"), (F::UnitPrice, "0.335")]));
    draft.lines.push(line_with([(F::VatRate, "5")]));
    draft.lines.push(line_with([(F::VatCategory, "Z"), (F::VatRate, "0")]));
    draft.adjustments.push(adjustment(AdjustmentKind::Allowance, [
        (F::Reason, "Discount"), (F::Amount, "1.01"), (F::VatCategory, "S"), (F::VatRate, "23"),
    ]));
    draft.adjustments.push(adjustment(AdjustmentKind::Charge, [
        (F::Reason, "Delivery"), (F::Amount, "2"), (F::VatCategory, "S"), (F::VatRate, "5.0"),
    ]));
    let invoice = calculate(&draft).unwrap();
    assert_eq!(invoice.lines[1].amount, dec("1.01"));
    assert_eq!(invoice.totals.allowances, dec("1.01"));
    assert_eq!(invoice.totals.charges.to_string(), "2.00");
    assert_eq!(invoice.vat.iter().map(|part| part.taxable).collect::<Vec<_>>(), [dec("20"), dec("22"), dec("20")]);
    assert_eq!(invoice.totals.payable, dec("67.70"));
}

#[test]
fn missing_references_bad_amounts_and_too_large_discounts_are_refused() {
    let mut draft = example();
    set(&mut draft.header, F::BuyerReference, "");
    assert_eq!(problem(&draft).kind, ProblemKind::NoReference);
    set(&mut draft.header, F::OrderReference, "PO23");
    assert!(calculate(&draft).is_ok());
    for price in ["", "1e2", "-2", "1,23", ".5", "5.", "+1"] {
        let priced = Draft { lines: vec![line_with([(F::UnitPrice, price)])], ..draft.clone() };
        let problem = problem(&priced);
        assert_eq!((problem.place, problem.field), (Some(Place::Line(0)), Some(F::UnitPrice)), "{price}");
    }
    draft.adjustments.push(adjustment(AdjustmentKind::Allowance, [
        (F::Reason, "Discount"), (F::Amount, "21"), (F::VatCategory, "S"), (F::VatRate, "23"),
    ]));
    assert_eq!(problem(&draft).kind, ProblemKind::Invalid);
}

#[test]
fn line_adjustments_change_the_line_and_reconcile_with_their_percentage() {
    let mut draft = example();
    let mut discount = adjustment(AdjustmentKind::Allowance, [
        (F::ReasonCode, "95"), (F::Amount, "1.5"), (F::BaseAmount, "15"), (F::Percentage, "10"),
    ]);
    draft.lines[0].adjustments.push(discount.clone());
    let invoice = calculate(&draft).unwrap();
    assert_eq!(invoice.lines[0].amount, dec("18.50"));
    assert_eq!(invoice.lines[0].adjustments[0].amount.to_string(), "1.50");
    assert_eq!(invoice.lines[0].adjustments[0].base.unwrap().to_string(), "15.00");
    assert_eq!(invoice.vat[0].taxable, dec("18.50"));

    set(&mut discount.values, F::Percentage, "11");
    draft.lines[0].adjustments[0] = discount.clone();
    let found = problem(&draft);
    assert_eq!(found.rule, Some("R040"));
    assert_eq!(found.place, Some(Place::LineAdjustment { line: 0, index: 0 }));
    discount.values.remove(&F::Percentage);
    draft.lines[0].adjustments[0] = discount.clone();
    assert_eq!((problem(&draft).kind, problem(&draft).field), (ProblemKind::Missing, Some(F::Percentage)));
    discount.values.remove(&F::BaseAmount);
    // An allowance code is not a charge code.
    discount.kind = AdjustmentKind::Charge;
    draft.lines[0].adjustments[0] = discount.clone();
    assert_eq!(problem(&draft).field, Some(F::ReasonCode));
    discount.kind = AdjustmentKind::Allowance;
    set(&mut discount.values, F::Amount, "20.01");
    draft.lines[0].adjustments[0] = discount;
    assert_eq!(problem(&draft).rule, Some("BT-131"));
}

#[test]
fn a_price_discount_must_explain_the_gross_price() {
    let mut draft = example();
    draft.lines = vec![line_with([(F::GrossPrice, "12.50"), (F::PriceDiscount, "2.5"), (F::BaseQuantity, "4")])];
    assert_eq!(calculate(&draft).unwrap().totals.lines, dec("5.00"));
    set(&mut draft.lines[0].values, F::GrossPrice, "12.51");
    assert_eq!(problem(&draft).rule, Some("R046"));
    set(&mut draft.lines[0].values, F::PriceDiscount, "");
    assert_eq!(problem(&draft).field, Some(F::PriceDiscount));
}

#[test]
fn slovak_parties_and_the_date_of_supply_are_checked_separately() {
    for seller in [true, false] {
        let party = |draft: &mut Draft, field, value: &str| {
            set(if seller { &mut draft.seller } else { &mut draft.buyer }, field, value);
        };
        for field in [F::Name, F::Street, F::City, F::PostalCode, F::TaxId, F::Country] {
            let mut draft = example();
            party(&mut draft, field, "");
            assert_eq!((problem(&draft).kind, problem(&draft).field), (ProblemKind::Missing, Some(field)));
        }
        for (field, value) in [(F::TaxId, "0245:1234567890"), (F::VatId, "1234567890"), (F::RegistrationId, "SK123")] {
            let mut draft = example();
            party(&mut draft, field, value);
            assert_eq!((problem(&draft).kind, problem(&draft).field), (ProblemKind::Invalid, Some(field)));
        }
    }
    let mut draft = example();
    set(&mut draft.seller, F::VatId, "");
    assert_eq!((problem(&draft).kind, problem(&draft).field), (ProblemKind::Missing, Some(F::VatId)));
    set(&mut draft.seller, F::VatId, "SK1122334455");
    set(&mut draft.header, F::DeliveryDate, "2026-11-30");
    assert_eq!(problem(&draft).kind, ProblemKind::NoTaxPointDate);
    set(&mut draft.header, F::TaxPointDate, "2026-11-29");
    assert_eq!(calculate(&draft).unwrap().header[&F::TaxPointDate], "2026-11-29");
}

#[test]
fn a_due_date_is_needed_only_for_a_remaining_balance() {
    let mut draft = example();
    draft.header.remove(&F::DueDate);
    assert_eq!(problem(&draft).kind, ProblemKind::NoDueDate);
    set(&mut draft.header, F::PaymentTerms, "Pay within 30 days");
    set(&mut draft.header, F::PaidAmount, "4.50");
    set(&mut draft.header, F::Rounding, "-0.01");
    assert_eq!(calculate(&draft).unwrap().totals.payable, dec("20.09"));
    draft.header.remove(&F::PaymentTerms);
    set(&mut draft.header, F::PaidAmount, "24.59");
    assert_eq!(calculate(&draft).unwrap().totals.payable, dec("0"));
    set(&mut draft.header, F::Rounding, "-0.001");
    assert_eq!(problem(&draft).field, Some(F::Rounding));
    set(&mut draft.header, F::Rounding, "");
    set(&mut draft.header, F::PaidAmount, "-1");
    assert_eq!(problem(&draft).field, Some(F::PaidAmount));
}

#[test]
fn optional_groups_need_complete_entries() {
    let mut draft = example();
    draft.references = vec![
        values([(F::OriginalInvoiceNumber, "VF0")]),
        values([(F::OriginalIssueDate, "2026-09-10")]),
    ];
    let missing = problem(&draft);
    assert_eq!((missing.kind, missing.place), (ProblemKind::Missing, Some(Place::Reference(1))));
    set(&mut draft.references[1], F::OriginalInvoiceNumber, "VF2");
    draft.payments = vec![values([(F::PaymentMeans, "10")]), values([(F::PaymentMeans, "58")])];
    assert_eq!(problem(&draft).field, Some(F::Iban));
    set(&mut draft.payments[1], F::Iban, "SK3112000000198742637541");
    let invoice = calculate(&draft).unwrap();
    assert_eq!((invoice.payments.len(), invoice.references.len()), (2, 2));
    draft.payments[1] = values([(F::PaymentMeans, "59")]);
    assert_eq!(problem(&draft).field, Some(F::MandateReference));
    set(&mut draft.payments[1], F::MandateReference, "MDT1");
    assert!(calculate(&draft).is_ok());
    set(&mut draft.payments[1], F::PaymentMeans, "999999");
    assert_eq!((problem(&draft).kind, problem(&draft).field), (ProblemKind::Invalid, Some(F::PaymentMeans)));
}

#[test]
fn published_codes_and_the_separate_vat_in_eur() {
    let mut draft = example();
    set(&mut draft.lines[0].values, F::Unit, "XBX");
    assert!(calculate(&draft).is_ok());
    set(&mut draft.lines[0].values, F::Unit, "ks");
    assert_eq!(problem(&draft).field, Some(F::Unit));
    set(&mut draft.lines[0].values, F::Unit, "H87");
    set(&mut draft.header, F::CurrencyCode, "QQQ");
    assert_eq!(problem(&draft).field, Some(F::CurrencyCode));
    set(&mut draft.header, F::CurrencyCode, "USD");
    assert_eq!(problem(&draft).kind, ProblemKind::VatInEur);
    set(&mut draft.header, F::VatTotalInEur, "4.20");
    let invoice = calculate(&draft).unwrap();
    assert_eq!(invoice.vat_in_eur, Some(dec("4.20")));
    assert_eq!(invoice.totals.tax, dec("4.60"));
    set(&mut draft.header, F::CurrencyCode, "EUR");
    assert_eq!(problem(&draft).kind, ProblemKind::VatInEur);
    draft.header.remove(&F::VatTotalInEur);
    set(&mut draft.buyer, F::Country, "CZ");
    assert_eq!(problem(&draft).kind, ProblemKind::NotDomestic);
    set(&mut draft.buyer, F::Country, "ZZ");
    assert_eq!(problem(&draft).kind, ProblemKind::Invalid);
}

#[test]
fn each_vat_category_has_its_own_conditions() {
    let with = |category: &str, rate: &str| {
        let mut draft = example();
        draft.lines = vec![line_with([(F::VatCategory, category), (F::VatRate, rate)])];
        draft
    };
    for (category, rate) in [("S", "0"), ("Z", "5"), ("E", "5"), ("AE", "23"), ("O", "0"), ("K", "0"), ("X", "0")] {
        assert_eq!(problem(&with(category, rate)).kind, ProblemKind::VatRate, "{category} {rate}");
    }

    let mut exempt = with("E", "0");
    assert_eq!((problem(&exempt).kind, problem(&exempt).rule), (ProblemKind::Missing, Some("BT-120")));
    exempt.exemption_reason = " § 28 ".into();
    let part = calculate(&exempt).unwrap().vat.remove(0);
    assert_eq!(part.exemption, Some(Exemption { reason: "§ 28".into(), code: None }));

    let mut reverse = with("AE", "0");
    assert_eq!((problem(&reverse).kind, problem(&reverse).field), (ProblemKind::Missing, Some(F::VatId)));
    set(&mut reverse.buyer, F::RegistrationId, "12345678");
    let part = calculate(&reverse).unwrap().vat.remove(0);
    assert_eq!(part.exemption.unwrap().code, Some("VATEX-EU-AE"));

    let mut outside = with("O", "");
    assert_eq!(problem(&outside).rule, Some("BR-O-02 / BR-O-11"));
    set(&mut outside.seller, F::VatId, "");
    assert_eq!(problem(&outside).rule, Some("BR-CO-26"));
    set(&mut outside.seller, F::RegistrationId, "12345678");
    let invoice = calculate(&outside).unwrap();
    assert_eq!((invoice.vat[0].rate, invoice.vat[0].tax), (None, dec("0")));
    assert_eq!(invoice.seller_tax_registration, None);
    outside.lines.push(line_with([(F::VatCategory, "E"), (F::VatRate, "0")]));
    assert_eq!(problem(&outside).rule, Some("BR-O-02 / BR-O-11"));

    // A seller without a VAT number is identified by the tax number.
    set(&mut exempt.seller, F::VatId, "");
    set(&mut exempt.seller, F::RegistrationId, "12345678");
    assert_eq!(calculate(&exempt).unwrap().seller_tax_registration.as_deref(), Some("1234567890"));
}

#[test]
fn dates_must_be_canonical_and_decimals_must_fit() {
    for field in [F::IssueDate, F::DeliveryDate, F::DueDate, F::TaxPointDate, F::OriginalIssueDate] {
        for value in ["15.12.2026", "2026-02-29", "2026-12-15T10:00:00", "2026-12-15T10:00:00Z", "20261215"] {
            let mut draft = example();
            if field == F::OriginalIssueDate {
                draft.references.push(values([(F::OriginalInvoiceNumber, "ABC"), (field, value)]));
            } else {
                set(&mut draft.header, field, value);
            }
            assert_eq!((problem(&draft).kind, problem(&draft).field), (ProblemKind::Invalid, Some(field)), "{value}");
        }
    }
    for price in ["79228162514264337593543950336", "12345678901234567890123456789.900001"] {
        let draft = Draft { lines: vec![line_with([(F::UnitPrice, price)])], ..example() };
        assert_eq!(problem(&draft).field, Some(F::UnitPrice));
    }
    // The product keeps full precision even where a decimal could not hold it.
    let precise = line_with([
        (F::Quantity, "0.3333333333333333333333333333"), (F::UnitPrice, "3.0000000000000000000000000003"),
    ]);
    assert_eq!(calculate(&Draft { lines: vec![precise], ..example() }).unwrap().totals.lines, dec("1.00"));
    let huge = line_with([(F::Quantity, "79228162514264337593543950335"), (F::UnitPrice, "1000")]);
    assert_eq!(problem(&Draft { lines: vec![huge], ..example() }).kind, ProblemKind::AmountTooLarge);
}

#[test]
fn every_field_name_is_unique_and_every_section_lists_its_required_fields() {
    for &field in Field::ALL {
        assert_eq!(Field::parse(field.name()), Some(field));
        assert!(Section::ALL.iter().any(|section| section.fields().contains(&field)));
        for section in Section::ALL {
            assert!(!section.requires(field) || section.fields().contains(&field));
        }
    }
    assert_eq!(Section::ALL.iter().filter_map(|section| Section::parse(section.name())).count(), Section::ALL.len());
}
