use super::*;
use crate::modules::{einvoicing::tests::database::EXPECTED, xml};

fn issues(xml: &str) -> Vec<Issue> {
    let mut issues = Vec::new();
    check(&xml::parse(xml).unwrap(), &mut issues);
    issues
}

#[test]
fn each_currency_has_its_own_vat_total_but_only_one_breakdown() {
    let second =
        r#"<cac:TaxTotal><cbc:TaxAmount currencyID="EUR">1.38</cbc:TaxAmount></cac:TaxTotal>"#;
    let foreign = EXPECTED
        .replace("EUR", "CZK")
        .replace(
            "</cbc:DocumentCurrencyCode>",
            "</cbc:DocumentCurrencyCode><cbc:TaxCurrencyCode>EUR</cbc:TaxCurrencyCode>",
        )
        .replace("</cac:TaxTotal>", &format!("</cac:TaxTotal>{second}"));
    assert!(issues(EXPECTED).is_empty());
    assert!(issues(&foreign).is_empty());
    for bad in [
        foreign.replace(second, ""),
        foreign.replace(second, &second.repeat(2)),
        foreign.replace("CZK", "EUR"),
        foreign.replace(">EUR</cbc:TaxCurrencyCode>", ">USD</cbc:TaxCurrencyCode>"),
        foreign.replace(r#"currencyID="EUR""#, r#"currencyID="CZK""#),
        foreign.replace(r#"currencyID="CZK""#, r#"currencyID="EUR""#),
        foreign.replace("1.38", "-1.38"),
        foreign.replace("1.38", "1.385"),
        foreign.replace(
            "1.38</cbc:TaxAmount>",
            "1.38</cbc:TaxAmount><cac:TaxSubtotal/>",
        ),
    ] {
        assert!(
            issues(&bad)
                .iter()
                .any(|issue| issue.severity == Severity::Error)
        );
    }
}

#[test]
fn receipt_balance_warning_clears_after_recording_the_payment() {
    let receipt = EXPECTED.replace(">380<", ">388<").replace(
        "<cbc:DocumentCurrencyCode>",
        "<cbc:TaxPointDate>2027-01-05</cbc:TaxPointDate><cbc:DocumentCurrencyCode>",
    );
    let warning = issues(&receipt);
    assert_eq!(warning.len(), 1);
    assert_eq!(warning[0].severity, Severity::Warning);
    assert_eq!(warning[0].path, "cac:LegalMonetaryTotal/cbc:PayableAmount");
    let paid = receipt
        .replace(">0.00</cbc:PrepaidAmount>", ">184.50</cbc:PrepaidAmount>")
        .replace(">184.50</cbc:PayableAmount>", ">0.00</cbc:PayableAmount>");
    assert!(issues(&paid).is_empty());
}
