use super::*;
use crate::modules::{einvoicing::tests::database::EXPECTED, xml};

fn issues(xml: &str) -> Vec<Issue> {
    let mut issues = Vec::new();
    check(&xml::parse(xml).unwrap(), &mut issues);
    issues
}

#[test]
fn slovak_supplier_accounts_for_vat_in_eur() {
    let foreign = EXPECTED.replace("EUR", "CZK");
    assert!(issues(EXPECTED).is_empty());
    let czech = foreign.replace(">SK</cbc:IdentificationCode>", ">CZ</cbc:IdentificationCode>");
    assert!(issues(&czech).is_empty());
    for bad in [
        foreign.replace(
            "</cbc:DocumentCurrencyCode>",
            "</cbc:DocumentCurrencyCode><cbc:TaxCurrencyCode>USD</cbc:TaxCurrencyCode>",
        ),
        EXPECTED.replace(
            "</cbc:DocumentCurrencyCode>",
            "</cbc:DocumentCurrencyCode><cbc:TaxCurrencyCode>USD</cbc:TaxCurrencyCode>",
        ),
        foreign,
    ] {
        let found = issues(&bad);
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].severity, Severity::Error);
        assert_eq!(found[0].path, "cbc:TaxCurrencyCode");
    }
}

#[test]
fn accounting_total_and_currency_consistency_are_left_to_the_validators() {
    let second =
        r#"<cac:TaxTotal><cbc:TaxAmount currencyID="EUR">1.38</cbc:TaxAmount></cac:TaxTotal>"#;
    let foreign = EXPECTED
        .replace("EUR", "CZK")
        .replace(
            "</cbc:DocumentCurrencyCode>",
            "</cbc:DocumentCurrencyCode><cbc:TaxCurrencyCode>EUR</cbc:TaxCurrencyCode>",
        )
        .replace("</cac:TaxTotal>", &format!("</cac:TaxTotal>{second}"));
    assert!(issues(&foreign).is_empty());
    for document in [
        foreign.replace(second, ""),
        foreign.replace(second, &second.repeat(2)),
        foreign.replace("CZK", "EUR"),
        foreign.replace(r#"currencyID="EUR""#, r#"currencyID="CZK""#),
        foreign.replace(r#"currencyID="CZK""#, r#"currencyID="EUR""#),
        foreign.replace("1.38", "-1.38"),
        foreign.replace("1.38", "1.385"),
        foreign.replace(
            "1.38</cbc:TaxAmount>",
            "1.38</cbc:TaxAmount><cac:TaxSubtotal/>",
        ),
    ] {
        assert!(issues(&document).is_empty());
    }
}

#[test]
fn date_syntax_is_left_to_the_validators() {
    let invoice = EXPECTED.replace(
        "<cbc:DocumentCurrencyCode>",
        "<cbc:TaxPointDate>invalid</cbc:TaxPointDate><cbc:DocumentCurrencyCode>",
    );
    assert!(issues(&invoice).is_empty());
    let receipt = invoice.replace(">380<", ">388<");
    let mut found = Vec::new();
    let deadline = check(&xml::parse(&receipt).unwrap(), &mut found);
    assert!(matches!(deadline, Deadline::Payment(None)));
    assert!(found.iter().all(|issue| issue.severity == Severity::Warning));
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
