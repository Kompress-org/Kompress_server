use super::*;
use crate::modules::einvoicing::{
    incoming_invoice::validate_outgoing,
    protocol::Protocol,
    tests::database::{EXPECTED, FULL_CREDIT_NOTE, FULL_INVOICE},
};
use crate::modules::xml;

fn findings(content: &str) -> Vec<Issue> {
    validate_outgoing(&xml::parse(content).unwrap(), Protocol::SapiSk).unwrap()
}

#[test]
fn sk_invoice_payment_paths_survive_other_discrepancies() {
    let bad = EXPECTED.replace("184.50</cbc:PayableAmount>", "184.51</cbc:PayableAmount>")
        .replace("<cbc:DueDate>2027-01-19</cbc:DueDate>", "")
        .replace("PayeeFinancialAccount", "MissingAccount")
        .replace("</cac:PaymentMeans>", "</cac:PaymentMeans><cac:PaymentMeans><cbc:PaymentMeansCode>59</cbc:PaymentMeansCode></cac:PaymentMeans>");
    let issues = findings(&bad);
    for (path, rule) in [
        (
            "cac:PaymentMeans[1]/cac:PayeeFinancialAccount/cbc:ID",
            "BR-61",
        ),
        ("cac:PaymentMeans[2]/cac:PaymentMandate/cbc:ID", "R061"),
        ("cbc:DueDate", "BR-CO-25"),
        ("cac:LegalMonetaryTotal/cbc:PayableAmount", ""),
    ] {
        assert!(
            issues
                .iter()
                .any(|issue| issue.path == path && issue.message.contains(rule)),
            "{issues:?}"
        );
    }
}

#[test]
fn sk_invoice_credit_notes_and_corrections_share_checks() {
    let credit =
        FULL_CREDIT_NOTE.replace(">30</cbc:PaymentMeansCode>", ">49</cbc:PaymentMeansCode>");
    let issues = findings(&credit);
    assert!(issues.iter().any(|issue| issue.message.contains("R061")));
    assert!(
        !issues
            .iter()
            .any(|issue| issue.message.contains("BR-CO-25"))
    );
    assert!(
        issues
            .iter()
            .any(|issue| issue.message.contains("BR-CO-26"))
    );

    let correction = EXPECTED
        .replace(">380</cbc:InvoiceTypeCode>", ">384</cbc:InvoiceTypeCode>")
        .replace("<cac:AccountingSupplierParty>", "<cac:BillingReference><cac:InvoiceDocumentReference><cbc:ID>OLD</cbc:ID></cac:InvoiceDocumentReference></cac:BillingReference><cac:AccountingSupplierParty>")
        .replace("<cbc:StreetName>Hlavná 1</cbc:StreetName>", "");
    assert!(
        findings(&correction)
            .iter()
            .any(|issue| issue.path.contains("AccountingSupplierParty")
                && issue.message.contains("StreetName"))
    );
}

#[test]
fn sk_invoice_cross_border_addresses_and_vat_sign() {
    let (seller, buyer) = EXPECTED
        .split_once("<cac:AccountingCustomerParty>")
        .unwrap();
    let xml = format!(
        "{}<cac:AccountingCustomerParty>{}",
        seller.replace("<cbc:CityName>Bratislava</cbc:CityName>", ""),
        buyer.replace(">SK<", ">CZ<")
    );
    assert!(
        findings(&xml)
            .iter()
            .any(|issue| issue.path.contains("AccountingSupplierParty")
                && issue.message.contains("CityName"))
    );
    for (amount, rejected) in [("-632.50", true), ("0.00", false), ("632.50", false)] {
        let issues = findings(&FULL_INVOICE.replace("632.50", amount));
        assert_eq!(
            issues.iter().any(|issue| issue.message.contains("R055")),
            rejected
        );
    }
    let empty = FULL_INVOICE.replace("schemeID=\"0158\"", "schemeID=\"\"");
    assert!(!findings(&empty).is_empty());
}

#[test]
fn sk_invoice_vat_rules_cover_all_supported_categories() {
    let original = xml::parse(EXPECTED).unwrap();
    let invoice = super::super::read(
        &original,
        super::super::Direction::Outgoing,
        &mut String::new(),
    )
    .unwrap();
    let parties = TaxContext {
        seller_vat: false,
        seller_tax: true,
        representative: false,
        buyer_vat: false,
        seller_sk: false,
        buyer_registration: true,
    };
    for (code, reason, expected) in [
        ("K", "", "BR-IC-02"),
        ("K", "", "BR-IC-10"),
        ("K", "", "BR-IC-12"),
        ("G", "", "BR-G-02"),
        ("G", "", "BR-G-10"),
        ("L", "VATEX-EU-132", "BR-AF-10"),
        ("M", "VATEX-EU-132", "BR-AG-10"),
        ("S", "VATEX-EU-132", "BR-S-10"),
        ("Z", "VATEX-EU-132", "BR-Z-10"),
        ("E", "vatex-eu-ic", "VATEX"),
        ("AE", "vatex-eu-ae", ""),
        ("O", "vatex-eu-o", ""),
    ] {
        let text = if reason.is_empty() {
            String::new()
        } else {
            format!("<cbc:TaxExemptionReasonCode>{reason}</cbc:TaxExemptionReasonCode>")
        };
        let sample = xml::parse(&format!(
            r#"<TaxCategory xmlns:cbc="{CBC}"><cbc:ID>{code}</cbc:ID>{text}</TaxCategory>"#
        ))
        .unwrap();
        let mut findings = Findings::default();
        parties
            .check(
                Node(&sample),
                Node(&original),
                &invoice,
                "VAT",
                &mut findings,
            )
            .unwrap();
        if expected.is_empty() {
            assert!(findings.0.is_empty(), "{code}: {:?}", findings.0);
        } else {
            assert!(
                findings
                    .0
                    .iter()
                    .any(|issue| issue.message.contains(expected)),
                "{code} {expected}"
            );
        }
    }
}
