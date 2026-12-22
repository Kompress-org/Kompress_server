use super::*;
use crate::modules::einvoicing::{
    format::Format,
    incoming_invoice::validate_outgoing,
    presets::SK_EFAKTURA,
    protocol::Protocol,
    received::CREDIT_NOTE,
    tests::database::{EXPECTED, FULL_CREDIT_NOTE, FULL_INVOICE, peppol_format},
};
use crate::modules::xml::{self, tests::invoice_fixture::render_rows};
use serde_json::{Value, json};

fn findings(content: &str) -> Vec<Issue> {
    validate_outgoing(&xml::parse(content).unwrap(), Protocol::SapiSk, None).unwrap()
}

fn has(issues: &[Issue], severity: Severity, path: &str) -> bool {
    issues.iter().any(|issue| issue.path == path && issue.severity == severity)
}

#[test]
fn sk_invoice_terms_are_advisory_only_for_a_positive_balance() {
    let missing = EXPECTED.replace("<cbc:DueDate>2027-01-19</cbc:DueDate>", "");
    let issues = findings(&missing);
    assert_eq!(issues.len(), 1, "{issues:?}");
    assert!(has(&issues, Severity::Warning, "cbc:DueDate"));
    let terms = missing.replace("<cac:TaxTotal>",
        "<cac:PaymentTerms><cbc:Note>14 days</cbc:Note></cac:PaymentTerms><cac:TaxTotal>");
    let paid = missing.replace(r#"<cbc:PayableAmount currencyID="EUR">184.50"#,
        r#"<cbc:PrepaidAmount currencyID="EUR">184.50</cbc:PrepaidAmount><cbc:PayableAmount currencyID="EUR">0.00"#);
    for xml in [EXPECTED, &terms, &paid] {
        assert!(findings(xml).is_empty(), "{:?}", findings(xml));
    }
}

#[test]
fn sk_invoice_standard_vat_needs_the_sellers_own_slovak_vat_id() {
    let tax_only = EXPECTED.replace("SK2020123456", "2020123456").replacen(">VAT<", ">TAX<", 1);
    let representative = tax_only.replace("<cac:Delivery>",
        "<cac:TaxRepresentativeParty><cac:PartyName><cbc:Name>Agent</cbc:Name></cac:PartyName>\
         <cac:PartyTaxScheme><cbc:CompanyID>SK2022222222</cbc:CompanyID><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme>\
         </cac:PartyTaxScheme></cac:TaxRepresentativeParty><cac:Delivery>");
    for xml in [&tax_only, &representative] {
        let issues = findings(xml);
        assert!(issues.iter().any(|i| i.severity == Severity::Error && i.message == i18n::text("server-invoice-seller-sk-vat")), "{issues:?}");
    }
    let wrong = EXPECTED.replace("SK2020123456", "CZ2020123456");
    assert!(has(&findings(&wrong), Severity::Error, "cac:AccountingSupplierParty/cac:Party"));
    assert!(findings(EXPECTED).is_empty());
    assert!(findings(&tax_only.replacen(">SK<", ">CZ<", 1)).is_empty());

    let zero = tax_only.replace(">S<", ">Z<").replace(">23<", ">0<")
        .replace(">34.50<", ">0.00<").replace(">184.50<", ">150.00<");
    let exempt = zero.replace(">Z<", ">E<").replacen("</cbc:Percent>",
        "</cbc:Percent><cbc:TaxExemptionReason>Exempt</cbc:TaxExemptionReason>", 1);
    for xml in [zero, exempt] {
        let issues = findings(&xml);
        assert!(issues.is_empty(), "{issues:?}");
    }
}

#[test]
fn sk_invoice_buyer_registration_or_vat_id_suffices() {
    let id = "<cbc:CompanyID>87654321</cbc:CompanyID>";
    let missing = EXPECTED.replace(id, "");
    for xml in [missing.clone(), EXPECTED.replace(id, r#"<cbc:CompanyID schemeID="0088">87654321</cbc:CompanyID>"#)] {
        let issues = findings(&xml);
        assert_eq!(issues.len(), 1, "{issues:?}");
        assert!(has(&issues, Severity::Warning, "cac:AccountingCustomerParty/cac:Party"));
    }
    let vat = missing.replace("<cac:PartyLegalEntity>\n        <cbc:RegistrationName>Odberateľ",
        "<cac:PartyTaxScheme><cbc:CompanyID>SK2020654321</cbc:CompanyID><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:PartyTaxScheme><cac:PartyLegalEntity><cbc:RegistrationName>Odberateľ");
    let (seller, buyer) = missing.split_once("<cac:AccountingCustomerParty>").unwrap();
    let foreign = format!("{seller}<cac:AccountingCustomerParty>{}", buyer.replace(">SK<", ">CZ<").replace("0245", "0088"));
    for xml in [EXPECTED, &vat, &foreign] {
        assert!(findings(xml).is_empty(), "{:?}", findings(xml));
    }
}

#[test]
fn sk_invoice_delivery_requires_an_explicit_matching_tax_date() {
    let earlier = EXPECTED.replace("2027-01-05</cbc:ActualDeliveryDate>", "2027-01-04</cbc:ActualDeliveryDate>");
    let point = "<cbc:TaxPointDate>2027-01-04</cbc:TaxPointDate>";
    let valid = earlier.replace("<cbc:DocumentCurrencyCode>", &format!("{point}<cbc:DocumentCurrencyCode>"));
    let period = "<cac:InvoicePeriod><cbc:StartDate>2027-01-01</cbc:StartDate></cac:InvoicePeriod>";
    let coded = "<cac:InvoicePeriod><cbc:DescriptionCode>35</cbc:DescriptionCode></cac:InvoicePeriod>";
    let with_period = |xml: &str, value: &str| xml.replace("<cac:AccountingSupplierParty>", &format!("{value}<cac:AccountingSupplierParty>"));
    for xml in [
        earlier.clone(), with_period(&earlier, period), with_period(&earlier, coded),
        valid.replace(point, "<cbc:TaxPointDate>2027-01-02</cbc:TaxPointDate>"),
        valid.replace(point, "<cbc:TaxPointDate>2027-02-31</cbc:TaxPointDate>"),
        valid.replace(point, &point.repeat(2)),
    ] {
        let issues = findings(&xml);
        assert!(has(&issues, Severity::Error, "cbc:TaxPointDate"), "{issues:?}");
    }
    for xml in [valid.clone(), with_period(&valid, period), with_period(EXPECTED, coded),
        earlier.replacen(">SK<", ">CZ<", 1)]
    {
        let issues = findings(&xml);
        assert!(issues.is_empty(), "{issues:?}");
    }
    assert!(has(&findings(&with_period(&valid, coded)), Severity::Error, "cac:InvoicePeriod/cbc:DescriptionCode"));
    let private = earlier.replace("billing:3.0", "custom").replace("billing:01:1.0", "custom");
    assert!(validate_outgoing(&xml::parse(&private).unwrap(), Protocol::HttpPost, Some(jiff::civil::date(2027, 1, 10))).is_none());
}

// One line at 23 % between two Slovak companies.
fn domestic_rows() -> Value {
    json!({
        "einvoices": [{
            "Number": "INV-42", "Issue date": "2027-01-05", "Due date": "2027-01-19",
            "Delivery date": "2027-01-04", "Tax point date": "2027-01-04",
            "Buyer reference": "PO-8", "Currency code": "EUR",
            "Seller": {"Name": "Test A", "Electronic address": "2020123456", "Registration ID": "12345678",
                "Tax ID": "2020123456", "VAT ID": "SK2020123456",
                "Street": "Hlavná 1", "City": "Bratislava", "Postal code": "81101", "Country": "SK"},
            "Buyer": {"Name": "Test B", "Electronic address": "2020654321", "Registration ID": "87654321",
                "Tax ID": "2020654321", "VAT ID": "",
                "Street": "Dlhá 2", "City": "Košice", "Postal code": "04001", "Country": "SK"},
            "IBAN": "SK3112000000198742637541", "Line total": "10.00", "Tax exclusive total": "10.00",
            "Tax total": "2.30", "Tax inclusive total": "12.30", "Payable amount": "12.30"
        }],
        "einvoice_lines": [{"Line ID": "1", "Quantity": "1", "Unit": "H87", "Unit price": "10.00",
            "Line amount": "10.00", "Item": "Cup", "VAT category": "S", "VAT rate": "23"}],
        "einvoice_vat": [{"Taxable amount": "10.00", "Tax amount": "2.30", "VAT category": "S", "VAT rate": "23",
            "Exemption reason code": "", "Exemption reason": ""}]
    })
}

// The same line without VAT, in `category`.
fn untaxed_rows(category: &str, rate: &str, code: &str, reason: &str) -> Value {
    let mut rows = domestic_rows();
    for table in ["einvoice_lines", "einvoice_vat"] {
        rows[table][0]["VAT category"] = category.into();
        rows[table][0]["VAT rate"] = rate.into();
    }
    rows["einvoice_vat"][0]["Tax amount"] = "0.00".into();
    rows["einvoice_vat"][0]["Exemption reason code"] = code.into();
    rows["einvoice_vat"][0]["Exemption reason"] = reason.into();
    rows["einvoices"][0]["Tax total"] = "0.00".into();
    rows["einvoices"][0]["Tax inclusive total"] = "10.00".into();
    rows["einvoices"][0]["Payable amount"] = "10.00".into();
    rows
}

fn preset() -> Value {
    serde_json::from_str(SK_EFAKTURA).unwrap()
}

/// The bundled mapping is for invoices. A UBL credit note renames elements,
/// has no `DueDate` and puts `TaxPointDate` before its type code.
fn credit_note_preset() -> Value {
    let mut preset = preset();
    let mapping = &mut preset["profile"]["xml_mappings"][0];
    mapping["root"] = "CreditNote".into();
    mapping["namespaces"][0]["uri"] = CREDIT_NOTE.into();
    let nodes = mapping["nodes"].as_array_mut().unwrap();
    for node in nodes.iter_mut() {
        let path = node["path"].as_str().unwrap()
            .replace("InvoiceTypeCode", "CreditNoteTypeCode")
            .replace("cbc:DueDate", "cac:PaymentMeans/cbc:PaymentDueDate")
            .replace("InvoiceLine", "CreditNoteLine")
            .replace("InvoicedQuantity", "CreditedQuantity");
        node["path"] = path.into();
    }
    for (path, previous) in [
        ("cbc:TaxPointDate", "cbc:IssueDate"),
        ("cac:PaymentMeans/cbc:PaymentDueDate", "cac:PaymentMeans/cbc:PaymentMeansCode"),
    ] {
        let position = |nodes: &[Value], path: &str| nodes.iter().position(|node| node["path"] == path).unwrap();
        let from = position(nodes, path);
        let node = nodes.remove(from);
        let to = position(nodes, previous) + 1;
        nodes.insert(to, node);
    }
    preset
}

/// The preset's format and the built-in checks must both pass. With
/// `KOMPRESS_INVOICE_CASES` set to a directory, the XML is kept there for the
/// official validator.
fn accept(name: &str, content: &str) {
    let document = xml::parse(content).unwrap();
    if document.name.local == "Invoice" {
        let checked = Format::from_proto(&peppol_format()).unwrap().check(&document, None);
        assert!(checked.issues.is_empty(), "{name}: {:?}", checked.issues);
    }
    let issues = findings(content);
    assert!(issues.is_empty(), "{name}: {issues:?}");
    if let Some(directory) = std::env::var_os("KOMPRESS_INVOICE_CASES") {
        std::fs::write(std::path::Path::new(&directory).join(format!("{name}.xml")), content).unwrap();
    }
}

fn refuse(rows: &Value, message: &str) {
    let issues = findings(&render_rows(&preset(), rows));
    assert!(issues.iter().any(|issue| issue.severity == Severity::Error && issue.message.contains(message)),
        "{message}: {issues:?}");
}

fn assert_order(content: &str, tags: &[&str]) {
    let places = tags.iter().map(|tag| content.find(tag).expect(tag)).collect::<Vec<_>>();
    assert!(places.is_sorted(), "{tags:?}: {places:?}");
}

#[test]
fn sk_invoice_preset_writes_several_standard_rates() {
    let mut rows = domestic_rows();
    rows["einvoice_lines"].as_array_mut().unwrap().extend([
        json!({"Line ID": "2", "Quantity": "2", "Unit": "H87", "Unit price": "10.00",
            "Line amount": "20.00", "Item": "Book", "VAT category": "S", "VAT rate": "5"}),
        json!({"Line ID": "3", "Quantity": "1", "Unit": "H87", "Unit price": "10.00",
            "Line amount": "10.00", "Item": "Juice", "VAT category": "S", "VAT rate": "19"}),
    ]);
    rows["einvoice_vat"].as_array_mut().unwrap().extend([
        json!({"Taxable amount": "20.00", "Tax amount": "1.00", "VAT category": "S", "VAT rate": "5"}),
        json!({"Taxable amount": "10.00", "Tax amount": "1.90", "VAT category": "S", "VAT rate": "19"}),
    ]);
    for (column, amount) in [("Line total", "40.00"), ("Tax exclusive total", "40.00"), ("Tax total", "5.20"),
        ("Tax inclusive total", "45.20"), ("Payable amount", "45.20")]
    {
        rows["einvoices"][0][column] = amount.into();
    }
    let xml = render_rows(&preset(), &rows);
    assert_eq!(xml.matches("<cac:TaxSubtotal>").count(), 3);
    assert!(!xml.contains("TaxExemptionReason"));
    // The seller's IČ DPH and DIČ. The buyer has no IČ DPH, so no tax scheme.
    assert_eq!(xml.matches("<cac:PartyTaxScheme>").count(), 2);
    accept("invoice-standard-rates", &xml);
}

#[test]
fn sk_invoice_preset_serves_a_seller_who_is_not_a_vat_payer() {
    let mut rows = untaxed_rows("O", "", "VATEX-EU-O", "Dodávateľ nie je platiteľom DPH");
    rows["einvoices"][0]["Seller"]["VAT ID"] = "".into();
    let xml = render_rows(&preset(), &rows);
    assert!(!xml.contains("cbc:Percent"));
    assert_eq!(xml.matches("<cac:PartyTaxScheme>").count(), 1);
    assert_order(&xml, &["<cac:AccountingSupplierParty>", "<cac:PartyTaxScheme>",
        "<cbc:CompanyID>2020123456</cbc:CompanyID>", "<cbc:ID>TAX</cbc:ID>", "<cac:AccountingCustomerParty>"]);
    accept("invoice-not-subject-to-vat", &xml);

    for (party, id) in [("Seller", "SK2020123456"), ("Buyer", "SK2020654321")] {
        let mut registered = rows.clone();
        registered["einvoices"][0][party]["VAT ID"] = id.into();
        refuse(&registered, "BR-O-02");
    }
    let mut rated = rows.clone();
    rated["einvoice_lines"][0]["VAT rate"] = "0".into();
    refuse(&rated, "unsupported VAT category or rate");
    let mut unexplained = rows;
    unexplained["einvoice_vat"][0]["Exemption reason code"] = "".into();
    unexplained["einvoice_vat"][0]["Exemption reason"] = "".into();
    refuse(&unexplained, "BR-O-10");
}

#[test]
fn sk_invoice_preset_writes_a_domestic_reverse_charge() {
    let mut rows = untaxed_rows("AE", "0", "VATEX-EU-AE", "Prenesenie daňovej povinnosti");
    rows["einvoices"][0]["Buyer"]["VAT ID"] = "SK2020654321".into();
    let xml = render_rows(&preset(), &rows);
    let category = xml.split_once("<cac:TaxCategory>").unwrap().1;
    assert_order(category, &["<cbc:ID>AE</cbc:ID>", "<cbc:Percent>0</cbc:Percent>", "<cbc:TaxExemptionReasonCode>",
        "<cbc:TaxExemptionReason>", "<cac:TaxScheme>", "</cac:TaxCategory>"]);
    accept("invoice-reverse-charge", &xml);

    let mut code_only = rows;
    code_only["einvoice_vat"][0]["Exemption reason"] = "".into();
    refuse(&code_only, "Missing Slovak reverse charge wording");
}

#[test]
fn sk_invoice_writer_emits_a_domestic_credit_note() {
    let preset = credit_note_preset();
    let mut rows = domestic_rows();
    rows["einvoices"][0]["Number"] = "CN-42".into();
    rows["einvoices"][0]["Type code"] = "381".into();
    let missing = render_rows(&preset, &rows);
    let path = "cac:BillingReference/cac:InvoiceDocumentReference/cbc:ID";
    assert!(has(&findings(&missing), Severity::Error, path));
    assert!(findings(&missing.replacen(">SK<", ">CZ<", 1)).is_empty());
    rows["einvoices"][0]["Original invoice number"] = "INV-42".into();
    let credit = render_rows(&preset, &rows);
    assert_order(&credit, &["<cbc:IssueDate>", "<cbc:TaxPointDate>", "<cbc:CreditNoteTypeCode>",
        "<cbc:PaymentMeansCode>", "<cbc:PaymentDueDate>2027-01-19<", "<cac:PayeeFinancialAccount>"]);
    accept("credit-note", &credit);
    assert!(has(&findings(&credit.replace("<cbc:ID>INV-42</cbc:ID>", "")), Severity::Error, path));
    let no_point = credit.replace("<cbc:TaxPointDate>2027-01-04</cbc:TaxPointDate>", "");
    assert!(has(&findings(&no_point), Severity::Error, "cbc:TaxPointDate"));
    let wrong_scheme = credit.replace("0245", "0088");
    assert!(has(&findings(&wrong_scheme), Severity::Error, "cac:AccountingCustomerParty/cac:Party"));
    let tax_only = credit.replacen(">VAT<", ">TAX<", 1);
    assert!(findings(&tax_only).iter().any(|issue| issue.message == i18n::text("server-invoice-seller-sk-vat")));
}

#[test]
fn sk_invoice_payment_paths_survive_other_discrepancies() {
    let bad = EXPECTED.replace("184.50</cbc:PayableAmount>", "184.51</cbc:PayableAmount>")
        .replace("<cbc:DueDate>2027-01-19</cbc:DueDate>", "")
        .replace("PayeeFinancialAccount", "MissingAccount")
        .replace("</cac:PaymentMeans>", "</cac:PaymentMeans><cac:PaymentMeans><cbc:PaymentMeansCode>59</cbc:PaymentMeansCode></cac:PaymentMeans>");
    let issues = findings(&bad);
    assert!(has(&issues, Severity::Warning, "cbc:DueDate"));
    assert!(has(&issues, Severity::Error, "cac:LegalMonetaryTotal/cbc:PayableAmount"));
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
    for party in ["cac:AccountingSupplierParty/cac:Party", "cac:AccountingCustomerParty/cac:Party"] {
        assert!(has(&issues, Severity::Error, party), "{issues:?}");
    }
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
    let missing = EXPECTED.replace(">380</cbc:InvoiceTypeCode>", ">384</cbc:InvoiceTypeCode>");
    assert!(findings(&missing).iter().any(|i| i.severity == Severity::Error
        && i.message.contains(&i18n::text("server-invoice-original-number"))));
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
    assert!(has(&findings(&empty), Severity::Error, "cac:AccountingSupplierParty/cac:Party"));
    let credit = FULL_CREDIT_NOTE.replace("EUR", "USD");
    assert!(has(&findings(&credit), Severity::Error, "cbc:TaxCurrencyCode"));
    assert!(!has(&findings(&credit.replacen(">SK<", ">CZ<", 1)), Severity::Error, "cbc:TaxCurrencyCode"));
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
        ("S", "", ""),
        ("Z", "", ""),
        ("E", "VATEX-EU-132", ""),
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
