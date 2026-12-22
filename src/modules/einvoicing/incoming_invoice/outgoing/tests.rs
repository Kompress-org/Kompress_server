use super::*;
use crate::modules::einvoicing::{
    format::{Format, Place, describe_issues},
    incoming_invoice::validate_outgoing,
    presets::SK_EFAKTURA,
    protocol::Protocol,
    received::CREDIT_NOTE,
    tests::database::{EXPECTED, FULL_CREDIT_NOTE, peppol_format},
};
use crate::modules::xml::{self, tests::invoice_fixture::render_rows};
use common::proto::kompress::einvoicing as api;
use serde_json::{Value, json};

fn findings(content: &str) -> Vec<Issue> {
    validate_outgoing(&xml::parse(content).unwrap(), Protocol::SapiSk, None).unwrap()
}

fn has(issues: &[Issue], severity: Severity, path: &str) -> bool {
    issues.iter().any(|issue| issue.path.path() == path && issue.severity == severity)
}

#[test]
fn slovak_registration_numbers_include_the_check_digit() {
    for number in ["12345679", "87654326", "00000019"] {
        assert!(valid_ico(number));
    }
    for number in ["12345678", "1234567", "123456790", "1234567x"] {
        assert!(!valid_ico(number));
        let bad = EXPECTED.replace("87654326", number);
        let severity = if number == "12345678" { Severity::Warning } else { Severity::Error };
        assert!(has(&findings(&bad), severity,
            "cac:AccountingCustomerParty/cac:Party/cac:PartyLegalEntity/cbc:CompanyID"));
        let foreign = bad.replace(">SK<", ">CZ<");
        assert!(findings(&foreign).is_empty());
    }
}

#[test]
fn reverse_charge_subtotal_positions_restart_for_each_total() {
    let xml = EXPECTED.replace("</cac:TaxTotal>", "</cac:TaxTotal><cac:TaxTotal><cac:TaxSubtotal>\
        <cac:TaxCategory><cbc:ID>AE</cbc:ID></cac:TaxCategory></cac:TaxSubtotal></cac:TaxTotal>");
    assert!(has(&findings(&xml), Severity::Error,
        "cac:TaxTotal[2]/cac:TaxSubtotal[1]/cac:TaxCategory/cbc:TaxExemptionReason"));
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
    assert!(has(&findings(&wrong), Severity::Error, "cac:AccountingSupplierParty/cac:Party/cac:PartyTaxScheme[1]/cbc:CompanyID"));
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
    let id = "<cbc:CompanyID>87654326</cbc:CompanyID>";
    let missing = EXPECTED.replace(id, "");
    for xml in [missing.clone(), EXPECTED.replace(id, r#"<cbc:CompanyID schemeID="0088">87654326</cbc:CompanyID>"#)] {
        let issues = findings(&xml);
        assert_eq!(issues.len(), 1, "{issues:?}");
        assert!(has(&issues, Severity::Warning, "cac:AccountingCustomerParty/cac:Party/cac:PartyLegalEntity/cbc:CompanyID"));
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
            "Delivery date": "2027-01-04",
            "Buyer reference": "PO-8",
            "Seller": {"Name": "Test A", "Electronic address": "2020123456", "Registration ID": "12345679",
                "Tax ID": "2020123456", "VAT ID": "SK2020123456",
                "Street": "Hlavná 1", "City": "Bratislava", "Postal code": "81101", "Country code": "SK"},
            "Buyer name": "Test B", "Buyer electronic address": "2020654321", "Buyer registration ID": "87654326",
            "Buyer VAT ID": "", "Buyer street": "Dlhá 2", "Buyer city": "Košice",
            "Buyer postal code": "04001", "Buyer country code": "SK",
            "IBAN": "SK3112000000198742637541", "Line total": "10.00", "Tax exclusive total": "10.00",
            "Tax total": "2.30", "Tax inclusive total": "12.30", "Payable amount": "12.30"
        }],
        "einvoice_lines": [{"Line ID": "1", "Quantity": "1", "Unit code": "H87", "Unit price": "10.00",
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

fn credit_note_preset() -> Value {
    let mut preset = preset();
    let mappings = preset["profile"]["xml_mappings"].as_array_mut().unwrap();
    mappings.retain(|mapping| mapping["root"] == "CreditNote");
    assert_eq!(mappings.len(), 1);
    assert_eq!(mappings[0]["namespaces"][0]["uri"], CREDIT_NOTE);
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

#[test]
fn review_names_the_missing_vat_column_even_when_only_tax_id_was_written() {
    let mut rows = domestic_rows();
    rows["einvoices"][0]["Seller"]["VAT ID"] = "".into();
    let (xml, export) = xml::tests::invoice_fixture::render_with_mapping(&preset(), &rows);
    let mut issues = findings(&xml);
    issues.push(Issue {
        path: Place::Validator("/Invoice/cac:AccountingSupplierParty/cac:Party/cac:PartyTaxScheme[1]/cbc:CompanyID".into()),
        message: "invalid tax ID".into(), severity: Severity::Error,
    });
    let issues = describe_issues(&export, &Default::default(), &issues);
    assert_eq!(issues[0].column_name, "VAT ID");
    assert_eq!(issues[1].column_name, "Tax ID");

    // The check of a written tax ID counts the elements that were written.
    rows["einvoices"][0]["Seller"]["Tax ID"] = "12".into();
    let (xml, export) = xml::tests::invoice_fixture::render_with_mapping(&preset(), &rows);
    let issues = describe_issues(&export, &Default::default(), &findings(&xml));
    assert!(issues.iter().any(|issue| issue.column_name == "Tax ID" && issue.message == i18n::text("server-invoice-dic")));
}

#[test]
fn review_reports_the_first_own_error_once_and_keeps_validator_errors_after_warnings() {
    let mut rows = domestic_rows();
    rows["einvoices"][0]["Issue date"] = "".into();
    let (xml, export) = xml::tests::invoice_fixture::render_with_mapping(&preset(), &rows);
    let format = Format::from_proto(&peppol_format()).unwrap();
    let checked = format.check(&xml::parse(&xml).unwrap(), None);
    let mut issues = checked.issues;
    issues.extend(findings(&xml));
    issues.extend([
        ("cbc:ID".into(), "warning", Severity::Warning),
        ("cbc:DueDate".into(), "warning", Severity::Warning),
        ("cbc:DueDate".into(), "error", Severity::Error),
        (Place::Validator("/Invoice/cbc:IssueDate".into()), "provider date", Severity::Error),
        (Place::Validator("/Invoice/cbc:ID".into()), "provider number", Severity::Error),
    ].map(|(path, message, severity)| Issue { path, message: message.into(), severity }));
    let issues = describe_issues(&export, &Default::default(), &issues);
    assert_eq!(issues.iter().map(|issue| (issue.path.as_str(), issue.message.clone(), issue.severity())).collect::<Vec<_>>(), [
        ("cbc:IssueDate", i18n::text("server-invoice-required"), api::Severity::Error),
        ("cbc:ID", "warning\nprovider number".into(), api::Severity::Error),
        ("cbc:DueDate", "error".into(), api::Severity::Error),
    ]);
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
        json!({"Line ID": "2", "Quantity": "2", "Unit code": "H87", "Unit price": "10.00",
            "Line amount": "20.00", "Item": "Book", "VAT category": "S", "VAT rate": "5"}),
        json!({"Line ID": "3", "Quantity": "1", "Unit code": "H87", "Unit price": "10.00",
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

    let mut registered = rows.clone();
    registered["einvoices"][0]["Seller"]["VAT ID"] = "SK2020123456".into();
    refuse(&registered, "BR-O-02");
    let mut registered = rows.clone();
    registered["einvoices"][0]["Buyer VAT ID"] = "SK2020654321".into();
    refuse(&registered, "BR-O-02");
}

#[test]
fn sk_invoice_preset_writes_a_domestic_reverse_charge() {
    let mut rows = untaxed_rows("AE", "0", "VATEX-EU-AE", "Prenesenie daňovej povinnosti");
    rows["einvoices"][0]["Buyer VAT ID"] = "SK2020654321".into();
    let xml = render_rows(&preset(), &rows);
    let category = xml.split_once("<cac:TaxCategory>").unwrap().1;
    assert_order(category, &["<cbc:ID>AE</cbc:ID>", "<cbc:Percent>0</cbc:Percent>", "<cbc:TaxExemptionReasonCode>",
        "<cbc:TaxExemptionReason>", "<cac:TaxScheme>", "</cac:TaxCategory>"]);
    accept("invoice-reverse-charge", &xml);

    let mut code_only = rows;
    code_only["einvoice_vat"][0]["Exemption reason"] = "".into();
    refuse(&code_only, &i18n::text("server-invoice-reverse-charge"));
}

#[test]
fn sk_invoice_writer_emits_a_linked_nonfinancial_correction() {
    let mut rows = domestic_rows();
    let original = render_rows(&preset(), &rows);
    let invoice = &mut rows["einvoices"][0];
    invoice["Number"] = "COR-42".into();
    invoice["Type code"] = "384".into();
    invoice["Original invoice number"] = "INV-42".into();
    invoice["Original issue date"] = "2027-01-05".into();
    invoice["Buyer reference"] = "PO-9".into();
    let corrected = render_rows(&preset(), &rows);
    let comparison = crate::modules::einvoicing::correction::compare(&original, &corrected).unwrap();
    assert_eq!(comparison.original_number, "INV-42");
    assert_eq!(comparison.changes.len(), 1);
    assert_eq!(comparison.changes[0].after, "PO-9");
    accept("invoice-correction", &corrected);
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
    assert!(has(&findings(&wrong_scheme), Severity::Error, "cac:AccountingCustomerParty/cac:Party/cbc:EndpointID"));
    let tax_only = credit.replacen(">VAT<", ">TAX<", 1);
    assert!(findings(&tax_only).iter().any(|issue| issue.message == i18n::text("server-invoice-seller-sk-vat")));
}

#[test]
fn bis_only_findings_are_left_to_the_provider() {
    let bad = EXPECTED.replace("184.50</cbc:PayableAmount>", "184.51</cbc:PayableAmount>")
        .replace("<cbc:DueDate>2027-01-19</cbc:DueDate>", "")
        .replace("PayeeFinancialAccount", "MissingAccount")
        .replace("<cbc:BuyerReference>PO-77</cbc:BuyerReference>", "");
    assert!(findings(&bad).is_empty());
}

#[test]
fn sk_invoice_cross_border_addresses_and_foreign_currency() {
    let missing = EXPECTED.replace("<cbc:CityName>Bratislava</cbc:CityName>", "");
    assert!(has(&findings(&missing), Severity::Error,
        "cac:AccountingSupplierParty/cac:Party/cac:PostalAddress/cbc:CityName"));
    let credit = FULL_CREDIT_NOTE.replace("EUR", "USD");
    assert!(has(&findings(&credit), Severity::Error, "cbc:TaxCurrencyCode"));
    assert!(!has(&findings(&credit.replacen(">SK<", ">CZ<", 1)), Severity::Error, "cbc:TaxCurrencyCode"));
}
