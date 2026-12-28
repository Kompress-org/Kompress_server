//! What § 74 of the VAT Act asks of an invoice on paper. The electronic address
//! and everything else that only Peppol needs is left out.

use common::proto::kompress::einvoicing as api;
use jiff::civil::Date;
use rust_decimal::Decimal;

use crate::modules::einvoicing::{
    format::{Format, Issue, Severity},
    presets::DocumentType,
    received::{CAC, CBC},
    ubl::Node,
};
use crate::modules::xml::XmlElement;

struct Findings(Vec<Issue>);

impl Findings {
    fn add(
        &mut self,
        severity: Severity,
        path: &str,
        key: &'static str,
        args: &[(&'static str, String)],
    ) {
        self.0.push(Issue {
            severity,
            path: path.into(),
            message: crate::i18n::text_args(key, args),
        });
    }

    fn missing(&mut self, path: &str, key: &'static str) {
        self.add(Severity::Error, path, key, &[]);
    }
}

fn amount(node: Node<'_>, name: &'static str) -> Option<Decimal> {
    common::decimal::parse_decimal_exact(node.value(name).ok()?).ok()
}

/// The name, and the town with the country of a party.
fn identified(root: Node<'_>, party: &'static str) -> bool {
    !crate::modules::einvoicing::prepared::name(root, party).is_empty()
        && root
            .one(CAC, party)
            .and_then(|node| node.one(CAC, "Party"))
            .and_then(|party| party.one(CAC, "PostalAddress"))
            .is_ok_and(|address| {
                address.value("CityName").is_ok()
                    && address
                        .one(CAC, "Country")
                        .and_then(|country| country.value("IdentificationCode"))
                        .is_ok()
            })
}

pub(super) fn check(format: &Format, document: &XmlElement) -> Vec<Issue> {
    // A rule on the electronic address concerns only sending, and so does the deadline.
    let mut found = Findings(format.check(document, Date::MIN).issues);
    found.0.retain(|issue| !issue.path.contains("EndpointID"));
    let root = Node(document);
    if root.value("ID").is_err() {
        found.missing("cbc:ID", "server-printed-number");
    }
    if root.value("IssueDate").is_err() {
        found.missing("cbc:IssueDate", "server-printed-date");
    }
    let supplied = root.value("TaxPointDate").is_ok()
        || root
            .children(CAC, "Delivery")
            .any(|delivery| delivery.value("ActualDeliveryDate").is_ok())
        || root.children(CAC, "InvoicePeriod").next().is_some();
    if !supplied {
        found.add(
            Severity::Warning,
            "cac:Delivery/cbc:ActualDeliveryDate",
            "server-printed-supply",
            &[],
        );
    }
    for (party, key) in [
        ("AccountingSupplierParty", "server-printed-seller"),
        ("AccountingCustomerParty", "server-printed-buyer"),
    ] {
        if !identified(root, party) {
            found.missing(&format!("cac:{party}/cac:Party"), key);
        }
    }
    if DocumentType::of(document) == Some(DocumentType::Correction)
        && root.children(CAC, "BillingReference").next().is_none()
    {
        found.missing("cac:BillingReference", "server-printed-original");
    }
    lines(root, &mut found);
    tax(root, &mut found);
    found.0
}

fn lines(root: Node<'_>, found: &mut Findings) {
    let invoice = root
        .children(CAC, "InvoiceLine")
        .map(|line| (line, "InvoicedQuantity"));
    let credit = root
        .children(CAC, "CreditNoteLine")
        .map(|line| (line, "CreditedQuantity"));
    let mut count = 0;
    for (line, quantity) in invoice.chain(credit) {
        count += 1;
        let complete = line
            .one(CAC, "Item")
            .and_then(|item| item.value("Name"))
            .is_ok()
            && amount(line, quantity).is_some()
            && amount(line, "LineExtensionAmount").is_some()
            && line
                .one(CAC, "Price")
                .is_ok_and(|price| amount(price, "PriceAmount").is_some());
        if !complete {
            let line = line
                .value("ID")
                .map_or_else(|_| count.to_string(), str::to_owned);
            found.add(
                Severity::Error,
                "cac:InvoiceLine",
                "server-printed-line",
                &[("line", line)],
            );
        }
    }
    if count == 0 {
        found.missing("cac:InvoiceLine", "server-printed-lines");
    }
    if root
        .one(CAC, "LegalMonetaryTotal")
        .ok()
        .and_then(|total| amount(total, "PayableAmount"))
        .is_none()
    {
        found.missing(
            "cac:LegalMonetaryTotal/cbc:PayableAmount",
            "server-printed-total",
        );
    }
}

fn tax(root: Node<'_>, found: &mut Findings) {
    let rates = root
        .children(CAC, "TaxTotal")
        .flat_map(|total| total.children(CAC, "TaxSubtotal"))
        .collect::<Vec<_>>();
    let registered = root
        .one(CAC, "AccountingSupplierParty")
        .and_then(|node| node.one(CAC, "Party"))
        .is_ok_and(|party| {
            party.children(CAC, "PartyTaxScheme").any(|scheme| {
                scheme.value("CompanyID").is_ok()
                    && scheme
                        .one(CAC, "TaxScheme")
                        .and_then(|tax| tax.value("ID"))
                        .ok()
                        == Some("VAT")
            })
        });
    // A seller without IČ DPH who charges no tax has nothing to state.
    if rates.is_empty() && registered {
        found.missing("cac:TaxTotal/cac:TaxSubtotal", "server-printed-vat");
    }
    let mut charged = false;
    for rate in rates {
        let category = rate.one(CAC, "TaxCategory").ok();
        let code = category
            .and_then(|category| category.value("ID").ok())
            .unwrap_or_default();
        let percent = category.and_then(|category| amount(category, "Percent"));
        // Outside the scope of the tax there is no rate to state.
        if amount(rate, "TaxableAmount").is_none()
            || amount(rate, "TaxAmount").is_none()
            || code.is_empty()
            || (percent.is_none() && code != "O")
        {
            found.missing("cac:TaxTotal/cac:TaxSubtotal", "server-printed-vat");
            continue;
        }
        let taxed = amount(rate, "TaxAmount").is_some_and(|tax| !tax.is_zero());
        charged |= taxed;
        let reason = ["TaxExemptionReason", "TaxExemptionReasonCode"]
            .iter()
            .any(|name| category.is_some_and(|category| category.value(name).is_ok()));
        if registered && !taxed && matches!(code, "E" | "AE" | "K" | "G" | "O") && !reason {
            found.add(
                Severity::Error,
                "cac:TaxTotal/cac:TaxSubtotal/cac:TaxCategory/cbc:TaxExemptionReason",
                "server-printed-exemption",
                &[("category", code.into())],
            );
        }
    }
    if charged && !registered {
        found.missing(
            "cac:AccountingSupplierParty/cac:Party/cac:PartyTaxScheme/cbc:CompanyID",
            "server-printed-seller-vat",
        );
    }
    let currency = root.value("DocumentCurrencyCode").unwrap_or("EUR");
    let in_euros = root
        .children(CAC, "TaxTotal")
        .flat_map(|total| total.children(CBC, "TaxAmount"))
        .any(|tax| {
            tax.text().is_ok()
                && tax
                    .0
                    .attributes
                    .iter()
                    .any(|(name, value)| name.local == "currencyID" && value == "EUR")
        });
    if charged && currency != "EUR" && !in_euros {
        found.add(
            Severity::Error,
            "cac:TaxTotal/cbc:TaxAmount",
            "server-printed-eur",
            &[("currency", currency.into())],
        );
    }
}

pub(super) fn may_issue(issues: &[Issue]) -> bool {
    issues.iter().all(|issue| issue.severity != Severity::Error)
}

pub(super) fn to_proto(issues: &[Issue]) -> Vec<api::Issue> {
    issues.iter().map(Issue::to_proto).collect()
}

#[test]
fn the_law_decides_what_a_printed_invoice_needs() {
    use crate::modules::einvoicing::tests::database::{EXPECTED, peppol_format};

    let format = Format::from_proto(&peppol_format()).unwrap();
    let found = |xml: &str| {
        check(&format, &crate::modules::xml::parse(xml).unwrap())
            .into_iter()
            .map(|issue| (issue.severity, issue.message))
            .collect::<Vec<_>>()
    };
    let text = |key: &str| crate::i18n::text(key);
    let without = |from: &str, to: &str| {
        let start = EXPECTED.find(from).unwrap();
        let end = start + EXPECTED[start..].find(to).unwrap() + to.len();
        format!("{}{}", &EXPECTED[..start], &EXPECTED[end..])
    };
    assert_eq!(found(EXPECTED), []);
    // Nothing that only Peppol needs.
    let paper = EXPECTED
        .replace(r#"schemeID="0245""#, r#"schemeID="9950""#)
        .replace("2020654321</cbc:EndpointID>", "x</cbc:EndpointID>");
    assert_eq!(found(&paper), []);
    assert_eq!(found(&without("<cbc:EndpointID", "</cbc:EndpointID>")), []);

    let vat = r#"<cbc:TaxAmount currencyID="EUR">34.50</cbc:TaxAmount>"#;
    for (xml, key) in [
        (without("<cbc:ID>FA", "</cbc:ID>"), "server-printed-number"),
        (
            without("<cbc:IssueDate>", "</cbc:IssueDate>"),
            "server-printed-date",
        ),
        (
            without("<cbc:CityName>Bratislava", "</cbc:CityName>"),
            "server-printed-seller",
        ),
        (
            without("<cbc:RegistrationName>Odb", "</cbc:RegistrationName>"),
            "server-printed-buyer",
        ),
        (
            without("<cac:PartyTaxScheme>", "</cac:PartyTaxScheme>"),
            "server-printed-seller-vat",
        ),
        (
            without("<cac:TaxSubtotal>", "</cac:TaxSubtotal>"),
            "server-printed-vat",
        ),
        (
            EXPECTED.replace(
                &format!("150.00</cbc:TaxableAmount>\n      {vat}"),
                "150.00</cbc:TaxableAmount>",
            ),
            "server-printed-vat",
        ),
        // A DIČ does not make the seller a VAT payer.
        (
            EXPECTED.replacen(">VAT<", ">TAX<", 1),
            "server-printed-seller-vat",
        ),
        (
            without("<cbc:PayableAmount", "</cbc:PayableAmount>"),
            "server-printed-total",
        ),
        (
            EXPECTED.replace(">380<", ">384<"),
            "server-printed-original",
        ),
    ] {
        assert_eq!(found(&xml), [(Severity::Error, text(key))], "{key}");
    }
    let line = crate::i18n::text_args("server-printed-line", &[("line", "2".into())]);
    assert_eq!(
        found(&without("<cbc:Name>Travel", "</cbc:Name>")),
        [(Severity::Error, line)]
    );
    assert_eq!(
        found(&without("<cac:Delivery>", "</cac:Delivery>")),
        [(Severity::Warning, text("server-printed-supply"))]
    );
    let foreign = EXPECTED.replace("EUR", "CZK");
    let euros = crate::i18n::text_args("server-printed-eur", &[("currency", "CZK".into())]);
    assert_eq!(found(&foreign), [(Severity::Error, euros)]);
    let exempt = EXPECTED
        .replace(">S<", ">AE<")
        .replace(">34.50<", ">0.00<")
        .replace(">23<", ">0<");
    let reason = crate::i18n::text_args("server-printed-exemption", &[("category", "AE".into())]);
    assert_eq!(found(&exempt), [(Severity::Error, reason)]);
}
