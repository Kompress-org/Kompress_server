//! Slovak BT-3 = 384 is a new document describing nonfinancial changes to
//! an original invoice. Compare the full XML, including data outside the
//! review projection. Neither reconciliation nor equal totals suffice.

pub(super) mod posting;

use std::collections::{BTreeMap, HashMap};

use common::proto::kompress::einvoicing as api;
use jiff::civil::Date;
use serde::{Deserialize, Serialize};
use tonic::Status;

use super::incoming_invoice::{Node, date};
use super::postman::routing;
use super::received::{CAC, CBC, CREDIT_NOTE, INVOICE};
use crate::digest::sha256_hex;
use crate::i18n;
use crate::modules::xml::{self, XmlElement, invalid_document};

#[derive(Debug)]
pub(super) struct Original {
    pub number: String,
    pub issue_date: Date,
    pub supplier_id: String,
    pub customer_id: String,
}

#[derive(Debug)]
pub(super) struct Reference {
    pub number: String,
    pub issue_date: Date,
    pub supplier_id: String,
    pub customer_id: String,
    pub original_number: String,
    pub original_issue_date: Option<Date>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Change {
    pub path: String,
    pub before: String,
    pub after: String,
    pub payment_sensitive: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Correction {
    pub original_number: String,
    pub original_issue_date: String,
    pub original_xml_sha256: String,
    pub changes: Vec<Change>,
}

impl Correction {
    pub(super) fn payment_sensitive(&self) -> bool {
        self.changes.iter().any(|change| change.payment_sensitive)
    }

    pub(super) fn to_proto(&self) -> api::InvoiceCorrection {
        api::InvoiceCorrection {
            original_number: self.original_number.clone(),
            original_issue_date: self.original_issue_date.clone(),
            original_xml_sha256: self.original_xml_sha256.clone(),
            changes: self
                .changes
                .iter()
                .map(|change| api::CorrectionChange {
                    path: change.path.clone(),
                    before: change.before.clone(),
                    after: change.after.clone(),
                    payment_sensitive: change.payment_sensitive,
                })
                .collect(),
        }
    }
}

fn invoice(document: &XmlElement) -> bool {
    document.name.namespace.as_deref() == Some(INVOICE) && document.name.local == "Invoice"
}

pub(super) fn is_correction(document: &XmlElement) -> bool {
    invoice(document)
        && Node(document)
            .children(CBC, "InvoiceTypeCode")
            .any(|code| code.0.text.trim() == "384")
}

pub(super) fn is_credit_note(document: &XmlElement) -> bool {
    document.name.namespace.as_deref() == Some(CREDIT_NOTE)
        && document.name.local == "CreditNote"
        && Node(document).value("CreditNoteTypeCode").ok() == Some("381")
}

fn slovak(root: Node<'_>, role: &'static str) -> bool {
    root.one(CAC, role).and_then(|node| node.one(CAC, "Party"))
        .and_then(|party| party.one(CAC, "PostalAddress"))
        .and_then(|address| address.one(CAC, "Country"))
        .and_then(|country| country.value("IdentificationCode"))
        .is_ok_and(|code| code == "SK")
}

pub(super) fn issue_date(root: Node<'_>) -> Result<Date, Status> {
    root.value("IssueDate").and_then(date)
        .map_err(|_| i18n::status(tonic::Code::InvalidArgument, "server-invoice-issue-date"))
}

fn header(root: Node<'_>, domestic: bool) -> Result<Original, Status> {
    let participant = |role| routing::participant(root.0, role).map_err(|issue| invalid_document(issue.message));
    let supplier_id = participant("AccountingSupplierParty")?;
    let customer_id = participant("AccountingCustomerParty")?;
    if domestic && (!slovak(root, "AccountingSupplierParty") || !slovak(root, "AccountingCustomerParty")) {
        return Err(invalid_document(i18n::text("server-correction-domestic")));
    }
    Ok(Original {
        number: routing::document_number(root.0).map_err(|issue| invalid_document(issue.message))?,
        issue_date: issue_date(root)?,
        supplier_id,
        customer_id,
    })
}

pub(super) fn read_original(document: &XmlElement) -> Result<Option<Original>, Status> {
    let root = Node(document);
    if invoice(document) && root.optional_value("InvoiceTypeCode")? == Some("380") {
        return header(root, false).map(Some);
    }
    Ok(None)
}

pub(super) fn reference(xml: &str) -> Result<Option<Reference>, Status> {
    let document = xml::parse(xml)?;
    is_correction(&document)
        .then(|| read_reference(&document))
        .transpose()
}

pub(super) fn read_reference(document: &XmlElement) -> Result<Reference, Status> {
    let root = Node(document);
    if !invoice(document) || root.value("InvoiceTypeCode")? != "384" {
        return Err(invalid_document(i18n::text("server-correction-type")));
    }
    preceding_invoice(root, header(root, true)?)
}

pub(super) fn credit_reference(document: &XmlElement) -> Result<Option<Reference>, Status> {
    if !is_credit_note(document) {
        return Ok(None);
    }
    let root = Node(document);
    if !slovak(root, "AccountingSupplierParty") {
        return Ok(None);
    }
    preceding_invoice(root, header(root, false)?).map(Some)
}

fn preceding_invoice(root: Node<'_>, correction: Original) -> Result<Reference, Status> {
    let missing_number = |_| invalid_document(i18n::text("server-invoice-original-number"));
    let reference = root.one(CAC, "BillingReference").map_err(missing_number)?;
    let target = reference.one(CAC, "InvoiceDocumentReference").map_err(missing_number)?;
    let number = target.value("ID").map_err(missing_number)?;
    let issue_date = target.optional_value("IssueDate").and_then(|value| value.map(date).transpose())
        .map_err(|_| invalid_document(i18n::text("server-correction-reference")))?;
    // Only the preceding invoice ID and its optional date may be added in
    // this branch. Other UBL reference children must not escape comparison.
    if reference.0.children.len() != 1
        || target.0.children.len() != 1 + usize::from(issue_date.is_some())
        || !reference.0.attributes.is_empty()
        || !target.0.attributes.is_empty()
        || !reference.0.text.trim().is_empty()
        || !target.0.text.trim().is_empty()
        || target
            .0
            .children
            .iter()
            .any(|child| !child.attributes.is_empty())
    {
        return Err(invalid_document(i18n::text("server-correction-reference")));
    }
    if number.len() > 4096 {
        return Err(invalid_document(i18n::text("server-correction-reference-length")));
    }
    if number == correction.number || issue_date.is_some_and(|date| date > correction.issue_date) {
        return Err(invalid_document(i18n::text("server-correction-number-date")));
    }
    Ok(Reference {
        number: correction.number,
        issue_date: correction.issue_date,
        supplier_id: correction.supplier_id,
        customer_id: correction.customer_id,
        original_number: number.into(),
        original_issue_date: issue_date,
    })
}

// Only descend into recognised UBL containers. The same local name in an
// invoice line, tax breakdown, another namespace or extension stays protected.
#[derive(Clone, Copy)]
enum Scope {
    Invoice,
    PartyRole,
    Party,
    Address,
    AddressLine,
    LegalEntity,
    PartyName,
    Contact,
    Order,
    Payment,
    Account,
}

enum Field {
    Protected,
    Header,
    Reference,
    Text,
    PaymentText,
    PaymentProvider,
    Branch(Scope),
}

fn classify(scope: Scope, child: &XmlElement) -> Field {
    use Scope::*;
    match (
        scope,
        child.name.namespace.as_deref(),
        child.name.local.as_str(),
    ) {
        (Invoice, Some(CBC), "ID" | "InvoiceTypeCode" | "IssueDate") => Field::Header,
        (Invoice, Some(CAC), "BillingReference") => Field::Reference,
        (Invoice, Some(CBC), "Note" | "BuyerReference") => Field::Text,
        (Invoice, Some(CAC), "OrderReference") => Field::Branch(Order),
        (Order, Some(CBC), "ID" | "SalesOrderID") => Field::Text,
        (Invoice, Some(CAC), "AccountingSupplierParty" | "AccountingCustomerParty") => {
            Field::Branch(PartyRole)
        }
        (PartyRole, Some(CAC), "Party") => Field::Branch(Party),
        (Party, Some(CAC), "PartyLegalEntity") => Field::Branch(LegalEntity),
        (LegalEntity, Some(CBC), "RegistrationName") => Field::Text,
        (Party, Some(CAC), "PartyName") => Field::Branch(PartyName),
        (PartyName, Some(CBC), "Name") => Field::Text,
        (Party, Some(CAC), "Contact") => Field::Branch(Contact),
        (Contact, Some(CBC), "Name" | "Telephone" | "ElectronicMail") => Field::Text,
        (Party, Some(CAC), "PostalAddress") => Field::Branch(Address),
        (
            Address,
            Some(CBC),
            "StreetName" | "AdditionalStreetName" | "CityName" | "PostalZone" | "CountrySubentity",
        ) => Field::Text,
        (Address, Some(CAC), "AddressLine") => Field::Branch(AddressLine),
        (AddressLine, Some(CBC), "Line") => Field::Text,
        (Invoice, Some(CAC), "PaymentMeans") => Field::Branch(Payment),
        (Payment, Some(CBC), "PaymentID") => Field::PaymentText,
        (Payment, Some(CAC), "PayeeFinancialAccount") => Field::Branch(Account),
        (Account, Some(CBC), "ID" | "Name") => Field::PaymentText,
        (Account, Some(CAC), "FinancialInstitutionBranch") => Field::PaymentProvider,
        _ => Field::Protected,
    }
}

#[derive(Clone, Copy)]
enum Side {
    Original,
    Correction,
}

type Values = BTreeMap<String, (String, bool)>;

// BT-86 can contain a clearing code as well as a BIC. Only a bare identifier
// may disappear with its optional container during the comparison.
fn payment_provider_id(branch: &XmlElement, index: u32) -> Result<&str, Status> {
    let id = Node(branch).one(CBC, "ID")?;
    if index != 1
        || !branch.attributes.is_empty()
        || !branch.text.trim().is_empty()
        || branch.children.len() != 1
        || !id.0.attributes.is_empty()
    {
        return Err(invalid_document(i18n::text("server-correction-protected")));
    }
    id.text()
}

// Remove only the fields accounted for by the lookup and change list.
// The remaining tree must match in full, including attributes and order.
fn extract(
    element: &mut XmlElement,
    scope: Scope,
    path: &str,
    values: &mut Values,
    side: Side,
) -> Result<(), Status> {
    let mut ordinals = HashMap::new();
    for mut child in std::mem::take(&mut element.children) {
        let field = classify(scope, &child);
        match field {
            Field::Protected => {}
            Field::Header => child.text.clear(),
            Field::Reference if matches!(side, Side::Correction) => continue,
            Field::Reference => {
                return Err(invalid_document(i18n::text("server-correction-chain")));
            }
            Field::Branch(_) | Field::Text | Field::PaymentText | Field::PaymentProvider => {
                let prefix = if child.name.namespace.as_deref() == Some(CAC) {
                    "cac"
                } else {
                    "cbc"
                };
                let name = format!("{prefix}:{}", child.name.local);
                let index = ordinals.entry(name.clone()).or_insert(0_u32);
                *index += 1;
                let mut here = format!("{path}/{name}");
                if *index > 1 {
                    here.push_str(&format!("[{index}]"));
                }
                if let Field::Branch(next) = field {
                    extract(&mut child, next, &here, values, side)?;
                    if matches!(
                        next,
                        Scope::Order | Scope::Contact | Scope::PartyName | Scope::AddressLine
                    ) && child.children.is_empty()
                        && child.attributes.is_empty()
                        && child.text.trim().is_empty()
                    {
                        continue;
                    }
                } else {
                    let text = if matches!(field, Field::PaymentProvider) {
                        here.push_str("/cbc:ID");
                        payment_provider_id(&child, *index)?
                    } else {
                        Node(&child).text()?
                    };
                    if text.len() > 4096 || values.len() >= 128 {
                        return Err(invalid_document(i18n::text("server-correction-size")));
                    }
                    let payment = matches!(field, Field::PaymentText | Field::PaymentProvider);
                    values.insert(here, (text.into(), payment));
                    if child.attributes.is_empty() {
                        continue;
                    }
                    child.text.clear();
                }
            }
        }
        element.children.push(child);
    }
    Ok(())
}

fn same_protected_data(original: &XmlElement, corrected: &XmlElement) -> bool {
    if original.name.namespace != corrected.name.namespace
        || original.name.local != corrected.name.local
        || original.children.len() != corrected.children.len()
        || original.attributes.len() != corrected.attributes.len()
        || !original.attributes.iter().all(|(name, value)| {
            corrected.attributes.iter().any(|(other, actual)| {
                name.namespace == other.namespace && name.local == other.local && value == actual
            })
        })
    {
        return false;
    }
    if original.text.trim() != corrected.text.trim() {
        let name = original.name.local.as_str();
        let numeric = original.name.namespace.as_deref() == Some(CBC)
            && (name.ends_with("Amount")
                || matches!(
                    name,
                    "InvoicedQuantity" | "BaseQuantity" | "Percent" | "MultiplierFactorNumeric"
                ));
        if !numeric
            || !matches!((Node(original).decimal(), Node(corrected).decimal()), (Ok(a), Ok(b)) if a == b)
        {
            return false;
        }
    }
    original
        .children
        .iter()
        .zip(&corrected.children)
        .all(|(a, b)| same_protected_data(a, b))
}

fn is(element: &XmlElement, namespace: &str, name: &str) -> bool {
    element.name.namespace.as_deref() == Some(namespace) && element.name.local == name
}

// A Slovak correction must state BT-7 whenever its issue date differs from
// the delivery date, even if the original left BT-7 out. Set the added date
// aside when it only repeats the original's delivery date. BR-CO-03 forbids
// BT-8 next to it, so BT-7 may replace code 35, which names that same date.
// Codes 3 (issue date) and 432 (payment date) name another tax point and
// stay protected.
fn set_aside_restated_tax_point(
    original: &mut XmlElement,
    corrected: &mut XmlElement,
) -> Result<(), Status> {
    const ACTUAL_DELIVERY: &str = "35";
    let root = Node(original);
    if root.optional_value("TaxPointDate")?.is_some() {
        return Ok(());
    }
    let Ok(point) = Node(corrected).one(CBC, "TaxPointDate") else {
        return Ok(());
    };
    let delivered = root.one(CAC, "Delivery").and_then(|delivery| delivery.value("ActualDeliveryDate"));
    if !point.0.attributes.is_empty()
        || !delivered.is_ok_and(|day| date(day).is_ok() && point.text().is_ok_and(|text| text == day))
    {
        return Ok(());
    }
    if root.has_tax_point_code() {
        let code = root.one(CAC, "InvoicePeriod").and_then(|period| period.one(CBC, "DescriptionCode"));
        if !code.is_ok_and(|code| code.0.attributes.is_empty()
            && code.text().is_ok_and(|text| text == ACTUAL_DELIVERY)) {
            return Ok(());
        }
        for period in original.children.iter_mut().filter(|child| is(child, CAC, "InvoicePeriod")) {
            period.children.retain(|child| !is(child, CBC, "DescriptionCode"));
        }
        original.children.retain(|child| !is(child, CAC, "InvoicePeriod") || !child.children.is_empty());
    }
    corrected.children.retain(|child| !is(child, CBC, "TaxPointDate"));
    Ok(())
}

pub(super) fn compare(original_xml: &str, correction_xml: &str) -> Result<Correction, Status> {
    let mut original = xml::parse(original_xml)?;
    let mut corrected = xml::parse(correction_xml)?;
    if !invoice(&original) || Node(&original).value("InvoiceTypeCode")? != "380" {
        return Err(invalid_document(i18n::text("server-correction-original-type")));
    }
    let source = header(Node(&original), true)?;
    let reference = read_reference(&corrected)?;
    if source.number != reference.original_number
        || source.issue_date > reference.issue_date
        || reference
            .original_issue_date
            .is_some_and(|day| day != source.issue_date)
        || source.supplier_id != reference.supplier_id
        || source.customer_id != reference.customer_id
    {
        return Err(invalid_document(i18n::text("server-correction-mismatch")));
    }
    set_aside_restated_tax_point(&mut original, &mut corrected)?;
    let mut before = Values::new();
    let mut after = Values::new();
    extract(
        &mut original,
        Scope::Invoice,
        "Invoice",
        &mut before,
        Side::Original,
    )?;
    extract(
        &mut corrected,
        Scope::Invoice,
        "Invoice",
        &mut after,
        Side::Correction,
    )?;
    if !same_protected_data(&original, &corrected) {
        return Err(invalid_document(i18n::text("server-correction-protected")));
    }

    let mut changes = Vec::new();
    for (path, (old, payment_sensitive)) in before {
        let new = after
            .remove(&path)
            .map(|(value, _)| value)
            .unwrap_or_default();
        if old != new {
            changes.push(Change {
                path,
                before: old,
                after: new,
                payment_sensitive,
            });
        }
    }
    for (path, (value, payment_sensitive)) in after {
        changes.push(Change {
            path,
            before: String::new(),
            after: value,
            payment_sensitive,
        });
    }
    if changes.is_empty() {
        return Err(invalid_document(i18n::text("server-correction-unchanged")));
    }
    Ok(Correction {
        original_number: source.number,
        original_issue_date: source.issue_date.to_string(),
        original_xml_sha256: sha256_hex(original_xml.as_bytes()),
        changes,
    })
}

#[cfg(test)]
mod tests {
    use super::super::{incoming_invoice, protocol::Protocol, tests::database::EXPECTED};
    use super::*;

    const SOURCE: &str = "FA-2027-0001";
    const REFERENCE: &str = "<cac:BillingReference><cac:InvoiceDocumentReference><cbc:ID>FA-2027-0001</cbc:ID><cbc:IssueDate>2027-01-05</cbc:IssueDate></cac:InvoiceDocumentReference></cac:BillingReference>";

    fn corrected() -> String {
        EXPECTED
            .replace(SOURCE, "OP-2027-0002")
            .replace(">380<", ">384<")
            .replacen("2027-01-05", "2027-01-07", 1)
            .replace(
                "<cac:AccountingSupplierParty>",
                &format!("{REFERENCE}<cac:AccountingSupplierParty>"),
            )
            .replace("81101", "81102")
    }

    #[test]
    fn typed_correction_retains_the_original_financial_view_and_exposes_only_real_changes() {
        let xml = corrected()
            .replace("</cbc:InvoiceTypeCode>", "</cbc:InvoiceTypeCode><cbc:TaxPointDate>2027-01-05</cbc:TaxPointDate>")
            .replace("12.00</cbc:PriceAmount>", "12.0</cbc:PriceAmount>")
            .replace("10</cbc:InvoicedQuantity>", "10.000</cbc:InvoicedQuantity>")
            .replace("SK3112000000198742637541", "SK8975000000000012345671")
            .replace("20270001", "20270002")
            .replace("xmlns:cbc=", "xmlns:basic=")
            .replace("cbc:", "basic:");
        let baseline = read_original(&xml::parse(EXPECTED).unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(baseline.number, SOURCE);
        assert!(read_original(&xml::parse(&xml).unwrap()).unwrap().is_none());
        assert!(reference(EXPECTED).unwrap().is_none());
        let target = reference(&xml).unwrap().unwrap();
        assert_eq!(target.number, "OP-2027-0002");
        assert_eq!(target.original_issue_date, Some(baseline.issue_date));
        let linked = compare(EXPECTED, &xml).unwrap();
        assert!(compare(EXPECTED, &xml.replace("2027-01-05</basic:TaxPointDate>", "2027-01-04</basic:TaxPointDate>")).is_err());
        assert_eq!(linked.original_xml_sha256, sha256_hex(EXPECTED.as_bytes()));
        assert!(linked.payment_sensitive());
        let view = linked.to_proto();
        assert_eq!(view.original_number, SOURCE);
        assert_eq!(view.original_issue_date, "2027-01-05");
        assert_eq!(view.changes.len(), 3);
        assert_eq!(
            view.changes
                .iter()
                .filter(|change| change.payment_sensitive)
                .count(),
            2
        );
        let postal = view
            .changes
            .iter()
            .find(|change| !change.payment_sensitive)
            .unwrap();
        assert!(postal.path.ends_with("/cbc:PostalZone"));
        assert_eq!((&*postal.before, &*postal.after), ("81101", "81102"));
        let projected = incoming_invoice::parse(&xml).unwrap().to_proto();
        assert_eq!(projected.kind(), api::ReceivedKind::Correction);
        assert_eq!(projected.prior_invoice_numbers, [SOURCE]);
        assert_eq!(
            projected.payable,
            incoming_invoice::parse(EXPECTED)
                .unwrap()
                .to_proto()
                .payable
        );
        let doc = xml::parse(&xml).unwrap();
        assert!(
            incoming_invoice::validate_outgoing(&doc, Protocol::HttpPost, None)
                .unwrap()
                .is_empty()
        );
    }

    // Delivered on 4 January, a day before the original was issued.
    fn delivered_earlier(xml: &str) -> String {
        xml.replace("2027-01-05</cbc:ActualDeliveryDate>", "2027-01-04</cbc:ActualDeliveryDate>")
    }

    fn with_tax_point(xml: &str, day: &str) -> String {
        xml.replace("</cbc:InvoiceTypeCode>",
            &format!("</cbc:InvoiceTypeCode><cbc:TaxPointDate>{day}</cbc:TaxPointDate>"))
    }

    fn with_period(xml: &str, content: &str) -> String {
        xml.replace("<cac:AccountingSupplierParty>",
            &format!("<cac:InvoicePeriod>{content}</cac:InvoicePeriod><cac:AccountingSupplierParty>"))
    }

    fn sendable(xml: &str) -> bool {
        incoming_invoice::validate_outgoing(&xml::parse(xml).unwrap(), Protocol::SapiSk, None)
            .unwrap()
            .is_empty()
    }

    #[test]
    fn a_correction_may_add_only_the_originals_delivery_date_as_the_tax_point() {
        let original = delivered_earlier(EXPECTED);
        let undated = delivered_earlier(&corrected());
        assert!(!sendable(&undated));
        let next = with_tax_point(&undated, "2027-01-04");
        assert!(sendable(&next));
        assert_eq!(compare(&original, &next).unwrap().changes, compare(&original, &undated).unwrap().changes);
        for day in ["2027-01-03", "2027-01-05", "2027-01-07"] {
            assert!(compare(&original, &with_tax_point(&undated, day)).is_err(), "{day}");
        }
        let dated = with_tax_point(&original, "2027-01-04");
        assert!(compare(&dated, &next).is_ok());
        assert!(compare(&dated, &undated).is_err());
        assert!(compare(&dated, &with_tax_point(&undated, "2027-01-03")).is_err());
    }

    #[test]
    fn a_tax_point_date_may_replace_only_the_code_for_the_same_delivery_date() {
        let original = delivered_earlier(EXPECTED);
        let undated = delivered_earlier(&corrected());
        let next = with_tax_point(&undated, "2027-01-04");
        let code = |code: &str| format!("<cbc:DescriptionCode>{code}</cbc:DescriptionCode>");
        let start = "<cbc:StartDate>2027-01-01</cbc:StartDate>";

        let coded = with_period(&original, &code("35"));
        assert!(compare(&coded, &next).is_ok());
        assert!(compare(&coded, &with_period(&undated, &code("35"))).is_ok());
        assert!(compare(&coded, &with_tax_point(&undated, "2027-01-05")).is_err());
        let both = with_period(&next, &code("35"));
        assert!(!sendable(&both));
        assert!(compare(&coded, &both).is_err());

        let period = with_period(&original, &format!("{start}{}", code("35")));
        let kept = with_period(&next, start);
        assert!(sendable(&kept));
        assert!(compare(&period, &kept).is_ok());
        assert!(compare(&period, &next).is_err());
        for other in ["3", "432"] {
            assert!(compare(&with_period(&original, &code(other)), &next).is_err(), "{other}");
        }
    }

    fn with_branch(xml: &str, branch: &str) -> String {
        xml.replace(
            "</cac:PayeeFinancialAccount>",
            &format!("{branch}</cac:PayeeFinancialAccount>"),
        )
    }

    #[test]
    fn adding_replacing_or_removing_the_payment_provider_requires_review() {
        let path = "Invoice/cac:PaymentMeans/cac:PayeeFinancialAccount/cac:FinancialInstitutionBranch/cbc:ID";
        let bic = "<cac:FinancialInstitutionBranch><cbc:ID>TATRSKBX</cbc:ID></cac:FinancialInstitutionBranch>";
        let clearing = bic.replace("TATRSKBX", "1100");
        let next = corrected().replace("81102", "81101");
        let original = with_branch(EXPECTED, bic);
        for (old, new, before, after) in [
            (EXPECTED, with_branch(&next, bic), "", "TATRSKBX"),
            (original.as_str(), with_branch(&next, &clearing), "TATRSKBX", "1100"),
            (original.as_str(), next.clone(), "TATRSKBX", ""),
        ] {
            let comparison = compare(old, &new).unwrap();
            assert_eq!(comparison.changes, [Change {
                path: path.into(), before: before.into(), after: after.into(), payment_sensitive: true,
            }]);
            assert!(incoming_invoice::parse(&new).is_ok());
        }
        let next = with_branch(&next, &clearing)
            .replace("SK3112000000198742637541", "SK8975000000000012345671")
            .replace("xmlns:cbc=", "xmlns:basic=")
            .replace("cbc:", "basic:");
        let result = compare(&original, &next).unwrap();
        assert_eq!(result.changes.len(), 2);
        assert!(result.changes.iter().all(|change| change.payment_sensitive));
        assert!(result.changes.iter().any(|change| change.path == path && change.after == "1100"));
        assert!(result.changes.iter().any(|change| {
            change.path == "Invoice/cac:PaymentMeans/cac:PayeeFinancialAccount/cbc:ID"
                && change.after == "SK8975000000000012345671"
        }));
        assert!(compare(&original, &next.replace("2027-01-19", "2027-01-20")).is_err());
    }

    #[test]
    fn a_payment_provider_must_be_one_bare_identifier_at_the_exact_account_path() {
        let id = "<cbc:ID>TATRSKBX</cbc:ID>";
        let branch = format!("<cac:FinancialInstitutionBranch>{id}</cac:FinancialInstitutionBranch>");
        for malformed in [
            branch.repeat(2),
            branch.replace(id, ""),
            branch.replace(id, &id.repeat(2)),
            branch.replace("TATRSKBX", " "),
            branch.replace("TATRSKBX", "<cbc:Name>Bank</cbc:Name>"),
            branch.replacen("Branch>", "Branch unexpected='1'>", 1),
            branch.replace("<cbc:ID>", "<cbc:ID schemeID='BIC'>"),
            branch.replace(id, &format!("other{id}")),
            branch.replace(id, &format!("{id}<cbc:Name>Bank</cbc:Name>")),
            branch.replace(id, "<other:ID xmlns:other='urn:other'>1100</other:ID>"),
        ] {
            let original = with_branch(EXPECTED, &malformed);
            let next = with_branch(&corrected(), &malformed);
            assert!(compare(&original, &next).is_err(), "{malformed}");
            assert!(compare(EXPECTED, &next).is_err(), "{malformed}");
        }
        let wrong_namespace = branch.replace("cac:", "x:").replace(
            "<x:FinancialInstitutionBranch>", "<x:FinancialInstitutionBranch xmlns:x='urn:other'>",
        );
        assert!(compare(EXPECTED, &with_branch(&corrected(), &wrong_namespace)).is_err());
        for tag in ["</cac:PaymentMeans>", "</cac:Item>"] {
            let misplaced = corrected().replacen(tag, &format!("{branch}{tag}"), 1);
            assert!(compare(EXPECTED, &misplaced).is_err());
        }
    }

    #[test]
    fn same_day_and_optional_preceding_date_are_supported_but_the_reference_is_required() {
        let xml = corrected().replace("2027-01-07", "2027-01-05").replace(
            REFERENCE,
            &REFERENCE.replace("<cbc:IssueDate>2027-01-05</cbc:IssueDate>", ""),
        );
        let result = compare(EXPECTED, &xml).unwrap();
        assert!(!result.payment_sensitive());
        assert_eq!(result.changes.len(), 1);
        for invalid in [
            xml.replace("<cbc:ID>FA-2027-0001</cbc:ID>", ""),
            xml.replace("OP-2027-0002", SOURCE),
            xml.replace("2027-01-05", "2027-01-04"),
            xml.replace(SOURCE, "INV-UNKNOWN"),
            corrected().replace(REFERENCE, ""),
            corrected().replace(REFERENCE, &REFERENCE.repeat(2)),
            corrected().replace(REFERENCE, &REFERENCE.replace("2027-01-05", "2027-01-04")),
            corrected().replace(
                REFERENCE,
                &REFERENCE.replace(
                    "</cac:BillingReference>",
                    "<cbc:ID>extra</cbc:ID></cac:BillingReference>",
                ),
            ),
            corrected().replace("81102", "81101"),
        ] {
            assert!(compare(EXPECTED, &invalid).is_err());
        }
        let prior = EXPECTED.replace(
            "<cac:AccountingSupplierParty>",
            &format!("{REFERENCE}<cac:AccountingSupplierParty>"),
        );
        assert!(compare(&prior, &corrected()).is_err());
        assert!(compare(&corrected(), &xml).is_err());
    }

    #[test]
    fn domestic_and_financial_constraints_cannot_be_bypassed_by_equal_totals() {
        for (old, new) in [
            (">SK<", ">CZ<"),
            ("2020123456", "2020999999"),
            ("2020654321", "2020999011"),
            ("SK2020123456", "SK2020888888"),
            ("12345679", "12340000"),
            (">23<", ">20<"),
            (">10</cbc:InvoicedQuantity>", ">20</cbc:InvoicedQuantity>"),
            (">12.00<", ">12.000001<"),
            ("unitCode=\"HUR\"", "unitCode=\"C62\""),
            ("currencyID=\"EUR\"", "currencyID=\"USD\""),
            (">34.50<", ">35.50<"),
            (">184.50<", ">183.50<"),
            ("2027-01-19", "2027-01-20"),
            ("Consulting", "Replaced line"),
            (
                "2027-01-05</cbc:ActualDeliveryDate>",
                "2027-01-04</cbc:ActualDeliveryDate>",
            ),
            ("<cbc:PaymentMeansCode>30", "<cbc:PaymentMeansCode>31"),
            (
                "<cac:Price>",
                "<cac:Price><cbc:BaseQuantity>2</cbc:BaseQuantity>",
            ),
            ("<cac:Item>", "<cac:AllowanceCharge/><cac:Item>"),
            ("<cbc:CityName>", "<cbc:CityName unexpected=\"1\">"),
            (
                "<cac:TaxTotal>",
                "<other:Note xmlns:other=\"different\">x</other:Note><cac:TaxTotal>",
            ),
        ] {
            let xml = corrected().replacen(old, new, 1);
            assert_ne!(xml, corrected(), "fixture needs {old}");
            assert!(compare(EXPECTED, &xml).is_err(), "{old}");
        }
        let balanced = corrected()
            .replace(">10</cbc:InvoicedQuantity>", ">20</cbc:InvoicedQuantity>")
            .replace(">12.00<", ">6.00<");
        assert!(!incoming_invoice::parse(&balanced).unwrap().blocked());
        assert!(compare(EXPECTED, &balanced).is_err());
        let foreign = |xml: &str| xml.replace(">SK<", ">DE<");
        assert!(compare(&foreign(EXPECTED), &foreign(&corrected())).is_err());
    }

    #[test]
    fn added_and_removed_optional_fields_are_visible_without_relaxing_the_whitelist() {
        let note = "<cbc:Note>Original text</cbc:Note>";
        let source = EXPECTED.replace(
            "<cbc:DocumentCurrencyCode>",
            &format!("{note}<cbc:DocumentCurrencyCode>"),
        );
        let email = "<cac:Contact><cbc:ElectronicMail>a@b.sk</cbc:ElectronicMail></cac:Contact>";
        let next = corrected().replacen("</cac:Party>", &format!("{email}</cac:Party>"), 1);
        let result = compare(&source, &next).unwrap();
        assert!(
            result
                .changes
                .iter()
                .any(|change| change.after == "a@b.sk" && change.before.is_empty())
        );
        assert!(
            result
                .changes
                .iter()
                .any(|change| change.before == "Original text" && change.after.is_empty())
        );
        assert!(compare(&source, &next.replace("a@b.sk", &"x".repeat(4097))).is_err());
        assert!(compare(&source, &next.replace(email, &email.repeat(130))).is_err());
    }

    #[test]
    fn a_correction_without_profile_ids_still_enters_http_validation() {
        let xml = corrected()
            .replace("billing:3.0", "other")
            .replace("billing:01:1.0", "other");
        let doc = xml::parse(&xml).unwrap();
        assert!(incoming_invoice::validate_outgoing(&doc, Protocol::HttpPost, None).is_some());
        let invalid = xml::parse(&xml.replace(REFERENCE, "")).unwrap();
        assert!(
            !incoming_invoice::validate_outgoing(&invalid, Protocol::HttpPost, None)
                .unwrap()
                .is_empty()
        );
    }
}
