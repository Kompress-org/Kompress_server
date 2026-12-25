//! Informational sending date for advance invoices.

use crate::modules::einvoicing::{
    presets::DocumentType,
    received::{CAC, CBC},
    ubl::Node,
};
use crate::modules::xml::XmlElement;
use jiff::civil::Date;

pub(in crate::modules::einvoicing) fn domestic_party(root: Node<'_>, party: &'static str) -> bool {
    let Ok(party) = root.one(CAC, party).and_then(|node| node.one(CAC, "Party")) else {
        return false;
    };
    if let Some(id) = party.children(CAC, "PartyTaxScheme").find_map(|scheme| {
        let tax = scheme.one(CAC, "TaxScheme").ok()?.value("ID").ok()?;
        (tax == "VAT").then(|| scheme.value("CompanyID").ok()).flatten()
    }) {
        return id.starts_with("SK");
    }
    party.one(CAC, "PostalAddress")
        .and_then(|address| address.one(CAC, "Country"))
        .and_then(|country| country.value("IdentificationCode"))
        .ok() == Some("SK")
}

pub(super) enum Deadline {
    AsConfigured,
    Unknown,
    Payment(Option<Date>),
    Issue(Option<Date>),
}

pub(super) fn deadline(document: &XmlElement) -> Deadline {
    let root = Node(document);
    use DocumentType as D;
    let kind = DocumentType::of(document);
    if matches!(kind, Some(D::Correction | D::DebitNote | D::SelfBilledDebitNote
        | D::CreditNote | D::FactoredCreditNote | D::SelfBilledCreditNote))
    {
        return Deadline::Unknown;
    }
    if kind == Some(D::TaxInvoice) && domestic_party(root, "AccountingSupplierParty") {
        let issued = root.value("IssueDate").ok().and_then(|value| value.parse::<Date>().ok());
        let point = root.children(CBC, "TaxPointDate").next();
        // For a same-day receipt the issue date also identifies the payment date.
        let Some(point) = point else {
            return Deadline::Issue(issued);
        };
        let payment = point.text().ok().and_then(|value| value.parse::<Date>().ok());
        return Deadline::Payment(payment);
    }
    Deadline::AsConfigured
}
