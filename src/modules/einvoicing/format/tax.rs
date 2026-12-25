//! Informational sending date for advance invoices.

use crate::modules::einvoicing::{
    presets::DocumentType,
    received::{CAC, CBC},
    ubl::Node,
};
use crate::modules::xml::XmlElement;
use jiff::civil::Date;

pub(in crate::modules::einvoicing) fn domestic_party(root: Node<'_>, party: &'static str) -> bool {
    [
        party,
        "Party",
        "PostalAddress",
        "Country",
    ]
    .into_iter()
    .try_fold(root, |node, name| node.one(CAC, name))
    .and_then(|country| country.value("IdentificationCode"))
    .ok()
        == Some("SK")
}

pub(super) enum Deadline {
    AsConfigured,
    Payment(Option<Date>),
    Issue(Option<Date>),
}

pub(super) fn deadline(document: &XmlElement) -> Deadline {
    let root = Node(document);
    if DocumentType::of(document) == Some(DocumentType::TaxInvoice) && domestic_party(root, "AccountingSupplierParty") {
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
