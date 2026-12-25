//! Slovak VAT fields whose presence depends on the rest of the document.

use super::{Issue, Severity};
use crate::modules::einvoicing::{
    presets::DocumentType,
    received::{CAC, CBC},
    ubl::Node,
};
use crate::modules::xml::XmlElement;
use jiff::civil::Date;

#[cfg(test)]
mod tests;

fn error(path: &str, message: &str) -> Issue {
    Issue {
        path: path.into(),
        severity: Severity::Error,
        message: message.into(),
    }
}

pub(in crate::modules::einvoicing) fn domestic_supplier(root: Node<'_>) -> bool {
    domestic_party(root, "AccountingSupplierParty")
}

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

/// A Slovak supplier accounts for VAT in EUR. The validators check the totals.
fn currency(root: Node<'_>, issues: &mut Vec<Issue>) {
    let requires_eur = root.value("DocumentCurrencyCode").is_ok_and(|code| code != "EUR");
    if root.value("TaxCurrencyCode").map_or(requires_eur, |code| code != "EUR") {
        issues.push(error(
            "cbc:TaxCurrencyCode",
            "Use EUR as the VAT accounting currency for a Slovak supplier.",
        ));
    }
}

pub(super) enum Deadline {
    AsConfigured,
    Payment(Option<Date>),
    Issue(Option<Date>),
}

pub(super) fn check(document: &XmlElement, issues: &mut Vec<Issue>) -> Deadline {
    let root = Node(document);
    let Some(kind) = DocumentType::of(document).filter(|_| domestic_supplier(root)) else {
        return Deadline::AsConfigured;
    };
    currency(root, issues);
    let point = root.children(CBC, "TaxPointDate").next();
    let issued = root.value("IssueDate").ok().and_then(|value| value.parse::<Date>().ok());
    if kind == DocumentType::TaxInvoice {
        if let Ok(code) = root.value("DocumentCurrencyCode")
            && let Ok(total) = root.one(CAC, "LegalMonetaryTotal")
            && total.money("PayableAmount", code).is_some_and(|balance| !balance.amount().is_zero())
        {
            issues.push(Issue {
                path: "cac:LegalMonetaryTotal/cbc:PayableAmount".into(),
                severity: Severity::Warning,
                message: "An advance invoice records money already received. Enter the receipt under Prepaid amount and verify that the balance is zero.".into(),
            });
        }
        // For a same-day receipt the issue date also identifies the payment date.
        let Some(point) = point else {
            return Deadline::Issue(issued);
        };
        let payment = point.text().ok().and_then(|value| value.parse::<Date>().ok());
        if payment.zip(issued).is_some_and(|(date, issued)| date > issued) {
            issues.push(error("cbc:TaxPointDate", "The payment date cannot follow the issue date of its tax invoice."));
        }
        return Deadline::Payment(payment);
    }
    let delivery = root
        .one(CAC, "Delivery")
        .and_then(|node| node.value("ActualDeliveryDate"))
        .ok()
        .and_then(|value| value.parse::<Date>().ok());
    if point.is_none() && delivery.zip(issued).is_some_and(|(date, issued)| date != issued) {
        issues.push(error(
            "cbc:TaxPointDate",
            "Enter the VAT point date when the supply date differs from the issue date.",
        ));
    }
    Deadline::AsConfigured
}
