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
    [
        "AccountingSupplierParty",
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

/// BT-111 is additional information in the accounting currency. The VAT
/// breakdown and all payable amounts remain in the document currency.
fn currency(root: Node<'_>, issues: &mut Vec<Issue>) {
    let Ok(code) = root.value("DocumentCurrencyCode") else {
        return;
    };
    let mut totals = root.children(CAC, "TaxTotal");
    let primary = totals.next();
    let secondary = totals.next();
    if code == "EUR" {
        if secondary.is_some() || root.children(CBC, "TaxCurrencyCode").next().is_some() {
            issues.push(error(
                "cbc:TaxCurrencyCode",
                "Do not enter a separate VAT currency or VAT in EUR on an invoice already in EUR.",
            ));
        }
        return;
    }
    let valid = root.value("TaxCurrencyCode").ok() == Some("EUR")
        && totals.next().is_none()
        && secondary.is_some_and(|secondary| {
            let Some(original) = primary.and_then(|total| total.money("TaxAmount", code)) else {
                return false;
            };
            let Some(euros) = secondary.money("TaxAmount", "EUR") else {
                return false;
            };
            secondary.children(CAC, "TaxSubtotal").next().is_none()
                && euros.amount().normalize().scale() <= 2
                && (original.amount().is_zero() && euros.amount().is_zero()
                    || !original.amount().is_zero()
                        && (euros.amount().is_zero()
                            || original.amount().is_sign_negative()
                                == euros.amount().is_sign_negative()))
        });
    if !valid {
        issues.push(error(
            "cac:TaxTotal[2]/cbc:TaxAmount",
            "For a foreign currency invoice, enter EUR as the VAT currency and the converted VAT total in EUR with the same sign as the original VAT.",
        ));
    }
}

pub(super) enum Deadline {
    AsConfigured,
    Payment(Option<Date>),
}

pub(super) fn check(document: &XmlElement, issues: &mut Vec<Issue>) -> Deadline {
    let root = Node(document);
    let Some(kind) = DocumentType::of(document).filter(|_| domestic_supplier(root)) else {
        return Deadline::AsConfigured;
    }
    currency(root, issues);
    let point = root.value("TaxPointDate").ok().and_then(|value| value.parse::<Date>().ok());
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
        if point.is_none() {
            issues.push(error("cbc:TaxPointDate", "Enter the date the advance payment was received as the VAT point date."));
        } else if let Some(issued) = root.value("IssueDate").ok().and_then(|value| value.parse::<Date>().ok())
            && point.is_some_and(|date| date > issued)
        {
            issues.push(error("cbc:TaxPointDate", "The payment date cannot follow the issue date of its tax invoice."));
        }
        return Deadline::Payment(point);
    }
    let delivery = root
        .one(CAC, "Delivery")
        .and_then(|node| node.value("ActualDeliveryDate"))
        .ok();
    let known_difference = delivery.is_some() && delivery != root.value("IssueDate").ok();
    if (known_difference || root.children(CBC, "TaxPointDate").next().is_some()) && point.is_none()
    {
        issues.push(error(
            "cbc:TaxPointDate",
            "Enter the VAT point date when the supply date differs from the issue date.",
        ));
    }
    Deadline::AsConfigured
}
