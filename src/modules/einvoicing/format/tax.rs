//! Slovak VAT fields whose presence depends on the rest of the document.

use super::{Issue, Severity};
use crate::modules::einvoicing::{
    presets::DocumentType,
    received::{CAC, CBC},
    ubl::Node,
};
use crate::modules::xml::XmlElement;
use common::iso_money::{IsoMoney, money_from_strings};
use jiff::civil::Date;

fn error(path: &str, message: &str) -> Issue {
    Issue {
        path: path.into(),
        severity: Severity::Error,
        message: message.into(),
    }
}

fn domestic_supplier(root: Node<'_>) -> bool {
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

fn tax_amount(total: Node<'_>, code: &str) -> Option<IsoMoney> {
    let amount = total.one(CBC, "TaxAmount").ok()?;
    let (_, currency) = amount
        .0
        .attributes
        .iter()
        .find(|(name, _)| name.namespace.is_none() && name.local == "currencyID")?;
    (currency == code).then(|| money_from_strings(currency, amount.text().ok()?).ok())?
}

/// BT-111 is additional information in the accounting currency. The VAT
/// breakdown and all payable amounts remain in the document currency.
fn currency(root: Node<'_>, issues: &mut Vec<Issue>) {
    let Ok(code) = root.value("DocumentCurrencyCode") else {
        return;
    };
    let mut totals = root.children(CAC, "TaxTotal");
    let Some(primary) = totals.next() else { return };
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
            let Some(original) = tax_amount(primary, code) else {
                return false;
            };
            let Some(euros) = tax_amount(secondary, "EUR") else {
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
