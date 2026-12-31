//! UNCL1001 is scoped to the UBL root and the Peppol process. In particular,
//! code 389 alone does not determine the direction of exchange.

use crate::modules::einvoicing::received::{CBC, CREDIT_NOTE, INVOICE};
use crate::modules::einvoicing::ubl::Node;
use crate::modules::xml::XmlElement;

const BILLING: &str =
    "urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:billing:3.0";
pub(in crate::modules::einvoicing) const SELF_BILLING: &str =
    "urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:selfbilling:3.0";
pub(in crate::modules::einvoicing) const SELF_BILLING_PROCESS: &str =
    "urn:fdc:peppol.eu:2017:poacc:selfbilling:01:1.0";

pub(in crate::modules::einvoicing) fn customization(value: &str, base: &str) -> bool {
    value.trim().strip_prefix(base).is_some_and(|tail| tail.is_empty() || tail.starts_with('#'))
}

// A malformed or missing type code must still reach the Peppol validator.
pub(in crate::modules::einvoicing) fn is_peppol_billing(document: &XmlElement) -> bool {
    matches!(
        (document.name.namespace.as_deref(), document.name.local.as_str()),
        (Some(INVOICE), "Invoice") | (Some(CREDIT_NOTE), "CreditNote")
    ) && Node(document).children(CBC, "CustomizationID").any(|id| {
        customization(&id.0.text, BILLING)
    })
}

/// The UNCL1001 codes of an ordinary invoice. The main layout of a channel
/// writes these, every other type needs a layout that names it.
pub(in crate::modules::einvoicing) fn is_invoice(code: &str) -> bool {
    matches!(code, "80" | "84" | "380" | "383" | "384" | "386" | "388" | "393")
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::modules::einvoicing) enum DocumentType {
    CommercialInvoice,
    TaxInvoice,
    DebitNote,
    Correction,
    FactoredInvoice,
    CreditNote,
    FactoredCreditNote,
    SelfBilledInvoice,
    SelfBilledDebitNote,
    SelfBilledCreditNote,
}

impl DocumentType {
    fn buyer_issued(root: Node<'_>) -> Option<Self> {
        match (root.0.name.namespace.as_deref()?, root.0.name.local.as_str()) {
            (INVOICE, "Invoice") => match root.value("InvoiceTypeCode").ok()? {
                "389" => Some(Self::SelfBilledInvoice),
                "527" => Some(Self::SelfBilledDebitNote),
                _ => None,
            },
            (CREDIT_NOTE, "CreditNote") if root.value("CreditNoteTypeCode").ok()? == "261" => {
                Some(Self::SelfBilledCreditNote)
            }
            _ => None,
        }
    }

    pub(in crate::modules::einvoicing) fn of(document: &XmlElement) -> Option<Self> {
        let root = Node(document);
        match root.value("CustomizationID").ok()? {
            id if customization(id, SELF_BILLING) => return Self::buyer_issued(root),
            id if customization(id, BILLING) => {}
            _ => return None,
        }
        // Only distinguish operations that change Kompress behavior. The
        // validators own the code lists for the selected Peppol release.
        match (
            document.name.namespace.as_deref()?,
            document.name.local.as_str(),
        ) {
            (INVOICE, "Invoice") => match root.value("InvoiceTypeCode").ok()? {
                "380" => Some(Self::CommercialInvoice),
                "388" => Some(Self::TaxInvoice),
                "80" | "84" | "383" => Some(Self::DebitNote),
                "384" => Some(Self::Correction),
                "393" => Some(Self::FactoredInvoice),
                _ => None,
            },
            (CREDIT_NOTE, "CreditNote") => match root.value("CreditNoteTypeCode").ok()? {
                "396" => Some(Self::FactoredCreditNote),
                _ => Some(Self::CreditNote),
            },
            _ => None,
        }
    }
}
