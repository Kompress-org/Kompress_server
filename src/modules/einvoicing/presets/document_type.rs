//! UNCL1001 is scoped to the UBL root and the Peppol process. In particular,
//! code 389 alone does not determine the direction of exchange.

use crate::modules::einvoicing::received::{CAC, CREDIT_NOTE, INVOICE};
use crate::modules::einvoicing::ubl::Node;
use crate::modules::xml::XmlElement;

use super::{Issue, Severity};

pub(super) const BILLING: &str = "urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:billing:3.0";
pub(in crate::modules::einvoicing) const SELF_BILLING: &str = "urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:selfbilling:3.0";
pub(in crate::modules::einvoicing) const SELF_BILLING_PROCESS: &str = "urn:fdc:peppol.eu:2017:poacc:selfbilling:01:1.0";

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
    pub(in crate::modules::einvoicing) fn of(document: &XmlElement) -> Option<Self> {
        let root = Node(document);
        let contract = root.value("CustomizationID").ok()?;
        match (document.name.namespace.as_deref()?, document.name.local.as_str()) {
            (INVOICE, "Invoice") => match (contract, root.value("InvoiceTypeCode").ok()?) {
                (BILLING, "380") => Some(Self::CommercialInvoice),
                (BILLING, "388") => Some(Self::TaxInvoice),
                (BILLING, "383") => Some(Self::DebitNote),
                (BILLING, "384") => Some(Self::Correction),
                (BILLING, "393") => Some(Self::FactoredInvoice),
                // Peppol BIS Billing §12.1.1 permits these to be processed as 380.
                (BILLING, "80" | "82" | "84" | "102" | "218" | "219" | "331" | "382" | "395" | "553" | "575" | "623" | "780" | "817" | "870" | "875" | "876" | "877") => Some(Self::CommercialInvoice),
                (SELF_BILLING, "389") => Some(Self::SelfBilledInvoice),
                (SELF_BILLING, "527") => Some(Self::SelfBilledDebitNote),
                _ => None,
            },
            (CREDIT_NOTE, "CreditNote") => match (contract, root.value("CreditNoteTypeCode").ok()?) {
                (BILLING, "381" | "81" | "83" | "532") => Some(Self::CreditNote),
                (BILLING, "396") => Some(Self::FactoredCreditNote),
                (SELF_BILLING, "261") => Some(Self::SelfBilledCreditNote),
                _ => None,
            },
            _ => None,
        }
    }

    pub(super) fn reference_issue(self, root: Node<'_>) -> Option<Issue> {
        if matches!(self, Self::DebitNote | Self::SelfBilledDebitNote | Self::SelfBilledCreditNote | Self::FactoredCreditNote) {
            let mut references = root.children(CAC, "BillingReference").peekable();
            if references.peek().is_none() || references.any(|reference| {
                reference.one(CAC, "InvoiceDocumentReference").and_then(|invoice| invoice.value("ID")).is_err()
            }) {
                return Some(Issue {
                    severity: Severity::Error,
                    path: "cac:BillingReference/cac:InvoiceDocumentReference/cbc:ID".into(),
                    message: "Every preceding invoice needs its original invoice number.".into(),
                });
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::modules::einvoicing::received::CBC;
    use crate::modules::xml::parse;

    #[test]
    fn debit_note_requires_the_original_number_in_each_reference() {
        let issue = |refs: &str| {
            let doc = parse(&format!(r#"<Invoice xmlns="{INVOICE}" xmlns:a="{CAC}" xmlns:b="{CBC}">
                <b:CustomizationID>{BILLING}</b:CustomizationID><b:InvoiceTypeCode>383</b:InvoiceTypeCode>
                <b:BuyerReference>Order</b:BuyerReference>{refs}</Invoice>"#)).unwrap();
            assert_eq!(DocumentType::of(&doc), Some(DocumentType::DebitNote));
            super::super::peppol_reference_issue(&doc)
        };
        let reference = "<a:BillingReference><a:InvoiceDocumentReference><b:ID>FA-1</b:ID></a:InvoiceDocumentReference></a:BillingReference>";
        assert!(issue(reference).is_none());
        for bad in ["", "<a:BillingReference/>", &reference.replace("FA-1", " "), &format!("{reference}<a:BillingReference/>")] {
            assert!(issue(bad).is_some());
        }
    }
}
