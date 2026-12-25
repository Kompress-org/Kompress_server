//! UNCL1001 is scoped to the UBL root and the Peppol process. In particular,
//! code 389 alone does not determine the direction of exchange.

use crate::modules::einvoicing::format::{Issue, Severity, tax::domestic_supplier};
use crate::modules::einvoicing::received::{CAC, CBC, CREDIT_NOTE, INVOICE};
use crate::modules::einvoicing::ubl::Node;
use crate::modules::xml::XmlElement;

const BILLING: &str =
    "urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:billing:3.0";
pub(in crate::modules::einvoicing) const SELF_BILLING: &str =
    "urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:selfbilling:3.0";
pub(in crate::modules::einvoicing) const SELF_BILLING_PROCESS: &str =
    "urn:fdc:peppol.eu:2017:poacc:selfbilling:01:1.0";

// A malformed or missing type code must still reach the Peppol validator.
pub(in crate::modules::einvoicing) fn is_peppol_billing(document: &XmlElement) -> bool {
    matches!(
        (document.name.namespace.as_deref(), document.name.local.as_str()),
        (Some(INVOICE), "Invoice") | (Some(CREDIT_NOTE), "CreditNote")
    ) && Node(document).children(CBC, "CustomizationID").any(|id| {
        let value = id.0.text.trim();
        [BILLING, SELF_BILLING].iter().any(|contract| {
            value.strip_prefix(*contract).is_some_and(|tail| tail.is_empty() || tail.starts_with('#'))
        })
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::modules::einvoicing) enum DocumentType {
    CommercialInvoice,
    ExcludedFromSlovakBilling,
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
            SELF_BILLING => return Self::buyer_issued(root),
            BILLING => {}
            _ => return None,
        }
        // Only distinguish operations that change Kompress behavior. The
        // validators own the code lists for the selected Peppol release.
        match (
            document.name.namespace.as_deref()?,
            document.name.local.as_str(),
        ) {
            (INVOICE, "Invoice") => match root.value("InvoiceTypeCode").ok()? {
                "71" | "102" | "218" | "219" | "386" | "553" | "817" => {
                    Some(Self::ExcludedFromSlovakBilling)
                }
                "388" => Some(Self::TaxInvoice),
                "80" | "84" | "383" => Some(Self::DebitNote),
                "384" => Some(Self::Correction),
                "393" => Some(Self::FactoredInvoice),
                _ => Some(Self::CommercialInvoice),
            },
            (CREDIT_NOTE, "CreditNote") => match root.value("CreditNoteTypeCode").ok()? {
                "396" => Some(Self::FactoredCreditNote),
                _ => Some(Self::CreditNote),
            },
            _ => None,
        }
    }
}

// Slovak VAT Act § 74(1)(j). A user-entered note replaces the mapping default.
pub(in crate::modules::einvoicing) const SELF_BILLING_NOTE: &str =
    "vyhotovenie faktúry odberateľom";

pub(in crate::modules::einvoicing) fn check_document(
    document: &XmlElement,
    issues: &mut Vec<Issue>,
) {
    let root = Node(document);
    let Some(kind) = DocumentType::of(document).filter(|_| domestic_supplier(root)) else {
        return;
    };
    let mut error = |path: &str, message: &str| {
        issues.push(Issue {
            path: path.into(),
            severity: Severity::Error,
            message: message.into(),
        })
    };
    if matches!(kind, DocumentType::DebitNote | DocumentType::SelfBilledDebitNote)
        && root.children(CAC, "BillingReference").next().is_none()
    {
        error("cac:BillingReference", "A debit note must reference the original invoice.");
    }
    match kind {
        DocumentType::ExcludedFromSlovakBilling => error(
            "cbc:InvoiceTypeCode",
            "This document type cannot be sent as a Slovak eFaktúra.",
        ),
        DocumentType::CommercialInvoice | DocumentType::CreditNote
            if DocumentType::buyer_issued(root).is_some() =>
        {
            error("cbc:CustomizationID", "Use the Self-Billing channel for a buyer-issued document.");
        }
        DocumentType::FactoredInvoice | DocumentType::FactoredCreditNote => {
            if root.children(CAC, "PayeeParty").next().is_none() {
                error(
                    "cac:PayeeParty",
                    "Name the factoring company as the payee.",
                );
            }
            // Tax office FAQ I.76 specifies payment instructions and assignment
            // details for the invoice. A credit need not request a payment.
            if kind == DocumentType::FactoredInvoice {
                if root.value("Note").is_err() {
                    error(
                        "cbc:Note",
                        "Add a note explaining the assignment of this invoice.",
                    );
                }
                if !root.children(CAC, "PaymentMeans").any(|payment| {
                    payment.children(CAC, "PayeeFinancialAccount").next().is_some()
                }) {
                    error(
                        "cac:PaymentMeans/cac:PayeeFinancialAccount",
                        "Enter payment instructions with the factor's account.",
                    );
                }
            }
        }
        DocumentType::SelfBilledInvoice
        | DocumentType::SelfBilledDebitNote
        | DocumentType::SelfBilledCreditNote => {
            if !root
                .value("Note")
                .is_ok_and(|note| note.to_lowercase().contains(SELF_BILLING_NOTE))
            {
                error(
                    "cbc:Note",
                    "Include ‘vyhotovenie faktúry odberateľom’ in the self-billing note.",
                );
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::modules::einvoicing::received::CBC;
    use crate::modules::xml::parse;

    #[test]
    fn debit_note_requires_a_reference_and_leaves_its_contents_to_the_validators() {
        for code in ["80", "84", "383"] {
            let issues = errors(BILLING, code, "");
            assert_eq!(issues[0].path, "cac:BillingReference");
            assert!(errors(BILLING, code, "<a:BillingReference/>").is_empty());
        }
    }

    fn errors(contract: &str, code: &str, body: &str) -> Vec<Issue> {
        let (tag, ns) = match code {
            "396" | "261" => ("CreditNote", CREDIT_NOTE),
            _ => ("Invoice", INVOICE),
        };
        let document = parse(&format!(r#"<{tag} xmlns="{ns}" xmlns:a="{CAC}" xmlns:b="{CBC}">
            <b:CustomizationID>{contract}</b:CustomizationID><b:{tag}TypeCode>{code}</b:{tag}TypeCode>
            <a:AccountingSupplierParty><a:Party><a:PostalAddress><a:Country>
              <b:IdentificationCode>SK</b:IdentificationCode>
            </a:Country></a:PostalAddress></a:Party></a:AccountingSupplierParty>
            {body}</{tag}>"#)).unwrap();
        let mut errors = vec![];
        check_document(&document, &mut errors);
        errors
    }

    #[test]
    fn factored_invoice_needs_assignment_note_and_instructions_to_the_payee() {
        let payee =
            "<a:PayeeParty><a:PartyName><b:Name>Factor</b:Name></a:PartyName></a:PayeeParty>";
        let account = "<a:PaymentMeans><b:PaymentMeansCode>30</b:PaymentMeansCode><a:PayeeFinancialAccount><b:ID>SK1</b:ID></a:PayeeFinancialAccount></a:PaymentMeans>";
        let note = "<b:Note>Assigned to Factor</b:Note>";
        assert_eq!(errors(BILLING, "393", "").len(), 3);
        assert!(errors(BILLING, "393", &format!("{payee}{note}{account}")).is_empty());
        assert_eq!(errors(BILLING, "396", "").len(), 1);
        assert!(errors(BILLING, "396", payee).is_empty());
        assert!(errors(BILLING, "380", "").is_empty());
    }

    #[test]
    fn self_billing_requires_the_slovak_legend_even_when_overriding_the_note() {
        for code in ["389", "527", "261"] {
            let reference = "<a:BillingReference><a:InvoiceDocumentReference><b:ID>FA-1</b:ID></a:InvoiceDocumentReference></a:BillingReference>";
            assert_eq!(
                errors(SELF_BILLING, code, &format!("<b:Note>Order</b:Note>{reference}")).len(),
                1
            );
            assert!(
                errors(
                    SELF_BILLING,
                    code,
                    &format!("<b:Note>Vyhotovenie faktúry odberateľom. Order</b:Note>{reference}")
                )
                .is_empty()
            );
        }
    }
}
