//! Bundled setups. Each is an ordinary profile blueprint, so customers import
//! it like any other and can change everything afterwards.

use common::proto::kompress::einvoicing::Preset;

use super::format::{Issue, Severity};
use super::received::{CAC, CREDIT_NOTE, INVOICE};
use super::ubl::Node;
use crate::modules::xml::XmlElement;

mod document_type;
#[cfg(test)]
pub(super) use document_type::SELF_BILLING_NOTE;
pub(super) use document_type::{DocumentType, SELF_BILLING, SELF_BILLING_PROCESS, check_document};

pub(crate) const SK_EFAKTURA: &str = include_str!("presets/sk_efaktura_peppol_bis3.json");

/// PEPPOL-EN16931-R003 is an alternative across two paths. Recognize
/// the declared BIS contract regardless of mapping name or namespace prefix.
pub(super) fn peppol_reference_issue(document: &XmlElement) -> Option<Issue> {
    let root = Node(document);
    if !matches!(
        (document.name.namespace.as_deref()?, document.name.local.as_str()),
        (INVOICE, "Invoice") | (CREDIT_NOTE, "CreditNote")
    ) || !matches!(root.value("CustomizationID").ok()?, document_type::BILLING | SELF_BILLING) {
        return None;
    }
    if root.value("BuyerReference").is_err()
        && !root.children(CAC, "OrderReference").any(|order| order.value("ID").is_ok())
    {
        return Some(Issue {
            path: "cbc:BuyerReference".into(),
            severity: Severity::Error,
            message: "PEPPOL-EN16931-R003 requires a buyer reference or a purchase order reference.".into(),
        });
    }
    DocumentType::of(document)?.reference_issue(root)
}

pub(crate) fn all() -> Vec<Preset> {
    vec![Preset {
        name: "sk-efaktura-peppol-bis3".into(),
        description: "Slovak eFaktúra for Peppol BIS Billing and Self-Billing invoices, credit notes and corrections \
                      with tables, XML mappings, format rules and delivery channels"
            .into(),
        blueprint_json: SK_EFAKTURA.into(),
    }]
}
