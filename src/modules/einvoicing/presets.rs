//! Bundled setups. Each is an ordinary profile blueprint, so customers import
//! it like any other and can change everything afterwards.

use common::proto::kompress::einvoicing::Preset;

use super::format::{Issue, Severity};
use crate::modules::xml::XmlElement;

pub(crate) const SK_EFAKTURA: &str = include_str!("presets/sk_efaktura_peppol_bis3.json");

/// PEPPOL-EN16931-R003 is an alternative across two paths. Recognize
/// the declared BIS contract regardless of mapping name or namespace prefix.
pub(super) fn peppol_reference_issue(document: &XmlElement) -> Option<Issue> {
    const BILLING: &str = "urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:billing:3.0";
    const CBC: &str = "urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2";
    const CAC: &str = "urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2";
    match (document.name.namespace.as_deref(), document.name.local.as_str()) {
        (Some("urn:oasis:names:specification:ubl:schema:xsd:Invoice-2"), "Invoice")
        | (Some("urn:oasis:names:specification:ubl:schema:xsd:CreditNote-2"), "CreditNote") => {}
        _ => return None,
    }
    let basic = |node: &XmlElement, local: &str| {
        node.name.namespace.as_deref() == Some(CBC) && node.name.local == local
            && !node.text.trim().is_empty()
    };
    if !document.children.iter().any(|node| basic(node, "CustomizationID") && node.text.trim() == BILLING) {
        return None;
    }
    let referenced = document.children.iter().any(|node| {
        basic(node, "BuyerReference")
            || (node.name.namespace.as_deref() == Some(CAC) && node.name.local == "OrderReference"
                && node.children.iter().any(|id| basic(id, "ID")))
    });
    (!referenced).then(|| Issue {
        path: "cbc:BuyerReference".into(),
        severity: Severity::Error,
        message: "PEPPOL-EN16931-R003 requires a buyer reference or a purchase order reference.".into(),
    })
}

pub(crate) fn all() -> Vec<Preset> {
    vec![Preset {
        name: "sk-efaktura-peppol-bis3".into(),
        description: "Slovak eFaktúra: Peppol BIS Billing 3.0 invoices and credit notes with parties, lines and \
                      VAT breakdown tables, the XML mapping, the format rules and a channel to \
                      your access point"
            .into(),
        blueprint_json: SK_EFAKTURA.into(),
    }]
}
