//! Bundled setups. Each is an ordinary profile blueprint, so customers import
//! it like any other and can change everything afterwards.

use common::proto::kompress::einvoicing::Preset;

use super::format::{Issue, Severity};
use crate::documents::DocumentFormat;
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

/// Both renderers use exactly the same document bindings, including fields
/// that only the XML mapping reads. Only the template revision changes.
pub(super) fn recipe(format: DocumentFormat) -> serde_json::Value {
    let (source, renderer) = match format {
        DocumentFormat::Typst => (include_str!("presets/sk_faktura.typ"), "typst 0.14.2"),
        DocumentFormat::PlainText => (include_str!("presets/sk_faktura.txt"), common::text_template::VERSION),
    };
    let hash = crate::digest::sha256_hex(source.as_bytes());
    let mut setup: serde_json::Value = serde_json::from_str(SK_EFAKTURA).expect("bundled Slovak profile");
    let module = DocumentFormat::Typst.module_id();
    let mut documents = setup["profile"][module].take();
    let template = &mut documents["templates"][0];
    template["source_code"] = source.into();
    template["renderer_version"] = renderer.into();
    template["source_sha256"] = hash.clone().into();
    documents["enabled_templates"][0]["template_source_sha256"] = hash.clone().into();
    for field in documents["invoice_bindings"].as_array_mut().expect("invoice bindings") {
        field["template_source_sha256"] = hash.clone().into();
    }
    let modules = setup["modules"].as_array_mut().expect("profile modules");
    *modules.iter_mut().find(|id| id.as_str() == Some(module)).expect("document module") = format.module_id().into();
    let profile = setup["profile"].as_object_mut().expect("profile settings");
    profile.remove(module);
    profile.insert(format.module_id().into(), documents);
    setup
}

pub(crate) fn all() -> Vec<Preset> {
    [
        (DocumentFormat::Typst, "sk-efaktura-peppol-bis3", "Typst (PDF)"),
        (DocumentFormat::PlainText, "sk-efaktura-peppol-bis3-text", "Text (TXT)"),
    ]
    .into_iter()
    .map(|(format, name, renderer)| Preset {
        name: name.into(),
        description: format!("Slovak eFaktúra, {renderer}. Invoices, corrections and credit notes with VAT and Peppol BIS Billing 3.0 XML."),
        blueprint_json: recipe(format).to_string(),
    })
    .collect()
}
