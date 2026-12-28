//! Bundled setups. Each is an ordinary profile blueprint, so customers import
//! it like any other and can change everything afterwards.

use common::proto::kompress::einvoicing::Preset;

mod document_type;
#[cfg(test)]
pub(super) use document_type::SELF_BILLING_NOTE;
pub(super) use document_type::{DocumentType, SELF_BILLING, SELF_BILLING_PROCESS, customization, is_peppol_billing};

/// Where the presets keep our company and the customers.
pub(super) const ADDRESS_BOOK: &str = "einvoice_adresar";

pub(crate) const SK_EFAKTURA: &str = include_str!("presets/sk_efaktura_peppol_bis3.json");

pub(crate) fn all() -> Vec<Preset> {
    vec![Preset {
        name: "sk-efaktura-peppol-bis3".into(),
        description: "Slovak eFaktúra for Peppol BIS Billing and Self-Billing invoices, credit notes and corrections \
                      with tables, XML mappings, format rules and one channel"
            .into(),
        blueprint_json: SK_EFAKTURA.into(),
    }]
}
