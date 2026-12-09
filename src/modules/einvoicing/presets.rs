//! Bundled setups. Each is an ordinary profile blueprint, so customers import
//! it like any other and can change everything afterwards.

use common::proto::kompress::einvoicing::Preset;

pub(crate) const SK_EFAKTURA: &str = include_str!("presets/sk_efaktura_peppol_bis3.json");

pub(crate) fn all() -> Vec<Preset> {
    vec![Preset {
        name: "sk-efaktura-peppol-bis3".into(),
        description: "Slovak eFaktúra: Peppol BIS Billing 3.0 invoices with parties, lines and \
                      VAT breakdown tables, the XML mapping, the format rules and a channel to \
                      your access point"
            .into(),
        blueprint_json: SK_EFAKTURA.into(),
    }]
}
