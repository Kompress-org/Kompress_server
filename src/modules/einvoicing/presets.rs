//! Bundled setups. Each is an ordinary profile blueprint, so customers import
//! it like any other and can change everything afterwards.

use std::sync::LazyLock;

use common::blueprint::{self, ColumnDeclaration, ScriptDeclaration, ScriptEnforcement, TableDeclaration};
use common::field_type::FieldType;
use common::proto::kompress::{einvoicing::Preset, table_definition::{LinkMode, UniqueGroup}};

mod document_type;
#[cfg(test)]
pub(super) use document_type::SELF_BILLING_NOTE;
pub(super) use document_type::{DocumentType, SELF_BILLING, SELF_BILLING_PROCESS, customization, is_peppol_billing};

pub(crate) const SK_EFAKTURA: &str = include_str!("presets/sk_efaktura_peppol_bis3.json");

pub(crate) fn all() -> Vec<Preset> {
    vec![
        Preset {
            name: "sk-efaktura-peppol-bis3".into(),
            description: "Slovak eFaktúra for Peppol BIS Billing and Self-Billing invoices, credit notes and corrections \
                          with tables, XML mappings, format rules and one channel"
                .into(),
            blueprint_json: SK_EFAKTURA.into(),
        },
        Preset {
            name: "sk-efaktura-peppol-bis3-sklad-a-predaj".into(),
            description: "Slovak eFaktúra for Sklad a predaj 2 with the shared adresar for outgoing invoices".into(),
            blueprint_json: warehouse_preset().into(),
        },
    ]
}

/// One set of formats, channels and XML mappings for both installations.
/// The warehouse owns its contacts. A receipt can be processed using just
/// the received fields, even when neither party is in the address book.
pub(crate) fn warehouse_preset() -> &'static str {
    static WAREHOUSE: LazyLock<String> = LazyLock::new(|| {
        let mut preset = blueprint::parse(SK_EFAKTURA).expect("bundled Slovak invoice blueprint");
        preset.modules.push(crate::modules::companies_sk::MODULE.into());
        let book: TableDeclaration = serde_json::from_str(include_str!("presets/sklad_a_predaj_adresar.json"))
            .expect("bundled Sklad a predaj address book");
        let table = |name: &str| preset.tables.iter().position(|table| table.name == name)
            .expect("bundled invoice table");
        let (contacts, outgoing, incoming) = (table("einvoice_adresar"), table("einvoices"), table("received_invoices"));
        let invoice = &mut preset.tables[outgoing];
        for column in &mut invoice.columns {
            match column.name.as_str() {
                "Seller" | "Buyer" => {
                    column.field_type = Some(FieldType::Link(book.name.clone()));
                    // The printed layouts read Seller.DIC, Buyer.DIC and Seller.Banka
                    // through these links. Keep the chosen version with the invoice.
                    column.link_mode = LinkMode::Copied;
                    column.required = true;
                }
                "Seller legal information" => {
                    column.linked_value.as_mut().expect("seller's register entry").source_column = "Legal information".into();
                }
                _ => {}
            }
        }
        // A seller and its Firma are both required. Index the directory id
        // from the saved version so two contacts share one number series.
        let issuer = "Seller company ID";
        invoice.columns.push(ColumnDeclaration::new(issuer, FieldType::Text));
        invoice.scripts.push(ScriptDeclaration {
            column: issuer.into(),
            script: r#"(steel_get_column "Seller" "Firma")"#.into(),
            description: None,
            display_equation: None,
            enforcement: ScriptEnforcement::Strict,
        });
        invoice.hidden_from_forms.push(issuer.into());
        invoice.unique_groups.push(UniqueGroup { columns: vec![issuer.into(), "Number".into()] });
        preset.tables[contacts] = book;
        preset.tables[incoming].columns.retain(|column| !matches!(column.name.as_str(), "Seller" | "Buyer"));
        let mappings = preset.profile.settings.get_mut("xml_mappings").and_then(|value| value.as_array_mut())
            .expect("bundled XML mappings");
        for mapping in mappings {
            if let Some(rules) = mapping.get_mut("link_rules").and_then(|value| value.as_array_mut()) {
                // Keep the link from a credit note or correction to its original.
                rules.retain(|rule| rule["table"] != "received_invoices"
                    || !matches!(rule["link_column"].as_str(), Some("Seller" | "Buyer")));
            }
        }
        serde_json::to_string(&preset).expect("serializable Sklad a predaj invoice blueprint")
    });
    WAREHOUSE.as_str()
}
