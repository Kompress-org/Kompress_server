//! Bundled setups. Each is an ordinary profile blueprint, so customers import
//! it like any other and can change everything afterwards.

use std::collections::BTreeMap;

use common::alias::{canonical_alias, canonical_table_name};
use common::blueprint::ColumnDeclaration;
use common::field_type::FieldType;
use common::proto::kompress::einvoicing::{
    PreparePresetRequest, PreparePresetResponse, Preset, PresetBuyerRole as Buyer, PresetLineRole as Line,
};
use common::proto::kompress::table_definition::BlueprintTableRef;
use serde_json::{Value, json};
use sqlx::PgConnection;
use tonic::{Code, Status};

use crate::catalog::shared::{
    column_mapping::{TableColumnMapping, load_table_column_mappings},
    row_data::ColumnNames, table_resolution::resolve_visible_table,
};
use crate::{error::internal, i18n};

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
    recipe_with(format, true)
}

/// A design must bind every field it declares. Without a line number column
/// the PDF counts the rows itself and the text leaves the place empty.
fn recipe_with(format: DocumentFormat, numbered: bool) -> serde_json::Value {
    let (source, renderer) = match format {
        DocumentFormat::Typst => (include_str!("presets/sk_faktura.typ"), "typst 0.14.2"),
        DocumentFormat::PlainText => (include_str!("presets/sk_faktura.txt"), common::text_template::VERSION),
    };
    let source = if numbered { source.to_owned() } else {
        source.replace("\"lines[].number\", ", "").replace("{{number:5}}{{item}}", "     {{item}}")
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

const PRESETS: [(DocumentFormat, &str, &str); 2] = [
    (DocumentFormat::Typst, "sk-efaktura-peppol-bis3", "Typst (PDF)"),
    (DocumentFormat::PlainText, "sk-efaktura-peppol-bis3-text", "Text (TXT)"),
];

pub(crate) fn all() -> Vec<Preset> {
    PRESETS.into_iter()
    .map(|(format, name, renderer)| Preset {
        name: name.into(),
        description: format!("Slovak eFaktúra, {renderer}. Invoices, corrections and credit notes with VAT and Peppol BIS Billing 3.0 XML."),
        blueprint_json: recipe(format).to_string(),
    })
    .collect()
}

fn invalid() -> Status {
    i18n::status(Code::InvalidArgument, "server-preset-selection")
}

// Only declare the columns this blueprint reads. In particular a lookup on
// the parent already has a type and needs no copy of its own source tables.
struct Dependency {
    name: String,
    names: ColumnNames,
    columns: Vec<TableColumnMapping>,
    selected: BTreeMap<i64, ColumnDeclaration>,
}

impl Dependency {
    async fn load(db: &mut PgConnection, profile: &str, name: &str) -> Result<Self, Status> {
        let table = resolve_visible_table(&mut *db, profile, name).await?;
        if table.is_global {
            return Err(invalid());
        }
        let columns = load_table_column_mappings(db, table.table_definition_id, &[]).await.map_err(internal)?;
        Ok(Self {
            name: table.table_name,
            names: ColumnNames::from_mappings(&columns)?,
            columns,
            selected: BTreeMap::new(),
        })
    }

    fn select_link(&mut self, alias: &str) -> Result<(String, String), Status> {
        let physical = self.names.physical(alias)?;
        let target = self.columns.iter().find(|c| c.physical_name == physical)
            .and_then(|c| c.field_type.link_target()).ok_or_else(|| {
                i18n::status_args(Code::InvalidArgument, "server-vat-column", &[
                    ("table", self.name.clone()), ("column", alias.into()), ("expected", "link".into()),
                ])
            })?.to_owned();
        Ok((self.select(alias, &[FieldType::Link(target.clone())])?, target))
    }

    fn select(&mut self, alias: &str, expected: &[FieldType]) -> Result<String, Status> {
        let physical = self.names.physical(alias)?;
        let column = self.columns.iter().find(|c| c.physical_name == physical).ok_or_else(invalid)?;
        if !expected.contains(&column.field_type)
            || (column.field_type == FieldType::Money && column.currency.as_deref() != Some("EUR"))
        {
            let types = expected.iter().map(|ty| match ty {
                FieldType::Money => "money (EUR)".into(),
                _ => ty.to_string(),
            }).collect::<Vec<_>>().join(", ");
            return Err(i18n::status_args(Code::InvalidArgument, "server-vat-column", &[
                ("table", self.name.clone()), ("column", column.display_name.clone()), ("expected", types),
            ]));
        }
        let mut declared = ColumnDeclaration::new(&column.display_name, column.field_type.clone());
        declared.currency = column.currency.clone();
        self.selected.insert(column.id, declared);
        Ok(column.display_name.clone())
    }

    fn declaration(&self) -> Value {
        json!({"name": self.name, "create": false, "columns": self.selected.values().collect::<Vec<_>>()})
    }
}

pub(super) async fn prepare(db: &mut PgConnection, request: PreparePresetRequest) -> Result<PreparePresetResponse, Status> {
    let (format, _, _) = PRESETS.into_iter().find(|(_, name, _)| *name == request.preset_name).ok_or_else(invalid)?;
    let profile = &request.profile_name;
    super::service::require_enabled(db, profile).await?;
    let mut rows = Dependency::load(db, profile, &request.lines_table).await?;
    let (link, target) = rows.select_link(&request.parent_link)?;
    let mut parent = Dependency::load(db, profile, &target).await?;
    let mut lines = BTreeMap::new();
    for field in request.lines {
        use FieldType::*;
        let (key, types): (_, &[FieldType]) = match field.role() {
            Line::Item => ("Item", &[Text]),
            Line::Quantity => ("Quantity", &[Numeric, Int, BigInt]),
            Line::Unit => ("Unit", &[Text]),
            Line::UnitCode => ("Unit code", &[Text]),
            Line::UnitPrice => ("Unit price", &[Money]),
            Line::LineAmount => ("Line amount", &[Money]),
            Line::VatRate => ("VAT rate", &[Numeric]),
            Line::VatCategory => ("VAT category", &[Text]),
            Line::LineNumber => ("Line ID", &[Text, Int, BigInt, Numeric]),
            Line::Unspecified => return Err(invalid()),
        };
        if lines.insert(key, rows.select(&field.column, types)?).is_some() {
            return Err(invalid());
        }
    }
    if ["Item", "Quantity", "Unit", "Unit price", "Line amount", "VAT rate", "VAT category"]
        .iter().any(|key| !lines.contains_key(key))
    {
        return Err(invalid());
    }
    let mut linked = BTreeMap::new();
    let mut buyer = BTreeMap::new();
    for field in request.buyer {
        let key = match field.role() {
            Buyer::Name => "Buyer name",
            Buyer::Street => "Buyer street",
            Buyer::City => "Buyer city",
            Buyer::PostalCode => "Buyer postal code",
            Buyer::CountryCode => "Buyer country code",
            Buyer::RegistrationId => "Buyer registration ID",
            Buyer::TaxId => "Buyer tax ID",
            Buyer::VatId => "Buyer VAT ID",
            Buyer::ElectronicAddress => "Buyer electronic address",
            Buyer::OrderReference => "Order reference",
            Buyer::Unspecified => return Err(invalid()),
        };
        let (via, source) = if field.link_column.is_empty() {
            (None, &mut parent)
        } else {
            let (alias, target) = parent.select_link(&field.link_column)?;
            let source = if target.eq_ignore_ascii_case(&rows.name) {
                &mut rows
            } else if target.eq_ignore_ascii_case(&parent.name) {
                &mut parent
            } else {
                match linked.entry(canonical_table_name(&target)) {
                    std::collections::btree_map::Entry::Vacant(entry) => entry.insert(Dependency::load(db, profile, &target).await?),
                    std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                }
            };
            (Some(alias), source)
        };
        let column = source.select(&field.column, &[FieldType::Text])?;
        if buyer.insert(key, (via, column)).is_some() {
            return Err(invalid());
        }
    }
    // Scripts cannot read live LOOKUPs. Use the same source for the XML
    // VAT ID and for the printed country when those fields are linked.
    for (field, output) in [("Buyer VAT ID", "Buyer VAT ID for XML"), ("Buyer country code", "Buyer country")] {
        if let Some(source) = buyer.get(field).cloned() {
            buyer.insert(output, source);
        }
    }
    let mut setup = recipe_with(format, lines.contains_key("Line ID"));
    existing_rows(&mut setup, format, &rows, &link, &lines, &parent, &buyer);
    let tables = setup["tables"].as_array_mut().unwrap();
    tables.extend(linked.values().map(Dependency::declaration));
    let keep_existing_tables = [rows, parent].into_iter().chain(linked.into_values())
        .map(|table| BlueprintTableRef { name: table.name, global: false }).collect();
    Ok(PreparePresetResponse {
        blueprint_json: setup.to_string(),
        keep_existing_tables,
    })
}

fn free_column(columns: &[Value], name: &str) -> String {
    let numbered = (2..).map(|n| {
        let suffix = format!(" {n}");
        let base = &name[..name.floor_char_boundary(common::alias::MAX_ALIAS_BYTES - suffix.len())];
        format!("{}{suffix}", base.trim_end())
    });
    std::iter::once(name.to_owned()).chain(numbered).find(|candidate| {
        let key = canonical_alias(candidate);
        !columns.iter().any(|column| canonical_alias(column["name"].as_str().unwrap()) == key)
    }).unwrap()
}

fn existing_rows(
    setup: &mut Value, format: DocumentFormat, rows: &Dependency, link: &str,
    lines: &BTreeMap<&str, String>, parent: &Dependency, buyer: &BTreeMap<&str, (Option<String>, String)>,
) {
    const CREDIT: &str = "credit_notes";
    let credit_table = |name: &str| match name {
        "einvoices" => CREDIT,
        "einvoice_lines" => "credit_note_lines",
        "einvoice_vat" => "credit_note_vat",
        _ => unreachable!("bundled invoice table"),
    };
    // Without a column of their own the lines are numbered in the XML.
    let numbered = lines.contains_key("Line ID");
    let design = if numbered { "Slovenský dobropis" } else { "Slovenský dobropis bez čísel riadkov" };
    let tables = setup["tables"].as_array_mut().unwrap();
    // Clone the original family before changing the invoice. The credit note
    // owns its lines and VAT summary and never links back to a live order.
    let mut credit = Vec::new();
    for table in tables.iter().filter(|t| t["name"] != "einvoice_sellers") {
        let mut copy = table.clone();
        copy["name"] = credit_table(table["name"].as_str().unwrap()).into();
        if table["root_table"] == "einvoices" {
            copy["root_table"] = CREDIT.into();
            copy["columns"][0]["field_type"] = format!("link({CREDIT})").into();
        }
        if table["name"] == "einvoice_lines" {
            if !lines.contains_key("Unit code") {
                copy["scripts"].as_array_mut().unwrap().retain(|s| s["column"] != "Unit code");
            }
            if !numbered {
                copy["carry"][0]["fields"].as_object_mut().unwrap().remove("Line ID");
            }
            copy["columns"].as_array_mut().unwrap().retain(|c| {
                c["name"] == "Invoice" || lines.contains_key(c["name"].as_str().unwrap())
            });
            for field in copy["columns"].as_array_mut().unwrap() {
                if matches!(field["name"].as_str(), Some("Quantity" | "Line ID")) {
                    let alias = &lines[field["name"].as_str().unwrap()];
                    let source = rows.selected.values().find(|c| c.name == *alias).unwrap();
                    field["field_type"] = json!(source.field_type);
                }
            }
        }
        credit.push(copy);
    }
    tables.retain(|t| t["name"] != "einvoice_lines");
    let header = tables.iter_mut().find(|t| t["name"] == "einvoices").unwrap();
    let columns = header["columns"].as_array_mut().unwrap();
    let parent_link = free_column(columns, &parent.name);
    columns.push(json!({"name": parent_link, "field_type": FieldType::Link(parent.name.clone()), "required": true}));
    let mut links = BTreeMap::new();
    for (via, _) in buyer.values() {
        if let Some(alias) = via && !links.contains_key(alias) {
            let name = free_column(columns, alias);
            columns.push(json!({"name": name, "linked_value": {"link_column": parent_link, "source_column": alias}}));
            links.insert(alias, name);
        }
    }
    for field in columns {
        if let Some((via, source)) = buyer.get(field["name"].as_str().unwrap()) {
            field.as_object_mut().unwrap().remove("field_type");
            let link = via.as_ref().map_or(&parent_link, |alias| &links[alias]);
            field["linked_value"] = json!({"link_column": link, "source_column": source});
        }
    }
    // Import creates linked values after ordinary columns. The blueprint
    // verifies hidden fields in the same order as the created columns.
    header["hidden_from_forms"].as_array_mut().unwrap()
        .sort_by_key(|name| buyer.contains_key(name.as_str().unwrap()));
    header["scripts"].as_array_mut().unwrap().retain(|script| {
        let target = script["column"].as_str().unwrap();
        !buyer.contains_key(target) && !(target == "Buyer electronic address" && buyer.contains_key("Buyer tax ID"))
    });
    tables.extend(credit);
    tables.extend([rows.declaration(), parent.declaration()]);

    let profile = &mut setup["profile"];
    let vat = profile["vat_documents"].as_array_mut().unwrap();
    let mut other = vat[0].clone();
    for key in ["header", "lines", "summary"] {
        other[key] = credit_table(vat[0][key].as_str().unwrap()).into();
    }
    vat.push(other);
    vat[0]["lines"] = rows.name.clone().into();
    for role in ["Amount", "Category", "Rate"] {
        let column = &mut vat[0]["columns"][role];
        *column = lines[column.as_str().unwrap()].clone().into();
    }

    let documents = &mut profile[format.module_id()];
    const UNNUMBERED: &str = "Slovenská faktúra bez čísel riadkov";
    for (key, name) in [("templates", "name"), ("enabled_templates", "template_name")] {
        let list = documents[key].as_array_mut().unwrap();
        let mut copy = list[0].clone();
        if !numbered {
            list[0][name] = UNNUMBERED.into();
        }
        copy[name] = design.into();
        copy["input_table_name"] = CREDIT.into();
        if key == "enabled_templates" {
            copy["root_table"] = CREDIT.into();
        }
        list.push(copy);
    }
    let bindings = documents["invoice_bindings"].as_array_mut().unwrap();
    bindings.retain(|binding| binding["table"] != "einvoice_lines"
        || lines.contains_key(binding["column"].as_str().unwrap()));
    let mut copies = bindings.clone();
    for copy in &mut copies {
        copy["template_name"] = design.into();
        copy["table"] = credit_table(copy["table"].as_str().unwrap()).into();
    }
    for binding in bindings.iter_mut() {
        if !numbered {
            binding["template_name"] = UNNUMBERED.into();
        }
        if binding["table"] == "einvoice_lines" {
            let name = &lines[binding["column"].as_str().unwrap()];
            binding["table"] = rows.name.clone().into();
            binding["column"] = name.clone().into();
        }
    }
    bindings.extend(copies);

    for mapping in profile["xml_mappings"].as_array_mut().unwrap() {
        let credit = mapping["name"] == "Peppol credit note";
        if credit {
            mapping["table"] = CREDIT.into();
        }
        for node in mapping["nodes"].as_array_mut().unwrap() {
            if !lines.contains_key("Unit code") && node["column"] == "Unit code" {
                node.as_object_mut().unwrap().remove("column");
            }
            if !numbered && node["column"] == "Line ID" {
                node.as_object_mut().unwrap().remove("column");
                node["row_number"] = true.into();
            }
            if credit {
                if let Some(table) = node["repeat_table"].as_str() {
                    node["repeat_table"] = credit_table(table).into();
                }
            } else if node["repeat_table"] == "einvoice_lines" {
                node["repeat_table"] = rows.name.clone().into();
                node["column"] = link.into();
            } else if node["path"].as_str().unwrap().starts_with("cac:InvoiceLine/") {
                if let Some(column) = node["column"].as_str() {
                    node["column"] = lines[column].clone().into();
                }
            }
        }
    }
}
