use common::proto::kompress::einvoicing as api;
use jiff::civil::date;

use super::format::{Format, Severity};
use crate::modules::xml::parse;

fn rule(path: &str, required: bool, allowed: &[&str], severity: api::Severity) -> api::Rule {
    api::Rule {
        path: path.into(),
        required,
        allowed_values: allowed.iter().map(|value| value.to_string()).collect(),
        severity: severity as i32,
        message: String::new(),
    }
}

fn small_format() -> api::Format {
    api::Format {
        name: "Small".into(),
        description: String::new(),
        root_element: "Invoice".into(),
        namespaces: vec![
            api::Namespace {
                prefix: String::new(),
                uri: "urn:inv".into(),
            },
            api::Namespace {
                prefix: "cbc".into(),
                uri: "urn:cbc".into(),
            },
        ],
        rules: vec![
            rule("cbc:ID", true, &[], api::Severity::Error),
            rule("Line", true, &[], api::Severity::Error),
            rule("Line/cbc:Name", true, &[], api::Severity::Error),
            rule("Line/cbc:Tax", false, &["S", "Z"], api::Severity::Error),
            rule("cbc:Reference", true, &[], api::Severity::Warning),
        ],
        deadline_path: "cbc:Delivered".into(),
        deadline_days: 15,
    }
}

const DOCUMENT: &str = r#"<Invoice xmlns="urn:inv" xmlns:cbc="urn:cbc">
  <cbc:ID>1</cbc:ID>
  <cbc:Delivered>2027-01-05</cbc:Delivered>
  <Line><cbc:Name>A</cbc:Name><cbc:Tax>S</cbc:Tax></Line>
  <Line><cbc:Tax>X</cbc:Tax></Line>
</Invoice>"#;

fn issues(format: &Format, xml: &str, today: jiff::civil::Date) -> Vec<(Severity, String)> {
    format
        .check(&parse(xml).unwrap(), Some(today))
        .issues
        .into_iter()
        .map(|issue| (issue.severity, issue.path))
        .collect()
}

#[test]
fn rules_check_every_occurrence_and_the_deadline() {
    let format = Format::from_proto(&small_format()).unwrap();
    let checked = format.check(&parse(DOCUMENT).unwrap(), Some(date(2027, 1, 20)));
    assert_eq!(checked.due_date, Some(date(2027, 1, 20)));
    assert!(!checked.can_send());
    assert_eq!(
        issues(&format, DOCUMENT, date(2027, 1, 20)),
        [
            (Severity::Error, "Line/cbc:Name".to_string()),
            (Severity::Error, "Line/cbc:Tax".to_string()),
            (Severity::Warning, "cbc:Reference".to_string()),
        ]
    );
    let late = issues(&format, DOCUMENT, date(2027, 1, 21));
    assert_eq!(
        late.last().unwrap(),
        &(Severity::Warning, "cbc:Delivered".to_string())
    );

    let empty = r#"<Invoice xmlns="urn:inv"/>"#;
    assert_eq!(
        issues(&format, empty, date(2027, 1, 1)),
        [
            (Severity::Error, "cbc:ID".to_string()),
            (Severity::Error, "Line".to_string()),
            (Severity::Warning, "cbc:Reference".to_string()),
        ]
    );
    let other = r#"<CreditNote xmlns="urn:inv"/>"#;
    assert_eq!(issues(&format, other, date(2027, 1, 1)).len(), 1);
}

#[test]
fn formats_that_cannot_check_anything_are_rejected() {
    let mut useless = small_format();
    useless
        .rules
        .push(rule("cbc:Note", false, &[], api::Severity::Error));
    let mut no_severity = small_format();
    no_severity
        .rules
        .push(rule("cbc:Note", true, &[], api::Severity::Unspecified));
    let mut undeclared = small_format();
    undeclared
        .rules
        .push(rule("x:Note", true, &[], api::Severity::Error));
    let mut negative = small_format();
    negative.deadline_days = -1;
    for format in [useless, no_severity, undeclared, negative] {
        assert!(Format::from_proto(&format).is_err());
    }
    let format = Format::from_proto(&small_format()).unwrap();
    assert_eq!(format.to_proto(), small_format());
}

pub(super) mod database {
    mod ipostar;

    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use common::proto::kompress::einvoicing as api;
    use common::proto::kompress::table_definition as td;
    use common::proto::kompress::tables_data::PostTableDataRequest;
    use common::proto::kompress::xml as xml_api;
    use jiff::civil::date;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::sync::{mpsc, oneshot};

    use crate::db::DatabaseContext;
    use crate::modules::einvoicing::{archive, incoming, incoming_invoice, presets, sending, service, storage};
    use crate::modules::xml::tests::database::{PROFILE, create_table, setup};

    const UBL: &str = "urn:oasis:names:specification:ubl:schema:xsd:Invoice-2";
    const CAC: &str = "urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2";
    const CBC: &str = "urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2";
    const FORMAT: &str = "Peppol BIS Billing 3.0 (SK eFaktúra)";
    const MAPPING: &str = "Peppol invoice";
    pub(in crate::modules::einvoicing) const CHANNEL: &str = "eFaktúra";

    fn node(path: &str, column: &str) -> xml_api::XmlMappingNode {
        xml_api::XmlMappingNode {
            path: path.into(),
            column: column.into(),
            ..Default::default()
        }
    }

    fn with_default(path: &str, column: &str, value: &str) -> xml_api::XmlMappingNode {
        xml_api::XmlMappingNode {
            value: value.into(),
            ..node(path, column)
        }
    }

    fn constant(path: &str, value: &str) -> xml_api::XmlMappingNode {
        xml_api::XmlMappingNode {
            path: path.into(),
            value: value.into(),
            ..Default::default()
        }
    }

    fn linked(path: &str, via: &str, column: &str, value: &str) -> xml_api::XmlMappingNode {
        xml_api::XmlMappingNode {
            path: path.into(),
            via_column: via.into(),
            column: column.into(),
            value: value.into(),
            ..Default::default()
        }
    }

    fn repeat(path: &str, table: &str, link: &str) -> xml_api::XmlMappingNode {
        xml_api::XmlMappingNode {
            path: path.into(),
            repeat_table: table.into(),
            column: link.into(),
            ..Default::default()
        }
    }

    fn party(element: &str, via: &str) -> Vec<xml_api::XmlMappingNode> {
        let path = |rest: &str| format!("cac:{element}/cac:Party/{rest}");
        let mut nodes = vec![
            linked(&path("cbc:EndpointID"), via, "Electronic address", ""),
            linked(
                &path("cbc:EndpointID/@schemeID"),
                via,
                "Electronic address scheme",
                "0245",
            ),
            linked(&path("cac:PostalAddress/cbc:StreetName"), via, "Street", ""),
            linked(&path("cac:PostalAddress/cbc:CityName"), via, "City", ""),
            linked(
                &path("cac:PostalAddress/cbc:PostalZone"),
                via,
                "Postal code",
                "",
            ),
            linked(
                &path("cac:PostalAddress/cac:Country/cbc:IdentificationCode"),
                via,
                "Country",
                "",
            ),
            linked(&path("cac:PartyTaxScheme/cbc:CompanyID"), via, "VAT ID", ""),
            constant(&path("cac:PartyTaxScheme/cac:TaxScheme/cbc:ID"), "VAT"),
        ];
        // BT-32, the DIČ. Peppol has no such place for the buyer.
        if element == "AccountingSupplierParty" {
            nodes.extend([
                linked(&path("cac:PartyTaxScheme[2]/cbc:CompanyID"), via, "Tax ID", ""),
                constant(&path("cac:PartyTaxScheme[2]/cac:TaxScheme/cbc:ID"), "TAX"),
            ]);
        }
        nodes.extend([
            linked(
                &path("cac:PartyLegalEntity/cbc:RegistrationName"),
                via,
                "Name",
                "",
            ),
            linked(
                &path("cac:PartyLegalEntity/cbc:CompanyID"),
                via,
                "Registration ID",
                "",
            ),
        ]);
        nodes
    }

    fn amount(path: &str, column: &str) -> [xml_api::XmlMappingNode; 2] {
        [
            node(path, column),
            with_default(&format!("{path}/@currencyID"), "Currency code", "EUR"),
        ]
    }

    fn line_amount(path: &str, column: &str) -> [xml_api::XmlMappingNode; 2] {
        [
            node(path, column),
            linked(
                &format!("{path}/@currencyID"),
                "Invoice",
                "Currency code",
                "EUR",
            ),
        ]
    }

    fn peppol_mapping(profile: &str) -> xml_api::XmlMapping {
        let mut nodes = vec![
            constant(
                "cbc:CustomizationID",
                "urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:billing:3.0",
            ),
            constant(
                "cbc:ProfileID",
                "urn:fdc:peppol.eu:2017:poacc:billing:01:1.0",
            ),
            node("cbc:ID", "Number"),
            node("cbc:IssueDate", "Issue date"),
            node("cbc:DueDate", "Due date"),
            with_default("cbc:InvoiceTypeCode", "Type code", "380"),
            node("cbc:Note", "Note"),
            node("cbc:TaxPointDate", "Tax point date"),
            with_default("cbc:DocumentCurrencyCode", "Currency code", "EUR"),
            node("cbc:BuyerReference", "Buyer reference"),
            node("cac:OrderReference/cbc:ID", "Order reference"),
            node("cac:BillingReference/cac:InvoiceDocumentReference/cbc:ID", "Original invoice number"),
            node("cac:BillingReference/cac:InvoiceDocumentReference/cbc:IssueDate", "Original issue date"),
        ];
        nodes.extend(party("AccountingSupplierParty", "Seller"));
        nodes.extend(party("AccountingCustomerParty", "Buyer"));
        nodes.extend([
            node("cac:Delivery/cbc:ActualDeliveryDate", "Delivery date"),
            with_default(
                "cac:PaymentMeans/cbc:PaymentMeansCode",
                "Payment means",
                "30",
            ),
            node("cac:PaymentMeans/cbc:PaymentID", "Payment ID"),
            node("cac:PaymentMeans/cac:PayeeFinancialAccount/cbc:ID", "IBAN"),
            node(
                "cac:PaymentMeans/cac:PayeeFinancialAccount/cac:FinancialInstitutionBranch/cbc:ID",
                "Payment provider ID",
            ),
        ]);
        nodes.extend(amount("cac:TaxTotal/cbc:TaxAmount", "Tax total"));
        nodes.push(repeat(
            "cac:TaxTotal/cac:TaxSubtotal",
            "einvoice_vat",
            "Invoice",
        ));
        nodes.extend(line_amount(
            "cac:TaxTotal/cac:TaxSubtotal/cbc:TaxableAmount",
            "Taxable amount",
        ));
        nodes.extend(line_amount(
            "cac:TaxTotal/cac:TaxSubtotal/cbc:TaxAmount",
            "Tax amount",
        ));
        nodes.extend([
            node(
                "cac:TaxTotal/cac:TaxSubtotal/cac:TaxCategory/cbc:ID",
                "VAT category",
            ),
            node(
                "cac:TaxTotal/cac:TaxSubtotal/cac:TaxCategory/cbc:Percent",
                "VAT rate",
            ),
            node(
                "cac:TaxTotal/cac:TaxSubtotal/cac:TaxCategory/cbc:TaxExemptionReasonCode",
                "Exemption reason code",
            ),
            node(
                "cac:TaxTotal/cac:TaxSubtotal/cac:TaxCategory/cbc:TaxExemptionReason",
                "Exemption reason",
            ),
            constant(
                "cac:TaxTotal/cac:TaxSubtotal/cac:TaxCategory/cac:TaxScheme/cbc:ID",
                "VAT",
            ),
        ]);
        nodes.extend(amount(
            "cac:LegalMonetaryTotal/cbc:LineExtensionAmount",
            "Line total",
        ));
        nodes.extend(amount(
            "cac:LegalMonetaryTotal/cbc:TaxExclusiveAmount",
            "Tax exclusive total",
        ));
        nodes.extend(amount(
            "cac:LegalMonetaryTotal/cbc:TaxInclusiveAmount",
            "Tax inclusive total",
        ));
        nodes.extend(amount(
            "cac:LegalMonetaryTotal/cbc:PayableAmount",
            "Payable amount",
        ));
        nodes.extend([
            repeat("cac:InvoiceLine", "einvoice_lines", "Invoice"),
            node("cac:InvoiceLine/cbc:ID", "Line ID"),
            node("cac:InvoiceLine/cbc:InvoicedQuantity", "Quantity"),
            with_default(
                "cac:InvoiceLine/cbc:InvoicedQuantity/@unitCode",
                "Unit",
                "C62",
            ),
        ]);
        nodes.extend(line_amount(
            "cac:InvoiceLine/cbc:LineExtensionAmount",
            "Line amount",
        ));
        nodes.extend([
            node("cac:InvoiceLine/cac:Item/cbc:Name", "Item"),
            node(
                "cac:InvoiceLine/cac:Item/cac:ClassifiedTaxCategory/cbc:ID",
                "VAT category",
            ),
            node(
                "cac:InvoiceLine/cac:Item/cac:ClassifiedTaxCategory/cbc:Percent",
                "VAT rate",
            ),
            constant(
                "cac:InvoiceLine/cac:Item/cac:ClassifiedTaxCategory/cac:TaxScheme/cbc:ID",
                "VAT",
            ),
        ]);
        nodes.extend(line_amount(
            "cac:InvoiceLine/cac:Price/cbc:PriceAmount",
            "Unit price",
        ));
        xml_api::XmlMapping {
            profile_name: profile.into(),
            name: MAPPING.into(),
            table_name: "einvoices".into(),
            root_element: "Invoice".into(),
            namespaces: [("", UBL), ("cac", CAC), ("cbc", CBC)]
                .into_iter()
                .map(|(prefix, uri)| xml_api::XmlNamespace {
                    prefix: prefix.into(),
                    uri: uri.into(),
                })
                .collect(),
            nodes,
        }
    }

    pub(in crate::modules::einvoicing) fn peppol_format() -> api::Format {
        use api::Severity::{Error, Warning};
        let required = |path: &str| super::rule(path, true, &[], Error);
        let mut rules = vec![
            super::rule(
                "cbc:CustomizationID",
                true,
                &["urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:billing:3.0"],
                Error,
            ),
            required("cbc:ProfileID"),
            required("cbc:ID"),
            required("cbc:IssueDate"),
            required("cbc:InvoiceTypeCode"),
            super::rule(
                "cbc:InvoiceTypeCode",
                false,
                &["380", "383", "384", "386", "389"],
                Warning,
            ),
            required("cbc:DocumentCurrencyCode"),
        ];
        for party in ["AccountingSupplierParty", "AccountingCustomerParty"] {
            rules.push(required(&format!("cac:{party}")));
            for place in [
                "cac:Party/cbc:EndpointID",
                "cac:Party/cbc:EndpointID/@schemeID",
                "cac:Party/cac:PostalAddress/cac:Country/cbc:IdentificationCode",
                "cac:Party/cac:PartyLegalEntity/cbc:RegistrationName",
            ] {
                rules.push(required(&format!("cac:{party}/{place}")));
            }
        }
        for place in [
            "cac:TaxTotal/cbc:TaxAmount",
            "cac:TaxTotal/cac:TaxSubtotal",
            "cac:TaxTotal/cac:TaxSubtotal/cbc:TaxableAmount",
            "cac:TaxTotal/cac:TaxSubtotal/cbc:TaxAmount",
            "cac:TaxTotal/cac:TaxSubtotal/cac:TaxCategory/cbc:ID",
            "cac:LegalMonetaryTotal/cbc:LineExtensionAmount",
            "cac:LegalMonetaryTotal/cbc:TaxExclusiveAmount",
            "cac:LegalMonetaryTotal/cbc:TaxInclusiveAmount",
            "cac:LegalMonetaryTotal/cbc:PayableAmount",
            "cac:InvoiceLine",
            "cac:InvoiceLine/cbc:ID",
            "cac:InvoiceLine/cbc:InvoicedQuantity",
            "cac:InvoiceLine/cbc:InvoicedQuantity/@unitCode",
            "cac:InvoiceLine/cbc:LineExtensionAmount",
            "cac:InvoiceLine/cac:Item/cbc:Name",
            "cac:InvoiceLine/cac:Item/cac:ClassifiedTaxCategory/cbc:ID",
            "cac:InvoiceLine/cac:Price/cbc:PriceAmount",
        ] {
            rules.push(required(place));
        }
        let categories = ["S", "Z", "E", "AE", "K", "G", "O", "L", "M"];
        rules.push(super::rule(
            "cac:TaxTotal/cac:TaxSubtotal/cac:TaxCategory/cbc:ID",
            false,
            &categories,
            Error,
        ));
        rules.push(super::rule(
            "cac:InvoiceLine/cac:Item/cac:ClassifiedTaxCategory/cbc:ID",
            false,
            &categories,
            Error,
        ));
        api::Format {
            name: FORMAT.into(),
            description: "Peppol BIS Billing 3.0 invoice as the Slovak eFaktúra requires it. \
                          Checks the places the ERP fills; the access point runs the full \
                          schematron validation."
                .into(),
            root_element: "Invoice".into(),
            namespaces: [("", UBL), ("cac", CAC), ("cbc", CBC)]
                .into_iter()
                .map(|(prefix, uri)| api::Namespace {
                    prefix: prefix.into(),
                    uri: uri.into(),
                })
                .collect(),
            rules,
            // § 85o(6): issue and send within 15 days of the supply.
            deadline_path: "cac:Delivery/cbc:ActualDeliveryDate".into(),
            deadline_days: 15,
        }
    }

    const RECEIVED: &str = "inbox_invoices";
    const RECEIVED_INVOICE: &str = "Peppol invoice (received)";
    const RECEIVED_CREDIT_NOTE: &str = "Peppol credit note (received)";

    /// Standalone XML fixture for transport tests. The packaged templates
    /// require a reviewed revision and cannot send a live record.
    pub(in crate::modules::einvoicing) async fn build_preset(db: &DatabaseContext) {
        create_table(
            db,
            "einvoice_parties",
            &[
                ("Name", "text"),
                ("Registration ID", "text"),
                ("Tax ID", "text"),
                ("VAT ID", "text"),
                ("Street", "text"),
                ("City", "text"),
                ("Postal code", "text"),
                ("Country", "text"),
                ("Electronic address", "text"),
                ("Electronic address scheme", "text"),
            ],
        )
        .await;
        create_table(
            db,
            "einvoices",
            &[
                ("Number", "text"),
                ("Issue date", "date"),
                ("Due date", "date"),
                ("Delivery date", "date"),
                ("Tax point date", "date"),
                ("Type code", "text"),
                ("Currency code", "text"),
                ("Buyer reference", "text"),
                ("Order reference", "text"),
                ("Original invoice number", "text"),
                ("Original issue date", "date"),
                ("Note", "text"),
                ("Seller", "link(einvoice_parties)"),
                ("Buyer", "link(einvoice_parties)"),
                ("Payment means", "text"),
                ("IBAN", "text"),
                ("Payment provider ID", "text"),
                ("Payment ID", "text"),
                ("Line total", "numeric"),
                ("Tax exclusive total", "numeric"),
                ("Tax total", "numeric"),
                ("Tax inclusive total", "numeric"),
                ("Payable amount", "numeric"),
            ],
        )
        .await;
        create_table(
            db,
            "einvoice_lines",
            &[
                ("Invoice", "link(einvoices)"),
                ("Line ID", "text"),
                ("Item", "text"),
                ("Quantity", "numeric"),
                ("Unit", "text"),
                ("Unit price", "numeric"),
                ("Line amount", "numeric"),
                ("VAT category", "text"),
                ("VAT rate", "numeric"),
            ],
        )
        .await;
        create_table(
            db,
            "einvoice_vat",
            &[
                ("Invoice", "link(einvoices)"),
                ("Taxable amount", "numeric"),
                ("Tax amount", "numeric"),
                ("VAT category", "text"),
                ("VAT rate", "numeric"),
                ("Exemption reason code", "text"),
                ("Exemption reason", "text"),
            ],
        )
        .await;
        crate::modules::xml::service::put_mapping(db, peppol_mapping(PROFILE))
            .await
            .unwrap();
        service::put_format(db, peppol_format()).await.unwrap();
        service::put_channel(
            db,
            api::Channel {
                profile_name: PROFILE.into(),
                name: CHANNEL.into(),
                format: FORMAT.into(),
                mapping: MAPPING.into(),
                protocol: api::Protocol::SapiSk as i32,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }

    pub(in crate::modules::einvoicing) async fn export_blueprint(db: &DatabaseContext, profile: &str) -> String {
        crate::table_definition::export_profile_blueprint(
            db,
            td::ExportProfileBlueprintRequest {
                profile_name: profile.into(),
                table_names: vec![],
            },
        )
        .await
        .unwrap()
        .blueprint_json
    }

    pub(in crate::modules::einvoicing) async fn import_blueprint(db: &DatabaseContext, profile: &str, json: &str, actor: uuid::Uuid) {
        let plan = crate::table_definition::plan_profile_blueprint_import(
            db,
            td::PlanProfileBlueprintImportRequest {
                keep_existing_tables: vec![],
                target_profile_name: profile.into(),
                blueprint_json: json.into(),
            },
        )
        .await
        .unwrap();
        assert!(plan.can_import, "{:?}", plan.actions);
        crate::table_definition::import_profile_blueprint(
            db,
            td::ImportProfileBlueprintRequest {
                keep_existing_tables: vec![],
                target_profile_name: profile.into(),
                blueprint_json: json.into(),
                expected_plan_sha256: plan.plan_sha256,
            },
            actor,
        )
        .await
        .unwrap();
    }

    #[test]
    fn the_bundled_preset_is_the_recipe() {
        let recipe = presets::recipe(crate::documents::DocumentFormat::Typst);
        if std::env::var_os("UPDATE_EINVOICING_PRESETS").is_some() {
            std::fs::write(
                concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/src/modules/einvoicing/presets/sk_efaktura_peppol_bis3.json"
                ),
                format!("{}\n", serde_json::to_string_pretty(&recipe).unwrap()),
            )
            .unwrap();
            return;
        }
        let bundled: serde_json::Value = serde_json::from_str(presets::SK_EFAKTURA).unwrap();
        assert_eq!(recipe, bundled);
    }

    #[test]
    fn credit_account_in_both_presets() {
        for preset in presets::all() {
            let json: serde_json::Value = serde_json::from_str(&preset.blueprint_json).unwrap();
            let channels = json["profile"]["einvoicing"]["channels"].as_array().unwrap();
            assert_eq!(channels.len(), 1);
            assert_eq!(channels[0]["mapping"], "Peppol invoice");
            assert_eq!(channels[0]["credit_note_mapping"], "Peppol credit note");
        }
    }

    #[sqlx::test(migrations = false)]
    async fn both_presets_import_and_bind_the_same_erp_values_to_the_design_and_xml(pool: sqlx::PgPool) {
        use crate::documents::{self, DocumentFormat};
        let (db, writer) = setup(&pool, &[]).await;
        let setups = presets::all();
        assert_eq!(setups.len(), 2);
        let mut invoice_xml = None;
        for (setup, format, profile) in [
            (&setups[0], DocumentFormat::Typst, "typst_invoices"),
            (&setups[1], DocumentFormat::PlainText, "text_invoices"),
        ] {
            import_blueprint(&db, profile, &setup.blueprint_json, writer.actor).await;
            import_blueprint(&db, profile, &setup.blueprint_json, writer.actor).await;
            let exported = common::blueprint::parse(&export_blueprint(&db, profile).await).unwrap();
            assert!(exported.tables.iter().any(|table| table.name == "sadzby_dph"));
            let templates = documents::list_enabled_document_templates(&db, profile).await.unwrap();
            let [template] = templates.as_slice() else { panic!("expected one invoice design") };
            assert_eq!(template.format, format);

            // Use an ordinary live customer link and a price copied when the product is chosen.
            let column = |name: &str, ty: &str| td::ColumnDefinition {
                name: name.into(), field_type: ty.into(), ..Default::default()
            };
            for (name, field) in [
                ("customers", column("Company", "text")),
                ("products", td::ColumnDefinition {
                    currency: "EUR".into(), ..column("Price", "money")
                }),
            ] {
                crate::table_definition::post_table_definition(&db, td::PostTableDefinitionRequest {
                    profile_name: profile.into(), table_name: name.into(), columns: vec![field], ..Default::default()
                }).await.unwrap();
            }
            for (table, link, target, mode, output, source) in [
                ("einvoices", "Customer", "customers", td::LinkMode::Lookup, "Buyer name", "Company"),
                ("einvoice_lines", "Product", "products", td::LinkMode::Copied, "Unit price", "Price"),
            ] {
                crate::table_definition::add_table_columns(&db, td::AddTableColumnsRequest {
                    profile_name: profile.into(), table_name: table.into(),
                    columns: vec![
                        td::ColumnDefinition { link_mode: mode.into(), ..column(link, &format!("link({target})")) },
                        td::ColumnDefinition {
                            name: output.into(),
                            linked_value: Some(td::LinkedValueDefinition {
                                link_column: link.into(), source_column: source.into(),
                                mode: mode.into(), overridable: mode == td::LinkMode::Copied,
                            }),
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                }).await.unwrap();
            }
            let customer = insert(&db, profile, "customers", &[("Company", "Odberateľ a.s.")]).await;
            let product = insert(&db, profile, "products", &[("Price", "10.00")]).await;
            let seller = insert(&db, profile, "einvoice_sellers", &[
                ("Name", "Dodávateľ s.r.o."), ("Registration ID", "12345678"), ("Tax ID", "2020123456"),
                ("VAT ID", "SK2020123456"), ("VAT category", "S"), ("Country", "Slovensko"),
                ("Street", "Hlavná 1"), ("City", "Bratislava"), ("Postal code", "81101"),
            ]).await;
            let invoice = insert(&db, profile, "einvoices", &[
                ("Number", "FA-42"), ("Type code", "380"), ("Seller", &seller.to_string()), ("Customer", &customer.to_string()),
                ("Buyer registration ID", "87654321"), ("Buyer tax ID", "2020654321"), ("Buyer country", "SK"),
                ("Buyer street", "Dlhá 2"), ("Buyer city", "Košice"), ("Buyer postal code", "04001"),
                ("Buyer reference", "PO-42"), ("Issue date", "2027-01-05"), ("Due date", "2027-01-19"),
                ("Delivery date", "2027-01-04"), ("Payment means", "10"),
            ]).await;
            insert(&db, profile, "einvoice_lines", &[
                ("Invoice", &invoice.to_string()), ("Product", &product.to_string()), ("Line ID", "1"),
                ("Item", "Stolička"), ("Quantity", "2"), ("Unit", "ks"), ("VAT rate", "23"),
            ]).await;
            let draft = documents::list_documents(&db, profile, Some(&template.template_name), None, Some("einvoices"), Some(invoice), 1)
                .await.unwrap().pop().unwrap();
            assert_eq!(draft.data["buyer"]["name"], "Odberateľ a.s.");
            assert_eq!(draft.data["balance_label"], "K úhrade");
            assert_eq!(draft.data["lines"][0]["amount"], "20.00");
            assert_eq!(draft.data["vat"][0]["tax"], "4.60");
            assert_eq!(draft.data["payable"], "24.60");
            let mut tx = db.begin().await.unwrap();
            let (xml, _) = documents::render_invoice_xml(&mut tx, &draft, MAPPING).await.unwrap();
            tx.rollback().await.unwrap();
            assert!(xml.contains("<cbc:RegistrationName>Odberateľ a.s.</cbc:RegistrationName>"));
            assert!(xml.contains(r#"<cbc:InvoicedQuantity unitCode="H87">2</cbc:InvoicedQuantity>"#));
            assert!(xml.contains(r#"<cbc:PayableAmount currencyID="EUR">24.60</cbc:PayableAmount>"#));
            assert!(xml.contains("<cbc:TaxPointDate>2027-01-04</cbc:TaxPointDate>"));
            if let Some(first) = invoice_xml.replace(xml.clone()) {
                assert_eq!(xml, first);
            }
            if format == DocumentFormat::PlainText {
                let text = common::text_template::render(&template.source_code, &draft.data).unwrap();
                for expected in ["FAKTÚRA č. FA-42", "Odberateľ a.s.", "Stolička", "24.60 EUR"] {
                    assert!(text.contains(expected), "{text}");
                }
            }

            for (code, title, mapping, root) in [
                ("381", "DOBROPIS", "Peppol credit note", "CreditNote"),
                ("384", "OPRAVNÁ FAKTÚRA", MAPPING, "Invoice"),
            ] {
                let correction = insert(&db, profile, "einvoices", &[
                    ("Number", &format!("OP-{code}")), ("Type code", code),
                    ("Original invoice number", "FA-42"), ("Original issue date", "2027-01-05"),
                    ("Issue date", "2027-01-08"), ("Due date", "2027-01-19"), ("Delivery date", "2027-01-04"),
                    ("Seller", &seller.to_string()), ("Customer", &customer.to_string()),
                    ("Buyer registration ID", "87654321"), ("Buyer tax ID", "2020654321"), ("Buyer country", "SK"),
                    ("Buyer street", "Dlhá 2"), ("Buyer city", "Košice"), ("Buyer postal code", "04001"),
                    ("Buyer reference", "PO-42"), ("Payment means", "10"),
                ]).await;
                insert(&db, profile, "einvoice_lines", &[
                    ("Invoice", &correction.to_string()), ("Product", &product.to_string()), ("Line ID", "1"),
                    ("Item", "Stolička"), ("Quantity", "1"), ("Unit", "ks"), ("VAT rate", "23"),
                ]).await;
                let draft = documents::list_documents(&db, profile, None, None, Some("einvoices"), Some(correction), 1)
                    .await.unwrap().pop().unwrap();
                assert_eq!(draft.data["type"], code);
                assert_eq!(draft.data["original"], "FA-42");
                assert_eq!(draft.data["original_issued"], "2027-01-05");
                if format == DocumentFormat::PlainText {
                    let text = common::text_template::render(&template.source_code, &draft.data).unwrap();
                    assert!(text.contains(&format!("{title} č. OP-{code}")), "{text}");
                    assert!(text.contains("K faktúre FA-42 zo dňa 2027-01-05"), "{text}");
                }
                let mut tx = db.begin().await.unwrap();
                let (xml, _) = documents::render_invoice_xml(&mut tx, &draft, mapping).await.unwrap();
                tx.rollback().await.unwrap();
                assert!(xml.contains(&format!("<{root} xmlns=")));
                assert!(xml.contains(&format!("<cbc:{root}TypeCode>{code}</cbc:{root}TypeCode>")));
                assert!(xml.contains("<cbc:ID>FA-42</cbc:ID>"));
                assert!(xml.contains("<cbc:IssueDate>2027-01-05</cbc:IssueDate>"));
            }
        }
    }

    pub(in crate::modules::einvoicing) async fn insert(
        db: &DatabaseContext,
        profile: &str,
        table: &str,
        values: &[(&str, &str)],
    ) -> i64 {
        let table_id = crate::catalog::shared::table_resolution::resolve_visible_table(db, profile, table)
            .await.unwrap().table_definition_id;
        let columns = crate::catalog::shared::column_mapping::load_table_column_mappings(db, table_id, &[])
            .await.unwrap();
        let (indexer, _receiver) = mpsc::channel(64);
        let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'xml-test'")
            .fetch_one(db).await.unwrap();
        crate::tables_data::operations::post_table_data::post_table_data_server_computed(
            db,
            PostTableDataRequest {
                profile_name: profile.into(),
                table_name: table.into(),
                data: values
                    .iter()
                    .filter(|(_, value)| !value.is_empty())
                    .map(|(name, value)| {
                        (
                            name.to_string(),
                            {
                                let column = columns.iter().find(|column| column.display_name == *name).unwrap();
                                crate::catalog::shared::cell::Cell::parse(value, &column.field_type, column.currency.as_deref(), name).unwrap().to_proto()
                            }.into(),
                        )
                    })
                    .collect(),
            },
            actor, uuid::Uuid::new_v4(), &indexer, None,
        )
        .await
        .unwrap()
        .inserted_id
    }

    async fn insert_party(db: &DatabaseContext, profile: &str, values: [&str; 9]) -> i64 {
        let names = [
            "Name",
            "Registration ID",
            "Tax ID",
            "VAT ID",
            "Street",
            "City",
            "Postal code",
            "Country",
            "Electronic address",
        ];
        let pairs = names.into_iter().zip(values).collect::<Vec<_>>();
        insert(db, profile, "einvoice_parties", &pairs).await
    }

    pub(in crate::modules::einvoicing) const EXPECTED: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<Invoice xmlns="urn:oasis:names:specification:ubl:schema:xsd:Invoice-2" xmlns:cac="urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2" xmlns:cbc="urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2">
  <cbc:CustomizationID>urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:billing:3.0</cbc:CustomizationID>
  <cbc:ProfileID>urn:fdc:peppol.eu:2017:poacc:billing:01:1.0</cbc:ProfileID>
  <cbc:ID>FA-2027-0001</cbc:ID>
  <cbc:IssueDate>2027-01-05</cbc:IssueDate>
  <cbc:DueDate>2027-01-19</cbc:DueDate>
  <cbc:InvoiceTypeCode>380</cbc:InvoiceTypeCode>
  <cbc:DocumentCurrencyCode>EUR</cbc:DocumentCurrencyCode>
  <cbc:BuyerReference>PO-77</cbc:BuyerReference>
  <cac:AccountingSupplierParty>
    <cac:Party>
      <cbc:EndpointID schemeID="0245">2020123456</cbc:EndpointID>
      <cac:PostalAddress>
        <cbc:StreetName>Hlavná 1</cbc:StreetName>
        <cbc:CityName>Bratislava</cbc:CityName>
        <cbc:PostalZone>81101</cbc:PostalZone>
        <cac:Country>
          <cbc:IdentificationCode>SK</cbc:IdentificationCode>
        </cac:Country>
      </cac:PostalAddress>
      <cac:PartyTaxScheme>
        <cbc:CompanyID>SK2020123456</cbc:CompanyID>
        <cac:TaxScheme>
          <cbc:ID>VAT</cbc:ID>
        </cac:TaxScheme>
      </cac:PartyTaxScheme>
      <cac:PartyLegalEntity>
        <cbc:RegistrationName>Dodávateľ s.r.o.</cbc:RegistrationName>
        <cbc:CompanyID>12345678</cbc:CompanyID>
      </cac:PartyLegalEntity>
    </cac:Party>
  </cac:AccountingSupplierParty>
  <cac:AccountingCustomerParty>
    <cac:Party>
      <cbc:EndpointID schemeID="0245">2020654321</cbc:EndpointID>
      <cac:PostalAddress>
        <cbc:StreetName>Dlhá 2</cbc:StreetName>
        <cbc:CityName>Košice</cbc:CityName>
        <cbc:PostalZone>04001</cbc:PostalZone>
        <cac:Country>
          <cbc:IdentificationCode>SK</cbc:IdentificationCode>
        </cac:Country>
      </cac:PostalAddress>
      <cac:PartyLegalEntity>
        <cbc:RegistrationName>Odberateľ a.s.</cbc:RegistrationName>
        <cbc:CompanyID>87654321</cbc:CompanyID>
      </cac:PartyLegalEntity>
    </cac:Party>
  </cac:AccountingCustomerParty>
  <cac:Delivery>
    <cbc:ActualDeliveryDate>2027-01-05</cbc:ActualDeliveryDate>
  </cac:Delivery>
  <cac:PaymentMeans>
    <cbc:PaymentMeansCode>30</cbc:PaymentMeansCode>
    <cbc:PaymentID>20270001</cbc:PaymentID>
    <cac:PayeeFinancialAccount>
      <cbc:ID>SK3112000000198742637541</cbc:ID>
    </cac:PayeeFinancialAccount>
  </cac:PaymentMeans>
  <cac:TaxTotal>
    <cbc:TaxAmount currencyID="EUR">34.50</cbc:TaxAmount>
    <cac:TaxSubtotal>
      <cbc:TaxableAmount currencyID="EUR">150.00</cbc:TaxableAmount>
      <cbc:TaxAmount currencyID="EUR">34.50</cbc:TaxAmount>
      <cac:TaxCategory>
        <cbc:ID>S</cbc:ID>
        <cbc:Percent>23</cbc:Percent>
        <cac:TaxScheme>
          <cbc:ID>VAT</cbc:ID>
        </cac:TaxScheme>
      </cac:TaxCategory>
    </cac:TaxSubtotal>
  </cac:TaxTotal>
  <cac:LegalMonetaryTotal>
    <cbc:LineExtensionAmount currencyID="EUR">150.00</cbc:LineExtensionAmount>
    <cbc:TaxExclusiveAmount currencyID="EUR">150.00</cbc:TaxExclusiveAmount>
    <cbc:TaxInclusiveAmount currencyID="EUR">184.50</cbc:TaxInclusiveAmount>
    <cbc:PayableAmount currencyID="EUR">184.50</cbc:PayableAmount>
  </cac:LegalMonetaryTotal>
  <cac:InvoiceLine>
    <cbc:ID>1</cbc:ID>
    <cbc:InvoicedQuantity unitCode="HUR">10</cbc:InvoicedQuantity>
    <cbc:LineExtensionAmount currencyID="EUR">120.00</cbc:LineExtensionAmount>
    <cac:Item>
      <cbc:Name>Consulting</cbc:Name>
      <cac:ClassifiedTaxCategory>
        <cbc:ID>S</cbc:ID>
        <cbc:Percent>23</cbc:Percent>
        <cac:TaxScheme>
          <cbc:ID>VAT</cbc:ID>
        </cac:TaxScheme>
      </cac:ClassifiedTaxCategory>
    </cac:Item>
    <cac:Price>
      <cbc:PriceAmount currencyID="EUR">12.00</cbc:PriceAmount>
    </cac:Price>
  </cac:InvoiceLine>
  <cac:InvoiceLine>
    <cbc:ID>2</cbc:ID>
    <cbc:InvoicedQuantity unitCode="C62">1</cbc:InvoicedQuantity>
    <cbc:LineExtensionAmount currencyID="EUR">30.00</cbc:LineExtensionAmount>
    <cac:Item>
      <cbc:Name>Travel</cbc:Name>
      <cac:ClassifiedTaxCategory>
        <cbc:ID>S</cbc:ID>
        <cbc:Percent>23</cbc:Percent>
        <cac:TaxScheme>
          <cbc:ID>VAT</cbc:ID>
        </cac:TaxScheme>
      </cac:ClassifiedTaxCategory>
    </cac:Item>
    <cac:Price>
      <cbc:PriceAmount currencyID="EUR">30.00</cbc:PriceAmount>
    </cac:Price>
  </cac:InvoiceLine>
</Invoice>"#;

    #[test]
    fn peppol_requires_a_buyer_or_purchase_order_reference() {
        let format = super::Format::from_proto(&peppol_format()).unwrap();
        let reference = "<cbc:BuyerReference>PO-77</cbc:BuyerReference>";
        let checked = |replacement: &str| {
            let xml = EXPECTED.replace(reference, replacement);
            format.check(&super::parse(&xml).unwrap(), Some(date(2027, 1, 10)))
        };
        assert!(checked(reference).can_send());
        assert!(checked("<cac:OrderReference><cbc:ID>PO-77</cbc:ID></cac:OrderReference>").can_send());
        for missing in ["", "<cbc:BuyerReference> </cbc:BuyerReference>",
            "<cac:OrderReference><cbc:ID> </cbc:ID></cac:OrderReference>"]
        {
            let result = checked(missing);
            assert!(!result.can_send());
            assert_eq!(result.issues[0].path, "cbc:BuyerReference");
            assert_eq!(result.issues[0].severity, super::Severity::Error);
        }
        let other_contract = EXPECTED.replace(reference, "").replace("billing:3.0", "other");
        assert!(presets::peppol_reference_issue(&super::parse(&other_contract).unwrap()).is_none());
    }

    /// Accepts one request, answers with `answer` and hands the request back
    /// as text.
    async fn endpoint(answer: &'static str) -> (String, oneshot::Receiver<String>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (sender, receiver) = oneshot::channel();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut buffer = [0u8; 8192];
            loop {
                let read = socket.read(&mut buffer).await.unwrap();
                request.extend_from_slice(&buffer[..read]);
                let text = String::from_utf8_lossy(&request).to_string();
                if let Some(end) = text.find("\r\n\r\n") {
                    let length = text[..end]
                        .lines()
                        .find_map(|line| {
                            line.to_ascii_lowercase()
                                .strip_prefix("content-length:")
                                .map(|value| value.trim().parse::<usize>().unwrap())
                        })
                        .unwrap_or(0);
                    if request.len() >= end + 4 + length {
                        break;
                    }
                }
                if read == 0 {
                    break;
                }
            }
            let response = format!(
                "HTTP/1.1 {answer}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{answer}",
                answer.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
            let _ = sender.send(String::from_utf8(request).unwrap());
        });
        (format!("http://{address}/documents"), receiver)
    }

    /// The invoice `EXPECTED` renders, in `profile`'s preset tables, sent by
    /// `seller` (its electronic address).
    async fn fill_invoice(db: &DatabaseContext, profile: &str, seller: &str) -> i64 {
        fill_invoice_with_travel_price(db, profile, seller, "30.00").await
    }

    async fn fill_invoice_with_travel_price(
        db: &DatabaseContext, profile: &str, seller: &str, price: &str,
    ) -> i64 {
        fill_document(db, profile, seller, price, "FA-2027-0001", None).await
    }

    async fn fill_document(
        db: &DatabaseContext, profile: &str, seller: &str, price: &str, number: &str, original: Option<&str>,
    ) -> i64 {
        fill_document_with_provider(db, profile, seller, price, number, original, "").await
    }

    async fn fill_document_with_provider(
        db: &DatabaseContext, profile: &str, seller: &str, price: &str, number: &str,
        original: Option<&str>, provider_id: &str,
    ) -> i64 {
        let seller = insert_party(
            db,
            profile,
            [
                "Dodávateľ s.r.o.",
                "12345678",
                "",
                "SK2020123456",
                "Hlavná 1",
                "Bratislava",
                "81101",
                "SK",
                seller,
            ],
        )
        .await;
        let buyer = insert_party(
            db,
            profile,
            [
                "Odberateľ a.s.",
                "87654321",
                "2020654321",
                "",
                "Dlhá 2",
                "Košice",
                "04001",
                "SK",
                "2020654321",
            ],
        )
        .await;
        let invoice = insert(
            db,
            profile,
            "einvoices",
            &[
                ("Number", number),
                ("Type code", if original.is_some() { "384" } else { "" }),
                ("Original invoice number", original.unwrap_or_default()),
                ("Original issue date", if original.is_some() { "2027-01-05" } else { "" }),
                ("Issue date", if original.is_some() { "2027-01-10" } else { "2027-01-05" }),
                ("Due date", "2027-01-19"),
                ("Delivery date", "2027-01-05"),
                ("Tax point date", if original.is_some() { "2027-01-05" } else { "" }),
                ("Buyer reference", if original.is_some() { "PO-78" } else { "PO-77" }),
                ("Seller", &seller.to_string()),
                ("Buyer", &buyer.to_string()),
                ("IBAN", "SK3112000000198742637541"),
                ("Payment provider ID", provider_id),
                ("Payment ID", "20270001"),
                ("Line total", "150.00"),
                ("Tax exclusive total", "150.00"),
                ("Tax total", "34.50"),
                ("Tax inclusive total", "184.50"),
                ("Payable amount", "184.50"),
            ],
        )
        .await;
        let invoice_id = invoice.to_string();
        for line in [
            ["1", "Consulting", "10", "HUR", "12.00", "120.00"],
            ["2", "Travel", "1", "", price, "30.00"],
        ] {
            insert(
                db,
                profile,
                "einvoice_lines",
                &[
                    ("Invoice", &invoice_id),
                    ("Line ID", line[0]),
                    ("Item", line[1]),
                    ("Quantity", line[2]),
                    ("Unit", line[3]),
                    ("Unit price", line[4]),
                    ("Line amount", line[5]),
                    ("VAT category", "S"),
                    ("VAT rate", "23"),
                ],
            )
            .await;
        }
        insert(
            db,
            profile,
            "einvoice_vat",
            &[
                ("Invoice", &invoice_id),
                ("Taxable amount", "150.00"),
                ("Tax amount", "34.50"),
                ("VAT category", "S"),
                ("VAT rate", "23"),
            ],
        )
        .await;
        invoice
    }

    /// The document and the archive entry a delivery keeps.
    async fn kept_delivery(pool: &sqlx::PgPool, id: i64) -> (String, Option<i64>) {
        sqlx::query_as("SELECT xml, archive_id FROM einvoicing_deliveries WHERE id = $1")
            .bind(id)
            .fetch_one(pool)
            .await
            .unwrap()
    }

    fn not_accepted(profile: &str, delivery: &api::Delivery) -> api::ReconcileDeliveryRequest {
        api::ReconcileDeliveryRequest {
            profile_name: profile.into(),
            delivery_id: delivery.id,
            document_sha256: delivery.document_sha256.clone(),
            expected_status: delivery.status,
            resolution: api::DeliveryResolution::NotAccepted.into(),
            evidence: "Provider support confirmed no submission, ticket 87".into(),
            provider_document_id: delivery.provider_document_id.clone(),
        }
    }

    // Generic HTTP transport tests use a private UBL contract. Both the
    // customization and process identifiers must stop claiming Peppol.
    async fn private_invoice_contract(db: &DatabaseContext, profile: &str) -> String {
        let mut mapping = crate::modules::xml::service::get_mapping(db, profile, MAPPING).await.unwrap();
        let mut format = service::get_format(db, FORMAT).await.unwrap();
        let mut xml = EXPECTED.to_string();
        for (path, value) in [
            ("cbc:CustomizationID", "urn:example:customization"),
            ("cbc:ProfileID", "urn:example:process"),
        ] {
            let node = mapping.nodes.iter_mut().find(|node| node.path == path).unwrap();
            xml = xml.replace(node.value.as_str(), value);
            node.value = value.into();
            let rule = format.rules.iter_mut().find(|rule| rule.path == path).unwrap();
            rule.allowed_values = vec![value.into()];
        }
        crate::modules::xml::service::put_mapping(db, mapping).await.unwrap();
        service::put_format(db, format).await.unwrap();
        xml
    }

    /// Standalone Peppol XML needs provider validation. A private XML
    /// contract on the same tables can use direct HTTP delivery.
    #[sqlx::test(migrations = false)]
    async fn direct_http_sends_independent_xml_but_cannot_bypass_peppol_validation(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &["xml", "einvoicing"]).await;
        build_preset(&db).await;
        let customer = "customer";
        import_blueprint(&db, customer, &export_blueprint(&db, PROFILE).await, writer.actor).await;

        let invoice = fill_invoice(&db, customer, "2020123456").await;

        let check = api::CheckDocumentRequest {
            profile_name: customer.into(),
            channel: CHANNEL.into(),
            record_id: invoice,
            document_revision: None,
        };
        let checked = service::check_document(&db, &check, date(2027, 1, 10))
            .await
            .unwrap();
        assert_eq!(checked.xml, EXPECTED);
        assert!(checked.issues.iter().any(|issue| issue.path == CHANNEL && issue.severity() == api::Severity::Error));
        assert_eq!(checked.due_date, "2027-01-20");
        assert!(!checked.can_send);
        assert!(checked.requires_provider_validation);
        let late = service::check_document(&db, &check, date(2027, 1, 21))
            .await
            .unwrap();
        assert!(!late.can_send);
        assert!(late.issues.iter().any(|issue| issue.path.ends_with("ActualDeliveryDate")
            && issue.severity() == api::Severity::Warning));

        // The imported channel has no endpoint and an empty secret yet.
        let send = api::SendDocumentRequest {
            profile_name: customer.into(),
            channel: CHANNEL.into(),
            record_id: invoice,
            document_revision: None,
            resend: false,
            correction_review_sha256: String::new(),
            archive: false,
        };
        let unsent = service::send_document(&db, &send, None, date(2027, 1, 10))
            .await
            .unwrap();
        assert!(unsent.delivery.is_none());
        assert_eq!(unsent.check.unwrap().issues, checked.issues);
        let (url, request) = endpoint("202 Accepted").await;
        let configure = |endpoint: &str, headers: HashMap<String, String>| api::Channel {
            profile_name: customer.into(),
            name: CHANNEL.into(),
            format: FORMAT.into(),
            mapping: MAPPING.into(),
            endpoint: endpoint.into(),
            headers,
            protocol: api::Protocol::HttpPost as i32,
            ..Default::default()
        };
        service::put_channel(
            &db,
            configure(
                &url,
                HashMap::from([("Authorization".into(), "Bearer secret".into())]),
            ),
        )
        .await
        .unwrap();
        // Clients send empty values to keep the stored secret, and never see it.
        let listed = service::put_channel(
            &db,
            configure(
                &url,
                HashMap::from([("authorization".into(), String::new())]),
            ),
        )
        .await
        .unwrap();
        assert_eq!(listed.headers["authorization"], "");

        let blocked = service::send_document(&db, &send, None, date(2027, 1, 10)).await.unwrap();
        assert!(blocked.delivery.is_none());
        let blocked = blocked.check.unwrap();
        assert!(!blocked.can_send);
        assert!(!blocked.requires_provider_validation);
        assert!(blocked.issues.iter().any(|issue| issue.path == CHANNEL && issue.severity() == api::Severity::Error));
        assert!(service::list_deliveries(&db, customer, CHANNEL, invoice).await.unwrap().is_empty());
        let expected = private_invoice_contract(&db, customer).await;
        let sent = service::send_document(&db, &send, None, date(2027, 1, 10))
            .await
            .unwrap();
        let private = sent.check.unwrap();
        assert!(!private.requires_provider_validation);
        assert!(private.issues.is_empty(), "{:?}", private.issues);
        let delivery = sent.delivery.unwrap();
        assert_eq!(delivery.status, api::DeliveryStatus::Accepted as i32);
        assert_eq!(delivery.http_status, 202);
        assert_eq!(delivery.response, "202 Accepted");
        assert_eq!(
            delivery.document_sha256,
            crate::digest::sha256_hex(expected.as_bytes())
        );
        let request = request.await.unwrap();
        assert!(request.starts_with("POST /documents HTTP/1.1"), "{request}");
        assert!(
            request.contains("authorization: Bearer secret"),
            "{request}"
        );
        assert!(request.ends_with(expected.as_str()), "{request}");
        // The sent document is kept even when it is not archived.
        assert_eq!(delivery.archive_id, None);
        assert_eq!(
            kept_delivery(&pool, delivery.id).await,
            (expected.clone(), None)
        );

        // A second send needs an explicit resend.
        let again = service::send_document(&db, &send, None, date(2027, 1, 10))
            .await
            .unwrap();
        assert!(again.delivery.is_none());
        let again = again.check.unwrap();
        assert!(again.already_sent && again.can_send);
        let deliveries = service::list_deliveries(&db, customer, CHANNEL, invoice)
            .await
            .unwrap();
        assert_eq!(deliveries.len(), 1);

        // Resending records every outcome: refused, down, unreachable.
        let authorize = || HashMap::from([("authorization".to_string(), "Bearer secret".into())]);
        let resend = api::SendDocumentRequest {
            resend: true,
            ..send.clone()
        };
        for (answer, status) in [
            ("400 Bad Request", api::DeliveryStatus::Rejected),
            ("503 Service Unavailable", api::DeliveryStatus::Failed),
        ] {
            let (url, _request) = endpoint(answer).await;
            service::put_channel(&db, configure(&url, authorize()))
                .await
                .unwrap();
            let delivery = service::send_document(&db, &resend, None, date(2027, 1, 10))
                .await
                .unwrap()
                .delivery
                .unwrap();
            assert_eq!(delivery.status, status as i32, "{answer}");
            assert_eq!(delivery.response, answer);
            if status == api::DeliveryStatus::Failed {
                let blocked = service::send_document(&db, &resend, None, date(2027, 1, 10)).await.unwrap();
                assert!(blocked.delivery.is_none());
                let blocked = blocked.check.unwrap();
                assert!(blocked.already_sent && !blocked.can_send);
                service::reconcile_delivery(&db, &not_accepted(customer, &delivery), writer.actor).await.unwrap();
            }
        }
        let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let unreachable = format!("http://{}/", closed.local_addr().unwrap());
        drop(closed);
        service::put_channel(&db, configure(&unreachable, authorize()))
            .await
            .unwrap();
        let delivery = service::send_document(&db, &resend, None, date(2027, 1, 10))
            .await
            .unwrap()
            .delivery
            .unwrap();
        assert_eq!(delivery.status, api::DeliveryStatus::Failed as i32);
        assert_eq!(delivery.http_status, 0);
        service::reconcile_delivery(&db, &not_accepted(customer, &delivery), writer.actor).await.unwrap();
        let deliveries = service::list_deliveries(&db, customer, CHANNEL, 0)
            .await
            .unwrap();
        assert_eq!(deliveries.len(), 4);

        // Keeping a sent document is asked for per send, and needs the archive.
        let archived = api::SendDocumentRequest {
            archive: true,
            ..resend.clone()
        };
        let error = service::send_document(&db, &archived, None, date(2027, 1, 10))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        crate::capabilities::runtime::configuration::set_configuration(
            &db,
            td::SetModuleConfigurationRequest {
                scope: Some(td::ModuleScope {
                    target: Some(td::module_scope::Target::ProfileName(customer.into())),
                }),
                enabled_modules: vec!["xml".into(), "einvoicing".into(), "legal_archive".into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let (url, _request) = endpoint("202 Accepted").await;
        service::put_channel(&db, configure(&url, authorize()))
            .await
            .unwrap();
        let sent = service::send_document(&db, &archived, Some(writer.actor), date(2027, 1, 10))
            .await
            .unwrap();
        let entry = crate::modules::legal_archive::service::get_entry(
            &db,
            customer,
            sent.archive_id.unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(entry.content, expected.as_bytes());
        assert_eq!(entry.media_type, "application/xml");
        assert_eq!(entry.source.unwrap().table_name, "einvoices");
        assert!(
            entry.search_text.contains("FA-2027-0001"),
            "{}",
            entry.search_text
        );
        assert_eq!(entry.archived_by, writer.actor.to_string());
        let delivery = sent.delivery.unwrap();
        assert_eq!(delivery.status, api::DeliveryStatus::Accepted as i32);
        assert_eq!(delivery.archive_id, sent.archive_id);
        assert_eq!(
            kept_delivery(&pool, delivery.id).await,
            (expected.clone(), sent.archive_id)
        );

        // An error blocks sending; nothing reaches the endpoint.
        let incomplete = insert(&db, customer, "einvoices", &[("Number", "FA-2027-0002")]).await;
        let blocked = service::send_document(
            &db,
            &api::SendDocumentRequest {
                record_id: incomplete,
                ..send.clone()
            },
            None,
            date(2027, 1, 10),
        )
        .await
        .unwrap();
        assert!(blocked.delivery.is_none());
        let check = blocked.check.unwrap();
        assert!(!check.can_send);
        assert!(
            check
                .issues
                .iter()
                .any(|issue| issue.path == "cac:InvoiceLine")
        );

        // A pending send blocks even an explicit resend until it is resolved.
        let mut connection = db.acquire().await.unwrap();
        let schema_id = service::require_enabled(&mut connection, customer)
            .await
            .unwrap();
        let channel = storage::load_channel(&mut connection, schema_id, CHANNEL)
            .await
            .unwrap();
        let storage::Reservation { id: pending, .. } = storage::begin_delivery(
            &mut connection,
            storage::BeginDelivery {
                evidence: Default::default(),
                channel: &channel,
                schema_id,
                table_id: channel.table_id,
                source_table_ids: &[channel.table_id],
                request_sha256: "http",
                revision: None,
                record_id: incomplete,
                xml: &expected,
                document_sha256: &crate::digest::sha256_hex(expected.as_bytes()),
                archive_requested: false,
            },
        )
        .await
        .unwrap()
        .unwrap();
        let listed = storage::deliveries(&mut connection, &channel, Some(incomplete))
            .await
            .unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].id, pending);
        assert_eq!(listed[0].status, api::DeliveryStatus::Pending as i32);
        assert_eq!(listed[0].archive_id, None);
        assert_eq!(
            storage::standalone_dispatch(&mut connection, schema_id, &channel, incomplete, &expected).await.unwrap(),
            storage::StandaloneDispatch::Unresolved
        );
        storage::finish_delivery(
            &mut connection,
            storage::FinishDelivery {
                id: pending,
                status: storage::DeliveryStatus::Accepted,
                http_status: 202,
                response: "202 Accepted",
                provider_document_id: "",
            },
        )
        .await
        .unwrap();
        let listed = storage::deliveries(&mut connection, &channel, Some(incomplete))
            .await
            .unwrap();
        assert_eq!(listed[0].status, api::DeliveryStatus::Accepted as i32);
        assert_eq!(
            storage::standalone_dispatch(&mut connection, schema_id, &channel, incomplete, &expected).await.unwrap(),
            storage::StandaloneDispatch::Accepted
        );
        drop(connection);

        // The mapping a channel sends cannot be deleted under it.
        let error = crate::modules::xml::service::delete_mapping(&db, customer, MAPPING)
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    }

    /// A request the SAPI-SK stub got.
    #[derive(Clone, Debug)]
    struct Seen {
        method: String,
        path: String,
        query: String,
        headers: HashMap<String, String>,
        body: String,
    }

    async fn read_request(socket: &mut tokio::net::TcpStream) -> Option<Seen> {
        let mut request = Vec::new();
        let mut buffer = [0u8; 8192];
        let (head, body_start, length) = loop {
            let read = socket.read(&mut buffer).await.ok()?;
            if read == 0 {
                return None;
            }
            request.extend_from_slice(&buffer[..read]);
            let text = String::from_utf8_lossy(&request).to_string();
            if let Some(end) = text.find("\r\n\r\n") {
                let length = text[..end]
                    .lines()
                    .find_map(|line| {
                        line.to_ascii_lowercase()
                            .strip_prefix("content-length:")
                            .map(|value| value.trim().parse::<usize>().unwrap())
                    })
                    .unwrap_or(0);
                break (text[..end].to_string(), end + 4, length);
            }
        };
        while request.len() < body_start + length {
            let read = socket.read(&mut buffer).await.ok()?;
            if read == 0 {
                break;
            }
            request.extend_from_slice(&buffer[..read]);
        }
        let mut lines = head.lines();
        let mut first = lines.next()?.split(' ');
        let method = first.next()?.to_string();
        let target = first.next()?;
        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        Some(Seen {
            method,
            path: path.to_string(),
            query: query.to_string(),
            headers: lines
                .filter_map(|line| line.split_once(':'))
                .map(|(name, value)| (name.trim().to_ascii_lowercase(), value.trim().to_string()))
                .collect(),
            body: String::from_utf8_lossy(&request[body_start..]).to_string(),
        })
    }

    type Answer = dyn Fn(&Seen, &[Seen]) -> (u16, String) + Send + Sync;

    /// An access point that answers every request with `answer`, given the
    /// request and those before it. Returns its base URL and what it got.
    async fn sapi_stub(answer: Box<Answer>) -> (String, Arc<Mutex<Vec<Seen>>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = seen.clone();
        let answer: Arc<Answer> = Arc::from(answer);
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let log = log.clone();
                let answer = answer.clone();
                tokio::spawn(async move {
                    let Some(request) = read_request(&mut socket).await else {
                        return;
                    };
                    let (status, body) = {
                        let mut log = log.lock().unwrap();
                        let reply = answer(&request, &log);
                        log.push(request);
                        reply
                    };
                    let response = format!(
                        "HTTP/1.1 {status} Stub\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                });
            }
        });
        (format!("http://{address}/sapi/"), seen)
    }

    fn sapi_error(status: u16, category: &str, code: &str, retryable: bool) -> (u16, String) {
        let body = serde_json::json!({"error": {
            "category": category,
            "code": code,
            "message": format!("{code} from the stub"),
            "retryable": retryable,
            "correlation_id": "stub",
        }});
        (status, body.to_string())
    }

    pub(in crate::modules::einvoicing) fn listed(id: &str) -> serde_json::Value {
        serde_json::json!({
            "documentId": id,
            "documentTypeId": "urn:oasis:names:specification:ubl:schema:xsd:Invoice-2::Invoice##urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:billing:3.0::2.1",
            "processId": "urn:fdc:peppol.eu:2017:poacc:billing:01:1.0",
            "senderParticipantId": "0245:2020123456",
            "receiverParticipantId": "0245:2020654321",
            "creationDateTime": "2027-01-10T10:00:00Z",
        })
    }

    /// Plays a SAPI-SK access point: the sign-in checks the secret, the first
    /// inbox read refuses the token, sends answer accepted, invalid, busy,
    /// then three successes that confirm nothing; the inbox lists four
    /// documents over two pages: an invoice, a credit note, one that cannot
    /// be fetched and one addressed to another company.
    fn access_point(request: &Seen, before: &[Seen]) -> (u16, String) {
        let earlier = before
            .iter()
            .filter(|seen| seen.method == request.method && seen.path == request.path)
            .count();
        match (request.method.as_str(), request.path.as_str()) {
            ("POST", "/sapi/auth/token") => {
                let body: serde_json::Value = serde_json::from_str(&request.body).unwrap();
                assert_eq!(body["grant_type"], "client_credentials");
                if body["client_id"] != "erp" || body["client_secret"] != "secret" {
                    return sapi_error(401, "AUTH", "SAPI-AUTH-001", false);
                }
                let token = format!("token-{}", earlier + 1);
                let body = serde_json::json!({"access_token": token, "token_type": "Bearer", "expires_in": 900});
                (200, body.to_string())
            }
            ("POST", "/sapi/document/validate") => {
                (200, r#"{"valid":true,"errors":null,"warnings":[]}"#.into())
            }
            ("POST", "/sapi/document/send") => match earlier {
                0 => (
                    202,
                    r#"{"providerDocumentId":"doc_1","status":"ACCEPTED","receivedAt":"2027-01-10T10:00:00Z","timestamp":"2027-01-10T10:00:00Z"}"#.into(),
                ),
                1 => sapi_error(400, "VALIDATION", "SAPI-VAL-001", false),
                2 => sapi_error(429, "TEMPORARY", "SAPI-TMP-001", true),
                3 => (202, "taken".into()),
                4 => (202, r#"{"providerDocumentId":"doc_q","status":"QUEUED"}"#.into()),
                _ => (202, r#"{"status":"ACCEPTED"}"#.into()),
            },
            ("GET", "/sapi/document/receive") if earlier == 0 => {
                sapi_error(401, "AUTH", "SAPI-AUTH-001", false)
            }
            ("GET", "/sapi/document/receive") => {
                let page = if request.query.contains("pageToken=next") {
                    serde_json::json!({"documents": [listed("in-2"), listed("gone"), listed("in-3")]})
                } else {
                    serde_json::json!({"documents": [listed("in-1")], "nextPageToken": "next"})
                };
                (200, page.to_string())
            }
            ("GET", "/sapi/document/receive/in-1") => {
                let body = serde_json::json!({"metadata": listed("in-1"), "payload": EXPECTED, "payloadFormat": "XML"});
                (200, body.to_string())
            }
            ("GET", "/sapi/document/receive/in-2") => {
                let body = serde_json::json!({"metadata": listed("in-2"), "payload": FULL_CREDIT_NOTE, "payloadFormat": "XML"});
                (200, body.to_string())
            }
            ("GET", "/sapi/document/receive/in-3") => {
                let payload = EXPECTED.replace("2020654321", "1111111111");
                let body = serde_json::json!({"metadata": listed("in-3"), "payload": payload, "payloadFormat": "XML"});
                (200, body.to_string())
            }
            ("POST", path) if path.ends_with("/acknowledge") => {
                let id = path.split('/').rev().nth(1).unwrap();
                let body = serde_json::json!({"documentId": id, "status": "ACKNOWLEDGED", "acknowledgedDateTime": "2027-01-10T10:00:00Z"});
                (200, body.to_string())
            }
            _ => sapi_error(404, "VALIDATION", "SAPI-PROC-002", false),
        }
    }

    #[sqlx::test(migrations = false)]
    async fn channel_reports_saved_credentials_and_preserves_participant_spelling(pool: sqlx::PgPool) {
        let (db, _) = setup(&pool, &["xml", "einvoicing"]).await;
        build_preset(&db).await;
        let mut channel = service::list_channels(&db, PROFILE).await.unwrap().remove(0);
        assert!(channel.credentials.is_empty());
        channel.endpoint = "https://sender.invalid/sapi".into();
        channel.participant_id = "9925:BE0123456789".into();
        channel.headers.insert("authorization".into(), String::new());
        channel.credentials.insert("client_id".into(), "fixture".into());
        let mut saved = service::put_channel(&db, channel).await.unwrap();
        assert_eq!(saved.headers["authorization"], "");
        assert_eq!(saved.credentials, HashMap::from([("client_id".into(), String::new())]));
        saved.participant_id.make_ascii_lowercase();
        saved.credentials.insert("client_secret".into(), "rotated".into());
        let masked = service::put_channel(&db, saved).await.unwrap();
        assert_eq!(masked.participant_id, "9925:BE0123456789");
        assert_eq!(masked.credentials.len(), 2);
        assert!(masked.credentials.values().all(String::is_empty));
        let mut connection = db.acquire().await.unwrap();
        let schema = service::require_enabled(&mut connection, PROFILE).await.unwrap();
        let stored = storage::load_channel(&mut connection, schema, CHANNEL).await.unwrap();
        assert_eq!(stored.credentials["client_id"], "fixture");
        assert_eq!(stored.credentials["client_secret"], "rotated");
    }

    #[sqlx::test(migrations = false)]
    async fn standalone_readiness_allows_only_an_exact_native_retry(pool: sqlx::PgPool) {
        let (db, _) = setup(&pool, &["xml", "einvoicing"]).await;
        build_preset(&db).await;
        let record_id = fill_invoice(&db, PROFILE, "2020123456").await;
        service::put_channel(&db, api::Channel {
            profile_name: PROFILE.into(), name: CHANNEL.into(), format: FORMAT.into(), mapping: MAPPING.into(),
            protocol: api::Protocol::Ipostar.into(), participant_id: "0245:2020123456".into(),
            credentials: HashMap::from([("api_key".into(), "ipk_test_fixture".into())]),
            ..Default::default()
        }).await.unwrap();
        let request = api::CheckDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id, ..Default::default()
        };
        let preview = || service::check_document(&db, &request, date(2027, 1, 10));
        let ready = preview().await.unwrap();
        assert!(ready.can_send && !ready.already_sent);
        assert_eq!(ready.xml, EXPECTED);
        let mut connection = db.acquire().await.unwrap();
        let schema_id = service::require_enabled(&mut connection, PROFILE).await.unwrap();
        let channel = storage::load_channel(&mut connection, schema_id, CHANNEL).await.unwrap();
        let digest = crate::digest::sha256_hex(ready.xml.as_bytes());
        let sources = [channel.table_id];
        let attempt = || storage::BeginDelivery {
            channel: &channel, schema_id, table_id: channel.table_id, source_table_ids: &sources,
            record_id, revision: None, xml: &ready.xml, document_sha256: &digest, request_sha256: &digest,
            evidence: Default::default(), archive_requested: false,
        };
        let first = storage::begin_delivery(&mut connection, attempt()).await.unwrap().unwrap();
        let pending = preview().await.unwrap();
        assert!(!pending.can_send && pending.already_sent);
        assert!(pending.issues.iter().any(|issue| issue.path == CHANNEL
            && issue.message == crate::i18n::text("server-delivery-unresolved")));
        let failed = |id| storage::FinishDelivery {
            id, status: storage::DeliveryStatus::Failed, http_status: 0, response: "", provider_document_id: "",
        };
        storage::finish_delivery(&mut connection, failed(first.id)).await.unwrap();
        let retry = preview().await.unwrap();
        assert!(retry.can_send && !retry.already_sent);
        assert_eq!(
            storage::standalone_dispatch(&mut connection, schema_id, &channel, record_id, "changed").await.unwrap(),
            storage::StandaloneDispatch::Unresolved
        );
        let mut other = channel.clone();
        other.participant_id = "0245:1111111111".into();
        assert_eq!(
            storage::standalone_dispatch(&mut connection, schema_id, &other, record_id, &ready.xml).await.unwrap(),
            storage::StandaloneDispatch::Unresolved
        );
        let second = storage::begin_delivery(&mut connection, attempt()).await.unwrap().unwrap();
        assert!(second.retry);
        assert_eq!(second.key, first.key);
        storage::finish_delivery(&mut connection, failed(second.id)).await.unwrap();
        sqlx::query("UPDATE einvoicing_deliveries SET retry_until = CURRENT_TIMESTAMP WHERE id = $1")
            .bind(second.id).execute(&mut *connection).await.unwrap();
        let expired = preview().await.unwrap();
        assert!(expired.already_sent && !expired.can_send);
        assert!(storage::begin_delivery(&mut connection, attempt()).await.unwrap().is_none());
    }

    #[sqlx::test(migrations = false)]
    async fn native_setup_keeps_secrets_local_and_preserves_history_when_disabled(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &["xml", "einvoicing"]).await;
        build_preset(&db).await;
        let mut channel = service::put_channel(&db, api::Channel {
            profile_name: PROFILE.into(), name: CHANNEL.into(), format: FORMAT.into(), mapping: MAPPING.into(),
            protocol: api::Protocol::Ipostar.into(), disabled: true,
            credentials: HashMap::from([("api_key".into(), "ipk_test_fixture".into())]),
            ..Default::default()
        }).await.unwrap();
        assert_eq!(channel.endpoint, digital_postman::IPOSTAR_ENDPOINT);
        assert_eq!(channel.credentials["api_key"], "");
        assert!(!export_blueprint(&db, PROFILE).await.contains("ipk_test_fixture"));
        channel.disabled = false;
        assert!(service::put_channel(&db, channel.clone()).await.is_err());
        channel.participant_id = "0245:2020123456".into();
        service::put_channel(&db, channel.clone()).await.unwrap();
        let mut connection = db.acquire().await.unwrap();
        let schema = service::require_enabled(&mut connection, PROFILE).await.unwrap();
        let saved = storage::load_channel(&mut connection, schema, CHANNEL).await.unwrap();
        assert_eq!(saved.credentials["api_key"], "ipk_test_fixture");
        let digest = crate::digest::sha256_hex(EXPECTED.as_bytes());
        let sources = [saved.table_id];
        let attempt = || storage::BeginDelivery {
            channel: &saved, schema_id: schema, table_id: saved.table_id, source_table_ids: &sources,
            record_id: 17, revision: None, xml: EXPECTED, document_sha256: &digest, request_sha256: &digest,
            evidence: Default::default(), archive_requested: true,
        };
        let first = storage::begin_delivery(&mut connection, attempt()).await.unwrap().unwrap();
        storage::finish_delivery(&mut connection, storage::FinishDelivery {
            id: first.id, status: storage::DeliveryStatus::Failed,
            http_status: 0, response: "", provider_document_id: "",
        }).await.unwrap();
        assert!(storage::begin_delivery(&mut connection, storage::BeginDelivery {
            request_sha256: "different", ..attempt()
        }).await.unwrap().is_none());
        assert!(storage::begin_delivery(&mut connection, storage::BeginDelivery {
            archive_requested: false, ..attempt()
        }).await.is_err());
        let retry = storage::begin_delivery(&mut connection, attempt()).await.unwrap().unwrap();
        assert!(retry.retry);
        assert_eq!(first.key, retry.key);
        storage::finish_delivery(&mut connection, storage::FinishDelivery {
            id: retry.id, status: storage::DeliveryStatus::Accepted,
            http_status: 202, response: "", provider_document_id: "27",
        }).await.unwrap();
        drop(connection);
        channel.disabled = true;
        service::put_channel(&db, channel.clone()).await.unwrap();
        let history = service::list_deliveries(&db, PROFILE, CHANNEL, 17).await.unwrap();
        assert_eq!(history.len(), 2);
        assert_eq!(history[0].provider_document_id, "27");
        assert!(history[1].retried);
        let error = service::receive_documents(&db, writer.actor, false, &api::ReceiveDocumentsRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), archive: false,
        }).await.unwrap_err();
        assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-postman-disabled");
        let error = crate::modules::einvoicing::postman::sync(&db, &api::SyncDeliveryRequest {
            profile_name: PROFILE.into(), delivery_id: retry.id,
        }).await.unwrap_err();
        assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-postman-disabled");
        channel.participant_id = "0245:1111111111".into();
        assert!(service::put_channel(&db, channel).await.is_err());
        assert!(service::delete_channel(&db, PROFILE, CHANNEL).await.is_err());
    }

    #[sqlx::test(migrations = false)]
    async fn native_inbox_checkpoints_only_settled_pages_and_never_approves_locally(pool: sqlx::PgPool) {
        use crate::modules::einvoicing::postman::inbox::checkpoint;
        use digital_postman::{Approval, InboxItem, Page};
        let (db, writer) = setup(&pool, &["xml", "einvoicing"]).await;
        build_preset(&db).await;
        service::put_channel(&db, api::Channel {
            profile_name: PROFILE.into(), name: CHANNEL.into(), format: FORMAT.into(), mapping: MAPPING.into(),
            protocol: api::Protocol::Ipostar.into(), participant_id: "0245:2020654321".into(),
            credentials: HashMap::from([("api_key".into(), "ipk_test_fixture".into())]),
            ..Default::default()
        }).await.unwrap();
        let mut connection = db.acquire().await.unwrap();
        let schema = service::require_enabled(&mut connection, PROFILE).await.unwrap();
        let channel = storage::load_channel(&mut connection, schema, CHANNEL).await.unwrap();
        storage::keep_received(&mut connection, storage::NewReceived {
            schema_id: schema, channel_id: channel.id, actor: writer.actor, receiver: &channel.participant_id,
            provider_document_id: "73", metadata: &serde_json::json!({}), xml: EXPECTED, archive: false,
        }).await.unwrap();
        drop(connection);
        let mut page = Page {
            items: vec![InboxItem {
                id: "73".into(), approval: Some(Approval::Approved), updated_at: Some(jiff::Timestamp::now()),
            }],
            next_cursor: Some("first".into()), has_more: false,
        };
        let mut result = api::ReceiveDocumentsResponse::default();
        checkpoint(&db, schema, &channel, None, &page, &mut result).await.unwrap();
        assert!(result.has_more);
        sqlx::query("UPDATE e_inbox SET settled_at = CURRENT_TIMESTAMP WHERE schema_id = $1 AND channel_id = $2")
            .bind(schema).bind(channel.id).execute(&pool).await.unwrap();
        checkpoint(&db, schema, &channel, None, &page, &mut result).await.unwrap();
        assert!(!result.has_more);
        assert!(checkpoint(&db, schema, &channel, None, &page, &mut result).await.is_err());
        page.next_cursor = Some("second".into());
        page.items[0].updated_at = Some(jiff::Timestamp::UNIX_EPOCH);
        page.items[0].approval = Some(Approval::Pending);
        checkpoint(&db, schema, &channel, Some("first"), &page, &mut result).await.unwrap();
        let received = service::list_received(&db, &api::ListReceivedDocumentsRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), ..Default::default()
        }).await.unwrap();
        assert_eq!(received.documents.len(), 1);
        let document = &received.documents[0];
        assert_eq!(document.provider_approval(), api::ProviderApproval::Approved);
        assert_eq!(document.status(), api::ReceivedStatus::Pending);
        assert_eq!(document.journal_id, None);
        assert_eq!(document.xml_sha256, crate::digest::sha256_hex(EXPECTED.as_bytes()));
    }

    fn outgoing_sapi_channel(endpoint: String) -> api::Channel {
        api::Channel {
            profile_name: PROFILE.into(), name: CHANNEL.into(), format: FORMAT.into(), mapping: MAPPING.into(),
            endpoint, protocol: api::Protocol::SapiSk.into(), participant_id: "0245:2020123456".into(),
            credentials: HashMap::from([
                ("client_id".to_string(), "erp".to_string()), ("client_secret".to_string(), "secret".to_string()),
            ]),
            ..Default::default()
        }
    }

    #[sqlx::test(migrations = false)]
    async fn only_provider_validation_of_the_payload_can_authorize_sapi_dispatch(pool: sqlx::PgPool) {
        const ID: &str = "7f6527e8-47d7-41db-89ba-96819284aac2";
        let (db, _) = setup(&pool, &["xml", "einvoicing"]).await;
        build_preset(&db).await;
        let invoice = fill_invoice(&db, PROFILE, "2020123456").await;
        let (endpoint, seen) = sapi_stub(Box::new(|request, earlier| {
            match request.path.as_str() {
                "/sapi/document/validate" => {
                    let attempt = earlier.iter().filter(|old| old.path == request.path).count();
                    match attempt {
                        0 => (200, r#"{"valid":false,"errors":[{"severity":"ERROR","ruleId":"BR-01","message":"Missing ID","location":"/Invoice"}]}"#.into()),
                        2 => (503, r#"{"valid":true}"#.into()),
                        3 => (200, r#"{"valid":null}"#.into()),
                        4 => (200, "not a report".into()),
                        5 => (200, r#"{"valid":true,"error":{"code":"SAPI-VAL-001"}}"#.into()),
                        6 => (200, serde_json::json!({"valid":true, "requestId":"x".repeat(1024 * 1024)}).to_string()),
                        _ => {
                            let warning = serde_json::json!({"severity":"WARNING","ruleId":"SK-02","message":"Review address"});
                            let mut warnings = vec![warning; 103];
                            if attempt == 1 {
                                warnings.push(serde_json::json!({"severity":"ERROR","ruleId":"SK-04","message":"Missing VAT ID"}));
                            }
                            (200, serde_json::json!({"valid":true,"requestId":"stub","warnings":warnings}).to_string())
                        }
                    }
                }
                "/sapi/document/send" => (202, serde_json::json!({"documentId": ID, "status": "ACCEPTED"}).to_string()),
                _ => access_point(request, earlier),
            }
        })).await;
        service::put_channel(&db, outgoing_sapi_channel(endpoint)).await.unwrap();
        let send = api::SendDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id: invoice,
            ..Default::default()
        };
        let today = date(2027, 1, 10);
        let request = api::CheckDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id: invoice,
            ..Default::default()
        };
        let mut mapping = crate::modules::xml::service::get_mapping(&db, PROFILE, MAPPING).await.unwrap();
        mapping.nodes.retain(|node| node.path != "cbc:DueDate");
        let mut invalid = mapping.clone();
        invalid.nodes.iter_mut().find(|node| node.path.ends_with("PartyTaxScheme/cac:TaxScheme/cbc:ID")).unwrap().value = "TAX".into();
        crate::modules::xml::service::put_mapping(&db, invalid).await.unwrap();
        let blocked = service::send_document(&db, &send, None, today).await.unwrap();
        assert!(blocked.delivery.is_none());
        assert!(blocked.check.unwrap().issues.iter().any(|issue| issue.severity() == api::Severity::Error
            && issue.message == crate::i18n::text("server-invoice-seller-sk-vat")));
        crate::modules::xml::service::put_mapping(&db, mapping).await.unwrap();
        let preview = service::check_document(&db, &request, today).await.unwrap();
        assert!(preview.can_send, "{:?}", preview.issues);
        assert!(preview.issues.iter().any(|issue| issue.path == "cbc:DueDate" && issue.severity() == api::Severity::Warning));
        assert!(preview.requires_provider_validation);
        assert_eq!(preview.provider_findings_omitted, 0);
        assert!(seen.lock().unwrap().is_empty());
        for (path, omitted) in [("SAPI BR-01 /Invoice", 0), ("SAPI SK-04", 4)] {
            let result = service::send_document(&db, &send, None, today).await.unwrap();
            assert!(result.delivery.is_none());
            let check = result.check.unwrap();
            assert!(!check.can_send);
            assert!(check.requires_provider_validation);
            assert_eq!(check.provider_findings_omitted, omitted);
            assert!(check.issues.iter().any(|issue| issue.path == path && issue.severity() == api::Severity::Error));
        }
        for expected in [
            "server-invoice-provider-unavailable",
            "server-invoice-provider-invalid-report",
            "server-invoice-provider-invalid-report",
            "server-invoice-provider-invalid-report",
            "server-invoice-provider-unavailable",
        ] {
            let error = service::send_document(&db, &send, None, today).await.unwrap_err();
            assert_eq!(error.code(), tonic::Code::FailedPrecondition);
            assert_eq!(error.metadata().get("kompress-message-key").unwrap(), expected);
        }
        assert!(service::list_deliveries(&db, PROFILE, CHANNEL, invoice).await.unwrap().is_empty());
        assert!(seen.lock().unwrap().iter().all(|request| request.path != "/sapi/document/send"));
        let sent = service::send_document(&db, &send, None, today).await.unwrap();
        assert_eq!(sent.delivery.unwrap().provider_document_id, ID);
        let check = sent.check.unwrap();
        assert!(check.can_send);
        assert!(check.requires_provider_validation);
        assert_eq!(check.provider_findings_omitted, 3);
        assert!(check.issues.iter().any(|issue| issue.path == "cbc:DueDate" && issue.severity() == api::Severity::Warning));
        let history = service::check_document(&db, &request, date(2028, 1, 10)).await.unwrap();
        assert!(history.already_sent);
        assert_eq!(history.xml, preview.xml);
        assert!(!history.issues.iter().any(|issue| issue.path == "cbc:IssueDate" || issue.path.ends_with("ActualDeliveryDate")));
        assert_eq!(check.issues.iter().filter(|issue| {
            issue.path == "SAPI SK-02" && issue.severity() == api::Severity::Warning
        }).count(), 100);
        let log = seen.lock().unwrap();
        let submitted: serde_json::Value = serde_json::from_str(&log.last().unwrap().body).unwrap();
        assert_eq!(log.last().unwrap().path, "/sapi/document/send");
        assert_eq!(log[log.len() - 2].path, "/sapi/document/validate");
        assert_eq!(submitted["payload"], log[log.len() - 2].body);
    }

    #[sqlx::test(migrations = false)]
    async fn changed_channel_during_validation_requires_a_fresh_send(pool: sqlx::PgPool) {
        let (db, _) = setup(&pool, &["xml", "einvoicing"]).await;
        build_preset(&db).await;
        let invoice = fill_invoice(&db, PROFILE, "2020123456").await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut channel = outgoing_sapi_channel(format!("http://{}/sapi", listener.local_addr().unwrap()));
        service::put_channel(&db, channel.clone()).await.unwrap();
        let provider = async {
            let (mut auth, _) = listener.accept().await.unwrap();
            assert_eq!(read_request(&mut auth).await.unwrap().path, "/sapi/auth/token");
            let token = r#"{"access_token":"secret","expires_in":900}"#;
            auth.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{token}", token.len()).as_bytes()).await.unwrap();
            let (mut validate, _) = listener.accept().await.unwrap();
            assert_eq!(read_request(&mut validate).await.unwrap().path, "/sapi/document/validate");
            channel.credentials.insert("client_secret".into(), "rotated".into());
            service::put_channel(&db, channel).await.unwrap();
            validate.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 14\r\nConnection: close\r\n\r\n{\"valid\":true}").await.unwrap();
        };
        let request = api::SendDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id: invoice,
            ..Default::default()
        };
        let send = service::send_document(&db, &request, None, date(2027, 1, 10));
        let (result, _) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(send, provider)
        }).await.unwrap();
        assert_eq!(result.unwrap_err().code(), tonic::Code::Aborted);
        assert!(service::list_deliveries(&db, PROFILE, CHANNEL, invoice).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn sapi_unverified_submission_is_unconfirmed() {
        use crate::modules::einvoicing::postman::routing::Metadata;
        let (url, _) = sapi_stub(Box::new(|request, earlier| {
            if request.path == "/sapi/document/send" {
                sapi_error(422, "PROCESSING", "SAPI-PROC-005", false)
            } else {
                access_point(request, earlier)
            }
        })).await;
        let credentials = std::collections::BTreeMap::from([
            ("client_id".to_owned(), "erp".to_owned()),
            ("client_secret".to_owned(), "secret".to_owned()),
        ]);
        let metadata = Metadata::of(&super::parse(EXPECTED).unwrap(), jiff::Timestamp::now()).unwrap();
        let result = digital_postman::Provider::sapi(&url, &credentials, &Default::default())
            .send(&metadata, &metadata.submission(EXPECTED), uuid::Uuid::new_v4(),
                tokio::time::Instant::now() + std::time::Duration::from_secs(30)).await;
        assert_eq!(result.status, digital_postman::DeliveryStatus::Unconfirmed);
        assert_eq!(result.http_status, 422);
    }

    #[sqlx::test(migrations = false)]
    async fn issued_delivery_reservation_guards_the_invoice_and_reuses_the_retry_key(pool: sqlx::PgPool) {
        use common::proto::kompress::document_data::DocumentRevisionRequest;
        let (db, writer) = setup(&pool, &["xml", "einvoicing"]).await;
        build_preset(&db).await;
        let mut a = db.acquire().await.unwrap();
        let mut b = db.acquire().await.unwrap();
        let schema_id = service::require_enabled(&mut a, PROFILE).await.unwrap();
        let mut channel = storage::load_channel(&mut a, schema_id, CHANNEL).await.unwrap();
        channel.participant_id = "9925:BE0123456789".into();
        let revision = DocumentRevisionRequest {
            profile_name: PROFILE.into(), document_id: 5, expected_version_number: 1,
        };
        let layout = DocumentRevisionRequest {
            expected_version_number: 2, ..revision.clone()
        };
        let hash = crate::digest::sha256_hex(EXPECTED.as_bytes());
        async fn dispatched(
            connection: &mut sqlx::PgConnection, schema_id: i64, table_id: i64, revision: &DocumentRevisionRequest,
        ) -> bool {
            sending::of(connection, sending::Edition {
                schema_id, table_id, record_id: 42, revision,
                xml_sha256: &crate::digest::sha256_hex(EXPECTED.as_bytes()), latest: true,
            }).await.unwrap().blocked
        }
        let sources = [channel.table_id];
        let attempt = || storage::BeginDelivery {
            evidence: Default::default(),
            channel: &channel, schema_id, table_id: channel.table_id, record_id: 42,
            source_table_ids: &sources, request_sha256: "exact SAPI body",
            revision: Some(&revision), xml: EXPECTED, document_sha256: &hash, archive_requested: false,
        };
        let (first, second) = tokio::join!(
            storage::begin_delivery(&mut a, attempt()),
            storage::begin_delivery(&mut b, attempt()),
        );
        let storage::Reservation { id, key, retry } = first.unwrap().xor(second.unwrap()).expect("one reservation");
        assert!(!retry);
        assert!(dispatched(&mut a, schema_id, channel.table_id, &revision).await);
        let finish = |id, status| storage::FinishDelivery {
            id, status, http_status: 0, response: "", provider_document_id: "",
        };
        storage::finish_delivery(&mut a, finish(id, storage::DeliveryStatus::Failed)).await.unwrap();
        assert!(!dispatched(&mut a, schema_id, channel.table_id, &revision).await);
        assert!(dispatched(&mut a, schema_id, channel.table_id, &layout).await);
        assert!(storage::begin_delivery(&mut a, storage::BeginDelivery {
            request_sha256: "changed envelope", ..attempt()
        }).await.unwrap().is_none());
        let mut case_variant = channel.clone();
        case_variant.participant_id.make_ascii_lowercase();
        let retry = storage::begin_delivery(&mut a, storage::BeginDelivery {
            channel: &case_variant, ..attempt()
        }).await.unwrap().unwrap();
        assert!(retry.retry);
        assert_ne!(id, retry.id);
        assert_eq!(key, retry.key);
        storage::finish_delivery(&mut a, finish(retry.id, storage::DeliveryStatus::Unconfirmed)).await.unwrap();
        assert!(dispatched(&mut a, schema_id, channel.table_id, &revision).await);
        assert!(storage::begin_delivery(&mut a, storage::BeginDelivery {
            revision: Some(&layout), ..attempt()
        }).await.unwrap().is_none());
        let listed = storage::deliveries(&mut a, &channel, Some(42)).await.unwrap();
        assert_eq!(listed.len(), 2);
        assert!(listed.iter().all(|delivery| delivery.document_revision.as_ref() == Some(&revision)));
        assert!(listed[1].retried && !listed[1].can_reconcile);
        assert!(listed[0].can_reconcile);
        drop(b);
        let decision = not_accepted(PROFILE, &listed[0]);
        assert!(service::reconcile_delivery(&db, &not_accepted(PROFILE, &listed[1]), writer.actor).await.is_err());
        let settled = service::reconcile_delivery(&db, &decision, writer.actor).await.unwrap();
        assert_eq!(settled.status(), api::DeliveryStatus::Rejected);
        assert_eq!(settled.reconciliation.unwrap().decided_by, writer.actor.to_string());
        assert!(!dispatched(&mut a, schema_id, channel.table_id, &layout).await);
        let next = storage::begin_delivery(&mut a, storage::BeginDelivery {
            revision: Some(&layout), ..attempt()
        }).await.unwrap().unwrap();
        assert_ne!(next.key, key);
        storage::finish_delivery(&mut a, finish(next.id, storage::DeliveryStatus::Failed)).await.unwrap();
        sqlx::query("UPDATE einvoicing_deliveries SET retry_until = CURRENT_TIMESTAMP WHERE id = $1")
            .bind(next.id).execute(&mut *a).await.unwrap();
        assert!(dispatched(&mut a, schema_id, channel.table_id, &layout).await);
        assert!(storage::begin_delivery(&mut a, storage::BeginDelivery {
            revision: Some(&layout), ..attempt()
        }).await.unwrap().is_none());
    }

    #[sqlx::test(migrations = false)]
    async fn interrupted_send_requires_staleness_and_verified_provider_evidence(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &["xml", "einvoicing"]).await;
        build_preset(&db).await;
        let mut connection = db.acquire().await.unwrap();
        let schema_id = service::require_enabled(&mut connection, PROFILE).await.unwrap();
        let channel = storage::load_channel(&mut connection, schema_id, CHANNEL).await.unwrap();
        let hash = crate::digest::sha256_hex(EXPECTED.as_bytes());
        let reservation = storage::begin_delivery(&mut connection, storage::BeginDelivery {
            evidence: Default::default(),
            channel: &channel, schema_id, table_id: channel.table_id, record_id: 7,
            revision: None, xml: EXPECTED, document_sha256: &hash, archive_requested: true,
            source_table_ids: &[channel.table_id], request_sha256: "test",
        }).await.unwrap().unwrap();
        drop(connection);
        let pending = service::list_deliveries(&db, PROFILE, CHANNEL, 7).await.unwrap().remove(0);
        assert!(!pending.can_reconcile);
        let mut decision = not_accepted(PROFILE, &pending);
        assert!(service::reconcile_delivery(&db, &decision, writer.actor).await.is_err());
        sqlx::query("UPDATE einvoicing_deliveries SET created_at = CURRENT_TIMESTAMP - INTERVAL '16 minutes' WHERE id = $1")
            .bind(reservation.id).execute(&pool).await.unwrap();
        decision.resolution = api::DeliveryResolution::Accepted.into();
        decision.evidence = "Provider portal, case 45".into();
        assert!(service::reconcile_delivery(&db, &decision, writer.actor).await.is_err());
        decision.provider_document_id = "provider-45".into();
        for invalid in [
            api::ReconcileDeliveryRequest { evidence: " ".into(), ..decision.clone() },
            api::ReconcileDeliveryRequest { document_sha256: "stale".into(), ..decision.clone() },
            api::ReconcileDeliveryRequest { expected_status: api::DeliveryStatus::Failed.into(), ..decision.clone() },
            api::ReconcileDeliveryRequest { resolution: i32::MAX, ..decision.clone() },
        ] {
            assert!(service::reconcile_delivery(&db, &invalid, writer.actor).await.is_err());
        }
        let (first, second) = tokio::join!(
            service::reconcile_delivery(&db, &decision, writer.actor),
            service::reconcile_delivery(&db, &decision, writer.actor),
        );
        let accepted = first.ok().xor(second.ok()).expect("one decision");
        assert_eq!(accepted.status(), api::DeliveryStatus::Accepted);
        assert_eq!(accepted.provider_document_id, "provider-45");
        assert!(accepted.archive_requested && accepted.archive_id.is_none());
        let audit = accepted.reconciliation.unwrap();
        assert_eq!(audit.previous_status(), api::DeliveryStatus::Pending);
        assert_eq!(audit.evidence, decision.evidence);
        assert_eq!(audit.decided_by, writer.actor.to_string());
        assert!(!audit.decided_at.is_empty());
        assert!(service::delete_channel(&db, PROFILE, CHANNEL).await.is_err());
    }

    fn approval(document: &api::ReceivedDocument) -> api::DecideReceivedDocumentRequest {
        api::DecideReceivedDocumentRequest {
            profile_name: PROFILE.into(),
            channel: document.channel.clone(),
            id: document.id,
            xml_sha256: document.xml_sha256.clone(),
            snapshot_sha256: document.snapshot_sha256.clone(),
            review_revision: document.review_revision,
            decision: api::ReceivedDecision::Approve.into(),
            reason: String::new(),
            acknowledge_vat_rounding: false,
            acknowledge_calculation_warning: false,
            acknowledge_payment_change: false,
            replaces_payment_correction_id: None,
        }
    }

    fn withdrawal(document: &api::ReceivedDocument) -> api::WithdrawReceivedDecisionRequest {
        api::WithdrawReceivedDecisionRequest {
            profile_name: PROFILE.into(), channel: document.channel.clone(), id: document.id,
            xml_sha256: document.xml_sha256.clone(), snapshot_sha256: document.snapshot_sha256.clone(),
            review_revision: document.review_revision, reason: "  Selected the wrong invoice  ".into(),
        }
    }

    fn closure(document: &api::ReceivedDocument) -> api::CloseReceivedWithoutPostingRequest {
        api::CloseReceivedWithoutPostingRequest {
            profile_name: PROFILE.into(), channel: document.channel.clone(), id: document.id,
            xml_sha256: document.xml_sha256.clone(), snapshot_sha256: document.snapshot_sha256.clone(),
            review_revision: document.review_revision, reason: "Free sample".into(), confirm_no_impact: true,
        }
    }

    fn history(id: i64) -> api::ListReceivedHistoryRequest {
        api::ListReceivedHistoryRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), id, ..Default::default()
        }
    }

    #[sqlx::test(migrations = false)]
    async fn blocked_recheck_uses_the_original_xml_and_routing_without_auto_approval(pool: sqlx::PgPool) {
        use api::ReceivedHistoryKind as Kind;
        use crate::digest::sha256_hex;

        let (db, writer) = setup(&pool, &["xml", "einvoicing"]).await;
        build_preset(&db).await;
        let mut tx = db.begin().await.unwrap();
        let schema_id = service::require_enabled(&mut tx, PROFILE).await.unwrap();
        let channel = storage::load_channel(&mut tx, schema_id, CHANNEL).await.unwrap();
        let digest = sha256_hex(EXPECTED.as_bytes());
        let mut receipts = Vec::new();
        for provider in ["valid-routing", "wrong-participant"] {
            let mut metadata = listed(provider);
            if provider == "wrong-participant" {
                metadata["receiverParticipantId"] = "0245:1111111111".into();
            }
            storage::keep_received(&mut tx, storage::NewReceived {
                schema_id, channel_id: channel.id, actor: writer.actor, receiver: "0245:2020654321",
                provider_document_id: provider, metadata: &metadata, xml: EXPECTED, archive: false,
            }).await.unwrap();
            let storage::Progress::Kept(id) = storage::received_progress(&mut tx, channel.id, provider).await.unwrap()
                else { panic!("receipt must have been kept") };
            storage::settle_received(&mut tx, storage::Settled {
                schema_id, channel_id: channel.id, id, xml_sha256: &digest,
                review: super::super::incoming_snapshot::Sealed::new(&digest, None, "Blocked on receipt", None).unwrap(),
                archive_id: None,
            }).await.unwrap();
            receipts.push(id);
        }
        tx.commit().await.unwrap();

        for id in receipts {
            let target = api::GetReceivedDocumentRequest { profile_name: PROFILE.into(), channel: CHANNEL.into(), id };
            let original = service::get_received(&db, &target).await.unwrap();
            assert!(original.invoice.is_none());
            let old = original.document.unwrap();
            assert_eq!(old.status(), api::ReceivedStatus::Blocked);
            let request = api::RecheckReceivedDocumentRequest {
                profile_name: PROFILE.into(), channel: CHANNEL.into(), id,
                xml_sha256: digest.clone(), snapshot_sha256: old.snapshot_sha256.clone(),
                review_revision: old.review_revision,
            };
            let (a, b) = tokio::join!(
                incoming::recheck(&db, writer.actor, &request),
                incoming::recheck(&db, writer.actor, &request),
            );
            let result = a.ok().xor(b.ok()).expect("one recheck per selected revision");
            assert_eq!(result.review_revision, 2);
            assert_ne!(result.snapshot_sha256, old.snapshot_sha256);
            assert!(result.decided_by.is_empty() && result.journal_id.is_none());
            let detail = service::get_received(&db, &target).await.unwrap();
            assert_eq!(detail.xml, EXPECTED);
            assert_eq!(detail.document.unwrap(), result);
            let events = service::list_received_history(&db, &history(id)).await.unwrap().events;
            assert_eq!(events.iter().map(|event| event.kind()).collect::<Vec<_>>(), [Kind::Rechecked, Kind::Received]);
            assert_eq!(events[0].status(), result.status());
            assert_eq!(events[0].validation(), result.validation());
            assert_eq!(result.rechecked_by, writer.actor.to_string());
            assert_eq!(result.rechecked_at, events[0].occurred_at);
            assert_eq!(events[1].snapshot_sha256, old.snapshot_sha256);
            assert_eq!(events[1].review_error, old.review_error);
            assert_eq!(events[1].actor, writer.actor.to_string());
            assert_eq!(events[1].occurred_at, old.received_at);
            let prior: Vec<u8> = sqlx::query_scalar(
                "SELECT prior_snapshot FROM e_inbox_review_history WHERE inbox_id = $1 AND revision = $2",
            ).bind(id).bind(result.review_revision).fetch_one(&pool).await.unwrap();
            assert_eq!(sha256_hex(&prior), old.snapshot_sha256);
            if old.provider_document_id == "valid-routing" {
                assert_eq!(result.status(), api::ReceivedStatus::Pending);
                assert!(detail.invoice.is_some());
                let retry = api::RecheckReceivedDocumentRequest {
                    snapshot_sha256: result.snapshot_sha256.clone(), review_revision: result.review_revision, ..request
                };
                let error = incoming::recheck(&db, writer.actor, &retry).await.unwrap_err();
                assert_eq!(error.code(), tonic::Code::FailedPrecondition);
                assert_eq!(service::get_received(&db, &target).await.unwrap().document.unwrap(), result);
                assert_eq!(service::list_received_history(&db, &history(id)).await.unwrap().events, events);
            } else {
                assert_eq!(result.status(), api::ReceivedStatus::Blocked);
                assert!(detail.invoice.is_none());
                assert!(result.review_error.contains("receiverParticipantId"));
                let mut retry = api::RecheckReceivedDocumentRequest {
                    snapshot_sha256: result.snapshot_sha256, review_revision: result.review_revision, ..request
                };
                let repeated = incoming::recheck(&db, writer.actor, &retry).await.unwrap();
                assert_eq!(repeated.status(), api::ReceivedStatus::Blocked);
                assert_eq!(repeated.snapshot_sha256, retry.snapshot_sha256);
                assert_eq!(repeated.review_revision, 3);
                assert!(incoming::recheck(&db, writer.actor, &retry).await.is_err());
                let page = service::list_received(&db, &api::ListReceivedDocumentsRequest {
                    profile_name: PROFILE.into(), channel: CHANNEL.into(), ..Default::default()
                }).await.unwrap();
                assert_eq!(page.documents.iter().filter(|row| row.id == id).count(), 1);
                let saved: (i64, i64) = sqlx::query_as(
                    "SELECT count(*), count(prior_snapshot) FROM e_inbox_review_history WHERE inbox_id = $1",
                ).bind(id).fetch_one(&pool).await.unwrap();
                assert_eq!(saved, (3, 1));
                sqlx::query("UPDATE e_inbox SET invoice_snapshot = set_byte(invoice_snapshot, 0, 0)
                             WHERE id = $1 AND schema_id = $2")
                    .bind(id).bind(schema_id).execute(&pool).await.unwrap();
                retry.review_revision = repeated.review_revision;
                let error = incoming::recheck(&db, writer.actor, &retry).await.unwrap_err();
                assert_eq!(error.code(), tonic::Code::DataLoss);

                let unsupported = b"unknown format";
                retry.snapshot_sha256 = sha256_hex(unsupported);
                sqlx::query(
                    "UPDATE e_inbox SET invoice_snapshot = $3, invoice_sha256 = $4
                     WHERE schema_id = $1 AND id = $2",
                )
                .bind(schema_id).bind(id).bind(unsupported.as_slice()).bind(&retry.snapshot_sha256)
                .execute(&pool).await.unwrap();
                let detail = service::get_received(&db, &target).await.unwrap();
                assert_eq!(detail.xml, EXPECTED);
                assert!(detail.invoice.is_none());
                let document = detail.document.unwrap();
                assert_eq!(document.validation(), api::ReceivedValidation::UnsupportedFormat);
                assert!(document.snapshot_sha256.is_empty());
                let error = incoming::recheck(&db, writer.actor, &retry).await.unwrap_err();
                assert_eq!(error.code(), tonic::Code::FailedPrecondition);
            }
        }
    }

    #[sqlx::test(migrations = false)]
    async fn malformed_sapi_envelopes_are_neither_stored_nor_acknowledged(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &["xml", "einvoicing"]).await;
        build_preset(&db).await;
        let (endpoint, seen) = sapi_stub(Box::new(|request, before| {
            let body = match request.path.as_str() {
                "/sapi/document/receive/in-1" => serde_json::json!({
                    "metadata": listed("in-1"), "payload": EXPECTED, "payloadFormat": "XML", "checksum": "bad",
                }),
                "/sapi/document/receive/in-2" => serde_json::json!({
                    "metadata": listed("in-2"), "payload": EXPECTED, "payloadFormat": "PDF",
                }),
                "/sapi/document/receive/in-3" => serde_json::json!({
                    "metadata": listed("in-3"), "payload": "<Invoice>\0</Invoice>", "payloadFormat": "XML",
                }),
                _ => return access_point(request, before),
            };
            (200, body.to_string())
        })).await;
        service::put_channel(&db, api::Channel {
            profile_name: PROFILE.into(),
            name: CHANNEL.into(),
            format: FORMAT.into(),
            mapping: MAPPING.into(),
            endpoint,
            protocol: api::Protocol::SapiSk.into(),
            credentials: HashMap::from([
                ("client_id".to_string(), "erp".to_string()),
                ("client_secret".to_string(), "secret".to_string()),
            ]),
            participant_id: "0245:2020654321".into(),
            ..Default::default()
        }).await.unwrap();
        let received = service::receive_documents(&db, writer.actor, false, &api::ReceiveDocumentsRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), archive: false,
        }).await.unwrap();
        assert!(received.documents.is_empty());
        assert_eq!(received.failures.iter().map(|failure| failure.provider_document_id.as_str())
            .collect::<Vec<_>>(), ["in-1", "in-2", "gone", "in-3"]);
        assert!(seen.lock().unwrap().iter().all(|request| !request.path.ends_with("/acknowledge")));
        let page = service::list_received(&db, &api::ListReceivedDocumentsRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), ..Default::default()
        }).await.unwrap();
        assert!(page.documents.is_empty());
    }

    /// The bundled preset speaks SAPI-SK: pick an access point, fill in its
    /// credentials and the profile's participant id, and the channel sends
    /// and receives.
    #[sqlx::test(migrations = false)]
    async fn a_sapi_sk_channel_sends_and_receives(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        let invoice = fill_invoice(&db, PROFILE, "2020123456").await;
        let (base, seen) = sapi_stub(Box::new(access_point)).await;
        let configure = |secret: &str, participant: &str| api::Channel {
            profile_name: PROFILE.into(),
            name: CHANNEL.into(),
            format: FORMAT.into(),
            mapping: MAPPING.into(),
            endpoint: base.clone(),
            protocol: api::Protocol::SapiSk as i32,
            credentials: HashMap::from([
                ("client_id".to_string(), "erp".to_string()),
                ("client_secret".to_string(), secret.to_string()),
            ]),
            participant_id: participant.into(),
            ..Default::default()
        };

        // The preset has no saved credentials.
        let channels = service::list_channels(&db, PROFILE).await.unwrap();
        assert_eq!(channels[0].protocol, api::Protocol::SapiSk as i32);
        assert!(channels[0].credentials.is_empty());
        let error = service::test_channel(&db, PROFILE, CHANNEL)
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);

        // A wrong secret is what the access point says it is.
        service::put_channel(&db, configure("wrong", "0245:2020123456"))
            .await
            .unwrap();
        let error = service::test_channel(&db, PROFILE, CHANNEL)
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert!(
            error.message().contains("SAPI-AUTH-001"),
            "{}",
            error.message()
        );
        for bad in [
            api::Channel {
                participant_id: "SK2020123456".into(),
                ..configure("secret", "")
            },
            api::Channel {
                credentials: HashMap::from([("api_key".to_string(), "x".to_string())]),
                ..configure("secret", "")
            },
            api::Channel {
                protocol: api::Protocol::Unspecified as i32,
                ..configure("secret", "")
            },
            api::Channel {
                // Direct HTTP cannot use the SAPI credentials from configure.
                protocol: api::Protocol::HttpPost as i32,
                ..configure("secret", "")
            },
        ] {
            let error = service::put_channel(&db, bad).await.unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
        }

        // The right one signs in; the refused token is renewed once.
        let saved = service::put_channel(&db, configure("secret", "0245:2020123456"))
            .await
            .unwrap();
        assert_eq!(saved.credentials["client_secret"], "");
        let tested = service::test_channel(&db, PROFILE, CHANNEL).await.unwrap();
        assert_eq!(tested.token_seconds, 900);
        assert!(tested.inbox_readable);

        // Sending wraps the UBL with the routing read out of it.
        let send = api::SendDocumentRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
            record_id: invoice,
            document_revision: None,
            resend: false,
            correction_review_sha256: String::new(),
            archive: false,
        };
        let delivery = service::send_document(&db, &send, None, date(2027, 1, 10))
            .await
            .unwrap()
            .delivery
            .unwrap();
        assert_eq!(delivery.status, api::DeliveryStatus::Accepted as i32);
        assert_eq!(delivery.http_status, 202);
        assert_eq!(delivery.provider_document_id, "doc_1");
        let validated = seen.lock().unwrap().iter()
            .find(|seen| seen.path == "/sapi/document/validate").cloned().unwrap();
        assert_eq!(validated.headers["authorization"], "Bearer token-3");
        assert_eq!(validated.headers["x-peppol-participant-id"], "0245:2020123456");
        assert_eq!(validated.headers["content-type"], "application/xml");
        assert!(!validated.headers.contains_key("idempotency-key"));
        assert_eq!(validated.body, EXPECTED);
        let sent = seen
            .lock()
            .unwrap()
            .iter()
            .find(|seen| seen.path == "/sapi/document/send")
            .cloned()
            .unwrap();
        assert_eq!(sent.headers["authorization"], "Bearer token-3");
        assert_eq!(sent.headers["x-peppol-participant-id"], "0245:2020123456");
        assert!(uuid::Uuid::parse_str(&sent.headers["idempotency-key"]).is_ok());
        let body: serde_json::Value = serde_json::from_str(&sent.body).unwrap();
        assert_eq!(body["payload"], validated.body);
        assert_eq!(body["payloadFormat"], "XML");
        assert_eq!(
            body["checksum"],
            crate::digest::sha256_hex(EXPECTED.as_bytes())
        );
        let metadata = &body["metadata"];
        assert_eq!(metadata["documentId"], "FA-2027-0001");
        assert_eq!(
            metadata["documentTypeId"],
            "urn:oasis:names:specification:ubl:schema:xsd:Invoice-2::Invoice##urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:billing:3.0::2.1"
        );
        assert_eq!(
            metadata["processId"],
            "urn:fdc:peppol.eu:2017:poacc:billing:01:1.0"
        );
        assert_eq!(metadata["senderParticipantId"], "0245:2020123456");
        assert_eq!(metadata["receiverParticipantId"], "0245:2020654321");
        assert!(
            metadata["creationDateTime"]
                .as_str()
                .unwrap()
                .parse::<jiff::Timestamp>()
                .is_ok()
        );

        // Refusals: invalid is rejected, busy is worth another try.
        let resend = api::SendDocumentRequest {
            resend: true,
            ..send.clone()
        };
        for (status, code) in [
            (api::DeliveryStatus::Rejected, "SAPI-VAL-001"),
            (api::DeliveryStatus::Failed, "SAPI-TMP-001"),
        ] {
            let delivery = service::send_document(&db, &resend, None, date(2027, 1, 10))
                .await
                .unwrap()
                .delivery
                .unwrap();
            assert_eq!(delivery.status, status as i32, "{code}");
            assert!(delivery.response.contains(code), "{}", delivery.response);
            assert!(delivery.provider_document_id.is_empty());
            if status == api::DeliveryStatus::Failed {
                service::reconcile_delivery(&db, &not_accepted(PROFILE, &delivery), writer.actor).await.unwrap();
            }
        }

        // A success that does not say the document was taken may still have
        // taken it: unconfirmed, keeping whatever id came with it.
        for provider_document_id in ["", "doc_q", ""] {
            let delivery = service::send_document(&db, &resend, None, date(2027, 1, 10))
                .await
                .unwrap()
                .delivery
                .unwrap();
            assert_eq!(delivery.status, api::DeliveryStatus::Unconfirmed as i32);
            assert_eq!(delivery.http_status, 202);
            assert_eq!(delivery.provider_document_id, provider_document_id);
            let before = seen.lock().unwrap().len();
            let blocked = service::send_document(&db, &resend, None, date(2027, 1, 10)).await.unwrap();
            assert!(blocked.delivery.is_none());
            let blocked = blocked.check.unwrap();
            assert!(blocked.already_sent && !blocked.can_send);
            assert_eq!(seen.lock().unwrap().len(), before);
            service::reconcile_delivery(&db, &not_accepted(PROFILE, &delivery), writer.actor).await.unwrap();
        }

        // A document of another company is not sent for this one.
        service::put_channel(&db, configure("", "0245:1111111111"))
            .await
            .unwrap();
        let blocked = service::send_document(&db, &resend, None, date(2027, 1, 10))
            .await
            .unwrap();
        assert!(blocked.delivery.is_none());
        let blocked = blocked.check.unwrap();
        assert!(!blocked.can_send);
        assert!(blocked.issues.iter().any(|issue| issue.path == CHANNEL
            && issue.message.contains("0245:2020123456") && issue.message.contains("0245:1111111111")));
        // From here on the channel receives for the buyer.
        service::put_channel(&db, configure("", "0245:2020654321"))
            .await
            .unwrap();

        // An earlier receive kept in-1, asking for the archive, and stopped
        // before preparing it for review. Another receive is finishing it right now.
        let schema_id = {
            let mut connection = db.acquire().await.unwrap();
            service::require_enabled(&mut connection, PROFILE)
                .await
                .unwrap()
        };
        let channel = {
            let mut connection = db.acquire().await.unwrap();
            storage::load_channel(&mut connection, schema_id, CHANNEL)
                .await
                .unwrap()
        };
        let kept_in_1 = {
            let mut connection = db.acquire().await.unwrap();
            storage::keep_received(
                &mut connection,
                storage::NewReceived {
                    schema_id,
                    channel_id: channel.id,
                    actor: writer.actor,
                    receiver: &channel.participant_id,
                    provider_document_id: "in-1",
                    metadata: &listed("in-1"),
                    xml: EXPECTED,
                    archive: true,
                },
            )
            .await
            .unwrap();
            match storage::received_progress(&mut connection, channel.id, "in-1")
                .await
                .unwrap()
            {
                storage::Progress::Kept(id) => id,
                other => panic!("{other:?}"),
            }
        };
        let mut other_receive = db.begin().await.unwrap();
        assert!(
            storage::claim_received(&mut other_receive, schema_id, channel.id, kept_in_1, false)
                .await
                .unwrap()
                .is_some()
        );

        // Acknowledge durable receipts, including a misdirected invoice.
        // Leave the concurrent claim and failed download for the next poll.
        let receive = api::ReceiveDocumentsRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
            archive: false,
        };
        let received = service::receive_documents(
            &db,
            writer.actor,
            true,
            &receive,
        )
        .await
        .unwrap();
        let ids = |documents: &[api::ReceivedDocument]| {
            documents
                .iter()
                .map(|document| document.provider_document_id.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(ids(&received.documents), ["in-2", "in-3"]);
        assert_eq!(received.failures.len(), 1);
        assert_eq!(received.failures[0].provider_document_id, "gone");
        assert!(received.failures[0].error.contains("SAPI-PROC-002"));
        let credit_note = &received.documents[0];
        assert!(credit_note.settled);
        assert_eq!(credit_note.status(), api::ReceivedStatus::Pending, "{}", credit_note.review_error);
        assert_eq!(credit_note.validation(), api::ReceivedValidation::Unspecified);
        assert!(credit_note.snapshot_sha256.is_empty());
        assert!(credit_note.archive_id.is_none());
        let credit = service::get_received(
            &db,
            &api::GetReceivedDocumentRequest {
                profile_name: PROFILE.into(),
                channel: CHANNEL.into(),
                id: credit_note.id,
            },
        )
        .await
        .unwrap();
        let review = credit.document.unwrap();
        assert_eq!(review.validation(), api::ReceivedValidation::Passed);
        assert!(!review.snapshot_sha256.is_empty());
        let credit = credit.invoice.unwrap();
        assert_eq!(credit.number, "CN-7");
        assert_eq!(credit.kind(), api::ReceivedKind::CreditNote);
        let misdirected = &received.documents[1];
        assert!(misdirected.settled);
        assert_eq!(misdirected.status(), api::ReceivedStatus::Blocked);
        assert_eq!(misdirected.validation(), api::ReceivedValidation::Unspecified);
        assert!(misdirected.snapshot_sha256.is_empty());
        let error = &misdirected.review_error;
        assert!(error.contains("0245:1111111111"), "{error}");
        let review = service::get_received(&db, &api::GetReceivedDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), id: misdirected.id,
        }).await.unwrap().document.unwrap();
        assert_eq!(review.validation(), api::ReceivedValidation::Blocked);
        assert!(!review.snapshot_sha256.is_empty());
        let blocked = incoming::decide(&db, writer.actor, &approval(&review)).await.unwrap_err();
        assert_eq!(blocked.code(), tonic::Code::FailedPrecondition);
        let acknowledged = |seen: &[Seen]| {
            seen.iter()
                .filter(|seen| seen.path.ends_with("/acknowledge"))
                .map(|seen| seen.path.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            acknowledged(&seen.lock().unwrap()),
            [
                "/sapi/document/receive/in-2/acknowledge",
                "/sapi/document/receive/in-3/acknowledge"
            ]
        );

        // Once the other receive gives up, in-1 is still to be archived: a
        // receive by someone who may not archive leaves it unarchived,
        // unsettled and unacknowledged, and says why.
        other_receive.rollback().await.unwrap();
        let refused = service::receive_documents(
            &db,
            writer.actor,
            false,
            &receive,
        )
        .await
        .unwrap();
        assert!(refused.documents.is_empty());
        assert_eq!(refused.failures.len(), 2);
        assert_eq!(refused.failures[0].provider_document_id, "in-1");
        let error = &refused.failures[0].error;
        assert!(error.contains("legal archive"), "{error}");
        assert_eq!(refused.failures[1].provider_document_id, "gone");
        {
            let mut connection = db.acquire().await.unwrap();
            match storage::received_progress(&mut connection, channel.id, "in-1")
                .await
                .unwrap()
            {
                storage::Progress::Kept(id) => assert_eq!(id, kept_in_1),
                other => panic!("{other:?}"),
            }
            assert!(
                !crate::modules::legal_archive::storage::any(&mut connection, schema_id)
                    .await
                    .unwrap()
            );
        }
        assert_eq!(
            acknowledged(&seen.lock().unwrap()),
            [
                "/sapi/document/receive/in-2/acknowledge",
                "/sapi/document/receive/in-3/acknowledge",
                "/sapi/document/receive/in-2/acknowledge",
                "/sapi/document/receive/in-3/acknowledge",
            ]
        );

        // The next receive by someone who may archive finishes in-1 from
        // what was kept, archive included, without fetching it again, though
        // it does not ask for the archive itself.
        let resumed = service::receive_documents(
            &db,
            writer.actor,
            true,
            &receive,
        )
        .await
        .unwrap();
        assert_eq!(ids(&resumed.documents), ["in-1"]);
        assert_eq!(resumed.failures.len(), 1);
        let invoice_in = &resumed.documents[0];
        assert!(invoice_in.settled);
        assert_eq!(invoice_in.document_id, "FA-2027-0001");
        assert_eq!(invoice_in.sender_participant_id, "0245:2020123456");
        assert_eq!(
            invoice_in.xml_sha256,
            crate::digest::sha256_hex(EXPECTED.as_bytes())
        );
        assert_eq!(invoice_in.xml_bytes, EXPECTED.len() as i64);
        assert_eq!(invoice_in.status(), api::ReceivedStatus::Pending, "{}", invoice_in.review_error);
        assert!(invoice_in.journal_id.is_none());
        let writes: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM inbox_invoices WHERE schema_id = $1)
                 OR EXISTS (SELECT 1 FROM xml_imports WHERE schema_id = $1)",
        )
        .bind(schema_id).fetch_one(&pool).await.unwrap();
        assert!(!writes, "Receiving must not run a business mapping");
        assert!(
            !seen
                .lock()
                .unwrap()
                .iter()
                .any(|seen| seen.path == "/sapi/document/receive/in-1")
        );
        let archived = crate::modules::legal_archive::service::get_entry(
            &db,
            PROFILE,
            invoice_in.archive_id.unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(archived.content, EXPECTED.as_bytes());
        let source = archived.source.unwrap();
        assert_eq!(source.table_name, "e_inbox");
        assert_eq!(source.record_id, invoice_in.id);
        assert_eq!(
            acknowledged(&seen.lock().unwrap()),
            [
                "/sapi/document/receive/in-2/acknowledge",
                "/sapi/document/receive/in-3/acknowledge",
                "/sapi/document/receive/in-2/acknowledge",
                "/sapi/document/receive/in-3/acknowledge",
                "/sapi/document/receive/in-1/acknowledge",
                "/sapi/document/receive/in-2/acknowledge",
                "/sapi/document/receive/in-3/acknowledge",
            ]
        );

        // Listed again (an acknowledgement lost on the way), nothing is kept
        // twice. It is only acknowledged again.
        let again = service::receive_documents(
            &db,
            writer.actor,
            true,
            &receive,
        )
        .await
        .unwrap();
        assert!(again.documents.is_empty());
        assert_eq!(again.failures.len(), 1);
        assert_eq!(acknowledged(&seen.lock().unwrap()).len(), 10);

        // The inbox comes a page at a time without the XML; one document
        // comes with it.
        let page = |page_size: i32, before_id: i64| api::ListReceivedDocumentsRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
            page_size,
            before_id,
        };
        let first = service::list_received(&db, &page(2, 0)).await.unwrap();
        assert_eq!(ids(&first.documents), ["in-3", "in-2"]);
        assert_ne!(first.next_before_id, 0);
        let second = service::list_received(&db, &page(2, first.next_before_id))
            .await
            .unwrap();
        assert_eq!(ids(&second.documents), ["in-1"]);
        assert_eq!(second.next_before_id, 0);
        let all = service::list_received(&db, &page(0, 0)).await.unwrap();
        assert_eq!(ids(&all.documents), ["in-3", "in-2", "in-1"]);
        assert_eq!(all.documents, [misdirected.clone(), credit_note.clone(), invoice_in.clone()]);
        assert!(all.documents.iter().all(|document| document.snapshot_sha256.is_empty()));
        assert_eq!(all.next_before_id, 0);
        let opened = service::get_received(
            &db,
            &api::GetReceivedDocumentRequest {
                profile_name: PROFILE.into(),
                channel: CHANNEL.into(),
                id: kept_in_1,
            },
        )
        .await
        .unwrap();
        assert_eq!(opened.xml, EXPECTED);
        assert_eq!(opened.document.unwrap().provider_document_id, "in-1");
        let invoice = opened.invoice.unwrap();
        assert_eq!(invoice.number, "FA-2027-0001");
        assert_eq!(invoice.supplier_id, "0245:2020123456");
        assert_eq!(invoice.kind(), api::ReceivedKind::Invoice);
        assert!(service::delete_channel(&db, PROFILE, CHANNEL).await.is_err());
        assert!(service::put_channel(&db, configure("", "0245:1111111111")).await.is_err());
        let missing = service::get_received(
            &db,
            &api::GetReceivedDocumentRequest {
                profile_name: PROFILE.into(),
                channel: CHANNEL.into(),
                id: kept_in_1 + 100,
            },
        )
        .await
        .unwrap_err();
        assert_eq!(missing.code(), tonic::Code::NotFound);

        // One token served everything after the renewal.
        let seen = seen.lock().unwrap();
        let tokens = seen
            .iter()
            .filter(|seen| seen.path == "/sapi/auth/token")
            .count();
        assert_eq!(tokens, 3);
        assert!(
            seen.iter()
                .filter(|seen| seen.path != "/sapi/auth/token")
                .skip(2)
                .all(|seen| seen.headers["authorization"] == "Bearer token-3")
        );
    }

    #[test]
    fn blueprint_channels_require_an_explicit_protocol() {
        assert!(serde_json::from_str::<crate::modules::einvoicing::blueprint::PortableChannel>(
            r#"{"name": "eFaktúra", "format": "F", "mapping": "M", "endpoint": "", "headers": ["authorization"]}"#,
        ).is_err());
        let channel: crate::modules::einvoicing::blueprint::PortableChannel =
            serde_json::from_str(
                r#"{"name": "eFaktúra", "format": "F", "mapping": "M", "endpoint": "", "headers": ["authorization"], "protocol": "http_post"}"#,
            )
            .unwrap();
        assert_eq!(
            channel.protocol,
            crate::modules::einvoicing::protocol::Protocol::HttpPost
        );
        assert!(channel.participant_id.is_empty());
    }

    fn midpoint_invoice(currency: &str) -> String {
        // 151.50 at 23 percent gives 34.845. The supplier rounded to even.
        EXPECTED.replace("EUR", currency)
            .replace("FA-2027-0001", "FA-2027-0002")
            .replace(">30.00<", ">31.50<")
            .replace(">150.00<", ">151.50<")
            .replace(">34.50<", ">34.84<")
            .replace(">184.50<", ">186.34<")
    }

    async fn receive_supplier_invoices(
        db: &DatabaseContext, actor: uuid::Uuid, currency: &'static str,
    ) -> Vec<api::ReceivedDocument> {
        receive_supplier_pair(db, actor, currency, EXPECTED.replace("EUR", currency), midpoint_invoice(currency)).await
    }

    pub(in crate::modules::einvoicing) async fn setup_accounts(db: &DatabaseContext, currency: &str) {
        use common::proto::kompress::accounting as ledger;
        use crate::catalog::shared::cell::Cell;
        use crate::modules::accounting;

        let mut tx = db.begin().await.unwrap();
        let schema_id = service::require_enabled(&mut tx, PROFILE).await.unwrap();
        // The XML fixture already created this profile. A table default cannot initialize its books.
        crate::capabilities::runtime::configuration::set_accounting_currency(&mut tx, schema_id, "EUR")
            .await.unwrap();
        crate::ledgers::numeric::provision_quantity_ledger_system_table(&mut tx, schema_id, PROFILE)
            .await.unwrap();
        if currency != "EUR" {
            sqlx::query("INSERT INTO rate_sources (schema_id, foreign_currency, source_id, is_default) VALUES ($1, $2, 'ecb', TRUE)")
                .bind(schema_id).bind(currency).execute(&mut *tx).await.unwrap();
            sqlx::query(
                "INSERT INTO exchange_rate_coverage (
                    source_id, accounting_currency, foreign_currency, status,
                    verified_from_date, verified_through_date, completed_at
                 ) VALUES ('ecb', 'EUR', $1, 'complete', DATE '2027-01-01', DATE '2027-12-31', CURRENT_TIMESTAMP)",
            ).bind(currency).execute(&mut *tx).await.unwrap();
        }
        tx.commit().await.unwrap();
        crate::table_definition::post_table_definition(
            db,
            td::PostTableDefinitionRequest {
                profile_name: PROFILE.into(),
                table_name: "accounts".into(),
                columns: vec![td::ColumnDefinition {
                    name: "code".into(),
                    field_type: "account".into(),
                    ..Default::default()
                }],
                row_display_columns: vec!["code".into()],
                ..Default::default()
            },
        ).await.unwrap();
        let (indexer, _rx) = mpsc::channel(64);
        for code in ["321", "518", "343", "548"] {
            // The account catalog resolves an external text code to its stored integer id.
            let mut data = HashMap::from([("code".into(), Cell::Text(code.into()).to_proto())]);
            if code != "548" && currency != "EUR" {
                data.insert("Account currency".into(), Cell::Text(currency.into()).to_proto());
            }
            crate::tables_data::post_table_data(
                db,
                PostTableDataRequest {
                    profile_name: PROFILE.into(),
                    table_name: "accounts".into(),
                    data: common::cell_input::value_writes(data),
                },
                &indexer,
            ).await.unwrap();
        }
        accounting::configure_accounting_period(
            db.pool(),
            ledger::ConfigureAccountingPeriodRequest {
                profile_name: PROFILE.into(),
                period_start: "2027-01-01".into(),
                period_type: ledger::AccountingPeriodType::Year.into(),
                ..Default::default()
            },
        ).await.unwrap();
    }

    pub(in crate::modules::einvoicing) async fn configure_supplier_pair(
        db: &DatabaseContext, first: String, second: String,
    ) {
        let (endpoint, _) = sapi_stub(Box::new(move |request, before| {
            if matches!(request.path.as_str(), "/sapi/document/receive/in-2" | "/sapi/document/receive/gone") {
                let id = request.path.rsplit('/').next().unwrap();
                let body = serde_json::json!({"metadata": listed(id), "payload": second, "payloadFormat": "XML"});
                return (200, body.to_string());
            }
            if matches!(request.path.as_str(), "/sapi/document/receive/in-1" | "/sapi/document/receive/in-3") {
                // The same supplier invoice delivered under a different provider id.
                let id = request.path.rsplit('/').next().unwrap();
                let body = serde_json::json!({"metadata": listed(id), "payload": first, "payloadFormat": "XML"});
                return (200, body.to_string());
            }
            access_point(request, before)
        })).await;
        service::put_channel(db, api::Channel {
            profile_name: PROFILE.into(),
            name: CHANNEL.into(),
            format: FORMAT.into(),
            mapping: MAPPING.into(),
            endpoint,
            protocol: api::Protocol::SapiSk.into(),
            credentials: HashMap::from([
                ("client_id".to_string(), "erp".to_string()),
                ("client_secret".to_string(), "secret".to_string()),
            ]),
            participant_id: "0245:2020654321".into(),
            ..Default::default()
        }).await.unwrap();
    }

    pub(in crate::modules::einvoicing) async fn receive_supplier_pair(
        db: &DatabaseContext, actor: uuid::Uuid, currency: &'static str, first: String, second: String,
    ) -> Vec<api::ReceivedDocument> {
        setup_accounts(db, currency).await;
        build_preset(db).await;
        configure_supplier_pair(db, first, second).await;
        let received = service::receive_documents(db, actor, false, &api::ReceiveDocumentsRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
            archive: false,
        }).await.unwrap();
        assert_eq!(received.documents.len(), 4, "{:?}", received.failures);
        let mut reviews = Vec::new();
        for summary in received.documents {
            assert!(summary.snapshot_sha256.is_empty());
            assert_eq!(summary.validation(), api::ReceivedValidation::Unspecified);
            assert!(summary.vat_differences.is_empty() && summary.discrepancies.is_empty());
            let review = service::get_received(db, &api::GetReceivedDocumentRequest {
                profile_name: PROFILE.into(), channel: CHANNEL.into(), id: summary.id,
            }).await.unwrap().document.unwrap();
            assert_eq!(summary.has_vat_rounding, review.has_vat_rounding);
            assert_eq!(summary.has_calculation_warning, review.has_calculation_warning);
            assert!(!review.snapshot_sha256.is_empty());
            reviews.push(review);
        }
        reviews
    }

    #[sqlx::test(migrations = false)]
    async fn withdrawal_preserves_both_decisions_and_invalidates_old_posting_requests(pool: sqlx::PgPool) {
        use api::ReceivedHistoryKind as Kind;
        use tonic::Code;

        let (db, writer) = setup(&pool, &["xml", "einvoicing", "accounting"]).await;
        let (indexer, _rx) = mpsc::channel(64);
        let warned = midpoint_invoice("EUR").replace(">31.50</cbc:PriceAmount>", ">31.51</cbc:PriceAmount>");
        let prepaid = EXPECTED.replace(
            r#"<cbc:PayableAmount currencyID="EUR">184.50</cbc:PayableAmount>"#,
            r#"<cbc:PrepaidAmount currencyID="EUR">184.50</cbc:PrepaidAmount>
    <cbc:PayableAmount currencyID="EUR">0.00</cbc:PayableAmount>"#,
        );
        let received = receive_supplier_pair(&db, writer.actor, "EUR", warned, prepaid).await;
        let paid = incoming::decide(&db, writer.actor, &approval(&received[1])).await.unwrap();
        assert_eq!(paid.accounting(), api::ReceivedAccounting::Journal);
        assert!(incoming::close_without_posting(&db, writer.actor, &closure(&paid)).await.is_err());
        let original = &received[0];
        let mut decision = approval(original);
        decision.acknowledge_vat_rounding = true;
        decision.acknowledge_calculation_warning = true;
        let approved = incoming::decide(&db, writer.actor, &decision).await.unwrap();
        let mut posting = midpoint_journal(&approved, "EUR");
        incoming::preview_journal(&db, &posting).await.unwrap();
        let withdraw = withdrawal(&approved);
        for invalid in [" ".into(), "x".repeat(1001)] {
            let request = api::WithdrawReceivedDecisionRequest { reason: invalid, ..withdraw.clone() };
            assert_eq!(incoming::withdraw(&db, writer.actor, &request).await.unwrap_err().code(), Code::InvalidArgument);
        }
        let mut stale = withdraw.clone();
        stale.snapshot_sha256.clear();
        assert!(incoming::withdraw(&db, writer.actor, &stale).await.is_err());
        let reopened = incoming::withdraw(&db, writer.actor, &withdraw).await.unwrap();
        assert_eq!(reopened.status(), api::ReceivedStatus::Pending);
        assert_eq!(reopened.review_revision, 3);
        assert!(reopened.decided_by.is_empty() && reopened.decided_at.is_empty());
        assert!(reopened.vat_acknowledged_by.is_empty() && reopened.calculation_acknowledged_by.is_empty());
        assert!(reopened.has_calculation_warning && reopened.has_vat_rounding);
        assert!(incoming::decide(&db, writer.actor, &decision).await.is_err());
        assert!(incoming::decide(&db, writer.actor, &approval(&reopened)).await.is_err());
        let mut rejection = approval(&reopened);
        rejection.decision = api::ReceivedDecision::Reject.into();
        rejection.reason = "Incorrect project".into();
        let rejected = incoming::decide(&db, writer.actor, &rejection).await.unwrap();
        let pending = incoming::withdraw(&db, writer.actor, &withdrawal(&rejected)).await.unwrap();
        assert!(pending.rejection_reason.is_empty() && pending.decided_by.is_empty());
        decision.review_revision = pending.review_revision;
        let current = incoming::decide(&db, writer.actor, &decision).await.unwrap();
        assert_eq!(current.snapshot_sha256, approved.snapshot_sha256);
        assert_eq!(current.review_revision, 6);
        assert!(incoming::withdraw(&db, writer.actor, &withdraw).await.is_err());
        assert_eq!(incoming::preview_journal(&db, &posting).await.unwrap_err().code(), Code::FailedPrecondition);
        posting.acknowledge_vat_rounding = true;
        posting.acknowledge_calculation_warning = true;
        let stale_post = incoming::create_journal(&db, &indexer, writer.actor, &posting).await.unwrap_err();
        assert_eq!(stale_post.code(), Code::FailedPrecondition);

        let mut page = history(original.id);
        page.page_size = 3;
        let recent = service::list_received_history(&db, &page).await.unwrap();
        assert_eq!(recent.next_before_revision, 4);
        assert_eq!(recent.events[2].reason, rejection.reason);
        page.before_revision = recent.next_before_revision;
        let earlier = service::list_received_history(&db, &page).await.unwrap();
        assert_eq!(earlier.next_before_revision, 0);
        assert_eq!(earlier.events[0].reason, withdraw.reason.trim());
        assert_eq!(earlier.events[1].occurred_at, approved.decided_at);
        assert_eq!(earlier.events[2].occurred_at, original.received_at);
        for (index, event) in earlier.events.iter().rev().chain(recent.events.iter().rev()).enumerate() {
            let expected = [Kind::Received, Kind::Approved, Kind::Withdrawn, Kind::Rejected, Kind::Withdrawn, Kind::Approved];
            assert_eq!(event.revision, index as i64 + 1);
            assert_eq!(event.kind(), expected[index]);
            assert_eq!(event.actor, writer.actor.to_string());
            assert_eq!(event.snapshot_sha256, approved.snapshot_sha256);
            assert_eq!(event.vat_acknowledged, event.kind() == Kind::Approved);
            assert_eq!(event.calculation_acknowledged, event.kind() == Kind::Approved);
        }

        // The journal and withdrawal must compete for the same approved revision.
        posting.review_revision = current.review_revision;
        let reopen = withdrawal(&current);
        let (posted, withdrawn) = tokio::join!(
            incoming::create_journal(&db, &indexer, writer.actor, &posting),
            incoming::withdraw(&db, writer.actor, &reopen),
        );
        let result = match (posted, withdrawn) {
            (Ok(posted), Err(error)) => {
                assert_eq!(error.code(), Code::FailedPrecondition);
                assert_eq!(posted.status(), api::ReceivedStatus::Journaled);
                posted
            }
            (Err(error), Ok(withdrawn)) => {
                assert_eq!(error.code(), Code::FailedPrecondition);
                assert_eq!(withdrawn.status(), api::ReceivedStatus::Pending);
                withdrawn
            }
            other => panic!("expected exactly one action to succeed, got {other:?}"),
        };
        assert_eq!(result.review_revision, 7);
        let rows: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journal_books WHERE schema_id = (SELECT id FROM schemas WHERE name = $1)",
        ).bind(PROFILE).fetch_one(&pool).await.unwrap();
        assert_eq!(rows, i64::from(result.journal_id.is_some()));
    }

    #[sqlx::test(migrations = false)]
    async fn closing_requires_zero_impact_and_keeps_the_duplicate_reservation(pool: sqlx::PgPool) {
        use api::ReceivedAccounting::{NeedsReview, NoImpact};
        use tonic::Code;

        let (db, writer) = setup(&pool, &["xml", "einvoicing", "accounting"]).await;
        let zero_totals = EXPECTED.replace(">150.00<", ">0.00<").replace(">34.50<", ">0.00<")
            .replace(">184.50<", ">0.00<");
        let zero = zero_totals.replace(">120.00<", ">0.00<").replace(">12.00<", ">0.00<")
            .replace(">30.00<", ">0.00<");
        let offsets = zero_totals.replace("FA-2027-0001", "FA-2027-0002")
            .replace(">1</cbc:InvoicedQuantity>", ">-4</cbc:InvoicedQuantity>")
            .replace(">30.00</cbc:LineExtensionAmount>", ">-120.00</cbc:LineExtensionAmount>");
        let received = receive_supplier_pair(&db, writer.actor, "EUR", zero, offsets).await;
        let approved = incoming::decide(&db, writer.actor, &approval(&received[0])).await.unwrap();
        assert_eq!(approved.accounting(), NoImpact);
        let offset = incoming::decide(&db, writer.actor, &approval(&received[1])).await.unwrap();
        assert_eq!(offset.accounting(), NeedsReview);
        assert!(incoming::close_without_posting(&db, writer.actor, &closure(&offset)).await.is_err());
        let close = closure(&approved);
        for invalid in [
            api::CloseReceivedWithoutPostingRequest { confirm_no_impact: false, ..close.clone() },
            api::CloseReceivedWithoutPostingRequest { reason: " ".into(), ..close.clone() },
            api::CloseReceivedWithoutPostingRequest { review_revision: 1, ..close.clone() },
            api::CloseReceivedWithoutPostingRequest { xml_sha256: String::new(), ..close.clone() },
        ] {
            assert!(incoming::close_without_posting(&db, writer.actor, &invalid).await.is_err());
        }
        let closed = incoming::close_without_posting(&db, writer.actor, &close).await.unwrap();
        assert_eq!(closed.status(), api::ReceivedStatus::ClosedWithoutPosting);
        assert_eq!(closed.decided_by, approved.decided_by);
        assert_eq!(closed.decided_at, approved.decided_at);
        assert!(closed.journal_id.is_none() && closed.journaled_by.is_empty());
        assert!(incoming::withdraw(&db, writer.actor, &withdrawal(&closed)).await.is_err());
        assert!(incoming::close_without_posting(&db, writer.actor, &close).await.is_err());
        let duplicate = approval(&received[3]);
        assert_eq!(incoming::decide(&db, writer.actor, &duplicate).await.unwrap_err().code(), Code::AlreadyExists);
        let entries = service::list_received_history(&db, &history(approved.id)).await.unwrap().events;
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0].kind(), api::ReceivedHistoryKind::ClosedWithoutPosting);
        assert_eq!(entries[0].reason, close.reason);
        let rows: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM journal_books WHERE schema_id = (SELECT id FROM schemas WHERE name = $1)",
        ).bind(PROFILE).fetch_one(&pool).await.unwrap();
        assert_eq!(rows, 0);
    }

    #[sqlx::test(migrations = false)]
    async fn only_one_approved_receipt_can_create_one_open_journal(pool: sqlx::PgPool) {
        use api::einvoicing_server::Einvoicing;
        use common::proto::kompress::accounting as ledger;
        use crate::modules::accounting;

        let (db, writer) = setup(&pool, &["xml", "einvoicing", "accounting"]).await;
        let (indexer, _rx) = mpsc::channel(64);
        let received = receive_supplier_invoices(&db, writer.actor, "EUR").await;
        let a = approval(&received[0]);
        let b = approval(&received[3]);
        assert_eq!(a.xml_sha256, b.xml_sha256);
        let mut stale = a.clone();
        stale.acknowledge_vat_rounding = true;
        assert_eq!(incoming::decide(&db, writer.actor, &stale).await.unwrap_err().code(), tonic::Code::InvalidArgument);
        stale = a.clone();
        stale.snapshot_sha256.clear();
        let missing = incoming::decide(&db, writer.actor, &stale).await.unwrap_err();
        assert_eq!(missing.code(), tonic::Code::FailedPrecondition);
        stale = a.clone();
        stale.xml_sha256.clear();
        assert!(incoming::decide(&db, writer.actor, &stale).await.is_err());
        stale = a.clone();
        stale.profile_name = "global".into();
        assert!(incoming::decide(&db, writer.actor, &stale).await.is_err());
        let mut request = api::CreateReceivedJournalRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
            id: a.id,
            xml_sha256: a.xml_sha256.clone(),
            snapshot_sha256: a.snapshot_sha256.clone(),
            review_revision: a.review_revision,
            journal_name: "SUPPLIER".into(),
            accounting_date: "2027-01-10".into(),
            supplier_account: "321".into(),
            allocations: [("518", "150.00"), ("343", "34.50")].into_iter().map(|(account, amount)| {
                api::ReceivedAllocation {
                    account: account.into(),
                    amount: Some(common::proto::kompress::common::Money { currency: "EUR".into(), amount: amount.into() }),
                    description: String::new(),
                }
            }).collect(),
            ..Default::default()
        };
        let grpc = crate::modules::einvoicing::grpc::EinvoicingService {
            db_pool: db.clone(),
            indexer_tx: indexer.clone(),
        };
        let error = grpc.decide_received_document(tonic::Request::new(a.clone())).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unauthenticated);
        let error = grpc.list_received_history(tonic::Request::new(history(a.id))).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unauthenticated);
        let error = grpc.withdraw_received_decision(tonic::Request::new(withdrawal(&received[0]))).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unauthenticated);
        let error = grpc.close_received_without_posting(tonic::Request::new(closure(&received[0]))).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unauthenticated);
        let error = grpc.create_received_journal(tonic::Request::new(request.clone())).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unauthenticated);
        let error = grpc.preview_received_journal(tonic::Request::new(request.clone())).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unauthenticated);
        assert!(incoming::preview_journal(&db, &request).await.is_err());
        assert!(incoming::create_journal(&db, &indexer, writer.actor, &request).await.is_err());
        let (first, second) = tokio::join!(
            incoming::decide(&db, writer.actor, &a),
            incoming::decide(&db, writer.actor, &b),
        );
        let (approved, duplicate, mut reject) = match (first, second) {
            (Ok(approved), Err(error)) => (approved, error, b),
            (Err(error), Ok(approved)) => (approved, error, a),
            result => panic!("expected exactly one approval, got {result:?}"),
        };
        assert_eq!(approved.status(), api::ReceivedStatus::Approved);
        assert_eq!(approved.decided_by, writer.actor.to_string());
        assert_eq!(approved.accounting(), api::ReceivedAccounting::Journal);
        assert!(incoming::close_without_posting(&db, writer.actor, &closure(&approved)).await.is_err());
        assert!(approved.journal_id.is_none());
        assert_eq!(duplicate.code(), tonic::Code::AlreadyExists);
        reject.decision = api::ReceivedDecision::Reject.into();
        assert!(incoming::decide(&db, writer.actor, &reject).await.is_err());
        reject.reason = "Duplicate".into();
        let rejected = incoming::decide(&db, writer.actor, &reject).await.unwrap();
        assert_eq!(rejected.status(), api::ReceivedStatus::Rejected);
        assert_eq!(rejected.rejection_reason, "Duplicate");
        request.id = rejected.id;
        request.review_revision = rejected.review_revision;
        assert!(incoming::create_journal(&db, &indexer, writer.actor, &request).await.is_err());
        request.id = approved.id;
        request.review_revision = approved.review_revision;
        request.snapshot_sha256 = approved.snapshot_sha256.clone();
        let relations = {
            let mut tx = db.begin().await.unwrap();
            let relations = accounting::relations::resolve_accounting_relations_in_transaction(&mut tx, PROFILE).await.unwrap();
            tx.rollback().await.unwrap();
            relations
        };
        let schema_id = relations.schema_id();
        let mut stale_review = request.clone();
        stale_review.snapshot_sha256 = received[1].snapshot_sha256.clone();
        let stale_preview = incoming::preview_journal(&db, &stale_review).await.unwrap_err();
        assert_eq!(stale_preview.code(), tonic::Code::FailedPrecondition);
        let stale_error = incoming::create_journal(&db, &indexer, writer.actor, &stale_review).await.unwrap_err();
        assert_eq!(stale_error.code(), tonic::Code::FailedPrecondition);
        let decided_hash: String = sqlx::query_scalar(
            "SELECT decided_snapshot_sha256 FROM e_inbox WHERE schema_id = $1 AND id = $2",
        )
        .bind(schema_id).bind(approved.id).fetch_one(&pool).await.unwrap();
        assert_eq!(decided_hash, approved.snapshot_sha256);
        let preview = incoming::preview_journal(&db, &request).await.unwrap();
        assert_eq!(preview.accounting_currency, "EUR");
        assert!(preview.conversion.is_none());
        let mut domestic = request.clone();
        domestic.acknowledge_vat_rounding = true;
        assert_eq!(incoming::create_journal(&db, &indexer, writer.actor, &domestic).await.unwrap_err().code(), tonic::Code::InvalidArgument);
        domestic.acknowledge_vat_rounding = false;
        domestic.rounding_account = "548".into();
        assert!(incoming::preview_journal(&db, &domestic).await.is_err());
        assert!(incoming::create_journal(&db, &indexer, writer.actor, &domestic).await.is_err());
        domestic.rounding_account.clear();
        domestic.conversion_options = Some(Default::default());
        assert!(incoming::preview_journal(&db, &domestic).await.is_err());
        let mut failed = request.clone();
        failed.allocations[0].account = "999".into();
        assert!(incoming::create_journal(&db, &indexer, writer.actor, &failed).await.is_err());
        let journal_count = || sqlx::query_scalar::<_, i64>("SELECT count(*) FROM journal_books WHERE schema_id = $1")
            .bind(relations.schema_id()).fetch_one(&pool);
        assert_eq!(journal_count().await.unwrap(), 0);
        let (posted, again) = tokio::join!(
            incoming::create_journal(&db, &indexer, writer.actor, &request),
            incoming::create_journal(&db, &indexer, writer.actor, &request),
        );
        let posted = posted.unwrap();
        assert_eq!(posted, again.unwrap());
        assert_eq!(posted.status(), api::ReceivedStatus::Journaled);
        assert_eq!(posted.journaled_by, writer.actor.to_string());
        assert!(incoming::withdraw(&db, writer.actor, &withdrawal(&posted)).await.is_err());
        let events = service::list_received_history(&db, &history(posted.id)).await.unwrap().events;
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].kind(), api::ReceivedHistoryKind::Journaled);
        assert_eq!(events[0].journal_id, posted.journal_id);
        assert_eq!(events[0].occurred_at, posted.journaled_at);
        request.journal_name = "CHANGED".into();
        assert!(incoming::create_journal(&db, &indexer, writer.actor, &request).await.is_err());
        assert_eq!(journal_count().await.unwrap(), 1);
        // A damaged review must leave the original accessible and the existing
        // journal visible, while preventing even a repeat of the same request.
        sqlx::query(
            "UPDATE e_inbox SET invoice_snapshot = set_byte(invoice_snapshot, 0, 0)
             WHERE schema_id = $1 AND id = $2",
        )
        .bind(schema_id).bind(approved.id).execute(&pool).await.unwrap();
        let detail = service::get_received(&db, &api::GetReceivedDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), id: approved.id,
        }).await.unwrap();
        assert_eq!(detail.xml, EXPECTED);
        assert!(detail.invoice.is_none());
        let damaged = detail.document.unwrap();
        assert_eq!(damaged.validation(), api::ReceivedValidation::Damaged);
        assert_eq!(damaged.status(), api::ReceivedStatus::Journaled);
        assert_eq!(damaged.journal_id, posted.journal_id);
        assert!(damaged.snapshot_sha256.is_empty());
        request.journal_name = "SUPPLIER".into();
        let error = incoming::create_journal(&db, &indexer, writer.actor, &request).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::DataLoss);
        let journal = accounting::get_journal(&pool, ledger::GetJournalRequest {
            profile_name: PROFILE.into(),
            journal_id: posted.journal_id.unwrap(),
            include_deleted: false,
        }).await.unwrap();
        assert!(!journal.closed);
        assert_eq!(journal.total_debit, journal.total_credit);
        assert_eq!(journal.total_credit.unwrap().amount, "184.50");
        assert_eq!(journal.lines.len(), 3);
        let supplier = journal.lines.iter().find(|line| line.account == "321").unwrap();
        assert_eq!(supplier.side(), ledger::JournalSide::Credit);
    }

    #[sqlx::test(migrations = false)]
    async fn a_line_warning_needs_two_confirmations_and_blocks_outgoing_delivery(pool: sqlx::PgPool) {
        use common::proto::kompress::accounting as ledger;
        use crate::modules::accounting;
        use tonic::Code;

        let (db, writer) = setup(&pool, &["xml", "einvoicing", "accounting"]).await;
        let (indexer, _rx) = mpsc::channel(64);
        let price = |value| EXPECTED.replace(">30.00</cbc:PriceAmount>", value);
        let warned = price(">30.01</cbc:PriceAmount>");
        let invalid = price(">30.03</cbc:PriceAmount>").replace("FA-2027-0001", "FA-2027-0002");
        let received = receive_supplier_pair(&db, writer.actor, "EUR", warned.clone(), invalid).await;
        let receipt = &received[0];
        assert_eq!(receipt.status(), api::ReceivedStatus::Pending);
        assert_eq!(receipt.validation(), api::ReceivedValidation::Warnings);
        assert!(receipt.has_calculation_warning);
        assert!(!receipt.has_vat_rounding);
        let opened = service::get_received(&db, &api::GetReceivedDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), id: receipt.id,
        }).await.unwrap();
        assert_eq!(opened.xml, warned);
        let line = &opened.invoice.as_ref().unwrap().lines[1];
        assert_eq!(line.unit_price.as_ref().unwrap().amount, "30.01");
        assert_eq!(line.net.as_ref().unwrap().amount, "30.00");
        let detail = opened.document.unwrap();
        assert_eq!(detail.discrepancies.len(), 1);
        let issue = &detail.discrepancies[0];
        assert_eq!(issue.rule(), api::InvoiceRule::LineNet);
        assert_eq!(issue.severity(), api::Severity::Warning);
        assert_eq!(issue.line_id, "2");
        assert_eq!(issue.difference.as_ref().unwrap().amount, "-0.01");

        let blocked = &received[1];
        assert_eq!(blocked.validation(), api::ReceivedValidation::Blocked);
        assert_eq!(blocked.status(), api::ReceivedStatus::Blocked);
        assert_eq!(blocked.discrepancies[0].severity(), api::Severity::Error);
        let mut override_attempt = approval(blocked);
        override_attempt.acknowledge_calculation_warning = true;
        assert!(incoming::decide(&db, writer.actor, &override_attempt).await.is_err());
        let request = supplier_journal(blocked, "EUR", "150.00", "34.50");
        assert!(incoming::preview_journal(&db, &request).await.is_err());
        assert!(incoming::create_journal(&db, &indexer, writer.actor, &request).await.is_err());

        let mut decision = approval(&detail);
        assert_eq!(incoming::decide(&db, writer.actor, &decision).await.unwrap_err().code(), Code::FailedPrecondition);
        decision.acknowledge_calculation_warning = true;
        let approved = incoming::decide(&db, writer.actor, &decision).await.unwrap();
        assert_eq!(approved.calculation_acknowledged_by, writer.actor.to_string());
        assert_eq!(approved.calculation_acknowledged_at, approved.decided_at);
        let mut request = supplier_journal(&approved, "EUR", "150.00", "34.50");
        let preview = incoming::preview_journal(&db, &request).await.unwrap();
        assert_eq!(preview.discrepancies, detail.discrepancies);
        let missing = incoming::create_journal(&db, &indexer, writer.actor, &request).await.unwrap_err();
        assert_eq!(missing.code(), Code::FailedPrecondition);
        request.acknowledge_calculation_warning = true;
        assert_eq!(incoming::preview_journal(&db, &request).await.unwrap_err().code(), Code::InvalidArgument);
        let posted = incoming::create_journal(&db, &indexer, writer.actor, &request).await.unwrap();
        assert_eq!(posted.discrepancies, detail.discrepancies);
        assert_eq!(posted.status(), api::ReceivedStatus::Journaled);
        let journal = accounting::get_journal(&pool, ledger::GetJournalRequest {
            profile_name: PROFILE.into(), journal_id: posted.journal_id.unwrap(), include_deleted: false,
        }).await.unwrap();
        assert_eq!(journal.total_credit.unwrap().amount, "184.50");
        let expense = journal.lines.iter().find(|line| line.account == "518").unwrap();
        assert_eq!(expense.amount.as_ref().unwrap().amount, "150.00");

        let record_id = fill_invoice_with_travel_price(&db, PROFILE, "2020123456", "30.01").await;
        let result = service::send_document(&db, &api::SendDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id, ..Default::default()
        }, Some(writer.actor), date(2027, 1, 10)).await.unwrap();
        assert!(result.delivery.is_none());
        let check = result.check.unwrap();
        assert!(!check.can_send);
        assert!(check.issues.iter().any(|issue| issue.path == "cac:InvoiceLine[2]/cbc:LineExtensionAmount"
            && issue.severity() == api::Severity::Error));
    }

    #[sqlx::test(migrations = false)]
    async fn vat_midpoint_requires_separate_confirmations_and_posts_the_supplier_amounts(pool: sqlx::PgPool) {
        use common::proto::kompress::accounting as ledger;
        use crate::modules::accounting;
        use tonic::Code;

        let (db, writer) = setup(&pool, &["xml", "einvoicing", "accounting"]).await;
        let (indexer, _rx) = mpsc::channel(64);
        let received = receive_supplier_invoices(&db, writer.actor, "EUR").await;
        let receipt = &received[1];
        assert_eq!(receipt.status(), api::ReceivedStatus::Pending);
        assert_eq!(receipt.validation(), api::ReceivedValidation::Warnings);
        assert!(receipt.has_vat_rounding);
        assert!(receipt.vat_acknowledged_by.is_empty());
        let page = service::list_received(&db, &api::ListReceivedDocumentsRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), ..Default::default()
        }).await.unwrap();
        let summary = page.documents.iter().find(|row| row.id == receipt.id).unwrap();
        assert!(summary.has_vat_rounding);
        assert!(summary.vat_differences.is_empty());
        assert!(summary.snapshot_sha256.is_empty());
        let target = api::GetReceivedDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), id: receipt.id,
        };
        let detail = service::get_received(&db, &target).await.unwrap();
        assert_eq!(detail.xml, midpoint_invoice("EUR"));
        assert_eq!(detail.invoice.unwrap().tax.unwrap().amount, "34.84");
        let document = detail.document.unwrap();
        assert_eq!(document.vat_differences.len(), 1);
        let difference = &document.vat_differences[0];
        assert_eq!(difference.declared.as_ref().unwrap().amount, "34.84");
        assert_eq!(difference.calculated.as_ref().unwrap().amount, "34.85");
        assert_eq!(difference.difference.as_ref().unwrap().amount, "-0.01");
        let mut decision = approval(&document);
        assert_eq!(incoming::decide(&db, writer.actor, &decision).await.unwrap_err().code(), Code::FailedPrecondition);
        decision.acknowledge_vat_rounding = true;
        let mut stale = decision.clone();
        stale.snapshot_sha256 = received[0].snapshot_sha256.clone();
        assert_eq!(incoming::decide(&db, writer.actor, &stale).await.unwrap_err().code(), Code::FailedPrecondition);
        let approved = incoming::decide(&db, writer.actor, &decision).await.unwrap();
        assert_eq!(approved.vat_acknowledged_by, writer.actor.to_string());
        assert!(!approved.vat_acknowledged_at.is_empty());
        assert_eq!(approved.vat_acknowledged_at, approved.decided_at);
        assert_eq!(incoming::decide(&db, writer.actor, &decision).await.unwrap(), approved);
        let mut duplicate = approval(&received[2]);
        duplicate.acknowledge_vat_rounding = true;
        assert_eq!(incoming::decide(&db, writer.actor, &duplicate).await.unwrap_err().code(), Code::AlreadyExists);
        duplicate.decision = api::ReceivedDecision::Reject.into();
        duplicate.reason = "Duplicate".into();
        assert_eq!(incoming::decide(&db, writer.actor, &duplicate).await.unwrap_err().code(), Code::InvalidArgument);
        duplicate.acknowledge_vat_rounding = false;
        let rejected = incoming::decide(&db, writer.actor, &duplicate).await.unwrap();
        assert_eq!(rejected.status(), api::ReceivedStatus::Rejected);
        assert!(rejected.vat_acknowledged_at.is_empty());

        let accountant: uuid::Uuid = sqlx::query_scalar(
            "INSERT INTO users (username, phone_country) VALUES ('invoice-accountant', 'SK') RETURNING id",
        ).fetch_one(&pool).await.unwrap();
        let mut request = midpoint_journal(&approved, "EUR");
        let preview = incoming::preview_journal(&db, &request).await.unwrap();
        assert_eq!(preview.vat_differences, document.vat_differences);
        assert!(preview.conversion.is_none());
        let acknowledgement = "UPDATE e_inbox SET vat_acknowledged = $1 WHERE id = $2 AND schema_id = (SELECT id FROM schemas WHERE name = $3)";
        sqlx::query(acknowledgement).bind(false).bind(receipt.id).bind(PROFILE).execute(&pool).await.unwrap();
        assert_eq!(incoming::preview_journal(&db, &request).await.unwrap_err().code(), Code::DataLoss);
        request.acknowledge_vat_rounding = true;
        let error = incoming::create_journal(&db, &indexer, accountant, &request).await.unwrap_err();
        assert_eq!(error.code(), Code::DataLoss);
        sqlx::query(acknowledgement).bind(true).bind(receipt.id).bind(PROFILE).execute(&pool).await.unwrap();
        request.acknowledge_vat_rounding = false;
        let error = incoming::create_journal(&db, &indexer, accountant, &request).await.unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition);
        request.acknowledge_vat_rounding = true;
        assert_eq!(incoming::preview_journal(&db, &request).await.unwrap_err().code(), Code::InvalidArgument);
        let posted = incoming::create_journal(&db, &indexer, accountant, &request).await.unwrap();
        assert_eq!(posted.vat_acknowledged_by, writer.actor.to_string());
        assert_eq!(posted.journaled_by, accountant.to_string());
        assert_eq!(posted.vat_differences, document.vat_differences);
        assert_eq!(posted.snapshot_sha256, approved.snapshot_sha256);
        assert_eq!(incoming::create_journal(&db, &indexer, accountant, &request).await.unwrap(), posted);
        let journal = accounting::get_journal(&pool, ledger::GetJournalRequest {
            profile_name: PROFILE.into(), journal_id: posted.journal_id.unwrap(), include_deleted: false,
        }).await.unwrap();
        assert_eq!(journal.total_credit.unwrap().amount, "186.34");
        let tax = journal.lines.iter().find(|line| line.account == "343").unwrap();
        assert_eq!(tax.amount.as_ref().unwrap().amount, "34.84");
        request.acknowledge_vat_rounding = false;
        assert!(incoming::create_journal(&db, &indexer, accountant, &request).await.is_err());

        // Changing a summary flag cannot bypass the warning or alter the frozen review.
        sqlx::query("UPDATE e_inbox SET has_vat_rounding = FALSE WHERE id = $1 AND schema_id = (SELECT id FROM schemas WHERE name = $2)")
            .bind(receipt.id).bind(PROFILE).execute(&pool).await.unwrap();
        let damaged = service::get_received(&db, &target).await.unwrap();
        assert_eq!(damaged.xml, midpoint_invoice("EUR"));
        assert_eq!(damaged.document.unwrap().validation(), api::ReceivedValidation::Damaged);
        request.acknowledge_vat_rounding = true;
        let error = incoming::create_journal(&db, &indexer, accountant, &request).await.unwrap_err();
        assert_eq!(error.code(), Code::DataLoss);
    }

    fn midpoint_journal(document: &api::ReceivedDocument, currency: &str) -> api::CreateReceivedJournalRequest {
        supplier_journal(document, currency, "151.50", "34.84")
    }

    fn supplier_journal(
        document: &api::ReceivedDocument, currency: &str, net: &str, tax: &str,
    ) -> api::CreateReceivedJournalRequest {
        api::CreateReceivedJournalRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), id: document.id,
            xml_sha256: document.xml_sha256.clone(), snapshot_sha256: document.snapshot_sha256.clone(),
            review_revision: document.review_revision,
            accounting_date: "2027-01-11".into(), journal_name: "MIDPOINT".into(), supplier_account: "321".into(),
            allocations: [("518", net), ("343", tax)].into_iter().map(|(account, amount)| {
                api::ReceivedAllocation {
                    account: account.into(),
                    amount: Some(common::proto::kompress::common::Money { currency: currency.into(), amount: amount.into() }),
                    description: String::new(),
                }
            }).collect(),
            ..Default::default()
        }
    }

    #[sqlx::test(migrations = false)]
    async fn foreign_receipt_posts_reviewed_conversions_and_signed_rounding_once(pool: sqlx::PgPool) {
        use common::proto::kompress::accounting as ledger;
        use common::proto::kompress::exchange_rates::{ExchangeRateDateRule, ExchangeRateSelection, ExchangeRateSource};
        use crate::catalog::shared::cell::Cell;
        use crate::modules::{accounting, exchange_rates};

        crate::app::install_exchange_rate_sources().unwrap();
        let (db, writer) = setup(&pool, &["xml", "einvoicing", "accounting", "exchange_rates"]).await;
        let (indexer, _rx) = mpsc::channel(64);
        let received = receive_supplier_invoices(&db, writer.actor, "USD").await;
        let a = approval(&received[0]);
        let approved = incoming::decide(&db, writer.actor, &a).await.unwrap();
        let mut request = api::CreateReceivedJournalRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
            id: a.id,
            xml_sha256: a.xml_sha256.clone(),
            snapshot_sha256: a.snapshot_sha256.clone(),
            review_revision: approved.review_revision,
            journal_name: "USD".into(),
            accounting_date: "2027-01-11".into(),
            supplier_account: "321".into(),
            allocations: [("518", "150.01"), ("343", "34.49")].into_iter().map(|(account, amount)| {
                api::ReceivedAllocation {
                    account: account.into(),
                    amount: Some(common::proto::kompress::common::Money { currency: "USD".into(), amount: amount.into() }),
                    description: String::new(),
                }
            }).collect(),
            ..Default::default()
        };
        let preview = incoming::preview_journal(&db, &request).await.unwrap();
        assert_eq!(preview.accounting_currency, "EUR");
        assert!(preview.conversion.is_none());
        assert!(incoming::create_journal(&db, &indexer, writer.actor, &request).await.is_err());
        request.conversion_options = Some(exchange_rates::conversion_options(ExchangeRateSelection {
            date_rule: ExchangeRateDateRule::PreviousPublication.into(),
            source: ExchangeRateSource::SavedCustom.into(),
            ..Default::default()
        }).unwrap());
        assert!(incoming::preview_journal(&db, &request).await.is_err());
        crate::tables_data::post_table_data(&db, PostTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: "custom_rates".into(),
            data: common::cell_input::value_writes([
                ("rate_date".into(), Cell::Temporal("2027-01-08".into()).to_proto()),
                ("accounting_currency".into(), Cell::Text("EUR".into()).to_proto()),
                ("accounting_units".into(), Cell::Decimal(1.into()).to_proto()),
                ("foreign_currency".into(), Cell::Text("USD".into()).to_proto()),
                ("foreign_units".into(), Cell::Decimal(2.into()).to_proto()),
            ]),
        }, &indexer).await.unwrap();
        let preview = incoming::preview_journal(&db, &request).await.unwrap().conversion.unwrap();
        assert_eq!(preview.rate_date, "2027-01-08");
        assert_eq!(preview.supplier_amount.unwrap().amount, "92.25");
        assert_eq!(preview.allocation_amounts[0].amount, "75.01");
        assert_eq!(preview.allocation_amounts[1].amount, "17.25");
        assert_eq!(preview.difference.unwrap().amount, "-0.01");
        assert!(preview.review_sha256.is_empty());
        assert!(incoming::create_journal(&db, &indexer, writer.actor, &request).await.is_err());
        request.rounding_account = "548".into();
        let preview = incoming::preview_journal(&db, &request).await.unwrap().conversion.unwrap();
        assert_eq!(preview.rounding_account, "548");
        assert!(!preview.review_sha256.is_empty());
        request.conversion_review_sha256 = preview.review_sha256;
        let mut stale = request.clone();
        stale.allocations[0].description = "Change after review".into();
        assert!(incoming::create_journal(&db, &indexer, writer.actor, &stale).await.is_err());
        let evidence_count = || sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM rate_evidence WHERE schema_id = (SELECT id FROM schemas WHERE name = $1)",
        ).bind(PROFILE).fetch_one(&pool);
        assert_eq!(evidence_count().await.unwrap(), 0);
        let posted = incoming::create_journal(&db, &indexer, writer.actor, &request).await.unwrap();
        let retry = incoming::create_journal(&db, &indexer, writer.actor, &request).await.unwrap();
        assert_eq!(retry, posted);
        assert_eq!(evidence_count().await.unwrap(), 3);
        let journal = accounting::get_journal(&pool, ledger::GetJournalRequest {
            profile_name: PROFILE.into(), journal_id: posted.journal_id.unwrap(), include_deleted: false,
        }).await.unwrap();
        assert_eq!(journal.lines.len(), 4);
        assert_eq!(journal.total_debit, journal.total_credit);
        assert_eq!(journal.total_credit.unwrap().amount, "92.25");
        let rounding = journal.lines.iter().find(|line| line.account == "548").unwrap();
        assert_eq!(rounding.side(), ledger::JournalSide::Debit);
        assert_eq!(rounding.amount.as_ref().unwrap().currency, "EUR");
        assert_eq!(rounding.amount.as_ref().unwrap().amount, "-0.01");
        assert!(rounding.original.is_none());
        for line in journal.lines.iter().filter(|line| line.account != "548") {
            assert_eq!(line.original.as_ref().unwrap().currency, "USD");
            assert!(line.conversion_evidence_id > 0);
        }

        // A VAT warning is acknowledged after preview and is independent of FX rounding.
        let mut decision = approval(&received[1]);
        decision.acknowledge_vat_rounding = true;
        let approved = incoming::decide(&db, writer.actor, &decision).await.unwrap();
        let mut warned = midpoint_journal(&approved, "USD");
        let selection = incoming::preview_journal(&db, &warned).await.unwrap();
        assert_eq!(selection.vat_differences, approved.vat_differences);
        warned.conversion_options = request.conversion_options;
        let review = incoming::preview_journal(&db, &warned).await.unwrap();
        assert_eq!(review.vat_differences, approved.vat_differences);
        let converted = review.conversion.unwrap();
        assert_eq!(converted.supplier_amount.unwrap().amount, "93.17");
        assert_eq!(converted.allocation_amounts[1].amount, "17.42");
        warned.conversion_review_sha256 = converted.review_sha256;
        assert!(incoming::create_journal(&db, &indexer, writer.actor, &warned).await.is_err());
        warned.acknowledge_vat_rounding = true;
        let posted = incoming::create_journal(&db, &indexer, writer.actor, &warned).await.unwrap();
        assert_eq!(posted.status(), api::ReceivedStatus::Journaled);
        assert_eq!(posted.vat_differences, approved.vat_differences);
        assert_eq!(evidence_count().await.unwrap(), 6);
    }

    /// An invoice with every element Peppol BIS Billing 3.0 allows, each
    /// repeating part twice.
    pub(in crate::modules::einvoicing) const FULL_INVOICE: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<Invoice xmlns="urn:oasis:names:specification:ubl:schema:xsd:Invoice-2" xmlns:cac="urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2" xmlns:cbc="urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2">
  <cbc:CustomizationID>urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:billing:3.0</cbc:CustomizationID>
  <cbc:ProfileID>urn:fdc:peppol.eu:2017:poacc:billing:01:1.0</cbc:ProfileID>
  <cbc:ID>INV-7</cbc:ID>
  <cbc:IssueDate>2027-01-10</cbc:IssueDate>
  <cbc:DueDate>2027-02-10</cbc:DueDate>
  <cbc:InvoiceTypeCode>380</cbc:InvoiceTypeCode>
  <cbc:Note>Thank you</cbc:Note>
  <cbc:TaxPointDate>2027-01-09</cbc:TaxPointDate>
  <cbc:DocumentCurrencyCode>EUR</cbc:DocumentCurrencyCode>
  <cbc:TaxCurrencyCode>CZK</cbc:TaxCurrencyCode>
  <cbc:AccountingCost>4020</cbc:AccountingCost>
  <cbc:BuyerReference>REF-1</cbc:BuyerReference>
  <cac:InvoicePeriod><cbc:StartDate>2026-12-01</cbc:StartDate><cbc:EndDate>2026-12-31</cbc:EndDate><cbc:DescriptionCode>35</cbc:DescriptionCode></cac:InvoicePeriod>
  <cac:OrderReference><cbc:ID>PO-1</cbc:ID><cbc:SalesOrderID>SO-1</cbc:SalesOrderID></cac:OrderReference>
  <cac:BillingReference><cac:InvoiceDocumentReference><cbc:ID>INV-5</cbc:ID><cbc:IssueDate>2026-11-10</cbc:IssueDate></cac:InvoiceDocumentReference></cac:BillingReference>
  <cac:BillingReference><cac:InvoiceDocumentReference><cbc:ID>INV-6</cbc:ID></cac:InvoiceDocumentReference></cac:BillingReference>
  <cac:DespatchDocumentReference><cbc:ID>DA-1</cbc:ID></cac:DespatchDocumentReference>
  <cac:ReceiptDocumentReference><cbc:ID>RA-1</cbc:ID></cac:ReceiptDocumentReference>
  <cac:OriginatorDocumentReference><cbc:ID>LOT-1</cbc:ID></cac:OriginatorDocumentReference>
  <cac:ContractDocumentReference><cbc:ID>C-1</cbc:ID></cac:ContractDocumentReference>
  <cac:AdditionalDocumentReference>
    <cbc:ID schemeID="ABZ">OBJ-1</cbc:ID>
    <cbc:DocumentTypeCode>130</cbc:DocumentTypeCode>
  </cac:AdditionalDocumentReference>
  <cac:AdditionalDocumentReference>
    <cbc:ID>TS-1</cbc:ID>
    <cbc:DocumentDescription>Timesheet</cbc:DocumentDescription>
    <cac:Attachment>
      <cbc:EmbeddedDocumentBinaryObject mimeCode="text/csv" filename="hours.csv">aG91cnMsOAo=</cbc:EmbeddedDocumentBinaryObject>
      <cac:ExternalReference><cbc:URI>https://example.com/hours.csv</cbc:URI></cac:ExternalReference>
    </cac:Attachment>
  </cac:AdditionalDocumentReference>
  <cac:ProjectReference><cbc:ID>PR-1</cbc:ID></cac:ProjectReference>
  <cac:AccountingSupplierParty>
    <cac:Party>
      <cbc:EndpointID schemeID="0245">2020123456</cbc:EndpointID>
      <cac:PartyIdentification><cbc:ID schemeID="0158">12345678</cbc:ID></cac:PartyIdentification>
      <cac:PartyIdentification><cbc:ID schemeID="SEPA">SK00ZZZ1</cbc:ID></cac:PartyIdentification>
      <cac:PartyName><cbc:Name>Seller Shop</cbc:Name></cac:PartyName>
      <cac:PostalAddress>
        <cbc:StreetName>Main 1</cbc:StreetName>
        <cbc:AdditionalStreetName>Floor 2</cbc:AdditionalStreetName>
        <cbc:CityName>Bratislava</cbc:CityName>
        <cbc:PostalZone>81101</cbc:PostalZone>
        <cbc:CountrySubentity>BA</cbc:CountrySubentity>
        <cac:AddressLine><cbc:Line>Gate B</cbc:Line></cac:AddressLine>
        <cac:Country><cbc:IdentificationCode>SK</cbc:IdentificationCode></cac:Country>
      </cac:PostalAddress>
      <cac:PartyTaxScheme><cbc:CompanyID>SK2020123456</cbc:CompanyID><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:PartyTaxScheme>
      <cac:PartyTaxScheme><cbc:CompanyID>2020123456</cbc:CompanyID><cac:TaxScheme><cbc:ID>TAX</cbc:ID></cac:TaxScheme></cac:PartyTaxScheme>
      <cac:PartyLegalEntity>
        <cbc:RegistrationName>Seller s.r.o.</cbc:RegistrationName>
        <cbc:CompanyID schemeID="0158">12345678</cbc:CompanyID>
        <cbc:CompanyLegalForm>Registered in Bratislava</cbc:CompanyLegalForm>
      </cac:PartyLegalEntity>
      <cac:Contact><cbc:Name>Eva</cbc:Name><cbc:Telephone>+421900000000</cbc:Telephone><cbc:ElectronicMail>eva@seller.sk</cbc:ElectronicMail></cac:Contact>
    </cac:Party>
  </cac:AccountingSupplierParty>
  <cac:AccountingCustomerParty>
    <cac:Party>
      <cbc:EndpointID schemeID="0245">2020654321</cbc:EndpointID>
      <cac:PartyIdentification><cbc:ID schemeID="0158">87654321</cbc:ID></cac:PartyIdentification>
      <cac:PartyName><cbc:Name>Buyer Shop</cbc:Name></cac:PartyName>
      <cac:PostalAddress>
        <cbc:StreetName>Side 2</cbc:StreetName>
        <cbc:AdditionalStreetName>Hall</cbc:AdditionalStreetName>
        <cbc:CityName>Košice</cbc:CityName>
        <cbc:PostalZone>04001</cbc:PostalZone>
        <cbc:CountrySubentity>KE</cbc:CountrySubentity>
        <cac:AddressLine><cbc:Line>Dock 3</cbc:Line></cac:AddressLine>
        <cac:Country><cbc:IdentificationCode>SK</cbc:IdentificationCode></cac:Country>
      </cac:PostalAddress>
      <cac:PartyTaxScheme><cbc:CompanyID>SK2020654321</cbc:CompanyID><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:PartyTaxScheme>
      <cac:PartyLegalEntity><cbc:RegistrationName>Buyer a.s.</cbc:RegistrationName><cbc:CompanyID schemeID="0158">87654321</cbc:CompanyID></cac:PartyLegalEntity>
      <cac:Contact><cbc:Name>Jan</cbc:Name><cbc:Telephone>+421911111111</cbc:Telephone><cbc:ElectronicMail>jan@buyer.sk</cbc:ElectronicMail></cac:Contact>
    </cac:Party>
  </cac:AccountingCustomerParty>
  <cac:PayeeParty>
    <cac:PartyIdentification><cbc:ID schemeID="SEPA">SK00ZZZ2</cbc:ID></cac:PartyIdentification>
    <cac:PartyName><cbc:Name>Factor</cbc:Name></cac:PartyName>
    <cac:PartyLegalEntity><cbc:CompanyID schemeID="0158">11111111</cbc:CompanyID></cac:PartyLegalEntity>
  </cac:PayeeParty>
  <cac:TaxRepresentativeParty>
    <cac:PartyName><cbc:Name>Representative</cbc:Name></cac:PartyName>
    <cac:PostalAddress>
      <cbc:StreetName>Rep 3</cbc:StreetName>
      <cbc:AdditionalStreetName>Rear</cbc:AdditionalStreetName>
      <cbc:CityName>Žilina</cbc:CityName>
      <cbc:PostalZone>01001</cbc:PostalZone>
      <cbc:CountrySubentity>ZA</cbc:CountrySubentity>
      <cac:AddressLine><cbc:Line>Box 4</cbc:Line></cac:AddressLine>
      <cac:Country><cbc:IdentificationCode>SK</cbc:IdentificationCode></cac:Country>
    </cac:PostalAddress>
    <cac:PartyTaxScheme><cbc:CompanyID>SK2022222222</cbc:CompanyID><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:PartyTaxScheme>
  </cac:TaxRepresentativeParty>
  <cac:Delivery>
    <cbc:ActualDeliveryDate>2027-01-05</cbc:ActualDeliveryDate>
    <cac:DeliveryLocation>
      <cbc:ID schemeID="0088">5790000435975</cbc:ID>
      <cac:Address>
        <cbc:StreetName>Store 5</cbc:StreetName>
        <cbc:AdditionalStreetName>Ramp</cbc:AdditionalStreetName>
        <cbc:CityName>Nitra</cbc:CityName>
        <cbc:PostalZone>94901</cbc:PostalZone>
        <cbc:CountrySubentity>NR</cbc:CountrySubentity>
        <cac:AddressLine><cbc:Line>Door 6</cbc:Line></cac:AddressLine>
        <cac:Country><cbc:IdentificationCode>SK</cbc:IdentificationCode></cac:Country>
      </cac:Address>
    </cac:DeliveryLocation>
    <cac:DeliveryParty><cac:PartyName><cbc:Name>Warehouse</cbc:Name></cac:PartyName></cac:DeliveryParty>
  </cac:Delivery>
  <cac:PaymentMeans>
    <cbc:PaymentMeansCode name="Credit transfer">30</cbc:PaymentMeansCode>
    <cbc:PaymentID>VS7</cbc:PaymentID>
    <cac:PayeeFinancialAccount>
      <cbc:ID>SK3112000000198742637541</cbc:ID>
      <cbc:Name>Seller account</cbc:Name>
      <cac:FinancialInstitutionBranch><cbc:ID>SUBASKBX</cbc:ID></cac:FinancialInstitutionBranch>
    </cac:PayeeFinancialAccount>
  </cac:PaymentMeans>
  <cac:PaymentMeans>
    <cbc:PaymentMeansCode>48</cbc:PaymentMeansCode>
    <cac:CardAccount><cbc:PrimaryAccountNumberID>1234</cbc:PrimaryAccountNumberID><cbc:NetworkID>VISA</cbc:NetworkID><cbc:HolderName>Jan</cbc:HolderName></cac:CardAccount>
    <cac:PaymentMandate><cbc:ID>M-1</cbc:ID><cac:PayerFinancialAccount><cbc:ID>SK0000000000000000000001</cbc:ID></cac:PayerFinancialAccount></cac:PaymentMandate>
  </cac:PaymentMeans>
  <cac:PaymentTerms><cbc:Note>30 days</cbc:Note></cac:PaymentTerms>
  <cac:AllowanceCharge>
    <cbc:ChargeIndicator>false</cbc:ChargeIndicator>
    <cbc:AllowanceChargeReasonCode>95</cbc:AllowanceChargeReasonCode>
    <cbc:AllowanceChargeReason>Discount</cbc:AllowanceChargeReason>
    <cbc:MultiplierFactorNumeric>10</cbc:MultiplierFactorNumeric>
    <cbc:Amount currencyID="EUR">10.00</cbc:Amount>
    <cbc:BaseAmount currencyID="EUR">100.00</cbc:BaseAmount>
    <cac:TaxCategory><cbc:ID>S</cbc:ID><cbc:Percent>23</cbc:Percent><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:TaxCategory>
  </cac:AllowanceCharge>
  <cac:AllowanceCharge>
    <cbc:ChargeIndicator>true</cbc:ChargeIndicator>
    <cbc:AllowanceChargeReason>Freight</cbc:AllowanceChargeReason>
    <cbc:Amount currencyID="EUR">10.00</cbc:Amount>
    <cac:TaxCategory><cbc:ID>S</cbc:ID><cbc:Percent>23</cbc:Percent><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:TaxCategory>
  </cac:AllowanceCharge>
  <cac:TaxTotal>
    <cbc:TaxAmount currencyID="EUR">25.30</cbc:TaxAmount>
    <cac:TaxSubtotal>
      <cbc:TaxableAmount currencyID="EUR">110.00</cbc:TaxableAmount>
      <cbc:TaxAmount currencyID="EUR">25.30</cbc:TaxAmount>
      <cac:TaxCategory><cbc:ID>S</cbc:ID><cbc:Percent>23</cbc:Percent><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:TaxCategory>
    </cac:TaxSubtotal>
    <cac:TaxSubtotal>
      <cbc:TaxableAmount currencyID="EUR">0.00</cbc:TaxableAmount>
      <cbc:TaxAmount currencyID="EUR">0.00</cbc:TaxAmount>
      <cac:TaxCategory><cbc:ID>E</cbc:ID><cbc:Percent>0</cbc:Percent><cbc:TaxExemptionReasonCode>VATEX-EU-132</cbc:TaxExemptionReasonCode><cbc:TaxExemptionReason>Exempt</cbc:TaxExemptionReason><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:TaxCategory>
    </cac:TaxSubtotal>
  </cac:TaxTotal>
  <cac:TaxTotal><cbc:TaxAmount currencyID="CZK">632.50</cbc:TaxAmount></cac:TaxTotal>
  <cac:LegalMonetaryTotal>
    <cbc:LineExtensionAmount currencyID="EUR">110.00</cbc:LineExtensionAmount>
    <cbc:TaxExclusiveAmount currencyID="EUR">110.00</cbc:TaxExclusiveAmount>
    <cbc:TaxInclusiveAmount currencyID="EUR">135.30</cbc:TaxInclusiveAmount>
    <cbc:AllowanceTotalAmount currencyID="EUR">10.00</cbc:AllowanceTotalAmount>
    <cbc:ChargeTotalAmount currencyID="EUR">10.00</cbc:ChargeTotalAmount>
    <cbc:PrepaidAmount currencyID="EUR">5.00</cbc:PrepaidAmount>
    <cbc:PayableRoundingAmount currencyID="EUR">0.70</cbc:PayableRoundingAmount>
    <cbc:PayableAmount currencyID="EUR">131.00</cbc:PayableAmount>
  </cac:LegalMonetaryTotal>
  <cac:InvoiceLine>
    <cbc:ID>1</cbc:ID>
    <cbc:Note>First</cbc:Note>
    <cbc:InvoicedQuantity unitCode="H87">2</cbc:InvoicedQuantity>
    <cbc:LineExtensionAmount currencyID="EUR">100.00</cbc:LineExtensionAmount>
    <cbc:AccountingCost>4021</cbc:AccountingCost>
    <cac:InvoicePeriod><cbc:StartDate>2026-12-01</cbc:StartDate><cbc:EndDate>2026-12-15</cbc:EndDate></cac:InvoicePeriod>
    <cac:OrderLineReference><cbc:LineID>10</cbc:LineID></cac:OrderLineReference>
    <cac:DocumentReference><cbc:ID schemeID="ABZ">OBJ-2</cbc:ID><cbc:DocumentTypeCode>130</cbc:DocumentTypeCode></cac:DocumentReference>
    <cac:AllowanceCharge>
      <cbc:ChargeIndicator>false</cbc:ChargeIndicator>
      <cbc:AllowanceChargeReasonCode>95</cbc:AllowanceChargeReasonCode>
      <cbc:AllowanceChargeReason>Discount</cbc:AllowanceChargeReason>
      <cbc:MultiplierFactorNumeric>5</cbc:MultiplierFactorNumeric>
      <cbc:Amount currencyID="EUR">5.00</cbc:Amount>
      <cbc:BaseAmount currencyID="EUR">100.00</cbc:BaseAmount>
    </cac:AllowanceCharge>
    <cac:AllowanceCharge>
      <cbc:ChargeIndicator>true</cbc:ChargeIndicator>
      <cbc:AllowanceChargeReason>Packing</cbc:AllowanceChargeReason>
      <cbc:Amount currencyID="EUR">5.00</cbc:Amount>
    </cac:AllowanceCharge>
    <cac:Item>
      <cbc:Description>Blue chairs</cbc:Description>
      <cbc:Name>Chair</cbc:Name>
      <cac:BuyersItemIdentification><cbc:ID>B-1</cbc:ID></cac:BuyersItemIdentification>
      <cac:SellersItemIdentification><cbc:ID>S-1</cbc:ID></cac:SellersItemIdentification>
      <cac:StandardItemIdentification><cbc:ID schemeID="0160">05012345678900</cbc:ID></cac:StandardItemIdentification>
      <cac:OriginCountry><cbc:IdentificationCode>CZ</cbc:IdentificationCode></cac:OriginCountry>
      <cac:CommodityClassification><cbc:ItemClassificationCode listID="STI" listVersionID="2">9873242</cbc:ItemClassificationCode></cac:CommodityClassification>
      <cac:CommodityClassification><cbc:ItemClassificationCode listID="CV">44000000</cbc:ItemClassificationCode></cac:CommodityClassification>
      <cac:ClassifiedTaxCategory><cbc:ID>S</cbc:ID><cbc:Percent>23</cbc:Percent><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:ClassifiedTaxCategory>
      <cac:AdditionalItemProperty><cbc:Name>Colour</cbc:Name><cbc:Value>Blue</cbc:Value></cac:AdditionalItemProperty>
      <cac:AdditionalItemProperty><cbc:Name>Size</cbc:Name><cbc:Value>L</cbc:Value></cac:AdditionalItemProperty>
    </cac:Item>
    <cac:Price>
      <cbc:PriceAmount currencyID="EUR">50.00</cbc:PriceAmount>
      <cbc:BaseQuantity unitCode="H87">1</cbc:BaseQuantity>
      <cac:AllowanceCharge>
        <cbc:ChargeIndicator>false</cbc:ChargeIndicator>
        <cbc:Amount currencyID="EUR">10.00</cbc:Amount>
        <cbc:BaseAmount currencyID="EUR">60.00</cbc:BaseAmount>
      </cac:AllowanceCharge>
    </cac:Price>
  </cac:InvoiceLine>
  <cac:InvoiceLine>
    <cbc:ID>2</cbc:ID>
    <cbc:InvoicedQuantity unitCode="C62">1</cbc:InvoicedQuantity>
    <cbc:LineExtensionAmount currencyID="EUR">10.00</cbc:LineExtensionAmount>
    <cac:Item>
      <cbc:Name>Delivery note</cbc:Name>
      <cac:ClassifiedTaxCategory><cbc:ID>S</cbc:ID><cbc:Percent>23</cbc:Percent><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:ClassifiedTaxCategory>
    </cac:Item>
    <cac:Price><cbc:PriceAmount currencyID="EUR">10.00</cbc:PriceAmount></cac:Price>
  </cac:InvoiceLine>
</Invoice>"#;

    /// A credit note: its own element names, and the due date inside the
    /// payment instructions.
    pub(in crate::modules::einvoicing) const FULL_CREDIT_NOTE: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<CreditNote xmlns="urn:oasis:names:specification:ubl:schema:xsd:CreditNote-2" xmlns:cac="urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2" xmlns:cbc="urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2">
  <cbc:CustomizationID>urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:billing:3.0</cbc:CustomizationID>
  <cbc:ProfileID>urn:fdc:peppol.eu:2017:poacc:billing:01:1.0</cbc:ProfileID>
  <cbc:ID>CN-7</cbc:ID>
  <cbc:IssueDate>2027-01-20</cbc:IssueDate>
  <cbc:CreditNoteTypeCode>381</cbc:CreditNoteTypeCode>
  <cbc:DocumentCurrencyCode>EUR</cbc:DocumentCurrencyCode>
  <cbc:BuyerReference>REF-1</cbc:BuyerReference>
  <cac:BillingReference><cac:InvoiceDocumentReference><cbc:ID>INV-7</cbc:ID><cbc:IssueDate>2027-01-10</cbc:IssueDate></cac:InvoiceDocumentReference></cac:BillingReference>
  <cac:AccountingSupplierParty><cac:Party>
    <cbc:EndpointID schemeID="0245">2020123456</cbc:EndpointID>
    <cac:PostalAddress><cac:Country><cbc:IdentificationCode>SK</cbc:IdentificationCode></cac:Country></cac:PostalAddress>
    <cac:PartyLegalEntity><cbc:RegistrationName>Seller s.r.o.</cbc:RegistrationName></cac:PartyLegalEntity>
  </cac:Party></cac:AccountingSupplierParty>
  <cac:AccountingCustomerParty><cac:Party>
    <cbc:EndpointID schemeID="0245">2020654321</cbc:EndpointID>
    <cac:PostalAddress><cac:Country><cbc:IdentificationCode>SK</cbc:IdentificationCode></cac:Country></cac:PostalAddress>
    <cac:PartyLegalEntity><cbc:RegistrationName>Buyer a.s.</cbc:RegistrationName></cac:PartyLegalEntity>
  </cac:Party></cac:AccountingCustomerParty>
  <cac:PaymentMeans>
    <cbc:PaymentMeansCode>30</cbc:PaymentMeansCode>
    <cbc:PaymentDueDate>2027-02-20</cbc:PaymentDueDate>
    <cac:PayeeFinancialAccount><cbc:ID>SK3112000000198742637541</cbc:ID></cac:PayeeFinancialAccount>
  </cac:PaymentMeans>
  <cac:TaxTotal>
    <cbc:TaxAmount currencyID="EUR">2.30</cbc:TaxAmount>
    <cac:TaxSubtotal>
      <cbc:TaxableAmount currencyID="EUR">10.00</cbc:TaxableAmount>
      <cbc:TaxAmount currencyID="EUR">2.30</cbc:TaxAmount>
      <cac:TaxCategory><cbc:ID>S</cbc:ID><cbc:Percent>23</cbc:Percent><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:TaxCategory>
    </cac:TaxSubtotal>
  </cac:TaxTotal>
  <cac:LegalMonetaryTotal>
    <cbc:LineExtensionAmount currencyID="EUR">10.00</cbc:LineExtensionAmount>
    <cbc:TaxExclusiveAmount currencyID="EUR">10.00</cbc:TaxExclusiveAmount>
    <cbc:TaxInclusiveAmount currencyID="EUR">12.30</cbc:TaxInclusiveAmount>
    <cbc:PayableAmount currencyID="EUR">12.30</cbc:PayableAmount>
  </cac:LegalMonetaryTotal>
  <cac:CreditNoteLine>
    <cbc:ID>1</cbc:ID>
    <cbc:CreditedQuantity unitCode="H87">1</cbc:CreditedQuantity>
    <cbc:LineExtensionAmount currencyID="EUR">10.00</cbc:LineExtensionAmount>
    <cac:Item>
      <cbc:Name>Returned chair</cbc:Name>
      <cac:ClassifiedTaxCategory><cbc:ID>S</cbc:ID><cbc:Percent>23</cbc:Percent><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:ClassifiedTaxCategory>
    </cac:Item>
    <cac:Price><cbc:PriceAmount currencyID="EUR">10.00</cbc:PriceAmount></cac:Price>
  </cac:CreditNoteLine>
</CreditNote>"#;

    /// Switching the module on shows its received tables by readable names
    /// and adds their mappings; switching it off and on again keeps what the
    /// user changed, and a mapping added again uses the user's names.
    #[sqlx::test(migrations = false)]
    async fn switching_the_module_on_creates_the_received_tables(pool: sqlx::PgPool) {
        use crate::modules::xml::service as xml_service;

        let (db, _) = setup(&pool, &["xml", "einvoicing"]).await;
        let tables: Vec<String> = sqlx::query_scalar(
            "SELECT definition.table_name FROM active_table_definitions definition
             JOIN schemas profile ON profile.id = definition.schema_id
             JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
             WHERE profile.name = $1 AND binding.owner_module = 'einvoicing'
             ORDER BY definition.table_name",
        )
        .bind(PROFILE)
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            tables,
            [
                "attachments",
                "e_inbox",
                "inbox_invoices",
                "invoice_charges",
                "invoice_lines",
                "invoice_payments",
                "invoice_refs",
                "line_charges",
                "line_classes",
                "line_properties",
                "seller_ids",
                "seller_tax_ids",
                "tax_totals",
                "vat_breakdown",
            ]
        );
        let mut names = xml_service::list_mappings(&db, PROFILE)
            .await
            .unwrap()
            .into_iter()
            .map(|mapping| mapping.name)
            .collect::<Vec<_>>();
        names.sort();
        assert_eq!(names, [RECEIVED_CREDIT_NOTE, RECEIVED_INVOICE]);
        let mut changed = xml_service::get_mapping(&db, PROFILE, RECEIVED_INVOICE)
            .await
            .unwrap();
        assert_eq!(changed.table_name, RECEIVED);
        changed.nodes.truncate(3);
        xml_service::put_mapping(&db, changed).await.unwrap();
        let (table_id, row_version): (i64, i64) = sqlx::query_as(
            "SELECT id, row_revision FROM active_table_definitions WHERE table_name = $1",
        )
        .bind(RECEIVED)
        .fetch_one(&pool)
        .await
        .unwrap();
        let columns: Vec<(i64, String)> = sqlx::query_as(
            "SELECT id, display_name FROM table_definition_columns
             WHERE table_definition_id = $1 ORDER BY ordinal",
        )
        .bind(table_id)
        .fetch_all(&pool)
        .await
        .unwrap();
        assert!(
            columns.iter().any(|(_, name)| name == "Buyer VAT ID"),
            "{columns:?}"
        );
        crate::table_definition::set_column_presentation(
            &db,
            td::SetColumnPresentationRequest {
                profile_name: PROFILE.into(),
                table_name: RECEIVED.into(),
                columns: columns
                    .into_iter()
                    .map(|(column_id, name)| td::ColumnPresentation {
                        column_id,
                        alias: if name == "Issue date" {
                            "Datum vystavenia".into()
                        } else {
                            name
                        },
                    })
                    .collect(),
                expected_row_version: row_version,
            },
        )
        .await
        .unwrap();
        xml_service::delete_mapping(&db, PROFILE, RECEIVED_CREDIT_NOTE)
            .await
            .unwrap();

        let configure = |modules: &[&str]| {
            crate::capabilities::runtime::configuration::set_configuration(
                &db,
                td::SetModuleConfigurationRequest {
                    scope: Some(td::ModuleScope {
                        target: Some(td::module_scope::Target::ProfileName(PROFILE.into())),
                    }),
                    enabled_modules: modules.iter().map(|module| module.to_string()).collect(),
                    ..Default::default()
                },
            )
        };
        configure(&["xml"]).await.unwrap();
        configure(&["xml", "einvoicing"]).await.unwrap();
        let kept = xml_service::get_mapping(&db, PROFILE, RECEIVED_INVOICE)
            .await
            .unwrap();
        assert_eq!(kept.nodes.len(), 3);
        let credit_note = xml_service::get_mapping(&db, PROFILE, RECEIVED_CREDIT_NOTE)
            .await
            .unwrap();
        assert_eq!(credit_note.root_element, "CreditNote");
        let issue_date = credit_note
            .nodes
            .iter()
            .find(|node| node.path == "cbc:IssueDate")
            .unwrap();
        assert_eq!(issue_date.column, "Datum vystavenia");
    }

    /// Every value of a full invoice and of a credit note lands in the
    /// received tables, and a currency that disagrees is noted.
    #[sqlx::test(migrations = false)]
    async fn received_tables_take_every_peppol_value(pool: sqlx::PgPool) {
        use crate::modules::xml::service as xml_service;

        let (db, writer) = setup(&pool, &["xml", "einvoicing"]).await;
        build_preset(&db).await;
        let (indexer, _receiver) = mpsc::channel(64);
        let import = |mapping: &'static str, xml: String| {
            let (db, indexer, writer) = (&db, &indexer, &writer);
            async move {
                let template = xml_service::template(db, PROFILE, mapping).await.unwrap();
                xml_service::import(db, indexer, writer, PROFILE, &template, &xml)
                    .await
                    .unwrap()
            }
        };
        let row = |table: &'static str, id: i64| {
            let db = &db;
            async move {
                crate::tables_data::get_table_data(
                    db,
                    common::proto::kompress::tables_data::GetTableDataRequest {
                        profile_name: PROFILE.into(),
                        table_name: table.into(),
                        id,
                    },
                )
                .await
                .unwrap()
                .data
            }
        };
        let inserted = |imported: &xml_api::ImportXmlResponse| {
            imported
                .record
                .as_ref()
                .unwrap()
                .tables
                .iter()
                .map(|table| (table.table_name.clone(), table.inserted_ids.clone()))
                .collect::<HashMap<_, _>>()
        };

        let invoice = import(RECEIVED_INVOICE, FULL_INVOICE.into()).await;
        let kept = invoice.import.as_ref().unwrap();
        assert_eq!(
            kept.outcome(),
            xml_api::XmlImportOutcome::Exact,
            "{:?}",
            kept.problems
        );
        let ids = inserted(&invoice);
        for (table, rows) in [
            ("inbox_invoices", 1),
            ("invoice_refs", 2),
            ("attachments", 2),
            ("seller_ids", 2),
            ("seller_tax_ids", 2),
            ("invoice_payments", 2),
            ("invoice_charges", 2),
            ("tax_totals", 2),
            ("vat_breakdown", 2),
            ("invoice_lines", 2),
            ("line_charges", 2),
            ("line_classes", 2),
            ("line_properties", 2),
        ] {
            assert_eq!(ids[table].len(), rows, "{table}");
        }
        let header = row(RECEIVED, ids[RECEIVED][0]).await;
        for (column, value) in [
            ("Number", "INV-7"),
            ("Currency code", "EUR"),
            ("Seller name", "Seller s.r.o."),
            ("Seller address line 3", "Gate B"),
            ("Buyer VAT ID", "SK2020654321"),
            ("Payee name", "Factor"),
            ("Tax representative city", "Žilina"),
            ("Delivery country subdivision", "NR"),
            ("Payment terms", "30 days"),
        ] {
            assert_eq!(header[column], value, "{column}");
        }
        let documents = &ids["attachments"];
        let attachment = row("attachments", documents[1]).await;
        assert_eq!(attachment["MIME type"], "text/csv");
        assert_eq!(attachment["Content"], "aG91cnMsOAo=");
        let tax_totals = &ids["tax_totals"];
        assert_eq!(
            row("tax_totals", tax_totals[1]).await["Currency"],
            "CZK"
        );
        let exempt = row("vat_breakdown", ids["vat_breakdown"][1]).await;
        assert_eq!(exempt["Exemption reason code"], "VATEX-EU-132");
        assert_eq!(exempt["Tax total ID"], tax_totals[0].to_string());
        let property = row(
            "line_properties",
            ids["line_properties"][0],
        )
        .await;
        assert_eq!(property["Value"], "Blue");
        assert_eq!(
            property["Line ID"],
            ids["invoice_lines"][0].to_string()
        );

        // The same invoice again is refused and kept for review.
        let again = import(RECEIVED_INVOICE, FULL_INVOICE.into()).await;
        let kept = again.import.as_ref().unwrap();
        assert_eq!(kept.outcome(), xml_api::XmlImportOutcome::Rejected);
        assert!(kept.error.contains("received already"), "{}", kept.error);
        assert!(again.record.is_none());

        let credit_note = import(RECEIVED_CREDIT_NOTE, FULL_CREDIT_NOTE.into()).await;
        let kept = credit_note.import.as_ref().unwrap();
        assert_eq!(
            kept.outcome(),
            xml_api::XmlImportOutcome::Exact,
            "{:?}",
            kept.problems
        );
        let ids = inserted(&credit_note);
        assert_eq!(row(RECEIVED, ids[RECEIVED][0]).await["Type code"], "381");
        let line = row("invoice_lines", ids["invoice_lines"][0]).await;
        assert_eq!(line["Item"], "Returned chair");
        let payment = row(
            "invoice_payments",
            ids["invoice_payments"][0],
        )
        .await;
        assert!(!payment["Due date"].is_empty());

        // Peppol wants every amount in the document currency.
        let mixed = FULL_INVOICE
            .replace("<cbc:ID>INV-7</cbc:ID>", "<cbc:ID>INV-8</cbc:ID>")
            .replace(
                r#"<cbc:PrepaidAmount currencyID="EUR">"#,
                r#"<cbc:PrepaidAmount currencyID="USD">"#,
            );
        let mixed = import(RECEIVED_INVOICE, mixed).await;
        let kept = mixed.import.as_ref().unwrap();
        assert_eq!(kept.outcome(), xml_api::XmlImportOutcome::Partial);
        assert_eq!(kept.problems.len(), 1);
        assert_eq!(
            kept.problems[0].path,
            "cac:LegalMonetaryTotal/cbc:PrepaidAmount/@currencyID"
        );
        assert_eq!(kept.problems[0].expected, "EUR");
    }

    /// Talks to the public SAPI-SK test service the way a customer would: the
    /// listed provider, nothing else configured. Run with `--ignored`.
    #[sqlx::test(migrations = false)]
    #[ignore = "reaches https://www.sapi-sk.sk"]
    async fn the_sapi_sk_test_service_answers(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &["xml", "einvoicing"]).await;
        build_preset(&db).await;
        let provider = crate::modules::einvoicing::providers::all()
            .into_iter()
            .find(|provider| !provider.test_credentials.is_empty())
            .unwrap();
        let seller = provider.test_participant_id.split_once(':').unwrap().1;
        let invoice = fill_invoice(&db, PROFILE, seller).await;
        service::put_channel(
            &db,
            api::Channel {
                profile_name: PROFILE.into(),
                name: CHANNEL.into(),
                format: FORMAT.into(),
                mapping: MAPPING.into(),
                endpoint: provider.endpoint.clone(),
                protocol: provider.protocol,
                credentials: provider.test_credentials.clone(),
                participant_id: provider.test_participant_id.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let tested = service::test_channel(&db, PROFILE, CHANNEL).await.unwrap();
        println!(
            "test: token {} s, inbox readable {}",
            tested.token_seconds, tested.inbox_readable
        );
        assert!(tested.inbox_readable);

        let sent = service::send_document(
            &db,
            &api::SendDocumentRequest {
                profile_name: PROFILE.into(),
                channel: CHANNEL.into(),
                record_id: invoice,
                document_revision: None,
                resend: false,
                correction_review_sha256: String::new(),
                archive: false,
            },
            None,
            date(2027, 1, 10),
        )
        .await
        .unwrap();
        let delivery = sent.delivery.unwrap();
        println!(
            "send: {} {} {}",
            delivery.http_status, delivery.provider_document_id, delivery.response
        );
        assert_eq!(delivery.status, api::DeliveryStatus::Accepted as i32);
        assert!(!delivery.provider_document_id.is_empty());

        let received = service::receive_documents(
            &db,
            writer.actor,
            true,
            &api::ReceiveDocumentsRequest {
                profile_name: PROFILE.into(),
                channel: CHANNEL.into(),
                archive: false,
            },
        )
        .await
        .unwrap();
        println!(
            "receive: {} kept, failures {:?}",
            received.documents.len(),
            received
                .failures
                .iter()
                .map(|failure| (&failure.provider_document_id, &failure.error))
                .collect::<Vec<_>>()
        );

        // The test service lists sample documents by their invoice numbers
        // but hands them over by ids its seeding helper gives out.
        let seeded = reqwest::Client::new()
            .post("https://www.sapi-sk.sk/api/seed-demo")
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        let seeded: serde_json::Value = serde_json::from_str(&seeded).unwrap();
        let id = seeded["documents"]["ids"][0].as_str().unwrap().to_string();
        let credentials = provider.test_credentials.clone().into_iter().collect();
        let headers = std::collections::BTreeMap::new();
        let sapi =
            digital_postman::Provider::sapi(&provider.endpoint, &credentials, &headers);
        let (metadata, xml) = sapi
            .fetch(&provider.test_participant_id, &id)
            .await
            .unwrap();
        println!(
            "fetch {id}: {} from {}",
            metadata["documentId"], metadata["senderParticipantId"]
        );
        assert!(crate::modules::xml::parse(&xml).is_ok());
        sapi.acknowledge(&provider.test_participant_id, &id)
            .await
            .unwrap();
        println!("acknowledged {id}");
    }

    /// The preset's channel posting to a plain HTTP endpoint.
    async fn http_channel(db: &DatabaseContext, answer: &'static str) {
        let (url, _request) = endpoint(answer).await;
        service::put_channel(
            db,
            api::Channel {
                profile_name: PROFILE.into(),
                name: CHANNEL.into(),
                format: FORMAT.into(),
                mapping: MAPPING.into(),
                endpoint: url,
                protocol: api::Protocol::HttpPost as i32,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }

    #[sqlx::test(migrations = false)]
    async fn outgoing_correction_reviews_the_payment_provider_separately_from_the_iban(pool: sqlx::PgPool) {
        let (db, _) = setup(&pool, &["xml", "einvoicing"]).await;
        build_preset(&db).await;
        let (endpoint, _) = sapi_stub(Box::new(access_point)).await;
        service::put_channel(&db, outgoing_sapi_channel(endpoint)).await.unwrap();
        let today = date(2027, 1, 10);
        let original = fill_document_with_provider(
            &db, PROFILE, "2020123456", "30.00", "FA-2027-0001", None, "SUBASKBX",
        ).await;
        let sent = service::send_document(&db, &api::SendDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id: original, ..Default::default()
        }, None, today).await.unwrap();
        assert_eq!(sent.delivery.unwrap().status(), api::DeliveryStatus::Accepted);

        let correction = fill_document_with_provider(
            &db, PROFILE, "2020123456", "30.00", "FIX-BANK", Some("FA-2027-0001"), "0200",
        ).await;
        let preview = service::check_document(&db, &api::CheckDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id: correction, ..Default::default()
        }, today).await.unwrap();
        assert!(preview.can_send, "{:?}", preview.issues);
        assert!(preview.xml.contains("<cbc:ID>SK3112000000198742637541</cbc:ID>"));
        assert!(preview.xml.contains("<cbc:ID>0200</cbc:ID>"));
        let changes = preview.correction.unwrap().changes;
        let payment = changes.iter().filter(|change| change.payment_sensitive).collect::<Vec<_>>();
        assert_eq!(payment.len(), 1);
        assert_eq!(payment[0].path,
            "Invoice/cac:PaymentMeans/cac:PayeeFinancialAccount/cac:FinancialInstitutionBranch/cbc:ID");
        assert_eq!(payment[0].before, "SUBASKBX");
        assert_eq!(payment[0].after, "0200");
    }

    #[sqlx::test(migrations = false)]
    async fn standalone_correction_requires_a_review_of_the_exact_original_and_changes(pool: sqlx::PgPool) {
        use super::super::review::Sources;

        let (db, _) = setup(&pool, &["xml", "einvoicing"]).await;
        build_preset(&db).await;
        let (endpoint, _) = sapi_stub(Box::new(access_point)).await;
        service::put_channel(&db, outgoing_sapi_channel(endpoint)).await.unwrap();
        let today = date(2027, 1, 10);
        let original = fill_invoice(&db, PROFILE, "2020123456").await;
        let correction = fill_document(&db, PROFILE, "2020123456", "30.00", "FIX-1", Some("FA-2027-0001")).await;
        let check = |id| api::CheckDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id: id, ..Default::default()
        };
        let send = |id, hash: &str| api::SendDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id: id, resend: true,
            correction_review_sha256: hash.into(), ..Default::default()
        };
        // A live original row alone is not evidence.
        let missing = service::check_document(&db, &check(correction), today).await.unwrap();
        assert!(!missing.can_send && missing.correction.is_none() && missing.review_sha256.is_empty());
        let sent = service::send_document(&db, &send(original, ""), None, today).await.unwrap();
        let source = sent.delivery.unwrap();
        assert_eq!(source.status(), api::DeliveryStatus::Accepted);
        let (schema_id, table_id, key, tables): (i64, i64, String, Vec<i64>) = sqlx::query_as(
            "SELECT schema_id, source_table_id, invoice_number_key, source_table_ids
             FROM einvoicing_deliveries WHERE id = $1",
        ).bind(source.id).fetch_one(&pool).await.unwrap();
        let mut connection = db.acquire().await.unwrap();
        for sources in [
            Sources { schema_id, table_id, record_id: original, tables: &tables },
            Sources { schema_id, table_id, record_id: correction, tables: &[table_id] },
            Sources { schema_id: -1, table_id, record_id: correction, tables: &tables },
        ] {
            assert!(storage::original_invoice(&mut connection, &sources, &key, None).await.unwrap().is_none());
        }
        drop(connection);
        let prior = service::check_document(&db, &check(correction), today).await.unwrap();
        assert!(prior.can_send, "{:?}", prior.issues);
        http_channel(&db, "202 Accepted").await;
        let direct = service::check_document(&db, &check(correction), today).await.unwrap();
        assert!(!direct.can_send && direct.correction.is_some());
        assert!(direct.review_sha256.is_empty());
        let provider_required = crate::i18n::text("server-invoice-provider-required");
        assert!(direct.issues.iter().any(|issue| issue.message == provider_required
            && issue.severity() == api::Severity::Error));
        let bypass = service::send_document(&db, &send(correction, &direct.review_sha256), None, today).await.unwrap();
        assert!(bypass.delivery.is_none());
        assert_eq!(bypass.check.unwrap().issues, direct.issues);

        // The provider must still accept the exact reviewed XML. A rejected
        // validation does not reserve a number or consume a submission key.
        let (endpoint, seen) = sapi_stub(Box::new(|request, earlier| {
            if request.path == "/sapi/document/validate" && !earlier.iter().any(|old| old.path == request.path) {
                return (200, r#"{"valid":false}"#.into());
            }
            access_point(request, earlier)
        })).await;
        service::put_channel(&db, outgoing_sapi_channel(endpoint)).await.unwrap();
        let preview = service::check_document(&db, &check(correction), today).await.unwrap();
        assert!(preview.can_send, "{:?}", preview.issues);
        assert!(preview.xml.contains("<cbc:InvoiceTypeCode>384</cbc:InvoiceTypeCode>"));
        assert_eq!(preview.review_sha256.len(), 64);
        let diff = preview.correction.unwrap();
        assert_eq!(diff.original_number, "FA-2027-0001");
        assert_eq!(diff.original_issue_date, "2027-01-05");
        assert_eq!(diff.original_xml_sha256, crate::digest::sha256_hex(EXPECTED.as_bytes()));
        assert_eq!(diff.changes.len(), 1);
        assert_eq!(diff.changes[0].before, "PO-77");
        assert_eq!(diff.changes[0].after, "PO-78");
        assert_ne!(prior.review_sha256, preview.review_sha256);
        for invalid in [send(correction, ""), send(correction, &prior.review_sha256), send(original, &preview.review_sha256)] {
            let blocked = service::send_document(&db, &invalid, None, today).await.unwrap();
            assert!(blocked.delivery.is_none() && !blocked.check.unwrap().can_send);
        }
        assert!(seen.lock().unwrap().is_empty());
        let reviewed = send(correction, &preview.review_sha256);
        let rejected = service::send_document(&db, &reviewed, None, today).await.unwrap();
        assert!(rejected.delivery.is_none() && !rejected.check.unwrap().can_send);
        assert!(service::list_deliveries(&db, PROFILE, CHANNEL, correction).await.unwrap().is_empty());
        let result = service::send_document(&db, &reviewed, None, today).await.unwrap();
        let delivery = result.delivery.unwrap();
        assert_eq!(delivery.status(), api::DeliveryStatus::Accepted);
        let (payload, linked): (String, String) = sqlx::query_as(
            "SELECT xml, corrects_xml_sha256 FROM einvoicing_deliveries WHERE id = $1",
        ).bind(delivery.id).fetch_one(&pool).await.unwrap();
        assert_eq!(payload, preview.xml);
        assert_eq!(linked, diff.original_xml_sha256);
        assert!(service::send_document(&db, &reviewed, None, today).await.unwrap().delivery.is_none());
        {
            let log = seen.lock().unwrap();
            let validated: Vec<_> = log.iter().filter(|request| request.path == "/sapi/document/validate").collect();
            assert_eq!(validated.len(), 2);
            assert!(validated.iter().all(|request| request.body == payload));
            assert_eq!(log.iter().filter(|request| request.path == "/sapi/document/send").count(), 1);
            let submitted: serde_json::Value = serde_json::from_str(&log.last().unwrap().body).unwrap();
            assert_eq!(submitted["payload"], payload);
        }
        // A later mapping edit cannot make an already submitted correction
        // eligible for ordinary automatic posting under that same source ID.
        let mut remapped = peppol_mapping(PROFILE);
        remapped.nodes.iter_mut().find(|node| node.path == "cbc:InvoiceTypeCode").unwrap().column.clear();
        crate::modules::xml::service::put_mapping(&db, remapped).await.unwrap();
        let mut tx = db.begin().await.unwrap();
        let error = super::super::nonfinancial_correction(&mut tx, schema_id, table_id, correction, None).await.unwrap_err();
        assert_eq!(error.message(), crate::i18n::text("server-correction-reclassified"));
        tx.rollback().await.unwrap();
        crate::modules::xml::service::put_mapping(&db, peppol_mapping(PROFILE)).await.unwrap();

        // An ordinary invoice cannot reuse the same pair's correction number.
        let conflict = fill_document(&db, PROFILE, "2020123456", "30.00", "FIX-1", None).await;
        assert!(!service::check_document(&db, &check(conflict), today).await.unwrap().can_send);
        let unrelated = fill_document(&db, PROFILE, "2020123457", "30.00", "FIX-1", None).await;
        let wrong_sender = service::check_document(&db, &check(unrelated), today).await.unwrap();
        assert!(!wrong_sender.can_send);
        assert!(wrong_sender.issues.iter().any(|issue| issue.path == CHANNEL
            && issue.severity() == api::Severity::Error
            && issue.message.contains("0245:2020123457") && issue.message.contains("0245:2020123456")));
        let mut other = outgoing_sapi_channel("https://sender.invalid/sapi".into());
        other.name = "Other participant".into();
        other.participant_id = "0245:2020123457".into();
        let other = service::put_channel(&db, other).await.unwrap();
        let matching = api::CheckDocumentRequest { channel: other.name, ..check(unrelated) };
        assert!(service::check_document(&db, &matching, today).await.unwrap().can_send);
        let reused = fill_document(&db, PROFILE, "2020123456", "30.00", "FA-2027-0001", Some("OTHER")).await;
        let checked = service::check_document(&db, &check(reused), today).await.unwrap();
        assert!(checked.issues.iter().any(|issue| issue.message == crate::i18n::text("server-correction-number")));

        let (endpoint, _) = sapi_stub(Box::new(access_point)).await;
        service::put_channel(&db, outgoing_sapi_channel(endpoint)).await.unwrap();
        let second = fill_invoice(&db, PROFILE, "2020123456").await;
        let sent = service::send_document(&db, &send(second, ""), None, today).await.unwrap();
        assert_eq!(sent.delivery.unwrap().status(), api::DeliveryStatus::Accepted);
        let ambiguous = fill_document(&db, PROFILE, "2020123456", "30.00", "FIX-2", Some("FA-2027-0001")).await;
        let checked = service::check_document(&db, &check(ambiguous), today).await.unwrap();
        assert!(!checked.can_send && checked.correction.is_none());
    }

    #[sqlx::test(migrations = false)]
    async fn archive_failure_preserves_provider_acceptance_and_retry_never_sends(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        let invoice = fill_invoice(&db, PROFILE, "2020123456").await;
        let (endpoint, seen) = sapi_stub(Box::new(access_point)).await;
        service::put_channel(&db, outgoing_sapi_channel(endpoint)).await.unwrap();
        // Simulate an archive storage outage after the provider has received the XML.
        sqlx::query("ALTER TABLE legal_archive ADD CONSTRAINT archive_unavailable CHECK (FALSE) NOT VALID")
            .execute(&pool).await.unwrap();
        let send = api::SendDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id: invoice,
            archive: true, ..Default::default()
        };
        let response = service::send_document(&db, &send, Some(writer.actor), date(2027, 1, 10)).await.unwrap();
        let delivery = response.delivery.unwrap();
        assert_eq!(delivery.status(), api::DeliveryStatus::Accepted);
        assert_eq!(delivery.provider_document_id, "doc_1");
        assert!(delivery.archive_requested && delivery.archive_id.is_none());
        let listed = service::list_deliveries(&db, PROFILE, CHANNEL, invoice).await.unwrap();
        assert_eq!(listed, vec![delivery.clone()]);
        sqlx::query("ALTER TABLE legal_archive DROP CONSTRAINT archive_unavailable").execute(&pool).await.unwrap();
        let archived = archive::archive_delivery(&db, PROFILE, delivery.id, Some(writer.actor)).await.unwrap();
        let again = archive::archive_delivery(&db, PROFILE, delivery.id, Some(writer.actor)).await.unwrap();
        assert_eq!(archived.archive_id, again.archive_id);
        assert_eq!(seen.lock().unwrap().iter().filter(|request| request.path == "/sapi/document/send").count(), 1);
    }

    /// A document sent without the archive is archived afterwards exactly as
    /// it went out, and only once.
    #[sqlx::test(migrations = false)]
    async fn an_accepted_delivery_is_archived_afterwards(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        let invoice = fill_invoice(&db, PROFILE, "2020123456").await;
        private_invoice_contract(&db, PROFILE).await;
        http_channel(&db, "202 Accepted").await;
        let send = api::SendDocumentRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
            record_id: invoice,
            document_revision: None,
            resend: false,
            correction_review_sha256: String::new(),
            archive: false,
        };
        let sent = service::send_document(&db, &send, None, date(2027, 1, 10))
            .await
            .unwrap();
        assert_eq!(sent.archive_id, None);
        let delivery = sent.delivery.unwrap();
        assert_eq!(delivery.status, api::DeliveryStatus::Accepted as i32);
        let (xml, archive_id) = kept_delivery(&pool, delivery.id).await;
        assert_eq!(archive_id, None);
        let original = service::list_channels(&db, PROFILE).await.unwrap().remove(0);
        http_channel(&db, "400 Bad Request").await;

        let archived = archive::archive_delivery(&db, PROFILE, delivery.id, Some(writer.actor))
            .await
            .unwrap();
        assert!(!archived.already_archived);
        let entry =
            crate::modules::legal_archive::service::get_entry(&db, PROFILE, archived.archive_id)
                .await
                .unwrap();
        assert_eq!(entry.content, xml.as_bytes());
        assert_eq!(entry.media_type, "application/xml");
        assert_eq!(entry.title, format!("{CHANNEL} {invoice}"));
        assert_eq!(entry.source.unwrap().table_name, "einvoices");
        assert_eq!(entry.archived_by, writer.actor.to_string());
        let metadata: serde_json::Value = serde_json::from_str(&entry.metadata_json).unwrap();
        assert_eq!(metadata["delivery_id"], delivery.id);
        assert_eq!(metadata["http_status"], 202);
        assert_eq!(metadata["protocol"], "http_post");
        assert_eq!(metadata["endpoint"], original.endpoint);
        assert_eq!(
            kept_delivery(&pool, delivery.id).await,
            (xml, Some(archived.archive_id))
        );

        let again = archive::archive_delivery(&db, PROFILE, delivery.id, Some(writer.actor))
            .await
            .unwrap();
        assert_eq!(again.archive_id, archived.archive_id);
        assert!(again.already_archived);
    }

    /// Only a document the endpoint accepted is archived afterwards.
    #[sqlx::test(migrations = false)]
    async fn only_accepted_deliveries_are_archived(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        let mut connection = db.acquire().await.unwrap();
        let schema_id = service::require_enabled(&mut connection, PROFILE)
            .await
            .unwrap();
        let channel = storage::load_channel(&mut connection, schema_id, CHANNEL)
            .await
            .unwrap();
        let storage::Reservation { id: pending, .. } = storage::begin_delivery(
            &mut connection,
            storage::BeginDelivery {
                evidence: Default::default(),
                channel: &channel,
                schema_id,
                table_id: channel.table_id,
                source_table_ids: &[channel.table_id],
                request_sha256: "sapi",
                revision: None,
                record_id: 1,
                xml: EXPECTED,
                document_sha256: &crate::digest::sha256_hex(EXPECTED.as_bytes()),
                archive_requested: false,
            },
        )
        .await
        .unwrap()
        .unwrap();
        drop(connection);
        let error = archive::archive_delivery(&db, PROFILE, pending, Some(writer.actor))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);

        let mut connection = db.acquire().await.unwrap();
        storage::finish_delivery(
            &mut connection,
            storage::FinishDelivery {
                id: pending,
                status: storage::DeliveryStatus::Rejected,
                http_status: 400,
                response: "400 Bad Request",
                provider_document_id: "",
            },
        )
        .await
        .unwrap();
        drop(connection);
        let error = archive::archive_delivery(&db, PROFILE, pending, Some(writer.actor))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            kept_delivery(&pool, pending).await,
            (EXPECTED.to_string(), None)
        );
        let error = archive::archive_delivery(&db, PROFILE, pending + 1, Some(writer.actor))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::NotFound);
    }

    /// The archive entry a received document keeps.
    async fn inbox_archive(pool: &sqlx::PgPool, id: i64) -> Option<i64> {
        sqlx::query_scalar("SELECT archive_id FROM e_inbox WHERE id = $1")
            .bind(id)
            .fetch_one(pool)
            .await
            .unwrap()
    }

    /// A document received without the archive is archived afterwards
    /// exactly as it came in, once it is settled, and only once.
    #[sqlx::test(migrations = false)]
    async fn a_settled_inbox_entry_is_archived_afterwards(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        let mut connection = db.acquire().await.unwrap();
        let schema_id = service::require_enabled(&mut connection, PROFILE)
            .await
            .unwrap();
        let channel = storage::load_channel(&mut connection, schema_id, CHANNEL)
            .await
            .unwrap();
        let routing = listed("in-1");
        storage::keep_received(
            &mut connection,
            storage::NewReceived {
                schema_id,
                channel_id: channel.id,
                actor: writer.actor,
                receiver: "0245:2020654321",
                provider_document_id: "in-1",
                metadata: &routing,
                xml: EXPECTED,
                archive: false,
            },
        )
        .await
        .unwrap();
        let storage::Progress::Kept(id) =
            storage::received_progress(&mut connection, channel.id, "in-1")
                .await
                .unwrap()
        else {
            panic!("the received document was not kept");
        };
        drop(connection);
        let error = archive::archive_inbox_entry(&db, PROFILE, id, Some(writer.actor))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);

        let mut connection = db.begin().await.unwrap();
        storage::settle_received(
            &mut connection,
            storage::Settled {
                schema_id,
                channel_id: channel.id,
                id,
                xml_sha256: &crate::digest::sha256_hex(EXPECTED.as_bytes()),
                review: super::super::incoming_snapshot::Sealed::new(
                    &crate::digest::sha256_hex(EXPECTED.as_bytes()), Some(incoming_invoice::parse(EXPECTED).unwrap()), "", None,
                ).unwrap(),
                archive_id: None,
            },
        )
        .await
        .unwrap();
        connection.commit().await.unwrap();
        assert_eq!(inbox_archive(&pool, id).await, None);

        let archived = archive::archive_inbox_entry(&db, PROFILE, id, Some(writer.actor))
            .await
            .unwrap();
        assert!(!archived.already_archived);
        let entry =
            crate::modules::legal_archive::service::get_entry(&db, PROFILE, archived.archive_id)
                .await
                .unwrap();
        assert_eq!(entry.content, EXPECTED.as_bytes());
        assert_eq!(entry.media_type, "application/xml");
        assert_eq!(entry.title, format!("{CHANNEL} FA-2027-0001"));
        let source = entry.source.unwrap();
        assert_eq!(source.table_name, "e_inbox");
        assert_eq!(source.record_id, id);
        assert_eq!(entry.archived_by, writer.actor.to_string());
        let metadata: serde_json::Value = serde_json::from_str(&entry.metadata_json).unwrap();
        assert_eq!(metadata["direction"], "received");
        assert_eq!(metadata["provider_document_id"], "in-1");
        assert_eq!(metadata["routing"], routing);
        assert_eq!(inbox_archive(&pool, id).await, Some(archived.archive_id));

        let again = archive::archive_inbox_entry(&db, PROFILE, id, Some(writer.actor))
            .await
            .unwrap();
        assert_eq!(again.archive_id, archived.archive_id);
        assert!(again.already_archived);
    }
}
