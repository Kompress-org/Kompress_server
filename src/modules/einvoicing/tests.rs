use common::proto::komp_ac::einvoicing as api;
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
        .check(&parse(xml).unwrap(), today)
        .issues
        .into_iter()
        .map(|issue| (issue.severity, issue.path))
        .collect()
}

#[test]
fn rules_check_every_occurrence_and_the_deadline() {
    let format = Format::from_proto(&small_format()).unwrap();
    let checked = format.check(&parse(DOCUMENT).unwrap(), date(2027, 1, 20));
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
    assert_eq!(late.last().unwrap(), &(Severity::Warning, "cbc:Delivered".to_string()));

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
    useless.rules.push(rule("cbc:Note", false, &[], api::Severity::Error));
    let mut no_severity = small_format();
    no_severity.rules.push(rule("cbc:Note", true, &[], api::Severity::Unspecified));
    let mut undeclared = small_format();
    undeclared.rules.push(rule("x:Note", true, &[], api::Severity::Error));
    let mut negative = small_format();
    negative.deadline_days = -1;
    for format in [useless, no_severity, undeclared, negative] {
        assert!(Format::from_proto(&format).is_err());
    }
    let format = Format::from_proto(&small_format()).unwrap();
    assert_eq!(format.to_proto(), small_format());
}

mod database {
    use std::collections::HashMap;

    use common::proto::komp_ac::einvoicing as api;
    use common::proto::komp_ac::table_definition as td;
    use common::proto::komp_ac::tables_data::PostTableDataRequest;
    use common::proto::komp_ac::xml as xml_api;
    use jiff::civil::date;
    use prost_types::{Value, value::Kind};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::sync::{mpsc, oneshot};

    use crate::db::DatabaseContext;
    use crate::modules::einvoicing::{presets, service};
    use crate::modules::xml::tests::database::{PROFILE, create_table, setup};

    const UBL: &str = "urn:oasis:names:specification:ubl:schema:xsd:Invoice-2";
    const CAC: &str = "urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2";
    const CBC: &str = "urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2";
    const FORMAT: &str = "Peppol BIS Billing 3.0 (SK eFaktúra)";
    const MAPPING: &str = "Peppol invoice";
    const CHANNEL: &str = "eFaktúra";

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
        vec![
            linked(&path("cbc:EndpointID"), via, "Electronic address", ""),
            linked(&path("cbc:EndpointID/@schemeID"), via, "Electronic address scheme", "0245"),
            linked(&path("cac:PostalAddress/cbc:StreetName"), via, "Street", ""),
            linked(&path("cac:PostalAddress/cbc:CityName"), via, "City", ""),
            linked(&path("cac:PostalAddress/cbc:PostalZone"), via, "Postal code", ""),
            linked(&path("cac:PostalAddress/cac:Country/cbc:IdentificationCode"), via, "Country", ""),
            linked(&path("cac:PartyTaxScheme/cbc:CompanyID"), via, "VAT ID", ""),
            constant(&path("cac:PartyTaxScheme/cac:TaxScheme/cbc:ID"), "VAT"),
            linked(&path("cac:PartyLegalEntity/cbc:RegistrationName"), via, "Name", ""),
            linked(&path("cac:PartyLegalEntity/cbc:CompanyID"), via, "Registration ID", ""),
        ]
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
            linked(&format!("{path}/@currencyID"), "Invoice", "Currency code", "EUR"),
        ]
    }

    fn peppol_mapping(profile: &str) -> xml_api::XmlMapping {
        let mut nodes = vec![
            constant(
                "cbc:CustomizationID",
                "urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:billing:3.0",
            ),
            constant("cbc:ProfileID", "urn:fdc:peppol.eu:2017:poacc:billing:01:1.0"),
            node("cbc:ID", "Number"),
            node("cbc:IssueDate", "Issue date"),
            node("cbc:DueDate", "Due date"),
            with_default("cbc:InvoiceTypeCode", "Type code", "380"),
            node("cbc:Note", "Note"),
            with_default("cbc:DocumentCurrencyCode", "Currency code", "EUR"),
            node("cbc:BuyerReference", "Buyer reference"),
        ];
        nodes.extend(party("AccountingSupplierParty", "Seller"));
        nodes.extend(party("AccountingCustomerParty", "Buyer"));
        nodes.extend([
            node("cac:Delivery/cbc:ActualDeliveryDate", "Delivery date"),
            with_default("cac:PaymentMeans/cbc:PaymentMeansCode", "Payment means", "30"),
            node("cac:PaymentMeans/cbc:PaymentID", "Payment ID"),
            node("cac:PaymentMeans/cac:PayeeFinancialAccount/cbc:ID", "IBAN"),
        ]);
        nodes.extend(amount("cac:TaxTotal/cbc:TaxAmount", "Tax total"));
        nodes.push(repeat("cac:TaxTotal/cac:TaxSubtotal", "einvoice_vat", "Invoice"));
        nodes.extend(line_amount("cac:TaxTotal/cac:TaxSubtotal/cbc:TaxableAmount", "Taxable amount"));
        nodes.extend(line_amount("cac:TaxTotal/cac:TaxSubtotal/cbc:TaxAmount", "Tax amount"));
        nodes.extend([
            node("cac:TaxTotal/cac:TaxSubtotal/cac:TaxCategory/cbc:ID", "VAT category"),
            node("cac:TaxTotal/cac:TaxSubtotal/cac:TaxCategory/cbc:Percent", "VAT rate"),
            constant("cac:TaxTotal/cac:TaxSubtotal/cac:TaxCategory/cac:TaxScheme/cbc:ID", "VAT"),
        ]);
        nodes.extend(amount("cac:LegalMonetaryTotal/cbc:LineExtensionAmount", "Line total"));
        nodes.extend(amount("cac:LegalMonetaryTotal/cbc:TaxExclusiveAmount", "Tax exclusive total"));
        nodes.extend(amount("cac:LegalMonetaryTotal/cbc:TaxInclusiveAmount", "Tax inclusive total"));
        nodes.extend(amount("cac:LegalMonetaryTotal/cbc:PayableAmount", "Payable amount"));
        nodes.extend([
            repeat("cac:InvoiceLine", "einvoice_lines", "Invoice"),
            node("cac:InvoiceLine/cbc:ID", "Line ID"),
            node("cac:InvoiceLine/cbc:InvoicedQuantity", "Quantity"),
            with_default("cac:InvoiceLine/cbc:InvoicedQuantity/@unitCode", "Unit", "C62"),
        ]);
        nodes.extend(line_amount("cac:InvoiceLine/cbc:LineExtensionAmount", "Line amount"));
        nodes.extend([
            node("cac:InvoiceLine/cac:Item/cbc:Name", "Item"),
            node("cac:InvoiceLine/cac:Item/cac:ClassifiedTaxCategory/cbc:ID", "VAT category"),
            node("cac:InvoiceLine/cac:Item/cac:ClassifiedTaxCategory/cbc:Percent", "VAT rate"),
            constant("cac:InvoiceLine/cac:Item/cac:ClassifiedTaxCategory/cac:TaxScheme/cbc:ID", "VAT"),
        ]);
        nodes.extend(line_amount("cac:InvoiceLine/cac:Price/cbc:PriceAmount", "Unit price"));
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

    fn peppol_format() -> api::Format {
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
            super::rule("cbc:InvoiceTypeCode", false, &["380", "383", "384", "386", "389"], Warning),
            required("cbc:DocumentCurrencyCode"),
            api::Rule {
                message: "Peppol needs a buyer reference or an order reference".into(),
                ..super::rule("cbc:BuyerReference", true, &[], Warning)
            },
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
            rules.push(api::Rule {
                message: "Slovak participants are addressed by DIČ under scheme 0245".into(),
                ..super::rule(&format!("cac:{party}/cac:Party/cbc:EndpointID/@schemeID"), false, &["0245"], Warning)
            });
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
        rules.push(super::rule("cac:TaxTotal/cac:TaxSubtotal/cac:TaxCategory/cbc:ID", false, &categories, Error));
        rules.push(super::rule("cac:InvoiceLine/cac:Item/cac:ClassifiedTaxCategory/cbc:ID", false, &categories, Error));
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

    /// Builds the SK eFaktúra setup through the generic APIs only. The bundled
    /// preset is this profile's blueprint.
    async fn build_preset(db: &DatabaseContext) {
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
                ("Type code", "text"),
                ("Currency code", "text"),
                ("Buyer reference", "text"),
                ("Note", "text"),
                ("Seller", "link(einvoice_parties)"),
                ("Buyer", "link(einvoice_parties)"),
                ("Payment means", "text"),
                ("IBAN", "text"),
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
                endpoint: String::new(),
                headers: HashMap::from([("authorization".to_string(), String::new())]),
            },
        )
        .await
        .unwrap();
    }

    async fn export_blueprint(db: &DatabaseContext, profile: &str) -> String {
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

    async fn import_blueprint(db: &DatabaseContext, profile: &str, json: &str, actor: uuid::Uuid) {
        let plan = crate::table_definition::plan_profile_blueprint_import(
            db,
            td::PlanProfileBlueprintImportRequest {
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
                target_profile_name: profile.into(),
                blueprint_json: json.into(),
                expected_plan_sha256: plan.plan_sha256,
            },
            actor,
        )
        .await
        .unwrap();
    }

    /// The bundled preset is exactly what the recipe builds. Run with
    /// `UPDATE_EINVOICING_PRESETS=1` to rewrite it after changing the recipe.
    #[sqlx::test(migrations = false)]
    async fn the_bundled_preset_is_the_recipe(pool: sqlx::PgPool) {
        let (db, _) = setup(&pool, &["xml", "einvoicing"]).await;
        build_preset(&db).await;
        let mut exported: serde_json::Value =
            serde_json::from_str(&export_blueprint(&db, PROFILE).await).unwrap();
        exported["source_profile"] = "sk_efaktura".into();
        if std::env::var_os("UPDATE_EINVOICING_PRESETS").is_some() {
            std::fs::write(
                concat!(env!("CARGO_MANIFEST_DIR"), "/src/modules/einvoicing/presets/sk_efaktura_peppol_bis3.json"),
                format!("{}\n", serde_json::to_string_pretty(&exported).unwrap()),
            )
            .unwrap();
            return;
        }
        let bundled: serde_json::Value = serde_json::from_str(presets::SK_EFAKTURA).unwrap();
        assert_eq!(exported, bundled);
    }

    async fn insert(db: &DatabaseContext, profile: &str, table: &str, values: &[(&str, &str)]) -> i64 {
        let (indexer, _receiver) = mpsc::channel(64);
        crate::tables_data::post_table_data(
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
                            Value {
                                kind: Some(Kind::StringValue(value.to_string())),
                            },
                        )
                    })
                    .collect(),
            },
            &indexer,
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

    const EXPECTED: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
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

    /// A customer imports the bundled preset into an empty profile, fills in
    /// an invoice, checks it and sends it. Nothing in the module knows UBL.
    #[sqlx::test(migrations = false)]
    async fn the_preset_sends_an_efaktura(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &[]).await;
        let customer = "customer";
        import_blueprint(&db, customer, presets::SK_EFAKTURA, writer.actor).await;

        let seller = insert_party(
            &db,
            customer,
            ["Dodávateľ s.r.o.", "12345678", "2020123456", "SK2020123456", "Hlavná 1", "Bratislava", "81101", "SK", "2020123456"],
        )
        .await;
        let buyer = insert_party(
            &db,
            customer,
            ["Odberateľ a.s.", "87654321", "2020654321", "", "Dlhá 2", "Košice", "04001", "SK", "2020654321"],
        )
        .await;
        let invoice = insert(
            &db,
            customer,
            "einvoices",
            &[
                ("Number", "FA-2027-0001"),
                ("Issue date", "2027-01-05"),
                ("Due date", "2027-01-19"),
                ("Delivery date", "2027-01-05"),
                ("Buyer reference", "PO-77"),
                ("Seller", &seller.to_string()),
                ("Buyer", &buyer.to_string()),
                ("IBAN", "SK3112000000198742637541"),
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
            ["2", "Travel", "1", "", "30.00", "30.00"],
        ] {
            insert(
                &db,
                customer,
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
            &db,
            customer,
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

        let checked = service::check_document(&db, customer, CHANNEL, invoice, date(2027, 1, 10))
            .await
            .unwrap();
        assert_eq!(checked.xml, EXPECTED);
        assert!(checked.issues.is_empty(), "{:?}", checked.issues);
        assert_eq!(checked.due_date, "2027-01-20");
        assert!(checked.can_send);
        let late = service::check_document(&db, customer, CHANNEL, invoice, date(2027, 1, 21))
            .await
            .unwrap();
        assert!(late.can_send);
        assert_eq!(late.issues.len(), 1);

        // The imported channel has no endpoint and an empty secret yet.
        let send = api::SendDocumentRequest {
            profile_name: customer.into(),
            channel: CHANNEL.into(),
            record_id: invoice,
            resend: false,
            archive: false,
        };
        let error = service::send_document(&db, &send, None, date(2027, 1, 10))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        let (url, request) = endpoint("202 Accepted").await;
        let configure = |endpoint: &str, headers: HashMap<String, String>| api::Channel {
            profile_name: customer.into(),
            name: CHANNEL.into(),
            format: FORMAT.into(),
            mapping: MAPPING.into(),
            endpoint: endpoint.into(),
            headers,
        };
        service::put_channel(
            &db,
            configure(&url, HashMap::from([("Authorization".into(), "Bearer secret".into())])),
        )
        .await
        .unwrap();
        // Clients send empty values to keep the stored secret, and never see it.
        let listed = service::put_channel(
            &db,
            configure(&url, HashMap::from([("authorization".into(), String::new())])),
        )
        .await
        .unwrap();
        assert_eq!(listed.headers["authorization"], "");

        let sent = service::send_document(&db, &send, None, date(2027, 1, 10))
            .await
            .unwrap();
        let delivery = sent.delivery.unwrap();
        assert_eq!(delivery.status, api::DeliveryStatus::Accepted as i32);
        assert_eq!(delivery.http_status, 202);
        assert_eq!(delivery.response, "202 Accepted");
        assert_eq!(delivery.document_sha256, crate::digest::sha256_hex(EXPECTED.as_bytes()));
        let request = request.await.unwrap();
        assert!(request.starts_with("POST /documents HTTP/1.1"), "{request}");
        assert!(request.contains("authorization: Bearer secret"), "{request}");
        assert!(request.ends_with(EXPECTED), "{request}");

        // A second send needs an explicit resend.
        let again = service::send_document(&db, &send, None, date(2027, 1, 10))
            .await
            .unwrap();
        assert!(again.delivery.is_none());
        assert!(again.check.unwrap().already_sent);
        let deliveries = service::list_deliveries(&db, customer, CHANNEL, invoice)
            .await
            .unwrap();
        assert_eq!(deliveries.len(), 1);

        // Resending records every outcome: refused, down, unreachable.
        let keep = || HashMap::from([("authorization".to_string(), String::new())]);
        let resend = api::SendDocumentRequest {
            resend: true,
            ..send.clone()
        };
        for (answer, status) in [
            ("400 Bad Request", api::DeliveryStatus::Rejected),
            ("503 Service Unavailable", api::DeliveryStatus::Failed),
        ] {
            let (url, _request) = endpoint(answer).await;
            service::put_channel(&db, configure(&url, keep())).await.unwrap();
            let delivery = service::send_document(&db, &resend, None, date(2027, 1, 10))
                .await
                .unwrap()
                .delivery
                .unwrap();
            assert_eq!(delivery.status, status as i32, "{answer}");
            assert_eq!(delivery.response, answer);
        }
        let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let unreachable = format!("http://{}/", closed.local_addr().unwrap());
        drop(closed);
        service::put_channel(&db, configure(&unreachable, keep())).await.unwrap();
        let delivery = service::send_document(&db, &resend, None, date(2027, 1, 10))
            .await
            .unwrap()
            .delivery
            .unwrap();
        assert_eq!(delivery.status, api::DeliveryStatus::Failed as i32);
        assert_eq!(delivery.http_status, 0);
        let deliveries = service::list_deliveries(&db, customer, CHANNEL, 0).await.unwrap();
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
        service::put_channel(&db, configure(&url, keep())).await.unwrap();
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
        assert_eq!(entry.content, EXPECTED.as_bytes());
        assert_eq!(entry.media_type, "application/xml");
        assert_eq!(entry.source.unwrap().table_name, "einvoices");
        assert!(entry.search_text.contains("FA-2027-0001"), "{}", entry.search_text);
        assert_eq!(entry.archived_by, writer.actor.to_string());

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
        assert!(check.issues.iter().any(|issue| issue.path == "cac:InvoiceLine"));

        // The mapping a channel sends cannot be deleted under it.
        let error = crate::modules::xml::service::delete_mapping(&db, customer, MAPPING)
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    }
}
