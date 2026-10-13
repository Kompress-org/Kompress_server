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
    use std::sync::{Arc, Mutex};

    use common::proto::komp_ac::einvoicing as api;
    use common::proto::komp_ac::table_definition as td;
    use common::proto::komp_ac::tables_data::PostTableDataRequest;
    use common::proto::komp_ac::xml as xml_api;
    use jiff::civil::date;
    use prost_types::{Value, value::Kind};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::sync::{mpsc, oneshot};

    use crate::db::DatabaseContext;
    use crate::modules::einvoicing::{presets, service, storage};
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

    const UBL_CREDIT_NOTE: &str = "urn:oasis:names:specification:ubl:schema:xsd:CreditNote-2";
    const RECEIVED: &str = "received_invoices";
    const RECEIVED_INVOICE: &str = "Peppol invoice (received)";
    const RECEIVED_CREDIT_NOTE: &str = "Peppol credit note (received)";

    /// The two documents Peppol BIS Billing 3.0 carries. They differ only in
    /// a few element names and in where the due date is.
    #[derive(Clone, Copy, PartialEq)]
    enum Received {
        Invoice,
        CreditNote,
    }

    fn address_columns(who: &str) -> Vec<String> {
        ["street", "additional street", "city", "postal code", "country subdivision", "address line 3", "country"]
            .into_iter()
            .map(|part| format!("{who} {part}"))
            .collect()
    }

    fn address(path: &str, who: &str) -> Vec<xml_api::XmlMappingNode> {
        let places = [
            "cbc:StreetName",
            "cbc:AdditionalStreetName",
            "cbc:CityName",
            "cbc:PostalZone",
            "cbc:CountrySubentity",
            "cac:AddressLine/cbc:Line",
            "cac:Country/cbc:IdentificationCode",
        ];
        places
            .into_iter()
            .zip(address_columns(who))
            .map(|(place, column)| node(&format!("{path}/{place}"), &column))
            .collect()
    }

    /// Creates a table from (column, field type) pairs.
    async fn create_received_table(db: &DatabaseContext, name: &str, columns: Vec<(String, &str)>) {
        let columns = columns
            .iter()
            .map(|(column, field_type)| (column.as_str(), *field_type))
            .collect::<Vec<_>>();
        create_table(db, name, &columns).await;
    }

    /// Tables for received Peppol invoices and credit notes: every value
    /// Peppol BIS Billing 3.0 defines has a column, and every part that can
    /// repeat has its own table.
    async fn create_received_tables(db: &DatabaseContext) {
        let text = |names: &[&str]| names.iter().map(|name| (name.to_string(), "text")).collect::<Vec<_>>();
        let typed = |pairs: &[(&str, &'static str)]| {
            pairs
                .iter()
                .map(|(name, field_type)| (name.to_string(), *field_type))
                .collect::<Vec<_>>()
        };
        let addressed = |who: &str| address_columns(who).into_iter().map(|column| (column, "text")).collect::<Vec<_>>();
        let invoice = "link(received_invoices)";

        let mut columns = typed(&[
            ("Specification ID", "text"),
            ("Business process", "text"),
            ("Number", "text"),
            ("Issue date", "date"),
            ("Due date", "date"),
            ("Type code", "text"),
            ("Note", "text"),
            ("VAT point date", "date"),
            ("Currency code", "text"),
            ("VAT currency code", "text"),
            ("Buyer accounting reference", "text"),
            ("Buyer reference", "text"),
            ("Period start", "date"),
            ("Period end", "date"),
            ("VAT point date code", "text"),
            ("Order reference", "text"),
            ("Sales order reference", "text"),
            ("Despatch advice reference", "text"),
            ("Receiving advice reference", "text"),
            ("Tender or lot reference", "text"),
            ("Contract reference", "text"),
            ("Project reference", "text"),
        ]);
        columns.extend(text(&["Seller electronic address", "Seller electronic address scheme", "Seller trading name"]));
        columns.extend(addressed("Seller"));
        columns.extend(text(&[
            "Seller name",
            "Seller registration ID",
            "Seller registration ID scheme",
            "Seller legal information",
            "Seller contact",
            "Seller phone",
            "Seller email",
            "Buyer electronic address",
            "Buyer electronic address scheme",
            "Buyer identifier",
            "Buyer identifier scheme",
            "Buyer trading name",
        ]));
        columns.extend(addressed("Buyer"));
        columns.extend(text(&[
            "Buyer VAT ID",
            "Buyer name",
            "Buyer registration ID",
            "Buyer registration ID scheme",
            "Buyer contact",
            "Buyer phone",
            "Buyer email",
            "Payee identifier",
            "Payee identifier scheme",
            "Payee name",
            "Payee registration ID",
            "Payee registration ID scheme",
            "Tax representative name",
        ]));
        columns.extend(addressed("Tax representative"));
        columns.extend(typed(&[
            ("Tax representative VAT ID", "text"),
            ("Delivery date", "date"),
            ("Delivery location ID", "text"),
            ("Delivery location ID scheme", "text"),
        ]));
        columns.extend(addressed("Delivery"));
        columns.extend(typed(&[
            ("Delivery party name", "text"),
            ("Payment terms", "text"),
            ("Line total", "numeric"),
            ("Tax exclusive total", "numeric"),
            ("Tax inclusive total", "numeric"),
            ("Allowance total", "numeric"),
            ("Charge total", "numeric"),
            ("Prepaid amount", "numeric"),
            ("Rounding amount", "numeric"),
            ("Payable amount", "numeric"),
        ]));
        create_received_table(db, RECEIVED, columns).await;

        create_received_table(
            db,
            "received_invoice_seller_ids",
            typed(&[("Invoice", invoice), ("Identifier", "text"), ("Scheme", "text")]),
        )
        .await;
        create_received_table(
            db,
            "received_invoice_seller_tax_ids",
            typed(&[("Invoice", invoice), ("Tax ID", "text"), ("Tax scheme", "text")]),
        )
        .await;
        create_received_table(
            db,
            "received_invoice_references",
            typed(&[("Invoice", invoice), ("Invoice number", "text"), ("Issue date", "date")]),
        )
        .await;
        create_received_table(
            db,
            "received_invoice_documents",
            typed(&[
                ("Invoice", invoice),
                ("Document ID", "text"),
                ("Document ID scheme", "text"),
                ("Type code", "text"),
                ("Description", "text"),
                ("Content", "text"),
                ("MIME type", "text"),
                ("File name", "text"),
                ("URI", "text"),
            ]),
        )
        .await;
        create_received_table(
            db,
            "received_invoice_payments",
            typed(&[
                ("Invoice", invoice),
                ("Means code", "text"),
                ("Means name", "text"),
                ("Due date", "date"),
                ("Payment ID", "text"),
                ("Card number", "text"),
                ("Card network", "text"),
                ("Card holder", "text"),
                ("Account", "text"),
                ("Account name", "text"),
                ("Bank", "text"),
                ("Mandate reference", "text"),
                ("Debited account", "text"),
            ]),
        )
        .await;
        let charge_columns = |link: (&str, &'static str), vat: bool| {
            let mut columns = typed(&[
                link,
                ("Charge", "text"),
                ("Reason code", "text"),
                ("Reason", "text"),
                ("Percentage", "numeric"),
                ("Amount", "numeric"),
                ("Base amount", "numeric"),
                ("Currency", "text"),
            ]);
            if vat {
                columns.extend(typed(&[("VAT category", "text"), ("VAT rate", "numeric")]));
            }
            columns
        };
        create_received_table(db, "received_invoice_charges", charge_columns(("Invoice", invoice), true)).await;
        create_received_table(
            db,
            "received_invoice_tax_totals",
            typed(&[("Invoice", invoice), ("Tax amount", "numeric"), ("Currency", "text")]),
        )
        .await;
        create_received_table(
            db,
            "received_invoice_vat",
            typed(&[
                ("Tax total", "link(received_invoice_tax_totals)"),
                ("Taxable amount", "numeric"),
                ("Tax amount", "numeric"),
                ("Currency", "text"),
                ("VAT category", "text"),
                ("VAT rate", "numeric"),
                ("Exemption reason code", "text"),
                ("Exemption reason", "text"),
            ]),
        )
        .await;
        create_received_table(
            db,
            "received_invoice_lines",
            typed(&[
                ("Invoice", invoice),
                ("Line ID", "text"),
                ("Note", "text"),
                ("Quantity", "numeric"),
                ("Unit", "text"),
                ("Line amount", "numeric"),
                ("Currency", "text"),
                ("Buyer accounting reference", "text"),
                ("Period start", "date"),
                ("Period end", "date"),
                ("Order line reference", "text"),
                ("Object ID", "text"),
                ("Object ID scheme", "text"),
                ("Object type code", "text"),
                ("Description", "text"),
                ("Item", "text"),
                ("Buyer item ID", "text"),
                ("Seller item ID", "text"),
                ("Standard item ID", "text"),
                ("Standard item ID scheme", "text"),
                ("Origin country", "text"),
                ("VAT category", "text"),
                ("VAT rate", "numeric"),
                ("Price", "numeric"),
                ("Base quantity", "numeric"),
                ("Base quantity unit", "text"),
                ("Price discount", "numeric"),
                ("Gross price", "numeric"),
            ]),
        )
        .await;
        let line = "link(received_invoice_lines)";
        create_received_table(db, "received_invoice_line_charges", charge_columns(("Line", line), false)).await;
        create_received_table(
            db,
            "received_invoice_line_classes",
            typed(&[("Line", line), ("Code", "text"), ("Scheme", "text"), ("Scheme version", "text")]),
        )
        .await;
        create_received_table(
            db,
            "received_invoice_line_properties",
            typed(&[("Line", line), ("Name", "text"), ("Value", "text")]),
        )
        .await;
    }

    /// An allowance or charge below `path`, with its VAT category on the
    /// document level.
    fn charge(path: &str, vat: bool) -> Vec<xml_api::XmlMappingNode> {
        let at = |rest: &str| format!("{path}/{rest}");
        let mut nodes = vec![
            node(&at("cbc:ChargeIndicator"), "Charge"),
            node(&at("cbc:AllowanceChargeReasonCode"), "Reason code"),
            node(&at("cbc:AllowanceChargeReason"), "Reason"),
            node(&at("cbc:MultiplierFactorNumeric"), "Percentage"),
            node(&at("cbc:Amount"), "Amount"),
            node(&at("cbc:Amount/@currencyID"), "Currency"),
            node(&at("cbc:BaseAmount"), "Base amount"),
            node(&at("cbc:BaseAmount/@currencyID"), "Currency"),
        ];
        if vat {
            nodes.extend([
                node(&at("cac:TaxCategory/cbc:ID"), "VAT category"),
                node(&at("cac:TaxCategory/cbc:Percent"), "VAT rate"),
                constant(&at("cac:TaxCategory/cac:TaxScheme/cbc:ID"), "VAT"),
            ]);
        }
        nodes
    }

    /// Reads a received document into the received tables, every element in
    /// the order Peppol BIS Billing 3.0 gives. A currency the document
    /// repeats on each amount fills one column, so a disagreeing one is noted.
    fn received_mapping(profile: &str, document: Received) -> xml_api::XmlMapping {
        let credit = document == Received::CreditNote;
        let mut nodes = vec![
            node("cbc:CustomizationID", "Specification ID"),
            node("cbc:ProfileID", "Business process"),
            node("cbc:ID", "Number"),
            node("cbc:IssueDate", "Issue date"),
        ];
        if credit {
            nodes.extend([
                node("cbc:TaxPointDate", "VAT point date"),
                node("cbc:CreditNoteTypeCode", "Type code"),
                node("cbc:Note", "Note"),
            ]);
        } else {
            nodes.extend([
                node("cbc:DueDate", "Due date"),
                node("cbc:InvoiceTypeCode", "Type code"),
                node("cbc:Note", "Note"),
                node("cbc:TaxPointDate", "VAT point date"),
            ]);
        }
        nodes.extend([
            node("cbc:DocumentCurrencyCode", "Currency code"),
            node("cbc:TaxCurrencyCode", "VAT currency code"),
            node("cbc:AccountingCost", "Buyer accounting reference"),
            node("cbc:BuyerReference", "Buyer reference"),
            node("cac:InvoicePeriod/cbc:StartDate", "Period start"),
            node("cac:InvoicePeriod/cbc:EndDate", "Period end"),
            node("cac:InvoicePeriod/cbc:DescriptionCode", "VAT point date code"),
            node("cac:OrderReference/cbc:ID", "Order reference"),
            node("cac:OrderReference/cbc:SalesOrderID", "Sales order reference"),
            repeat("cac:BillingReference", "received_invoice_references", "Invoice"),
            node("cac:BillingReference/cac:InvoiceDocumentReference/cbc:ID", "Invoice number"),
            node("cac:BillingReference/cac:InvoiceDocumentReference/cbc:IssueDate", "Issue date"),
            node("cac:DespatchDocumentReference/cbc:ID", "Despatch advice reference"),
            node("cac:ReceiptDocumentReference/cbc:ID", "Receiving advice reference"),
            node("cac:OriginatorDocumentReference/cbc:ID", "Tender or lot reference"),
            node("cac:ContractDocumentReference/cbc:ID", "Contract reference"),
            repeat("cac:AdditionalDocumentReference", "received_invoice_documents", "Invoice"),
            node("cac:AdditionalDocumentReference/cbc:ID", "Document ID"),
            node("cac:AdditionalDocumentReference/cbc:ID/@schemeID", "Document ID scheme"),
            node("cac:AdditionalDocumentReference/cbc:DocumentTypeCode", "Type code"),
            node("cac:AdditionalDocumentReference/cbc:DocumentDescription", "Description"),
            node("cac:AdditionalDocumentReference/cac:Attachment/cbc:EmbeddedDocumentBinaryObject", "Content"),
            node(
                "cac:AdditionalDocumentReference/cac:Attachment/cbc:EmbeddedDocumentBinaryObject/@mimeCode",
                "MIME type",
            ),
            node(
                "cac:AdditionalDocumentReference/cac:Attachment/cbc:EmbeddedDocumentBinaryObject/@filename",
                "File name",
            ),
            node("cac:AdditionalDocumentReference/cac:Attachment/cac:ExternalReference/cbc:URI", "URI"),
            node("cac:ProjectReference/cbc:ID", "Project reference"),
        ]);

        let seller = |rest: &str| format!("cac:AccountingSupplierParty/cac:Party/{rest}");
        nodes.extend([
            node(&seller("cbc:EndpointID"), "Seller electronic address"),
            node(&seller("cbc:EndpointID/@schemeID"), "Seller electronic address scheme"),
            repeat(&seller("cac:PartyIdentification"), "received_invoice_seller_ids", "Invoice"),
            node(&seller("cac:PartyIdentification/cbc:ID"), "Identifier"),
            node(&seller("cac:PartyIdentification/cbc:ID/@schemeID"), "Scheme"),
            node(&seller("cac:PartyName/cbc:Name"), "Seller trading name"),
        ]);
        nodes.extend(address(&seller("cac:PostalAddress"), "Seller"));
        nodes.extend([
            repeat(&seller("cac:PartyTaxScheme"), "received_invoice_seller_tax_ids", "Invoice"),
            node(&seller("cac:PartyTaxScheme/cbc:CompanyID"), "Tax ID"),
            node(&seller("cac:PartyTaxScheme/cac:TaxScheme/cbc:ID"), "Tax scheme"),
            node(&seller("cac:PartyLegalEntity/cbc:RegistrationName"), "Seller name"),
            node(&seller("cac:PartyLegalEntity/cbc:CompanyID"), "Seller registration ID"),
            node(&seller("cac:PartyLegalEntity/cbc:CompanyID/@schemeID"), "Seller registration ID scheme"),
            node(&seller("cac:PartyLegalEntity/cbc:CompanyLegalForm"), "Seller legal information"),
            node(&seller("cac:Contact/cbc:Name"), "Seller contact"),
            node(&seller("cac:Contact/cbc:Telephone"), "Seller phone"),
            node(&seller("cac:Contact/cbc:ElectronicMail"), "Seller email"),
        ]);

        let buyer = |rest: &str| format!("cac:AccountingCustomerParty/cac:Party/{rest}");
        nodes.extend([
            node(&buyer("cbc:EndpointID"), "Buyer electronic address"),
            node(&buyer("cbc:EndpointID/@schemeID"), "Buyer electronic address scheme"),
            node(&buyer("cac:PartyIdentification/cbc:ID"), "Buyer identifier"),
            node(&buyer("cac:PartyIdentification/cbc:ID/@schemeID"), "Buyer identifier scheme"),
            node(&buyer("cac:PartyName/cbc:Name"), "Buyer trading name"),
        ]);
        nodes.extend(address(&buyer("cac:PostalAddress"), "Buyer"));
        nodes.extend([
            node(&buyer("cac:PartyTaxScheme/cbc:CompanyID"), "Buyer VAT ID"),
            constant(&buyer("cac:PartyTaxScheme/cac:TaxScheme/cbc:ID"), "VAT"),
            node(&buyer("cac:PartyLegalEntity/cbc:RegistrationName"), "Buyer name"),
            node(&buyer("cac:PartyLegalEntity/cbc:CompanyID"), "Buyer registration ID"),
            node(&buyer("cac:PartyLegalEntity/cbc:CompanyID/@schemeID"), "Buyer registration ID scheme"),
            node(&buyer("cac:Contact/cbc:Name"), "Buyer contact"),
            node(&buyer("cac:Contact/cbc:Telephone"), "Buyer phone"),
            node(&buyer("cac:Contact/cbc:ElectronicMail"), "Buyer email"),
            node("cac:PayeeParty/cac:PartyIdentification/cbc:ID", "Payee identifier"),
            node("cac:PayeeParty/cac:PartyIdentification/cbc:ID/@schemeID", "Payee identifier scheme"),
            node("cac:PayeeParty/cac:PartyName/cbc:Name", "Payee name"),
            node("cac:PayeeParty/cac:PartyLegalEntity/cbc:CompanyID", "Payee registration ID"),
            node("cac:PayeeParty/cac:PartyLegalEntity/cbc:CompanyID/@schemeID", "Payee registration ID scheme"),
            node("cac:TaxRepresentativeParty/cac:PartyName/cbc:Name", "Tax representative name"),
        ]);
        nodes.extend(address("cac:TaxRepresentativeParty/cac:PostalAddress", "Tax representative"));
        nodes.extend([
            node("cac:TaxRepresentativeParty/cac:PartyTaxScheme/cbc:CompanyID", "Tax representative VAT ID"),
            constant("cac:TaxRepresentativeParty/cac:PartyTaxScheme/cac:TaxScheme/cbc:ID", "VAT"),
            node("cac:Delivery/cbc:ActualDeliveryDate", "Delivery date"),
            node("cac:Delivery/cac:DeliveryLocation/cbc:ID", "Delivery location ID"),
            node("cac:Delivery/cac:DeliveryLocation/cbc:ID/@schemeID", "Delivery location ID scheme"),
        ]);
        nodes.extend(address("cac:Delivery/cac:DeliveryLocation/cac:Address", "Delivery"));
        nodes.extend([
            node("cac:Delivery/cac:DeliveryParty/cac:PartyName/cbc:Name", "Delivery party name"),
            repeat("cac:PaymentMeans", "received_invoice_payments", "Invoice"),
            node("cac:PaymentMeans/cbc:PaymentMeansCode", "Means code"),
            node("cac:PaymentMeans/cbc:PaymentMeansCode/@name", "Means name"),
        ]);
        if credit {
            nodes.push(node("cac:PaymentMeans/cbc:PaymentDueDate", "Due date"));
        }
        nodes.extend([
            node("cac:PaymentMeans/cbc:PaymentID", "Payment ID"),
            node("cac:PaymentMeans/cac:CardAccount/cbc:PrimaryAccountNumberID", "Card number"),
            node("cac:PaymentMeans/cac:CardAccount/cbc:NetworkID", "Card network"),
            node("cac:PaymentMeans/cac:CardAccount/cbc:HolderName", "Card holder"),
            node("cac:PaymentMeans/cac:PayeeFinancialAccount/cbc:ID", "Account"),
            node("cac:PaymentMeans/cac:PayeeFinancialAccount/cbc:Name", "Account name"),
            node("cac:PaymentMeans/cac:PayeeFinancialAccount/cac:FinancialInstitutionBranch/cbc:ID", "Bank"),
            node("cac:PaymentMeans/cac:PaymentMandate/cbc:ID", "Mandate reference"),
            node("cac:PaymentMeans/cac:PaymentMandate/cac:PayerFinancialAccount/cbc:ID", "Debited account"),
            node("cac:PaymentTerms/cbc:Note", "Payment terms"),
            repeat("cac:AllowanceCharge", "received_invoice_charges", "Invoice"),
        ]);
        nodes.extend(charge("cac:AllowanceCharge", true));

        let subtotal = |rest: &str| format!("cac:TaxTotal/cac:TaxSubtotal/{rest}");
        nodes.extend([
            repeat("cac:TaxTotal", "received_invoice_tax_totals", "Invoice"),
            node("cac:TaxTotal/cbc:TaxAmount", "Tax amount"),
            node("cac:TaxTotal/cbc:TaxAmount/@currencyID", "Currency"),
            repeat("cac:TaxTotal/cac:TaxSubtotal", "received_invoice_vat", "Tax total"),
            node(&subtotal("cbc:TaxableAmount"), "Taxable amount"),
            node(&subtotal("cbc:TaxableAmount/@currencyID"), "Currency"),
            node(&subtotal("cbc:TaxAmount"), "Tax amount"),
            node(&subtotal("cbc:TaxAmount/@currencyID"), "Currency"),
            node(&subtotal("cac:TaxCategory/cbc:ID"), "VAT category"),
            node(&subtotal("cac:TaxCategory/cbc:Percent"), "VAT rate"),
            node(&subtotal("cac:TaxCategory/cbc:TaxExemptionReasonCode"), "Exemption reason code"),
            node(&subtotal("cac:TaxCategory/cbc:TaxExemptionReason"), "Exemption reason"),
            constant(&subtotal("cac:TaxCategory/cac:TaxScheme/cbc:ID"), "VAT"),
        ]);
        for (place, column) in [
            ("LineExtensionAmount", "Line total"),
            ("TaxExclusiveAmount", "Tax exclusive total"),
            ("TaxInclusiveAmount", "Tax inclusive total"),
            ("AllowanceTotalAmount", "Allowance total"),
            ("ChargeTotalAmount", "Charge total"),
            ("PrepaidAmount", "Prepaid amount"),
            ("PayableRoundingAmount", "Rounding amount"),
            ("PayableAmount", "Payable amount"),
        ] {
            nodes.push(node(&format!("cac:LegalMonetaryTotal/cbc:{place}"), column));
            nodes.push(node(&format!("cac:LegalMonetaryTotal/cbc:{place}/@currencyID"), "Currency code"));
        }

        let (line_element, quantity) = if credit {
            ("cac:CreditNoteLine", "cbc:CreditedQuantity")
        } else {
            ("cac:InvoiceLine", "cbc:InvoicedQuantity")
        };
        let line = |rest: &str| format!("{line_element}/{rest}");
        nodes.extend([
            repeat(line_element, "received_invoice_lines", "Invoice"),
            node(&line("cbc:ID"), "Line ID"),
            node(&line("cbc:Note"), "Note"),
            node(&line(quantity), "Quantity"),
            node(&line(&format!("{quantity}/@unitCode")), "Unit"),
            node(&line("cbc:LineExtensionAmount"), "Line amount"),
            node(&line("cbc:LineExtensionAmount/@currencyID"), "Currency"),
            node(&line("cbc:AccountingCost"), "Buyer accounting reference"),
            node(&line("cac:InvoicePeriod/cbc:StartDate"), "Period start"),
            node(&line("cac:InvoicePeriod/cbc:EndDate"), "Period end"),
            node(&line("cac:OrderLineReference/cbc:LineID"), "Order line reference"),
            node(&line("cac:DocumentReference/cbc:ID"), "Object ID"),
            node(&line("cac:DocumentReference/cbc:ID/@schemeID"), "Object ID scheme"),
            node(&line("cac:DocumentReference/cbc:DocumentTypeCode"), "Object type code"),
            repeat(&line("cac:AllowanceCharge"), "received_invoice_line_charges", "Line"),
        ]);
        nodes.extend(charge(&line("cac:AllowanceCharge"), false));
        nodes.extend([
            node(&line("cac:Item/cbc:Description"), "Description"),
            node(&line("cac:Item/cbc:Name"), "Item"),
            node(&line("cac:Item/cac:BuyersItemIdentification/cbc:ID"), "Buyer item ID"),
            node(&line("cac:Item/cac:SellersItemIdentification/cbc:ID"), "Seller item ID"),
            node(&line("cac:Item/cac:StandardItemIdentification/cbc:ID"), "Standard item ID"),
            node(&line("cac:Item/cac:StandardItemIdentification/cbc:ID/@schemeID"), "Standard item ID scheme"),
            node(&line("cac:Item/cac:OriginCountry/cbc:IdentificationCode"), "Origin country"),
            repeat(&line("cac:Item/cac:CommodityClassification"), "received_invoice_line_classes", "Line"),
            node(&line("cac:Item/cac:CommodityClassification/cbc:ItemClassificationCode"), "Code"),
            node(&line("cac:Item/cac:CommodityClassification/cbc:ItemClassificationCode/@listID"), "Scheme"),
            node(
                &line("cac:Item/cac:CommodityClassification/cbc:ItemClassificationCode/@listVersionID"),
                "Scheme version",
            ),
            node(&line("cac:Item/cac:ClassifiedTaxCategory/cbc:ID"), "VAT category"),
            node(&line("cac:Item/cac:ClassifiedTaxCategory/cbc:Percent"), "VAT rate"),
            constant(&line("cac:Item/cac:ClassifiedTaxCategory/cac:TaxScheme/cbc:ID"), "VAT"),
            repeat(&line("cac:Item/cac:AdditionalItemProperty"), "received_invoice_line_properties", "Line"),
            node(&line("cac:Item/cac:AdditionalItemProperty/cbc:Name"), "Name"),
            node(&line("cac:Item/cac:AdditionalItemProperty/cbc:Value"), "Value"),
            node(&line("cac:Price/cbc:PriceAmount"), "Price"),
            node(&line("cac:Price/cbc:PriceAmount/@currencyID"), "Currency"),
            node(&line("cac:Price/cbc:BaseQuantity"), "Base quantity"),
            node(&line("cac:Price/cbc:BaseQuantity/@unitCode"), "Base quantity unit"),
            constant(&line("cac:Price/cac:AllowanceCharge/cbc:ChargeIndicator"), "false"),
            node(&line("cac:Price/cac:AllowanceCharge/cbc:Amount"), "Price discount"),
            node(&line("cac:Price/cac:AllowanceCharge/cbc:Amount/@currencyID"), "Currency"),
            node(&line("cac:Price/cac:AllowanceCharge/cbc:BaseAmount"), "Gross price"),
            node(&line("cac:Price/cac:AllowanceCharge/cbc:BaseAmount/@currencyID"), "Currency"),
        ]);

        let (name, root, namespace) = if credit {
            (RECEIVED_CREDIT_NOTE, "CreditNote", UBL_CREDIT_NOTE)
        } else {
            (RECEIVED_INVOICE, "Invoice", UBL)
        };
        xml_api::XmlMapping {
            profile_name: profile.into(),
            name: name.into(),
            table_name: RECEIVED.into(),
            root_element: root.into(),
            namespaces: [("", namespace), ("cac", CAC), ("cbc", CBC)]
                .into_iter()
                .map(|(prefix, uri)| xml_api::XmlNamespace {
                    prefix: prefix.into(),
                    uri: uri.into(),
                })
                .collect(),
            nodes,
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
        create_received_tables(db).await;
        for document in [Received::Invoice, Received::CreditNote] {
            crate::modules::xml::service::put_mapping(db, received_mapping(PROFILE, document))
                .await
                .unwrap();
        }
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

    /// The invoice `EXPECTED` renders, in `profile`'s preset tables, sent by
    /// `seller` (its electronic address).
    async fn fill_invoice(db: &DatabaseContext, profile: &str, seller: &str) -> i64 {
        let seller = insert_party(
            db,
            profile,
            ["Dodávateľ s.r.o.", "12345678", "2020123456", "SK2020123456", "Hlavná 1", "Bratislava", "81101", "SK", seller],
        )
        .await;
        let buyer = insert_party(
            db,
            profile,
            ["Odberateľ a.s.", "87654321", "2020654321", "", "Dlhá 2", "Košice", "04001", "SK", "2020654321"],
        )
        .await;
        let invoice = insert(
            db,
            profile,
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

    /// A customer imports the bundled preset into an empty profile, fills in
    /// an invoice, checks it and sends it. Nothing in the module knows UBL.
    #[sqlx::test(migrations = false)]
    async fn the_preset_sends_an_efaktura(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &[]).await;
        let customer = "customer";
        import_blueprint(&db, customer, presets::SK_EFAKTURA, writer.actor).await;

        let invoice = fill_invoice(&db, customer, "2020123456").await;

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
            protocol: api::Protocol::HttpPost as i32,
            ..Default::default()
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

    fn listed(id: &str) -> serde_json::Value {
        serde_json::json!({
            "documentId": id,
            "documentTypeId": "urn:oasis:names:specification:ubl:schema:xsd:Invoice-2::Invoice##urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:billing:3.0::2.1",
            "processId": "urn:fdc:peppol.eu:2017:poacc:billing:01:1.0",
            "senderParticipantId": "0245:2020123456",
            "receiverParticipantId": "0245:2020654321",
            "creationDateTime": "2027-01-10T10:00:00Z",
        })
    }

    const CREDIT_NOTE: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<CreditNote xmlns="urn:oasis:names:specification:ubl:schema:xsd:CreditNote-2" xmlns:cbc="urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2"><cbc:ID>CN-9</cbc:ID></CreditNote>"#;

    /// Plays a SAPI-SK access point: the sign-in checks the secret, the first
    /// inbox read refuses the token, sends answer accepted, invalid, busy,
    /// then three successes that confirm nothing; the inbox lists three
    /// documents over two pages, one of which cannot be fetched.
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
                    serde_json::json!({"documents": [listed("in-2"), listed("gone")]})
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
                let body = serde_json::json!({"metadata": listed("in-2"), "payload": CREDIT_NOTE, "payloadFormat": "XML"});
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
            inbound_mapping: RECEIVED_INVOICE.into(),
            ..Default::default()
        };

        // The preset lists the credentials, empty; nothing can be used yet.
        let channels = service::list_channels(&db, PROFILE).await.unwrap();
        assert_eq!(channels[0].protocol, api::Protocol::SapiSk as i32);
        assert_eq!(
            channels[0].credentials,
            HashMap::from([
                ("client_id".to_string(), String::new()),
                ("client_secret".to_string(), String::new()),
            ])
        );
        let error = service::test_channel(&db, PROFILE, CHANNEL).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);

        // A wrong secret is what the access point says it is.
        service::put_channel(&db, configure("wrong", "0245:2020123456")).await.unwrap();
        let error = service::test_channel(&db, PROFILE, CHANNEL).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert!(error.message().contains("SAPI-AUTH-001"), "{}", error.message());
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
                protocol: api::Protocol::HttpPost as i32,
                credentials: HashMap::new(),
                ..configure("secret", "")
            },
        ] {
            let error = service::put_channel(&db, bad).await.unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
        }

        // The right one signs in; the refused token is renewed once.
        let saved = service::put_channel(&db, configure("secret", "0245:2020123456")).await.unwrap();
        assert_eq!(saved.credentials["client_secret"], "");
        let tested = service::test_channel(&db, PROFILE, CHANNEL).await.unwrap();
        assert_eq!(tested.token_seconds, 900);
        assert!(tested.inbox_readable);

        // Sending wraps the UBL with the routing read out of it.
        let send = api::SendDocumentRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
            record_id: invoice,
            resend: false,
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
        assert_eq!(body["payload"], EXPECTED);
        assert_eq!(body["payloadFormat"], "XML");
        assert_eq!(body["checksum"], crate::digest::sha256_hex(EXPECTED.as_bytes()));
        let metadata = &body["metadata"];
        assert_eq!(metadata["documentId"], "FA-2027-0001");
        assert_eq!(
            metadata["documentTypeId"],
            "urn:oasis:names:specification:ubl:schema:xsd:Invoice-2::Invoice##urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:billing:3.0::2.1"
        );
        assert_eq!(metadata["processId"], "urn:fdc:peppol.eu:2017:poacc:billing:01:1.0");
        assert_eq!(metadata["senderParticipantId"], "0245:2020123456");
        assert_eq!(metadata["receiverParticipantId"], "0245:2020654321");
        assert!(metadata["creationDateTime"].as_str().unwrap().parse::<jiff::Timestamp>().is_ok());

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
        }

        // A document of another company is not sent for this one.
        service::put_channel(&db, configure("", "0245:1111111111")).await.unwrap();
        let error = service::send_document(&db, &resend, None, date(2027, 1, 10))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        service::put_channel(&db, configure("", "0245:2020123456")).await.unwrap();

        // An earlier receive kept in-1, asking for the archive, and stopped
        // before importing it. Another receive is finishing it right now.
        let schema_id = {
            let mut connection = db.acquire().await.unwrap();
            service::require_enabled(&mut connection, PROFILE).await.unwrap()
        };
        let channel = {
            let mut connection = db.acquire().await.unwrap();
            storage::load_channel(&mut connection, schema_id, CHANNEL).await.unwrap()
        };
        let kept_in_1 = {
            let mut connection = db.acquire().await.unwrap();
            storage::keep_received(
                &mut connection,
                storage::NewReceived {
                    schema_id,
                    channel_id: channel.id,
                    provider_document_id: "in-1",
                    metadata: &listed("in-1"),
                    xml: EXPECTED,
                    archive: true,
                },
            )
            .await
            .unwrap();
            match storage::received_progress(&mut connection, channel.id, "in-1").await.unwrap() {
                storage::Progress::Kept(id) => id,
                other => panic!("{other:?}"),
            }
        };
        let mut other_receive = db.begin().await.unwrap();
        assert!(
            storage::claim_received(&mut other_receive, kept_in_1, false)
                .await
                .unwrap()
                .is_some()
        );

        // Receiving keeps, imports and acknowledges each document; one the
        // mapping cannot read is kept all the same, one the access point
        // cannot hand over stays waiting there, and the one the other
        // receive holds is left to it, unacknowledged.
        let receive = api::ReceiveDocumentsRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
            archive: false,
        };
        let received = service::receive_documents(&db, &mpsc::channel(64).0, &writer, &receive)
            .await
            .unwrap();
        let ids = |documents: &[api::ReceivedDocument]| {
            documents
                .iter()
                .map(|document| document.provider_document_id.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(ids(&received.documents), ["in-2"]);
        assert_eq!(received.failures.len(), 1);
        assert_eq!(received.failures[0].provider_document_id, "gone");
        assert!(received.failures[0].error.contains("SAPI-PROC-002"));
        let credit_note = &received.documents[0];
        assert!(credit_note.settled);
        assert!(credit_note.record_id.is_none());
        assert!(credit_note.import_error.contains("CreditNote"), "{}", credit_note.import_error);
        assert!(credit_note.archive_id.is_none());
        let acknowledged = |seen: &[Seen]| {
            seen.iter()
                .filter(|seen| seen.path.ends_with("/acknowledge"))
                .map(|seen| seen.path.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            acknowledged(&seen.lock().unwrap()),
            ["/sapi/document/receive/in-2/acknowledge"]
        );

        // Once the other receive gives up, the next one finishes in-1 from
        // what was kept, archive included, without fetching it again.
        other_receive.rollback().await.unwrap();
        let resumed = service::receive_documents(&db, &mpsc::channel(64).0, &writer, &receive)
            .await
            .unwrap();
        assert_eq!(ids(&resumed.documents), ["in-1"]);
        assert_eq!(resumed.failures.len(), 1);
        let invoice_in = &resumed.documents[0];
        assert!(invoice_in.settled);
        assert_eq!(invoice_in.document_id, "in-1");
        assert_eq!(invoice_in.sender_participant_id, "0245:2020123456");
        assert_eq!(invoice_in.xml_sha256, crate::digest::sha256_hex(EXPECTED.as_bytes()));
        assert_eq!(invoice_in.xml_bytes, EXPECTED.len() as i64);
        assert!(invoice_in.import_error.is_empty(), "{}", invoice_in.import_error);
        assert!(
            !seen
                .lock()
                .unwrap()
                .iter()
                .any(|seen| seen.path == "/sapi/document/receive/in-1")
        );
        let record = crate::tables_data::get_table_data(
            &db,
            common::proto::komp_ac::tables_data::GetTableDataRequest {
                profile_name: PROFILE.into(),
                table_name: "received_invoices".into(),
                id: invoice_in.record_id.unwrap(),
            },
        )
        .await
        .unwrap();
        assert_eq!(record.data["Number"], "FA-2027-0001");
        assert_eq!(record.data["Seller electronic address"], "2020123456");
        let archived = crate::modules::legal_archive::service::get_entry(
            &db,
            PROFILE,
            invoice_in.archive_id.unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(archived.content, EXPECTED.as_bytes());
        assert_eq!(archived.source.unwrap().table_name, "received_invoices");
        assert_eq!(
            acknowledged(&seen.lock().unwrap()),
            [
                "/sapi/document/receive/in-2/acknowledge",
                "/sapi/document/receive/in-1/acknowledge",
                "/sapi/document/receive/in-2/acknowledge",
            ]
        );

        // Listed again (an acknowledgement lost on the way), nothing is kept
        // or imported twice; it is only acknowledged again.
        let again = service::receive_documents(&db, &mpsc::channel(64).0, &writer, &receive)
            .await
            .unwrap();
        assert!(again.documents.is_empty());
        assert_eq!(again.failures.len(), 1);
        assert_eq!(acknowledged(&seen.lock().unwrap()).len(), 5);

        // The inbox comes a page at a time without the XML; one document
        // comes with it.
        let page = |page_size: i32, before_id: i64| api::ListReceivedDocumentsRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
            page_size,
            before_id,
        };
        let first = service::list_received(&db, &page(1, 0)).await.unwrap();
        assert_eq!(ids(&first.documents), ["in-2"]);
        assert_ne!(first.next_before_id, 0);
        let second = service::list_received(&db, &page(1, first.next_before_id)).await.unwrap();
        assert_eq!(ids(&second.documents), ["in-1"]);
        assert_eq!(second.next_before_id, 0);
        let all = service::list_received(&db, &page(0, 0)).await.unwrap();
        assert_eq!(ids(&all.documents), ["in-2", "in-1"]);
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
        let tokens = seen.iter().filter(|seen| seen.path == "/sapi/auth/token").count();
        assert_eq!(tokens, 3);
        assert!(
            seen.iter()
                .filter(|seen| seen.path != "/sapi/auth/token")
                .skip(2)
                .all(|seen| seen.headers["authorization"] == "Bearer token-3")
        );
    }

    /// Blueprints from before protocols keep posting the XML as is.
    #[test]
    fn older_blueprint_channels_post_as_is() {
        let channel: crate::modules::einvoicing::blueprint::PortableChannel =
            serde_json::from_str(
                r#"{"name": "eFaktúra", "format": "F", "mapping": "M", "endpoint": "", "headers": ["authorization"]}"#,
            )
            .unwrap();
        assert_eq!(channel.protocol, crate::modules::einvoicing::protocol::Protocol::HttpPost);
        assert!(channel.participant_id.is_empty());
        assert!(channel.inbound_mapping.is_empty());
    }

    /// An invoice with every element Peppol BIS Billing 3.0 allows, each
    /// repeating part twice.
    const FULL_INVOICE: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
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
    const FULL_CREDIT_NOTE: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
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
                xml_service::import(db, indexer, writer, PROFILE, &template, &xml).await.unwrap()
            }
        };
        let row = |table: &'static str, id: i64| {
            let db = &db;
            async move {
                crate::tables_data::get_table_data(
                    db,
                    common::proto::komp_ac::tables_data::GetTableDataRequest {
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
        assert_eq!(kept.outcome(), xml_api::XmlImportOutcome::Exact, "{:?}", kept.problems);
        let ids = inserted(&invoice);
        for (table, rows) in [
            ("received_invoices", 1),
            ("received_invoice_references", 2),
            ("received_invoice_documents", 2),
            ("received_invoice_seller_ids", 2),
            ("received_invoice_seller_tax_ids", 2),
            ("received_invoice_payments", 2),
            ("received_invoice_charges", 2),
            ("received_invoice_tax_totals", 2),
            ("received_invoice_vat", 2),
            ("received_invoice_lines", 2),
            ("received_invoice_line_charges", 2),
            ("received_invoice_line_classes", 2),
            ("received_invoice_line_properties", 2),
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
        let documents = &ids["received_invoice_documents"];
        let attachment = row("received_invoice_documents", documents[1]).await;
        assert_eq!(attachment["MIME type"], "text/csv");
        assert_eq!(attachment["Content"], "aG91cnMsOAo=");
        let tax_totals = &ids["received_invoice_tax_totals"];
        assert_eq!(row("received_invoice_tax_totals", tax_totals[1]).await["Currency"], "CZK");
        let exempt = row("received_invoice_vat", ids["received_invoice_vat"][1]).await;
        assert_eq!(exempt["Exemption reason code"], "VATEX-EU-132");
        assert_eq!(exempt["Tax total"], tax_totals[0].to_string());
        let property = row("received_invoice_line_properties", ids["received_invoice_line_properties"][0]).await;
        assert_eq!(property["Value"], "Blue");
        assert_eq!(property["Line"], ids["received_invoice_lines"][0].to_string());

        let credit_note = import(RECEIVED_CREDIT_NOTE, FULL_CREDIT_NOTE.into()).await;
        let kept = credit_note.import.as_ref().unwrap();
        assert_eq!(kept.outcome(), xml_api::XmlImportOutcome::Exact, "{:?}", kept.problems);
        let ids = inserted(&credit_note);
        assert_eq!(row(RECEIVED, ids[RECEIVED][0]).await["Type code"], "381");
        let line = row("received_invoice_lines", ids["received_invoice_lines"][0]).await;
        assert_eq!(line["Item"], "Returned chair");
        let payment = row("received_invoice_payments", ids["received_invoice_payments"][0]).await;
        assert!(!payment["Due date"].is_empty());

        // Peppol wants every amount in the document currency.
        let mixed = FULL_INVOICE.replace(
            r#"<cbc:PrepaidAmount currencyID="EUR">"#,
            r#"<cbc:PrepaidAmount currencyID="USD">"#,
        );
        let mixed = import(RECEIVED_INVOICE, mixed).await;
        let kept = mixed.import.as_ref().unwrap();
        assert_eq!(kept.outcome(), xml_api::XmlImportOutcome::Partial);
        assert_eq!(kept.problems.len(), 1);
        assert_eq!(kept.problems[0].path, "cac:LegalMonetaryTotal/cbc:PrepaidAmount/@currencyID");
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
        println!("test: token {} s, inbox readable {}", tested.token_seconds, tested.inbox_readable);
        assert!(tested.inbox_readable);

        let sent = service::send_document(
            &db,
            &api::SendDocumentRequest {
                profile_name: PROFILE.into(),
                channel: CHANNEL.into(),
                record_id: invoice,
                resend: false,
                archive: false,
            },
            None,
            date(2027, 1, 10),
        )
        .await
        .unwrap();
        let delivery = sent.delivery.unwrap();
        println!("send: {} {} {}", delivery.http_status, delivery.provider_document_id, delivery.response);
        assert_eq!(delivery.status, api::DeliveryStatus::Accepted as i32);
        assert!(!delivery.provider_document_id.is_empty());

        let received = service::receive_documents(
            &db,
            &mpsc::channel(64).0,
            &writer,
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
            crate::modules::einvoicing::sapi::Sapi::new(&provider.endpoint, &credentials, &headers);
        let (metadata, xml) = sapi.fetch(&provider.test_participant_id, &id).await.unwrap();
        println!("fetch {id}: {} from {}", metadata["documentId"], metadata["senderParticipantId"]);
        assert!(crate::modules::xml::parse(&xml).is_ok());
        sapi.acknowledge(&provider.test_participant_id, &id).await.unwrap();
        println!("acknowledged {id}");
    }
}
