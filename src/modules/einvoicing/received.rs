//! Tables for received Peppol BIS Billing 3.0 invoices and credit notes,
//! created when the module is switched on, with the mappings that read
//! documents into them.
//!
//! Every value the standard defines has a column, and every part that can
//! repeat has its own table, so any Peppol document fits. The tables are
//! ordinary profile tables: once created they belong to the user.

use common::proto::komp_ac::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use common::proto::komp_ac::xml as xml_api;
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::ModuleContext;
use crate::table_definition::operations::post_table_definition::{
    execute_table_definition, prepare_table_definition,
};

const INVOICES: &str = "received_invoices";
const INVOICE_MAPPING: &str = "Peppol invoice (received)";
const CREDIT_NOTE_MAPPING: &str = "Peppol credit note (received)";

const INVOICE: &str = "urn:oasis:names:specification:ubl:schema:xsd:Invoice-2";
const CREDIT_NOTE: &str = "urn:oasis:names:specification:ubl:schema:xsd:CreditNote-2";
const CAC: &str = "urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2";
const CBC: &str = "urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2";

/// The two documents Peppol BIS Billing 3.0 carries. They differ only in a
/// few element names and in where the due date is.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Document {
    Invoice,
    CreditNote,
}

/// Creates the tables and mappings the profile does not have yet, so
/// switching the module off and on again keeps what the user changed.
pub(super) async fn install(
    tx: &mut Transaction<'_, Postgres>,
    context: ModuleContext<'_>,
) -> Result<(), Status> {
    let profile = context.profile_name;
    let modules =
        crate::capabilities::runtime::configuration::selection_for_creation_on(&mut **tx, profile)
            .await?;
    for (table, columns) in tables() {
        if table_exists(tx, context.schema_id, table).await? {
            continue;
        }
        let prepared = prepare_table_definition(
            PostTableDefinitionRequest {
                profile_name: profile.to_string(),
                table_name: table.to_string(),
                columns: columns
                    .into_iter()
                    .map(|(name, field_type)| ColumnDefinition {
                        name,
                        field_type: field_type.to_string(),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            },
            &modules,
        )?;
        execute_table_definition(tx, prepared).await?;
    }
    for document in [Document::Invoice, Document::CreditNote] {
        crate::modules::xml::service::add_mapping_on(&mut **tx, &mapping(profile, document))
            .await?;
    }
    Ok(())
}

async fn table_exists(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table: &str,
) -> Result<bool, Status> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM table_definitions
                        WHERE schema_id = $1 AND canonical_table_name = $2 AND deleted = FALSE)",
    )
    .bind(schema_id)
    .bind(common::alias::canonical_table_name(table))
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)
}

type Columns = Vec<(String, &'static str)>;

fn typed(pairs: &[(&str, &'static str)]) -> Columns {
    pairs
        .iter()
        .map(|(name, field_type)| (name.to_string(), *field_type))
        .collect()
}

fn text(names: &[&str]) -> Columns {
    names.iter().map(|name| (name.to_string(), "text")).collect()
}

const ADDRESS_PARTS: [(&str, &str); 7] = [
    ("cbc:StreetName", "street"),
    ("cbc:AdditionalStreetName", "additional street"),
    ("cbc:CityName", "city"),
    ("cbc:PostalZone", "postal code"),
    ("cbc:CountrySubentity", "country subdivision"),
    ("cac:AddressLine/cbc:Line", "address line 3"),
    ("cac:Country/cbc:IdentificationCode", "country"),
];

fn address_columns(who: &str) -> Columns {
    ADDRESS_PARTS
        .iter()
        .map(|(_, part)| (format!("{who} {part}"), "text"))
        .collect()
}

/// An allowance or charge; on the document level it has a VAT category.
fn charge_columns(link: (&str, &'static str), vat: bool) -> Columns {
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
}

/// The tables in creation order, so each link finds its target.
fn tables() -> Vec<(&'static str, Columns)> {
    let invoice = "link(received_invoices)";
    let line = "link(received_invoice_lines)";

    let mut header = typed(&[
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
        ("Seller electronic address", "text"),
        ("Seller electronic address scheme", "text"),
        ("Seller trading name", "text"),
    ]);
    header.extend(address_columns("Seller"));
    header.extend(text(&[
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
    header.extend(address_columns("Buyer"));
    header.extend(text(&[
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
    header.extend(address_columns("Tax representative"));
    header.extend(typed(&[
        ("Tax representative VAT ID", "text"),
        ("Delivery date", "date"),
        ("Delivery location ID", "text"),
        ("Delivery location ID scheme", "text"),
    ]));
    header.extend(address_columns("Delivery"));
    header.extend(typed(&[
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

    vec![
        (INVOICES, header),
        (
            "received_invoice_seller_ids",
            typed(&[("Invoice", invoice), ("Identifier", "text"), ("Scheme", "text")]),
        ),
        (
            "received_invoice_seller_tax_ids",
            typed(&[("Invoice", invoice), ("Tax ID", "text"), ("Tax scheme", "text")]),
        ),
        (
            "received_invoice_references",
            typed(&[("Invoice", invoice), ("Invoice number", "text"), ("Issue date", "date")]),
        ),
        (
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
        ),
        (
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
        ),
        ("received_invoice_charges", charge_columns(("Invoice", invoice), true)),
        (
            "received_invoice_tax_totals",
            typed(&[("Invoice", invoice), ("Tax amount", "numeric"), ("Currency", "text")]),
        ),
        (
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
        ),
        (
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
        ),
        ("received_invoice_line_charges", charge_columns(("Line", line), false)),
        (
            "received_invoice_line_classes",
            typed(&[
                ("Line", line),
                ("Code", "text"),
                ("Scheme", "text"),
                ("Scheme version", "text"),
            ]),
        ),
        (
            "received_invoice_line_properties",
            typed(&[("Line", line), ("Name", "text"), ("Value", "text")]),
        ),
    ]
}

fn node(path: &str, column: &str) -> xml_api::XmlMappingNode {
    xml_api::XmlMappingNode {
        path: path.into(),
        column: column.into(),
        ..Default::default()
    }
}

/// A value the standard fixes: checked on import, written on export.
fn constant(path: &str, value: &str) -> xml_api::XmlMappingNode {
    xml_api::XmlMappingNode {
        path: path.into(),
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

fn address(path: &str, who: &str) -> Vec<xml_api::XmlMappingNode> {
    ADDRESS_PARTS
        .iter()
        .map(|(place, part)| node(&format!("{path}/{place}"), &format!("{who} {part}")))
        .collect()
}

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

/// Reads a document into the tables, element by element in the order the
/// standard gives. A currency the document repeats on each amount fills one
/// column, so an amount in another currency is noted as a problem.
fn mapping(profile: &str, document: Document) -> xml_api::XmlMapping {
    let credit = document == Document::CreditNote;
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
    let attachment = |rest: &str| format!("cac:AdditionalDocumentReference/cac:Attachment/{rest}");
    let preceding = |rest: &str| format!("cac:BillingReference/cac:InvoiceDocumentReference/{rest}");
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
        node(&preceding("cbc:ID"), "Invoice number"),
        node(&preceding("cbc:IssueDate"), "Issue date"),
        node("cac:DespatchDocumentReference/cbc:ID", "Despatch advice reference"),
        node("cac:ReceiptDocumentReference/cbc:ID", "Receiving advice reference"),
        node("cac:OriginatorDocumentReference/cbc:ID", "Tender or lot reference"),
        node("cac:ContractDocumentReference/cbc:ID", "Contract reference"),
        repeat("cac:AdditionalDocumentReference", "received_invoice_documents", "Invoice"),
        node("cac:AdditionalDocumentReference/cbc:ID", "Document ID"),
        node("cac:AdditionalDocumentReference/cbc:ID/@schemeID", "Document ID scheme"),
        node("cac:AdditionalDocumentReference/cbc:DocumentTypeCode", "Type code"),
        node("cac:AdditionalDocumentReference/cbc:DocumentDescription", "Description"),
        node(&attachment("cbc:EmbeddedDocumentBinaryObject"), "Content"),
        node(&attachment("cbc:EmbeddedDocumentBinaryObject/@mimeCode"), "MIME type"),
        node(&attachment("cbc:EmbeddedDocumentBinaryObject/@filename"), "File name"),
        node(&attachment("cac:ExternalReference/cbc:URI"), "URI"),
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
        node(
            &seller("cac:PartyLegalEntity/cbc:CompanyID/@schemeID"),
            "Seller registration ID scheme",
        ),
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
    let payee = |rest: &str| format!("cac:PayeeParty/{rest}");
    nodes.extend([
        node(&buyer("cac:PartyTaxScheme/cbc:CompanyID"), "Buyer VAT ID"),
        constant(&buyer("cac:PartyTaxScheme/cac:TaxScheme/cbc:ID"), "VAT"),
        node(&buyer("cac:PartyLegalEntity/cbc:RegistrationName"), "Buyer name"),
        node(&buyer("cac:PartyLegalEntity/cbc:CompanyID"), "Buyer registration ID"),
        node(
            &buyer("cac:PartyLegalEntity/cbc:CompanyID/@schemeID"),
            "Buyer registration ID scheme",
        ),
        node(&buyer("cac:Contact/cbc:Name"), "Buyer contact"),
        node(&buyer("cac:Contact/cbc:Telephone"), "Buyer phone"),
        node(&buyer("cac:Contact/cbc:ElectronicMail"), "Buyer email"),
        node(&payee("cac:PartyIdentification/cbc:ID"), "Payee identifier"),
        node(&payee("cac:PartyIdentification/cbc:ID/@schemeID"), "Payee identifier scheme"),
        node(&payee("cac:PartyName/cbc:Name"), "Payee name"),
        node(&payee("cac:PartyLegalEntity/cbc:CompanyID"), "Payee registration ID"),
        node(
            &payee("cac:PartyLegalEntity/cbc:CompanyID/@schemeID"),
            "Payee registration ID scheme",
        ),
    ]);

    let representative = |rest: &str| format!("cac:TaxRepresentativeParty/{rest}");
    nodes.push(node(&representative("cac:PartyName/cbc:Name"), "Tax representative name"));
    nodes.extend(address(&representative("cac:PostalAddress"), "Tax representative"));
    let location = |rest: &str| format!("cac:Delivery/cac:DeliveryLocation/{rest}");
    nodes.extend([
        node(&representative("cac:PartyTaxScheme/cbc:CompanyID"), "Tax representative VAT ID"),
        constant(&representative("cac:PartyTaxScheme/cac:TaxScheme/cbc:ID"), "VAT"),
        node("cac:Delivery/cbc:ActualDeliveryDate", "Delivery date"),
        node(&location("cbc:ID"), "Delivery location ID"),
        node(&location("cbc:ID/@schemeID"), "Delivery location ID scheme"),
    ]);
    nodes.extend(address(&location("cac:Address"), "Delivery"));

    let payment = |rest: &str| format!("cac:PaymentMeans/{rest}");
    nodes.extend([
        node("cac:Delivery/cac:DeliveryParty/cac:PartyName/cbc:Name", "Delivery party name"),
        repeat("cac:PaymentMeans", "received_invoice_payments", "Invoice"),
        node(&payment("cbc:PaymentMeansCode"), "Means code"),
        node(&payment("cbc:PaymentMeansCode/@name"), "Means name"),
    ]);
    if credit {
        nodes.push(node(&payment("cbc:PaymentDueDate"), "Due date"));
    }
    nodes.extend([
        node(&payment("cbc:PaymentID"), "Payment ID"),
        node(&payment("cac:CardAccount/cbc:PrimaryAccountNumberID"), "Card number"),
        node(&payment("cac:CardAccount/cbc:NetworkID"), "Card network"),
        node(&payment("cac:CardAccount/cbc:HolderName"), "Card holder"),
        node(&payment("cac:PayeeFinancialAccount/cbc:ID"), "Account"),
        node(&payment("cac:PayeeFinancialAccount/cbc:Name"), "Account name"),
        node(
            &payment("cac:PayeeFinancialAccount/cac:FinancialInstitutionBranch/cbc:ID"),
            "Bank",
        ),
        node(&payment("cac:PaymentMandate/cbc:ID"), "Mandate reference"),
        node(
            &payment("cac:PaymentMandate/cac:PayerFinancialAccount/cbc:ID"),
            "Debited account",
        ),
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
        let path = format!("cac:LegalMonetaryTotal/cbc:{place}");
        nodes.push(node(&path, column));
        nodes.push(node(&format!("{path}/@currencyID"), "Currency code"));
    }

    let (line_element, quantity) = if credit {
        ("cac:CreditNoteLine", "cbc:CreditedQuantity")
    } else {
        ("cac:InvoiceLine", "cbc:InvoicedQuantity")
    };
    let line = |rest: &str| format!("{line_element}/{rest}");
    let item = |rest: &str| format!("{line_element}/cac:Item/{rest}");
    let price = |rest: &str| format!("{line_element}/cac:Price/{rest}");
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
    let classification = |rest: &str| item(&format!("cac:CommodityClassification/{rest}"));
    nodes.extend([
        node(&item("cbc:Description"), "Description"),
        node(&item("cbc:Name"), "Item"),
        node(&item("cac:BuyersItemIdentification/cbc:ID"), "Buyer item ID"),
        node(&item("cac:SellersItemIdentification/cbc:ID"), "Seller item ID"),
        node(&item("cac:StandardItemIdentification/cbc:ID"), "Standard item ID"),
        node(&item("cac:StandardItemIdentification/cbc:ID/@schemeID"), "Standard item ID scheme"),
        node(&item("cac:OriginCountry/cbc:IdentificationCode"), "Origin country"),
        repeat(&item("cac:CommodityClassification"), "received_invoice_line_classes", "Line"),
        node(&classification("cbc:ItemClassificationCode"), "Code"),
        node(&classification("cbc:ItemClassificationCode/@listID"), "Scheme"),
        node(&classification("cbc:ItemClassificationCode/@listVersionID"), "Scheme version"),
        node(&item("cac:ClassifiedTaxCategory/cbc:ID"), "VAT category"),
        node(&item("cac:ClassifiedTaxCategory/cbc:Percent"), "VAT rate"),
        constant(&item("cac:ClassifiedTaxCategory/cac:TaxScheme/cbc:ID"), "VAT"),
        repeat(&item("cac:AdditionalItemProperty"), "received_invoice_line_properties", "Line"),
        node(&item("cac:AdditionalItemProperty/cbc:Name"), "Name"),
        node(&item("cac:AdditionalItemProperty/cbc:Value"), "Value"),
        node(&price("cbc:PriceAmount"), "Price"),
        node(&price("cbc:PriceAmount/@currencyID"), "Currency"),
        node(&price("cbc:BaseQuantity"), "Base quantity"),
        node(&price("cbc:BaseQuantity/@unitCode"), "Base quantity unit"),
        constant(&price("cac:AllowanceCharge/cbc:ChargeIndicator"), "false"),
        node(&price("cac:AllowanceCharge/cbc:Amount"), "Price discount"),
        node(&price("cac:AllowanceCharge/cbc:Amount/@currencyID"), "Currency"),
        node(&price("cac:AllowanceCharge/cbc:BaseAmount"), "Gross price"),
        node(&price("cac:AllowanceCharge/cbc:BaseAmount/@currencyID"), "Currency"),
    ]);

    let (name, root, namespace) = if credit {
        (CREDIT_NOTE_MAPPING, "CreditNote", CREDIT_NOTE)
    } else {
        (INVOICE_MAPPING, "Invoice", INVOICE)
    };
    xml_api::XmlMapping {
        profile_name: profile.into(),
        name: name.into(),
        table_name: INVOICES.into(),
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
