//! Tables for received Peppol BIS Billing 3.0 invoices and credit notes, and
//! the mappings that read documents into them.
//!
//! Every value the standard defines has a column, and every part that can
//! repeat has its own table, so any Peppol document fits. The module's
//! migration owns the tables; the catalog shows them like any other table,
//! and users read, write, link to and search them.

use std::collections::HashMap;

use common::proto::komp_ac::xml as xml_api;
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::ModuleContext;
use crate::catalog::module_tables::exposure::ExposedTable;

const INVOICES: &str = "received_invoices";
const INVOICE_MAPPING: &str = "Peppol invoice (received)";
const CREDIT_NOTE_MAPPING: &str = "Peppol credit note (received)";

const INVOICE: &str = "urn:oasis:names:specification:ubl:schema:xsd:Invoice-2";
const CREDIT_NOTE: &str = "urn:oasis:names:specification:ubl:schema:xsd:CreditNote-2";
const CAC: &str = "urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2";
const CBC: &str = "urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2";

/// The inbox, then the received tables: names only the module creates.
pub(super) const RESERVED: &[&str] = &[
    super::RECEIVED_TABLE,
    "received_invoices",
    "received_invoice_seller_ids",
    "received_invoice_seller_tax_ids",
    "received_invoice_references",
    "received_invoice_documents",
    "received_invoice_payments",
    "received_invoice_charges",
    "received_invoice_tax_totals",
    "received_invoice_vat",
    "received_invoice_lines",
    "received_invoice_line_charges",
    "received_invoice_line_classes",
    "received_invoice_line_properties",
];

/// The unique index that keeps one row per seller, number and issue date.
pub(super) const DOCUMENT_KEY: &str = "received_invoices_document_key";

/// Words shown in capitals in the default column names.
const CAPITALS: [&str; 4] = ["id", "vat", "mime", "uri"];

/// Each table with the column its rows are labelled by and, for a part that
/// repeats, its (link, link version, parent) columns. The columns themselves
/// come from the migration and are shown by readable names, which users
/// rename like any other alias.
type Link = (&'static str, &'static str, &'static str);

const IN_INVOICE: Option<Link> = Some(("invoice_id", "invoice_version", INVOICES));
const IN_LINE: Option<Link> = Some(("line_id", "line_version", "received_invoice_lines"));
const IN_TAX_TOTAL: Option<Link> = Some((
    "tax_total_id",
    "tax_total_version",
    "received_invoice_tax_totals",
));

const TABLES: &[(&str, &str, Option<Link>)] = &[
    (INVOICES, "number", None),
    ("received_invoice_seller_ids", "identifier", IN_INVOICE),
    ("received_invoice_seller_tax_ids", "tax_id", IN_INVOICE),
    ("received_invoice_references", "invoice_number", IN_INVOICE),
    ("received_invoice_documents", "document_id", IN_INVOICE),
    ("received_invoice_payments", "means_code", IN_INVOICE),
    ("received_invoice_charges", "reason", IN_INVOICE),
    ("received_invoice_tax_totals", "tax_amount", IN_INVOICE),
    ("received_invoice_vat", "taxable_amount", IN_TAX_TOTAL),
    ("received_invoice_lines", "line_id", IN_INVOICE),
    ("received_invoice_line_charges", "reason", IN_LINE),
    ("received_invoice_line_classes", "code", IN_LINE),
    ("received_invoice_line_properties", "name", IN_LINE),
];

pub(super) fn declarations() -> Vec<ExposedTable> {
    TABLES
        .iter()
        .map(|(name, display, link)| {
            let mut exposed = ExposedTable::shared(*name)
                .catalog_managed()
                .readable_names(CAPITALS)
                .display_by(*display);
            if let Some((column, version, parent)) = link {
                exposed = exposed.link(*column, *parent, *version);
            }
            exposed
        })
        .collect()
}

/// The two documents Peppol BIS Billing 3.0 carries. They differ only in a
/// few element names and in where the due date is.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Document {
    Invoice,
    CreditNote,
}

/// Adds the mappings the profile does not have yet, so switching the module
/// off and on again keeps what the user changed. The mappings name stored
/// columns; each is given the name the column has now.
pub(super) async fn install(
    tx: &mut Transaction<'_, Postgres>,
    context: ModuleContext<'_>,
) -> Result<(), Status> {
    let names = current_names(tx, context.schema_id).await?;
    for document in [Document::Invoice, Document::CreditNote] {
        let mut mapping = mapping(context.profile_name, document);
        rename_columns(&mut mapping, &names);
        crate::modules::xml::service::add_mapping_on(&mut **tx, &mapping).await?;
    }
    Ok(())
}

/// (table, stored column) to the name the column is shown by.
type Names = HashMap<(String, String), String>;

async fn current_names(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<Names, Status> {
    let rows: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT definition.table_name, column_meta.physical_name, column_meta.display_name
         FROM table_definition_columns column_meta
         JOIN table_definitions definition ON definition.id = column_meta.table_definition_id
         WHERE definition.schema_id = $1 AND definition.deleted = FALSE
           AND definition.table_name = ANY($2)",
    )
    .bind(schema_id)
    .bind(&RESERVED[1..])
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    Ok(rows
        .into_iter()
        .map(|(table, stored, shown)| ((table, stored), shown))
        .collect())
}

/// A node's column is in the table of the innermost repeat around it, or
/// in the mapping's table.
fn rename_columns(mapping: &mut xml_api::XmlMapping, names: &Names) {
    let repeats = mapping
        .nodes
        .iter()
        .filter(|node| !node.repeat_table.is_empty())
        .map(|node| (node.path.clone(), node.repeat_table.clone()))
        .collect::<Vec<_>>();
    for node in &mut mapping.nodes {
        if node.column.is_empty() {
            continue;
        }
        let table = repeats
            .iter()
            .filter(|(path, _)| node.path == *path || node.path.starts_with(&format!("{path}/")))
            .max_by_key(|(path, _)| path.len())
            .map_or(mapping.table_name.as_str(), |(_, table)| table.as_str());
        if let Some(shown) = names.get(&(table.to_string(), node.column.clone())) {
            node.column = shown.clone();
        }
    }
}

const ADDRESS_PARTS: [(&str, &str); 7] = [
    ("cbc:StreetName", "street"),
    ("cbc:AdditionalStreetName", "additional_street"),
    ("cbc:CityName", "city"),
    ("cbc:PostalZone", "postal_code"),
    ("cbc:CountrySubentity", "country_subdivision"),
    ("cac:AddressLine/cbc:Line", "address_line_3"),
    ("cac:Country/cbc:IdentificationCode", "country"),
];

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
        .map(|(place, part)| node(&format!("{path}/{place}"), &format!("{who}_{part}")))
        .collect()
}

fn charge(path: &str, vat: bool) -> Vec<xml_api::XmlMappingNode> {
    let at = |rest: &str| format!("{path}/{rest}");
    let mut nodes = vec![
        node(&at("cbc:ChargeIndicator"), "charge"),
        node(&at("cbc:AllowanceChargeReasonCode"), "reason_code"),
        node(&at("cbc:AllowanceChargeReason"), "reason"),
        node(&at("cbc:MultiplierFactorNumeric"), "percentage"),
        node(&at("cbc:Amount"), "amount"),
        node(&at("cbc:Amount/@currencyID"), "currency"),
        node(&at("cbc:BaseAmount"), "base_amount"),
        node(&at("cbc:BaseAmount/@currencyID"), "currency"),
    ];
    if vat {
        nodes.extend([
            node(&at("cac:TaxCategory/cbc:ID"), "vat_category"),
            node(&at("cac:TaxCategory/cbc:Percent"), "vat_rate"),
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
        node("cbc:CustomizationID", "specification_id"),
        node("cbc:ProfileID", "business_process"),
        node("cbc:ID", "number"),
        node("cbc:IssueDate", "issue_date"),
    ];
    if credit {
        nodes.extend([
            node("cbc:TaxPointDate", "vat_point_date"),
            node("cbc:CreditNoteTypeCode", "type_code"),
            node("cbc:Note", "note"),
        ]);
    } else {
        nodes.extend([
            node("cbc:DueDate", "due_date"),
            node("cbc:InvoiceTypeCode", "type_code"),
            node("cbc:Note", "note"),
            node("cbc:TaxPointDate", "vat_point_date"),
        ]);
    }
    let attachment = |rest: &str| format!("cac:AdditionalDocumentReference/cac:Attachment/{rest}");
    let preceding =
        |rest: &str| format!("cac:BillingReference/cac:InvoiceDocumentReference/{rest}");
    nodes.extend([
        node("cbc:DocumentCurrencyCode", "currency_code"),
        node("cbc:TaxCurrencyCode", "vat_currency_code"),
        node("cbc:AccountingCost", "buyer_accounting_reference"),
        node("cbc:BuyerReference", "buyer_reference"),
        node("cac:InvoicePeriod/cbc:StartDate", "period_start"),
        node("cac:InvoicePeriod/cbc:EndDate", "period_end"),
        node(
            "cac:InvoicePeriod/cbc:DescriptionCode",
            "vat_point_date_code",
        ),
        node("cac:OrderReference/cbc:ID", "order_reference"),
        node(
            "cac:OrderReference/cbc:SalesOrderID",
            "sales_order_reference",
        ),
        repeat(
            "cac:BillingReference",
            "received_invoice_references",
            "invoice_id",
        ),
        node(&preceding("cbc:ID"), "invoice_number"),
        node(&preceding("cbc:IssueDate"), "issue_date"),
        node(
            "cac:DespatchDocumentReference/cbc:ID",
            "despatch_advice_reference",
        ),
        node(
            "cac:ReceiptDocumentReference/cbc:ID",
            "receiving_advice_reference",
        ),
        node(
            "cac:OriginatorDocumentReference/cbc:ID",
            "tender_or_lot_reference",
        ),
        node("cac:ContractDocumentReference/cbc:ID", "contract_reference"),
        repeat(
            "cac:AdditionalDocumentReference",
            "received_invoice_documents",
            "invoice_id",
        ),
        node("cac:AdditionalDocumentReference/cbc:ID", "document_id"),
        node(
            "cac:AdditionalDocumentReference/cbc:ID/@schemeID",
            "document_id_scheme",
        ),
        node(
            "cac:AdditionalDocumentReference/cbc:DocumentTypeCode",
            "type_code",
        ),
        node(
            "cac:AdditionalDocumentReference/cbc:DocumentDescription",
            "description",
        ),
        node(&attachment("cbc:EmbeddedDocumentBinaryObject"), "content"),
        node(
            &attachment("cbc:EmbeddedDocumentBinaryObject/@mimeCode"),
            "mime_type",
        ),
        node(
            &attachment("cbc:EmbeddedDocumentBinaryObject/@filename"),
            "file_name",
        ),
        node(&attachment("cac:ExternalReference/cbc:URI"), "uri"),
        node("cac:ProjectReference/cbc:ID", "project_reference"),
    ]);

    let seller = |rest: &str| format!("cac:AccountingSupplierParty/cac:Party/{rest}");
    nodes.extend([
        node(&seller("cbc:EndpointID"), "seller_electronic_address"),
        node(
            &seller("cbc:EndpointID/@schemeID"),
            "seller_electronic_address_scheme",
        ),
        repeat(
            &seller("cac:PartyIdentification"),
            "received_invoice_seller_ids",
            "invoice_id",
        ),
        node(&seller("cac:PartyIdentification/cbc:ID"), "identifier"),
        node(
            &seller("cac:PartyIdentification/cbc:ID/@schemeID"),
            "scheme",
        ),
        node(&seller("cac:PartyName/cbc:Name"), "seller_trading_name"),
    ]);
    nodes.extend(address(&seller("cac:PostalAddress"), "seller"));
    nodes.extend([
        repeat(
            &seller("cac:PartyTaxScheme"),
            "received_invoice_seller_tax_ids",
            "invoice_id",
        ),
        node(&seller("cac:PartyTaxScheme/cbc:CompanyID"), "tax_id"),
        node(
            &seller("cac:PartyTaxScheme/cac:TaxScheme/cbc:ID"),
            "tax_scheme",
        ),
        node(
            &seller("cac:PartyLegalEntity/cbc:RegistrationName"),
            "seller_name",
        ),
        node(
            &seller("cac:PartyLegalEntity/cbc:CompanyID"),
            "seller_registration_id",
        ),
        node(
            &seller("cac:PartyLegalEntity/cbc:CompanyID/@schemeID"),
            "seller_registration_id_scheme",
        ),
        node(
            &seller("cac:PartyLegalEntity/cbc:CompanyLegalForm"),
            "seller_legal_information",
        ),
        node(&seller("cac:Contact/cbc:Name"), "seller_contact"),
        node(&seller("cac:Contact/cbc:Telephone"), "seller_phone"),
        node(&seller("cac:Contact/cbc:ElectronicMail"), "seller_email"),
    ]);

    let buyer = |rest: &str| format!("cac:AccountingCustomerParty/cac:Party/{rest}");
    nodes.extend([
        node(&buyer("cbc:EndpointID"), "buyer_electronic_address"),
        node(
            &buyer("cbc:EndpointID/@schemeID"),
            "buyer_electronic_address_scheme",
        ),
        node(&buyer("cac:PartyIdentification/cbc:ID"), "buyer_identifier"),
        node(
            &buyer("cac:PartyIdentification/cbc:ID/@schemeID"),
            "buyer_identifier_scheme",
        ),
        node(&buyer("cac:PartyName/cbc:Name"), "buyer_trading_name"),
    ]);
    nodes.extend(address(&buyer("cac:PostalAddress"), "buyer"));
    let payee = |rest: &str| format!("cac:PayeeParty/{rest}");
    nodes.extend([
        node(&buyer("cac:PartyTaxScheme/cbc:CompanyID"), "buyer_vat_id"),
        constant(&buyer("cac:PartyTaxScheme/cac:TaxScheme/cbc:ID"), "VAT"),
        node(
            &buyer("cac:PartyLegalEntity/cbc:RegistrationName"),
            "buyer_name",
        ),
        node(
            &buyer("cac:PartyLegalEntity/cbc:CompanyID"),
            "buyer_registration_id",
        ),
        node(
            &buyer("cac:PartyLegalEntity/cbc:CompanyID/@schemeID"),
            "buyer_registration_id_scheme",
        ),
        node(&buyer("cac:Contact/cbc:Name"), "buyer_contact"),
        node(&buyer("cac:Contact/cbc:Telephone"), "buyer_phone"),
        node(&buyer("cac:Contact/cbc:ElectronicMail"), "buyer_email"),
        node(&payee("cac:PartyIdentification/cbc:ID"), "payee_identifier"),
        node(
            &payee("cac:PartyIdentification/cbc:ID/@schemeID"),
            "payee_identifier_scheme",
        ),
        node(&payee("cac:PartyName/cbc:Name"), "payee_name"),
        node(
            &payee("cac:PartyLegalEntity/cbc:CompanyID"),
            "payee_registration_id",
        ),
        node(
            &payee("cac:PartyLegalEntity/cbc:CompanyID/@schemeID"),
            "payee_registration_id_scheme",
        ),
    ]);

    let representative = |rest: &str| format!("cac:TaxRepresentativeParty/{rest}");
    nodes.push(node(
        &representative("cac:PartyName/cbc:Name"),
        "tax_representative_name",
    ));
    nodes.extend(address(
        &representative("cac:PostalAddress"),
        "tax_representative",
    ));
    let location = |rest: &str| format!("cac:Delivery/cac:DeliveryLocation/{rest}");
    nodes.extend([
        node(
            &representative("cac:PartyTaxScheme/cbc:CompanyID"),
            "tax_representative_vat_id",
        ),
        constant(
            &representative("cac:PartyTaxScheme/cac:TaxScheme/cbc:ID"),
            "VAT",
        ),
        node("cac:Delivery/cbc:ActualDeliveryDate", "delivery_date"),
        node(&location("cbc:ID"), "delivery_location_id"),
        node(&location("cbc:ID/@schemeID"), "delivery_location_id_scheme"),
    ]);
    nodes.extend(address(&location("cac:Address"), "delivery"));

    let payment = |rest: &str| format!("cac:PaymentMeans/{rest}");
    nodes.extend([
        node(
            "cac:Delivery/cac:DeliveryParty/cac:PartyName/cbc:Name",
            "delivery_party_name",
        ),
        repeat(
            "cac:PaymentMeans",
            "received_invoice_payments",
            "invoice_id",
        ),
        node(&payment("cbc:PaymentMeansCode"), "means_code"),
        node(&payment("cbc:PaymentMeansCode/@name"), "means_name"),
    ]);
    if credit {
        nodes.push(node(&payment("cbc:PaymentDueDate"), "due_date"));
    }
    nodes.extend([
        node(&payment("cbc:PaymentID"), "payment_id"),
        node(
            &payment("cac:CardAccount/cbc:PrimaryAccountNumberID"),
            "card_number",
        ),
        node(&payment("cac:CardAccount/cbc:NetworkID"), "card_network"),
        node(&payment("cac:CardAccount/cbc:HolderName"), "card_holder"),
        node(
            &payment("cac:PayeeFinancialAccount/cbc:ID"),
            "account_number",
        ),
        node(
            &payment("cac:PayeeFinancialAccount/cbc:Name"),
            "account_name",
        ),
        node(
            &payment("cac:PayeeFinancialAccount/cac:FinancialInstitutionBranch/cbc:ID"),
            "bank",
        ),
        node(&payment("cac:PaymentMandate/cbc:ID"), "mandate_reference"),
        node(
            &payment("cac:PaymentMandate/cac:PayerFinancialAccount/cbc:ID"),
            "debited_account",
        ),
        node("cac:PaymentTerms/cbc:Note", "payment_terms"),
        repeat(
            "cac:AllowanceCharge",
            "received_invoice_charges",
            "invoice_id",
        ),
    ]);
    nodes.extend(charge("cac:AllowanceCharge", true));

    let subtotal = |rest: &str| format!("cac:TaxTotal/cac:TaxSubtotal/{rest}");
    nodes.extend([
        repeat("cac:TaxTotal", "received_invoice_tax_totals", "invoice_id"),
        node("cac:TaxTotal/cbc:TaxAmount", "tax_amount"),
        node("cac:TaxTotal/cbc:TaxAmount/@currencyID", "currency"),
        repeat(
            "cac:TaxTotal/cac:TaxSubtotal",
            "received_invoice_vat",
            "tax_total_id",
        ),
        node(&subtotal("cbc:TaxableAmount"), "taxable_amount"),
        node(&subtotal("cbc:TaxableAmount/@currencyID"), "currency"),
        node(&subtotal("cbc:TaxAmount"), "tax_amount"),
        node(&subtotal("cbc:TaxAmount/@currencyID"), "currency"),
        node(&subtotal("cac:TaxCategory/cbc:ID"), "vat_category"),
        node(&subtotal("cac:TaxCategory/cbc:Percent"), "vat_rate"),
        node(
            &subtotal("cac:TaxCategory/cbc:TaxExemptionReasonCode"),
            "exemption_reason_code",
        ),
        node(
            &subtotal("cac:TaxCategory/cbc:TaxExemptionReason"),
            "exemption_reason",
        ),
        constant(&subtotal("cac:TaxCategory/cac:TaxScheme/cbc:ID"), "VAT"),
    ]);
    for (place, column) in [
        ("LineExtensionAmount", "line_total"),
        ("TaxExclusiveAmount", "tax_exclusive_total"),
        ("TaxInclusiveAmount", "tax_inclusive_total"),
        ("AllowanceTotalAmount", "allowance_total"),
        ("ChargeTotalAmount", "charge_total"),
        ("PrepaidAmount", "prepaid_amount"),
        ("PayableRoundingAmount", "rounding_amount"),
        ("PayableAmount", "payable_amount"),
    ] {
        let path = format!("cac:LegalMonetaryTotal/cbc:{place}");
        nodes.push(node(&path, column));
        nodes.push(node(&format!("{path}/@currencyID"), "currency_code"));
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
        repeat(line_element, "received_invoice_lines", "invoice_id"),
        node(&line("cbc:ID"), "line_id"),
        node(&line("cbc:Note"), "note"),
        node(&line(quantity), "quantity"),
        node(&line(&format!("{quantity}/@unitCode")), "unit"),
        node(&line("cbc:LineExtensionAmount"), "line_amount"),
        node(&line("cbc:LineExtensionAmount/@currencyID"), "currency"),
        node(&line("cbc:AccountingCost"), "buyer_accounting_reference"),
        node(&line("cac:InvoicePeriod/cbc:StartDate"), "period_start"),
        node(&line("cac:InvoicePeriod/cbc:EndDate"), "period_end"),
        node(
            &line("cac:OrderLineReference/cbc:LineID"),
            "order_line_reference",
        ),
        node(&line("cac:DocumentReference/cbc:ID"), "object_id"),
        node(
            &line("cac:DocumentReference/cbc:ID/@schemeID"),
            "object_id_scheme",
        ),
        node(
            &line("cac:DocumentReference/cbc:DocumentTypeCode"),
            "object_type_code",
        ),
        repeat(
            &line("cac:AllowanceCharge"),
            "received_invoice_line_charges",
            "line_id",
        ),
    ]);
    nodes.extend(charge(&line("cac:AllowanceCharge"), false));
    let classification = |rest: &str| item(&format!("cac:CommodityClassification/{rest}"));
    nodes.extend([
        node(&item("cbc:Description"), "description"),
        node(&item("cbc:Name"), "item"),
        node(
            &item("cac:BuyersItemIdentification/cbc:ID"),
            "buyer_item_id",
        ),
        node(
            &item("cac:SellersItemIdentification/cbc:ID"),
            "seller_item_id",
        ),
        node(
            &item("cac:StandardItemIdentification/cbc:ID"),
            "standard_item_id",
        ),
        node(
            &item("cac:StandardItemIdentification/cbc:ID/@schemeID"),
            "standard_item_id_scheme",
        ),
        node(
            &item("cac:OriginCountry/cbc:IdentificationCode"),
            "origin_country",
        ),
        repeat(
            &item("cac:CommodityClassification"),
            "received_invoice_line_classes",
            "line_id",
        ),
        node(&classification("cbc:ItemClassificationCode"), "code"),
        node(
            &classification("cbc:ItemClassificationCode/@listID"),
            "scheme",
        ),
        node(
            &classification("cbc:ItemClassificationCode/@listVersionID"),
            "scheme_version",
        ),
        node(&item("cac:ClassifiedTaxCategory/cbc:ID"), "vat_category"),
        node(&item("cac:ClassifiedTaxCategory/cbc:Percent"), "vat_rate"),
        constant(
            &item("cac:ClassifiedTaxCategory/cac:TaxScheme/cbc:ID"),
            "VAT",
        ),
        repeat(
            &item("cac:AdditionalItemProperty"),
            "received_invoice_line_properties",
            "line_id",
        ),
        node(&item("cac:AdditionalItemProperty/cbc:Name"), "name"),
        node(&item("cac:AdditionalItemProperty/cbc:Value"), "value"),
        node(&price("cbc:PriceAmount"), "price"),
        node(&price("cbc:PriceAmount/@currencyID"), "currency"),
        node(&price("cbc:BaseQuantity"), "base_quantity"),
        node(&price("cbc:BaseQuantity/@unitCode"), "base_quantity_unit"),
        constant(&price("cac:AllowanceCharge/cbc:ChargeIndicator"), "false"),
        node(&price("cac:AllowanceCharge/cbc:Amount"), "price_discount"),
        node(
            &price("cac:AllowanceCharge/cbc:Amount/@currencyID"),
            "currency",
        ),
        node(&price("cac:AllowanceCharge/cbc:BaseAmount"), "gross_price"),
        node(
            &price("cac:AllowanceCharge/cbc:BaseAmount/@currencyID"),
            "currency",
        ),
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
