//! Tables for received Peppol BIS Billing 3.0 invoices and credit notes, and
//! the mappings that read documents into them.
//!
//! Every value the standard defines has a column, and every part that can
//! repeat has its own table, so any Peppol document fits. The module's
//! migration owns the tables; the catalog shows them like any other table,
//! and users read, write, link to and search them.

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

/// A table of the migration, with the names its columns are shown by.
struct Table {
    name: &'static str,
    /// The stored column rows are labelled by.
    display: &'static str,
    /// The column linking a repeated part to the part it repeats in.
    link: Option<Link>,
    /// (stored, shown) in storage order.
    columns: &'static [(&'static str, &'static str)],
}

struct Link {
    column: &'static str,
    version: &'static str,
    shown: &'static str,
    target: &'static str,
}

const TABLES: &[Table] = &[
    Table {
        name: "received_invoices",
        display: "number",
        link: None,
        columns: &[
            ("specification_id", "Specification ID"),
            ("business_process", "Business process"),
            ("number", "Number"),
            ("issue_date", "Issue date"),
            ("due_date", "Due date"),
            ("type_code", "Type code"),
            ("note", "Note"),
            ("vat_point_date", "VAT point date"),
            ("currency_code", "Currency code"),
            ("vat_currency_code", "VAT currency code"),
            ("buyer_accounting_reference", "Buyer accounting reference"),
            ("buyer_reference", "Buyer reference"),
            ("period_start", "Period start"),
            ("period_end", "Period end"),
            ("vat_point_date_code", "VAT point date code"),
            ("order_reference", "Order reference"),
            ("sales_order_reference", "Sales order reference"),
            ("despatch_advice_reference", "Despatch advice reference"),
            ("receiving_advice_reference", "Receiving advice reference"),
            ("tender_or_lot_reference", "Tender or lot reference"),
            ("contract_reference", "Contract reference"),
            ("project_reference", "Project reference"),
            ("seller_electronic_address", "Seller electronic address"),
            ("seller_electronic_address_scheme", "Seller electronic address scheme"),
            ("seller_trading_name", "Seller trading name"),
            ("seller_street", "Seller street"),
            ("seller_additional_street", "Seller additional street"),
            ("seller_city", "Seller city"),
            ("seller_postal_code", "Seller postal code"),
            ("seller_country_subdivision", "Seller country subdivision"),
            ("seller_address_line_3", "Seller address line 3"),
            ("seller_country", "Seller country"),
            ("seller_name", "Seller name"),
            ("seller_registration_id", "Seller registration ID"),
            ("seller_registration_id_scheme", "Seller registration ID scheme"),
            ("seller_legal_information", "Seller legal information"),
            ("seller_contact", "Seller contact"),
            ("seller_phone", "Seller phone"),
            ("seller_email", "Seller email"),
            ("buyer_electronic_address", "Buyer electronic address"),
            ("buyer_electronic_address_scheme", "Buyer electronic address scheme"),
            ("buyer_identifier", "Buyer identifier"),
            ("buyer_identifier_scheme", "Buyer identifier scheme"),
            ("buyer_trading_name", "Buyer trading name"),
            ("buyer_street", "Buyer street"),
            ("buyer_additional_street", "Buyer additional street"),
            ("buyer_city", "Buyer city"),
            ("buyer_postal_code", "Buyer postal code"),
            ("buyer_country_subdivision", "Buyer country subdivision"),
            ("buyer_address_line_3", "Buyer address line 3"),
            ("buyer_country", "Buyer country"),
            ("buyer_vat_id", "Buyer VAT ID"),
            ("buyer_name", "Buyer name"),
            ("buyer_registration_id", "Buyer registration ID"),
            ("buyer_registration_id_scheme", "Buyer registration ID scheme"),
            ("buyer_contact", "Buyer contact"),
            ("buyer_phone", "Buyer phone"),
            ("buyer_email", "Buyer email"),
            ("payee_identifier", "Payee identifier"),
            ("payee_identifier_scheme", "Payee identifier scheme"),
            ("payee_name", "Payee name"),
            ("payee_registration_id", "Payee registration ID"),
            ("payee_registration_id_scheme", "Payee registration ID scheme"),
            ("tax_representative_name", "Tax representative name"),
            ("tax_representative_street", "Tax representative street"),
            ("tax_representative_additional_street", "Tax representative additional street"),
            ("tax_representative_city", "Tax representative city"),
            ("tax_representative_postal_code", "Tax representative postal code"),
            ("tax_representative_country_subdivision", "Tax representative country subdivision"),
            ("tax_representative_address_line_3", "Tax representative address line 3"),
            ("tax_representative_country", "Tax representative country"),
            ("tax_representative_vat_id", "Tax representative VAT ID"),
            ("delivery_date", "Delivery date"),
            ("delivery_location_id", "Delivery location ID"),
            ("delivery_location_id_scheme", "Delivery location ID scheme"),
            ("delivery_street", "Delivery street"),
            ("delivery_additional_street", "Delivery additional street"),
            ("delivery_city", "Delivery city"),
            ("delivery_postal_code", "Delivery postal code"),
            ("delivery_country_subdivision", "Delivery country subdivision"),
            ("delivery_address_line_3", "Delivery address line 3"),
            ("delivery_country", "Delivery country"),
            ("delivery_party_name", "Delivery party name"),
            ("payment_terms", "Payment terms"),
            ("line_total", "Line total"),
            ("tax_exclusive_total", "Tax exclusive total"),
            ("tax_inclusive_total", "Tax inclusive total"),
            ("allowance_total", "Allowance total"),
            ("charge_total", "Charge total"),
            ("prepaid_amount", "Prepaid amount"),
            ("rounding_amount", "Rounding amount"),
            ("payable_amount", "Payable amount"),
        ],
    },
    Table {
        name: "received_invoice_seller_ids",
        display: "identifier",
        link: Some(Link {
            column: "invoice_id",
            version: "invoice_version",
            shown: "Invoice",
            target: "received_invoices",
        }),
        columns: &[
            ("identifier", "Identifier"),
            ("scheme", "Scheme"),
        ],
    },
    Table {
        name: "received_invoice_seller_tax_ids",
        display: "tax_id",
        link: Some(Link {
            column: "invoice_id",
            version: "invoice_version",
            shown: "Invoice",
            target: "received_invoices",
        }),
        columns: &[
            ("tax_id", "Tax ID"),
            ("tax_scheme", "Tax scheme"),
        ],
    },
    Table {
        name: "received_invoice_references",
        display: "invoice_number",
        link: Some(Link {
            column: "invoice_id",
            version: "invoice_version",
            shown: "Invoice",
            target: "received_invoices",
        }),
        columns: &[
            ("invoice_number", "Invoice number"),
            ("issue_date", "Issue date"),
        ],
    },
    Table {
        name: "received_invoice_documents",
        display: "document_id",
        link: Some(Link {
            column: "invoice_id",
            version: "invoice_version",
            shown: "Invoice",
            target: "received_invoices",
        }),
        columns: &[
            ("document_id", "Document ID"),
            ("document_id_scheme", "Document ID scheme"),
            ("type_code", "Type code"),
            ("description", "Description"),
            ("content", "Content"),
            ("mime_type", "MIME type"),
            ("file_name", "File name"),
            ("uri", "URI"),
        ],
    },
    Table {
        name: "received_invoice_payments",
        display: "means_code",
        link: Some(Link {
            column: "invoice_id",
            version: "invoice_version",
            shown: "Invoice",
            target: "received_invoices",
        }),
        columns: &[
            ("means_code", "Means code"),
            ("means_name", "Means name"),
            ("due_date", "Due date"),
            ("payment_id", "Payment ID"),
            ("card_number", "Card number"),
            ("card_network", "Card network"),
            ("card_holder", "Card holder"),
            ("account_number", "Account number"),
            ("account_name", "Account name"),
            ("bank", "Bank"),
            ("mandate_reference", "Mandate reference"),
            ("debited_account", "Debited account"),
        ],
    },
    Table {
        name: "received_invoice_charges",
        display: "reason",
        link: Some(Link {
            column: "invoice_id",
            version: "invoice_version",
            shown: "Invoice",
            target: "received_invoices",
        }),
        columns: &[
            ("charge", "Charge"),
            ("reason_code", "Reason code"),
            ("reason", "Reason"),
            ("percentage", "Percentage"),
            ("amount", "Amount"),
            ("base_amount", "Base amount"),
            ("currency", "Currency"),
            ("vat_category", "VAT category"),
            ("vat_rate", "VAT rate"),
        ],
    },
    Table {
        name: "received_invoice_tax_totals",
        display: "tax_amount",
        link: Some(Link {
            column: "invoice_id",
            version: "invoice_version",
            shown: "Invoice",
            target: "received_invoices",
        }),
        columns: &[
            ("tax_amount", "Tax amount"),
            ("currency", "Currency"),
        ],
    },
    Table {
        name: "received_invoice_vat",
        display: "taxable_amount",
        link: Some(Link {
            column: "tax_total_id",
            version: "tax_total_version",
            shown: "Tax total",
            target: "received_invoice_tax_totals",
        }),
        columns: &[
            ("taxable_amount", "Taxable amount"),
            ("tax_amount", "Tax amount"),
            ("currency", "Currency"),
            ("vat_category", "VAT category"),
            ("vat_rate", "VAT rate"),
            ("exemption_reason_code", "Exemption reason code"),
            ("exemption_reason", "Exemption reason"),
        ],
    },
    Table {
        name: "received_invoice_lines",
        display: "line_id",
        link: Some(Link {
            column: "invoice_id",
            version: "invoice_version",
            shown: "Invoice",
            target: "received_invoices",
        }),
        columns: &[
            ("line_id", "Line ID"),
            ("note", "Note"),
            ("quantity", "Quantity"),
            ("unit", "Unit"),
            ("line_amount", "Line amount"),
            ("currency", "Currency"),
            ("buyer_accounting_reference", "Buyer accounting reference"),
            ("period_start", "Period start"),
            ("period_end", "Period end"),
            ("order_line_reference", "Order line reference"),
            ("object_id", "Object ID"),
            ("object_id_scheme", "Object ID scheme"),
            ("object_type_code", "Object type code"),
            ("description", "Description"),
            ("item", "Item"),
            ("buyer_item_id", "Buyer item ID"),
            ("seller_item_id", "Seller item ID"),
            ("standard_item_id", "Standard item ID"),
            ("standard_item_id_scheme", "Standard item ID scheme"),
            ("origin_country", "Origin country"),
            ("vat_category", "VAT category"),
            ("vat_rate", "VAT rate"),
            ("price", "Price"),
            ("base_quantity", "Base quantity"),
            ("base_quantity_unit", "Base quantity unit"),
            ("price_discount", "Price discount"),
            ("gross_price", "Gross price"),
        ],
    },
    Table {
        name: "received_invoice_line_charges",
        display: "reason",
        link: Some(Link {
            column: "line_id",
            version: "line_version",
            shown: "Line",
            target: "received_invoice_lines",
        }),
        columns: &[
            ("charge", "Charge"),
            ("reason_code", "Reason code"),
            ("reason", "Reason"),
            ("percentage", "Percentage"),
            ("amount", "Amount"),
            ("base_amount", "Base amount"),
            ("currency", "Currency"),
        ],
    },
    Table {
        name: "received_invoice_line_classes",
        display: "code",
        link: Some(Link {
            column: "line_id",
            version: "line_version",
            shown: "Line",
            target: "received_invoice_lines",
        }),
        columns: &[
            ("code", "Code"),
            ("scheme", "Scheme"),
            ("scheme_version", "Scheme version"),
        ],
    },
    Table {
        name: "received_invoice_line_properties",
        display: "name",
        link: Some(Link {
            column: "line_id",
            version: "line_version",
            shown: "Line",
            target: "received_invoice_lines",
        }),
        columns: &[
            ("name", "Name"),
            ("value", "Value"),
        ],
    },
];

pub(super) fn declarations() -> Vec<ExposedTable> {
    TABLES
        .iter()
        .map(|table| {
            let mut exposed = ExposedTable::shared(table.name).catalog_managed();
            if let Some(link) = &table.link {
                exposed = exposed
                    .link(link.column, link.target, link.version)
                    .alias(link.column, link.shown);
            }
            for (stored, shown) in table.columns {
                exposed = exposed.alias(*stored, *shown);
            }
            exposed.display_by(table.display)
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
/// off and on again keeps what the user changed.
pub(super) async fn install(
    tx: &mut Transaction<'_, Postgres>,
    context: ModuleContext<'_>,
) -> Result<(), Status> {
    for document in [Document::Invoice, Document::CreditNote] {
        let mapping = mapping(context.profile_name, document);
        crate::modules::xml::service::add_mapping_on(&mut **tx, &mapping).await?;
    }
    Ok(())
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
    let preceding =
        |rest: &str| format!("cac:BillingReference/cac:InvoiceDocumentReference/{rest}");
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
        node(&payment("cac:PayeeFinancialAccount/cbc:ID"), "Account number"),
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
