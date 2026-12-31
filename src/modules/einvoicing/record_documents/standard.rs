//! Standard documents printed from the XML of an invoice. This file only passes
//! the raw values on, under the names a template of a profile reads them. The
//! template the user picked decides everything a reader sees: the title, the
//! wording, the layout and the warnings.

use common::iso_money::{money_from_strings, money_text};
use common::proto::kompress::einvoicing::{DocumentLanguage, StandardDocument};
use fluent_templates::{LanguageIdentifier, langid};
use serde_json::{Map, Value, json};
use tonic::{Code, Status};

use crate::documents::autogenerate::frozen::Printable;
use crate::modules::einvoicing::received::{CAC, CBC};
use crate::modules::einvoicing::ubl::Node;
use crate::modules::xml::XmlElement;

/// Every language has the same keys, so one file is enough to list them.
const WORDING: &str = include_str!("../../../../locales/en/standard_documents.ftl");

const SELLER: &str = "AccountingSupplierParty";
const BUYER: &str = "AccountingCustomerParty";

fn unknown() -> Status {
    crate::i18n::status(Code::InvalidArgument, "server-printed-template")
}

fn language(value: DocumentLanguage) -> Result<LanguageIdentifier, Status> {
    Ok(match value {
        DocumentLanguage::Unspecified => return Err(unknown()),
        DocumentLanguage::English => langid!("en"),
        DocumentLanguage::Slovak => langid!("sk"),
        DocumentLanguage::Czech => langid!("cs"),
        DocumentLanguage::Hungarian => langid!("hu"),
    })
}

/// `standard-invoice = Faktúra` arrives in the template as `"invoice": "Faktúra"`.
fn labels(language: &LanguageIdentifier) -> Map<String, Value> {
    WORDING
        .lines()
        .filter_map(|line| line.split_once(" = "))
        .filter_map(|(key, _)| {
            let name = key.strip_prefix("standard-")?;
            Some((name.to_owned(), Value::String(crate::i18n::text_in(language, key))))
        })
        .collect()
}

fn part<'a>(node: Option<Node<'a>>, path: &[&'static str]) -> Option<Node<'a>> {
    path.iter()
        .try_fold(node?, |parent, name| parent.children(CAC, name).next())
}

fn parts<'a>(node: Option<Node<'a>>, name: &'static str) -> impl Iterator<Item = Node<'a>> {
    node.into_iter()
        .flat_map(move |parent| parent.children(CAC, name))
}

fn field<'a>(node: Option<Node<'a>>, name: &'static str) -> Option<Node<'a>> {
    node?
        .children(CBC, name)
        .find(|child| !child.0.text.trim().is_empty())
}

fn text(node: Option<Node<'_>>, name: &'static str) -> Option<String> {
    field(node, name).map(|child| child.0.text.trim().to_owned())
}

fn attribute(node: Option<Node<'_>>, name: &str) -> Option<String> {
    node.and_then(|node| {
        node.0
            .attributes
            .iter()
            .find(|(key, _)| key.namespace.is_none() && key.local == name)
    })
    .map(|(_, value)| value.trim().to_owned())
}

/// Without a currency it is no money, so it is left out.
fn money(node: Option<Node<'_>>, name: &'static str) -> Option<Value> {
    let currency = attribute(field(node, name), "currencyID")?;
    let money = money_from_strings(&currency, &text(node, name)?).ok()?;
    Some(json!({"amount": money_text(&money), "currency": currency}))
}

fn joined(values: impl IntoIterator<Item = Option<String>>, separator: &str) -> Option<String> {
    let values: Vec<_> = values.into_iter().flatten().collect();
    (!values.is_empty()).then(|| values.join(separator))
}

/// The number for VAT, or the tax number under any other scheme.
fn tax_id(party: Option<Node<'_>>, vat: bool) -> Option<String> {
    parts(party, "PartyTaxScheme")
        .map(Some)
        .filter(|tax| (text(part(*tax, &["TaxScheme"]), "ID").as_deref() == Some("VAT")) == vat)
        .find_map(|tax| text(tax, "CompanyID"))
}

/// The identifier of a party, or the one its bank gave it for SEPA direct debits.
fn identifier(party: Option<Node<'_>>, sepa: bool) -> Option<String> {
    parts(party, "PartyIdentification")
        .map(Some)
        .filter(|id| (attribute(field(*id, "ID"), "schemeID").as_deref() == Some("SEPA")) == sepa)
        .find_map(|id| text(id, "ID"))
}

/// The columns of an address. Their names begin with whose it is, `Buyer city`.
fn address(whose: &str, node: Option<Node<'_>>) -> Vec<(String, Option<String>)> {
    let street = [
        text(node, "StreetName"),
        text(node, "AdditionalStreetName"),
        text(part(node, &["AddressLine"]), "Line"),
    ];
    vec![
        (format!("{whose} street"), joined(street, ", ")),
        (format!("{whose} postal code"), text(node, "PostalZone")),
        (format!("{whose} city"), text(node, "CityName")),
        (format!("{whose} country"), text(part(node, &["Country"]), "IdentificationCode")),
    ]
}

fn party(whose: &str, node: Option<Node<'_>>) -> Vec<(String, Option<String>)> {
    let legal = part(node, &["PartyLegalEntity"]);
    let contact = part(node, &["Contact"]);
    let endpoint = field(node, "EndpointID");
    let name = text(legal, "RegistrationName").or_else(|| text(part(node, &["PartyName"]), "Name"));
    let mut columns = address(whose, part(node, &["PostalAddress"]));
    columns.extend([
        (format!("{whose} name"), name),
        (format!("{whose} registration id"), text(legal, "CompanyID")),
        (format!("{whose} vat id"), tax_id(node, true)),
        (format!("{whose} electronic address"), text(node, "EndpointID")),
        (format!("{whose} electronic address scheme"), attribute(endpoint, "schemeID")),
        (format!("{whose} contact"), text(contact, "Name")),
        (format!("{whose} telephone"), text(contact, "Telephone")),
        (format!("{whose} email"), text(contact, "ElectronicMail")),
    ]);
    columns
}

/// The other numbers of the invoice, each from an element of its own.
fn numbers(root: Option<Node<'_>>) -> Vec<(String, Option<String>)> {
    let (seller, payee) = (part(root, &[SELLER, "Party"]), part(root, &["PayeeParty"]));
    let document = |name: &'static str| text(part(root, &[name]), "ID");
    // A credit note has no element for its project, so it stands there as a reference with the code 50.
    let project = document("ProjectReference").or_else(|| {
        parts(root, "AdditionalDocumentReference")
            .map(Some)
            .filter(|reference| text(*reference, "DocumentTypeCode").as_deref() == Some("50"))
            .find_map(|reference| text(reference, "ID"))
    });
    vec![
        ("Contract reference".into(), document("ContractDocumentReference")),
        ("Project reference".into(), project),
        ("Receipt reference".into(), document("ReceiptDocumentReference")),
        ("Tender reference".into(), document("OriginatorDocumentReference")),
        ("Delivery location ID".into(), text(part(root, &["Delivery", "DeliveryLocation"]), "ID")),
        ("SEPA creditor ID".into(), identifier(seller, true).or_else(|| identifier(payee, true))),
        ("Payee identifier".into(), identifier(payee, false)),
        ("Payee registration ID".into(), text(part(payee, &["PartyLegalEntity"]), "CompanyID")),
    ]
}

fn header(root: Option<Node<'_>>) -> Value {
    let (seller, buyer) = (part(root, &[SELLER, "Party"]), part(root, &[BUYER, "Party"]));
    let delivery = part(root, &["Delivery"]);
    let period = part(root, &["InvoicePeriod"]);
    let order = part(root, &["OrderReference"]);
    let total = part(root, &["LegalMonetaryTotal"]);
    let due = text(root, "DueDate").or_else(|| {
        parts(root, "PaymentMeans").find_map(|means| text(Some(means), "PaymentDueDate"))
    });
    let notes = root
        .into_iter()
        .flat_map(|root| root.children(CBC, "Note"))
        .map(|note| Some(note.0.text.trim().to_owned()).filter(|note| !note.is_empty()));
    // The first total is in the currency of the invoice. Another one repeats the tax in euros.
    let mut taxes = parts(root, "TaxTotal").map(|total| money(Some(total), "TaxAmount"));
    let tax = taxes.next().flatten();
    let tax_in_euros = taxes.flatten().find(|tax| tax["currency"] == "EUR");
    let mut columns = json!({
        "Root": root.map(|root| root.0.name.local.as_str()),
        "Profile ID": text(root, "ProfileID"),
        "Number": text(root, "ID"),
        "Type code": text(root, "InvoiceTypeCode").or_else(|| text(root, "CreditNoteTypeCode")),
        "Issue date": text(root, "IssueDate"),
        "Tax point date": text(root, "TaxPointDate"),
        "Delivery date": text(delivery, "ActualDeliveryDate"),
        "Due date": due,
        "Period start": text(period, "StartDate"),
        "Period end": text(period, "EndDate"),
        "Order reference": text(order, "ID"),
        "Sales order reference": text(order, "SalesOrderID"),
        "Buyer reference": text(root, "BuyerReference"),
        "Delivery note": text(part(root, &["DespatchDocumentReference"]), "ID"),
        "Currency code": text(root, "DocumentCurrencyCode"),
        "VAT currency code": text(root, "TaxCurrencyCode"),
        "Payment terms": text(part(root, &["PaymentTerms"]), "Note"),
        "Note": joined(notes, "\n"),
        "Payee name": text(part(root, &["PayeeParty", "PartyName"]), "Name"),
        "Seller tax id": tax_id(seller, false),
        "Seller legal information": text(part(seller, &["PartyLegalEntity"]), "CompanyLegalForm"),
        "Delivery name": text(part(delivery, &["DeliveryParty", "PartyName"]), "Name"),
        "Line total": money(total, "LineExtensionAmount"),
        "Tax exclusive total": money(total, "TaxExclusiveAmount"),
        "Tax total": tax,
        "VAT in EUR": tax_in_euros,
        "Tax inclusive total": money(total, "TaxInclusiveAmount"),
        "Prepaid amount": money(total, "PrepaidAmount"),
        "Rounding amount": money(total, "PayableRoundingAmount"),
        "Payable amount": money(total, "PayableAmount"),
    });
    let place = part(delivery, &["DeliveryLocation", "Address"]);
    let sides = [party("Seller", seller), party("Buyer", buyer), address("Delivery", place), numbers(root)];
    for (column, value) in sides.concat() {
        columns[column] = value.into();
    }
    columns
}

fn reference(billing: Node<'_>) -> Value {
    let original = part(Some(billing), &["InvoiceDocumentReference"]);
    json!({"einvoice_references": {
        "Original invoice number": text(original, "ID"),
        "Original issue date": text(original, "IssueDate"),
    }})
}

fn account(means: Node<'_>) -> Value {
    let account = part(Some(means), &["PayeeFinancialAccount"]);
    let card = part(Some(means), &["CardAccount"]);
    let mandate = part(Some(means), &["PaymentMandate"]);
    // A text without its code is wrong, but a draft shows it all the same.
    let code = means.children(CBC, "PaymentMeansCode").next();
    json!({"einvoice_accounts": {
        "IBAN": text(account, "ID"),
        "Account name": text(account, "Name"),
        "Payment ID": text(Some(means), "PaymentID"),
        "Payment means": text(Some(means), "PaymentMeansCode"),
        "Payment means text": attribute(code, "name"),
        "Payment provider ID": text(part(account, &["FinancialInstitutionBranch"]), "ID"),
        "Card last 4 to 6 digits": text(card, "PrimaryAccountNumberID"),
        "Card network ID": text(card, "NetworkID"),
        "Card holder": text(card, "HolderName"),
        "Mandate reference": text(mandate, "ID"),
        "Debited account": text(part(mandate, &["PayerFinancialAccount"]), "ID"),
    }})
}

fn attachment(reference: Node<'_>) -> Value {
    let reference = Some(reference);
    // A name without its file is wrong, but a draft shows it all the same.
    let file = part(reference, &["Attachment"])
        .and_then(|attachment| attachment.children(CBC, "EmbeddedDocumentBinaryObject").next());
    json!({"einvoice_attachments": {
        "Document ID": text(reference, "ID"),
        "Document type code": text(reference, "DocumentTypeCode"),
        "Description": text(reference, "DocumentDescription"),
        "File name": attribute(file, "filename"),
        "URI": text(part(reference, &["Attachment", "ExternalReference"]), "URI"),
    }})
}

/// The discounts and charges of the invoice or of one line, as rows of `table`.
fn discounts(table: &str, node: Option<Node<'_>>) -> Vec<Value> {
    parts(node, "AllowanceCharge")
        .map(Some)
        .map(|change| {
            let charge = text(change, "ChargeIndicator");
            json!({table: {
                "Charge": matches!(charge.as_deref(), Some("true" | "1")),
                "Reason": text(change, "AllowanceChargeReason"),
                "Amount": money(change, "Amount"),
            }})
        })
        .collect()
}

fn property(property: Node<'_>) -> Value {
    json!({"einvoice_line_properties": {
        "Name": text(Some(property), "Name"),
        "Value": text(Some(property), "Value"),
    }})
}

fn code(classification: Node<'_>) -> Value {
    let classification = Some(classification);
    json!({"einvoice_line_codes": {
        "Code": text(classification, "ItemClassificationCode"),
        "Scheme": attribute(field(classification, "ItemClassificationCode"), "listID"),
    }})
}

fn line(line: Node<'_>) -> Value {
    let line = Some(line);
    let item = part(line, &["Item"]);
    let category = part(item, &["ClassifiedTaxCategory"]);
    let period = part(line, &["InvoicePeriod"]);
    let price = part(line, &["Price"]);
    // An invoice counts what it invoices and a credit note what it credits.
    let quantity = ["InvoicedQuantity", "CreditedQuantity"]
        .into_iter()
        .find(|name| field(line, name).is_some());
    json!({
        "einvoice_lines": {
            "Line ID": text(line, "ID"),
            "Order line reference": text(part(line, &["OrderLineReference"]), "LineID"),
            "Buyer item ID": text(part(item, &["BuyersItemIdentification"]), "ID"),
            "Seller item ID": text(part(item, &["SellersItemIdentification"]), "ID"),
            "EAN": text(part(item, &["StandardItemIdentification"]), "ID"),
            "Origin country": text(part(item, &["OriginCountry"]), "IdentificationCode"),
            "Item": text(item, "Name"),
            "Description": text(item, "Description"),
            "Line note": text(line, "Note"),
            "Period start": text(period, "StartDate"),
            "Period end": text(period, "EndDate"),
            "Quantity": quantity.and_then(|name| text(line, name)),
            "Unit": quantity.and_then(|name| attribute(field(line, name), "unitCode")),
            "Unit price": money(price, "PriceAmount"),
            "Price base quantity": text(price, "BaseQuantity"),
            "Price base unit": attribute(field(price, "BaseQuantity"), "unitCode"),
            "VAT category": text(category, "ID"),
            "VAT rate": text(category, "Percent"),
            "Line amount": money(line, "LineExtensionAmount"),
        },
        "einvoice_line_codes": parts(item, "CommodityClassification").map(code).collect::<Vec<_>>(),
        "einvoice_line_properties": parts(item, "AdditionalItemProperty").map(property).collect::<Vec<_>>(),
        "einvoice_line_discounts": discounts("einvoice_line_discounts", line),
    })
}

fn vat(subtotal: Node<'_>) -> Value {
    let subtotal = Some(subtotal);
    let category = part(subtotal, &["TaxCategory"]);
    json!({"einvoice_vat": {
        "VAT category": text(category, "ID"),
        "VAT rate": text(category, "Percent"),
        "Taxable amount": money(subtotal, "TaxableAmount"),
        "Tax amount": money(subtotal, "TaxAmount"),
        "Exemption reason code": text(category, "TaxExemptionReasonCode"),
        "Exemption reason": text(category, "TaxExemptionReason"),
    }})
}

/// The same data whatever document the user picked.
fn data(language: &LanguageIdentifier, invoice: &XmlElement) -> Value {
    let root = Some(Node(invoice));
    let lines = parts(root, "InvoiceLine").chain(parts(root, "CreditNoteLine"));
    let subtotals = parts(root, "TaxTotal").flat_map(|total| parts(Some(total), "TaxSubtotal"));
    json!({
        "labels": labels(language),
        "einvoices": header(root),
        "einvoice_references": parts(root, "BillingReference").map(reference).collect::<Vec<_>>(),
        "einvoice_accounts": parts(root, "PaymentMeans").map(account).collect::<Vec<_>>(),
        "einvoice_attachments": parts(root, "AdditionalDocumentReference").map(attachment).collect::<Vec<_>>(),
        "einvoice_discounts": discounts("einvoice_discounts", root),
        "einvoice_lines": lines.map(line).collect::<Vec<_>>(),
        "einvoice_vat": subtotals.map(vat).collect::<Vec<_>>(),
    })
}

pub(in crate::modules::einvoicing) fn printable(
    document: StandardDocument,
    wording: DocumentLanguage,
    invoice: &XmlElement,
) -> Result<Printable, Status> {
    let template = match document {
        StandardDocument::Unspecified => return Err(unknown()),
        StandardDocument::Invoice => include_str!("standard/invoice.typ"),
        StandardDocument::Proforma => include_str!("standard/proforma.typ"),
        StandardDocument::DeliveryNote => include_str!("standard/delivery_note.typ"),
    };
    Ok(Printable::Typst(template.into(), data(&language(wording)?, invoice)))
}
