//! A taxed advance is deducted as negative lines on the final invoice.
//! Read the original VAT bases from the issued XML, never from an editable
//! table or an item description.

use std::collections::BTreeMap;

use common::iso_money::{IsoMoney, parse_decimal_exact};
use rust_decimal::Decimal;
use sqlx::PgConnection;
use tonic::Status;

use super::{Channel, DeliveryStatus, Issue, Severity, routing, xml};
use crate::modules::einvoicing::{
    format::tax::domestic_supplier,
    presets::DocumentType,
    received::{CAC, CBC},
    ubl::Node,
};

mod allocations;
mod credits;
#[cfg(test)]
mod tests;

use allocations::{Allocation, Usage};

#[derive(Default)]
pub(super) struct Plan {
    issued: Option<String>,
    receipt: bool,
    credited_final: Option<i64>,
    deductions: Vec<Allocation>,
}

fn issue(message: &str) -> Issue {
    Issue {
        path: "cac:BillingReference/cac:InvoiceDocumentReference".into(),
        severity: Severity::Error,
        message: message.into(),
    }
}

fn used() -> Issue {
    issue(
        "This deduction exceeds the available advance for the selected VAT category and rate. Check earlier deliveries and pending deductions.",
    )
}

pub(super) fn key(seller: &str, number: &str) -> String {
    crate::digest::sha256_hex(format!("{}\0{number}", seller.to_ascii_lowercase()).as_bytes())
}

struct Reference<'a> {
    number: &'a str,
    invoice: Node<'a>,
}

impl Reference<'_> {
    fn matches(&self, original: Node<'_>) -> bool {
        let issued = original.value("IssueDate").ok();
        original.value("ID").ok() == Some(self.number)
            && self.invoice.children(CBC, "IssueDate")
                .all(|date| date.text().is_ok_and(|value| Some(value) == issued))
    }
}

fn references<'a>(root: Node<'a>, seller: &str) -> Result<BTreeMap<String, Reference<'a>>, Issue> {
    let mut references = BTreeMap::new();
    // The validators report incomplete references. Still look up every
    // identifiable advance, even when another reference is incomplete.
    for invoice in root
        .children(CAC, "BillingReference")
        .flat_map(|reference| reference.children(CAC, "InvoiceDocumentReference"))
    {
        for number in invoice.children(CBC, "ID").filter_map(|id| id.text().ok()) {
            if references
                .insert(key(seller, number), Reference { number, invoice })
                .is_some()
            {
                return Err(issue("List each preceding invoice only once."));
            }
        }
    }
    Ok(references)
}

#[derive(Eq, Ord, PartialEq, PartialOrd)]
struct Vat {
    category: String,
    rate: Option<Decimal>,
}

impl Vat {
    fn of(category: Node<'_>) -> Option<Self> {
        let rate = if category.children(CBC, "Percent").next().is_some() {
            Some(parse_decimal_exact(category.value("Percent").ok()?).ok()?)
        } else {
            None
        };
        Some(Self {
            category: category.value("ID").ok()?.into(),
            rate,
        })
    }
}

struct Base {
    net: IsoMoney,
    vat: Vat,
}

impl Base {
    fn new(net: IsoMoney, category: Node<'_>) -> Option<Self> {
        Some(Self { net, vat: Vat::of(category)? })
    }

    fn negative_line(line: Node<'_>, currency: &str) -> Option<Self> {
        let net = line.money("LineExtensionAmount", currency)?;
        if *net.amount() >= Decimal::ZERO {
            return None;
        }
        let category = line
            .one(CAC, "Item")
            .ok()?
            .one(CAC, "ClassifiedTaxCategory")
            .ok()?;
        Self::new(-net, category)
    }
}

fn bases(
    original: Node<'_>,
    reference: &Reference<'_>,
    buyer: &str,
    currency: &str,
) -> Result<Vec<Base>, Issue> {
    if DocumentType::of(original.0) != Some(DocumentType::TaxInvoice)
        || !reference.matches(original)
        || !routing::participant(original.0, "AccountingCustomerParty")
            .is_ok_and(|original| original.eq_ignore_ascii_case(buyer))
        || original.value("DocumentCurrencyCode").ok() != Some(currency)
    {
        return Err(issue(
            "Check the original advance number, issue date, buyer and invoice currency.",
        ));
    }
    positive_bases(original, currency)
}

fn positive_bases(document: Node<'_>, currency: &str) -> Result<Vec<Base>, Issue> {
    let invalid = || {
        issue(
            "The advance or its credit needs a positive taxable amount and VAT category for every VAT breakdown.",
        )
    };
    let vat = document
        .children(CAC, "TaxTotal")
        .find(|vat| vat.children(CAC, "TaxSubtotal").next().is_some())
        .ok_or_else(invalid)?;
    let mut bases = Vec::new();
    for subtotal in vat.children(CAC, "TaxSubtotal") {
        let net = subtotal
            .money("TaxableAmount", currency)
            .ok_or_else(invalid)?;
        let category = subtotal.one(CAC, "TaxCategory").map_err(|_| invalid())?;
        if *net.amount() <= Decimal::ZERO {
            return Err(invalid());
        }
        bases.push(Base::new(net, category).ok_or_else(invalid)?);
    }
    if bases.is_empty() {
        return Err(invalid());
    }
    Ok(bases)
}

fn deductions(root: Node<'_>, currency: &str, issues: &mut Vec<Issue>) -> Vec<Base> {
    let mut requested = Vec::new();
    for line in root.children(CAC, "InvoiceLine") {
        let Some(base) = Base::negative_line(line, currency) else {
            continue;
        };
        let quantity = line
            .value("InvoicedQuantity")
            .ok()
            .and_then(|value| parse_decimal_exact(value).ok());
        let price = line
            .one(CAC, "Price")
            .ok()
            .and_then(|price| price.money("PriceAmount", currency));
        if quantity != Some(-Decimal::ONE) || price != Some(base.net) {
            issues.push(issue(
                "Use quantity -1 and the positive net amount of this deduction as the unit price.",
            ));
            continue;
        }
        requested.push(base);
    }
    if let Ok(total) = root.one(CAC, "LegalMonetaryTotal")
        && total
            .money("PrepaidAmount", currency)
            .is_some_and(|paid| !paid.amount().is_zero())
    {
        issues.push(Issue {
            path: "cac:LegalMonetaryTotal/cbc:PrepaidAmount".into(),
            severity: Severity::Warning,
            message: "Include only additional untaxed payments in Prepaid amount. Negative lines already deduct the referenced advances.".into(),
        });
    }
    requested
}

#[derive(sqlx::FromRow)]
struct Original {
    id: i64,
    billing_key: String,
    xml: String,
    document_sha256: String,
    status: String,
    sandbox: bool,
    advance_sandbox: bool,
}

pub(super) async fn plan(
    connection: &mut PgConnection,
    schema: i64,
    channel: &Channel,
    record: i64,
    document: &xml::XmlElement,
    issues: &mut Vec<Issue>,
) -> Result<Plan, Status> {
    let root = Node(document);
    let mut plan = Plan::default();
    let Some(kind) = DocumentType::of(document).filter(|_| domestic_supplier(root)) else {
        return Ok(plan);
    };
    let Ok(seller) = routing::participant(document, "AccountingSupplierParty") else {
        return Ok(plan); // Reported by the routing check.
    };
    match kind {
        DocumentType::CreditNote | DocumentType::FactoredCreditNote => {
            return credits::plan(connection, schema, channel, record, root, &seller, issues).await;
        }
        DocumentType::CommercialInvoice | DocumentType::FactoredInvoice
        | DocumentType::DebitNote | DocumentType::Correction | DocumentType::TaxInvoice => {
            plan.issued = root.value("ID").ok().map(|number| key(&seller, number));
            plan.receipt = kind == DocumentType::TaxInvoice;
            if !matches!(kind, DocumentType::CommercialInvoice | DocumentType::FactoredInvoice) {
                return Ok(plan);
            }
        }
        _ => return Ok(plan),
    }
    let references = match references(root, &seller) {
        Ok(references) if references.is_empty() => return Ok(plan),
        Ok(references) => references,
        Err(issue) => {
            issues.push(issue);
            return Ok(plan);
        }
    };
    let (Ok(buyer), Ok(currency)) = (
        routing::participant(document, "AccountingCustomerParty"),
        root.value("DocumentCurrencyCode"),
    ) else {
        return Ok(plan);
    };
    // Other references (including invoices issued outside this profile)
    // do not identify a local advance. Keep them as ordinary BT-25s.
    let originals = sqlx::query_as::<_, Original>(
        "SELECT DISTINCT ON (d.billing_key) d.id, d.billing_key, d.xml, d.document_sha256, d.status,
                COALESCE(c.sandbox, FALSE) AS sandbox, d.advance_sandbox
         FROM einvoicing_deliveries d
         JOIN einvoicing_channels c ON c.schema_id = d.schema_id AND c.id = $2
         WHERE d.schema_id = $1 AND d.billing_key = ANY($3) AND d.is_advance AND NOT d.retried
         ORDER BY d.billing_key, (d.advance_sandbox = COALESCE(c.sandbox, FALSE)) DESC,
                  (d.status IN ('accepted', 'tested')) DESC, d.id DESC",
    )
    .bind(schema).bind(channel.id)
    .bind(references.keys().cloned().collect::<Vec<_>>())
    .fetch_all(&mut *connection).await.map_err(crate::error::database)?;
    let mut expected = Vec::new();
    for original in originals {
        let status = DeliveryStatus::parse(&original.status)?;
        if !(status == DeliveryStatus::Accepted && !original.advance_sandbox
            || original.sandbox && original.advance_sandbox && status == DeliveryStatus::Tested)
        {
            issues.push(issue("A local advance must be accepted before it can be deducted. Sandbox receipts can only be used in the sandbox."));
            continue;
        }
        if crate::digest::sha256_hex(original.xml.as_bytes()) != original.document_sha256 {
            return Err(crate::error::data_loss(
                "Delivered advance XML digest mismatch",
            ));
        }
        let issued = xml::parse(&original.xml)?;
        match bases(
            Node(&issued),
            &references[&original.billing_key],
            &buyer,
            currency,
        ) {
            Ok(bases) => expected.push((original.id, bases)),
            Err(error) => issues.push(error),
        }
    }
    if !expected.is_empty() {
        let ids = expected.iter().map(|(id, _)| *id).collect::<Vec<_>>();
        let usage = Usage::load(connection, schema, &ids, Some((channel.table_id, record))).await?;
        let requested = deductions(root, currency, issues);
        match usage.allocate(expected, requested) {
            Ok(claims) => plan.deductions = claims,
            Err(error) => issues.push(error),
        }
    }
    Ok(plan)
}

impl Plan {
    /// Run in the same transaction as the pending submission, before sending.
    /// Locking the originals serializes competing claims. A refused attempt
    /// releases its claim, and an exact replay takes over its predecessor's.
    pub(super) async fn reserve(
        &self,
        connection: &mut PgConnection,
        schema: i64,
        submission: i64,
        sandbox: bool,
    ) -> Result<Option<Issue>, Status> {
        if self.issued.is_none() && sandbox {
            sqlx::query("UPDATE einvoicing_deliveries SET advance_sandbox = TRUE WHERE schema_id = $1 AND id = $2")
                .bind(schema).bind(submission).execute(&mut *connection).await.map_err(crate::error::database)?;
        }
        if let Some(key) = &self.issued {
            let result = sqlx::query(
                "UPDATE einvoicing_deliveries SET billing_key = $3, advance_sandbox = $4, is_advance = $5
                 WHERE schema_id = $1 AND id = $2",
            )
            .bind(schema)
            .bind(submission)
            .bind(key)
            .bind(sandbox)
            .bind(self.receipt)
            .execute(&mut *connection)
            .await;
            if let Err(sqlx::Error::Database(error)) = &result
                && error.constraint() == Some("einvoicing_advance_number_idx")
            {
                return Ok(Some(issue(
                    "This supplier already issued an advance invoice with that number.",
                )));
            }
            result.map_err(crate::error::database)?;
        }
        if let Some(original) = self.credited_final.filter(|_| !sandbox) {
            return credits::reserve(connection, schema, submission, original).await;
        }
        if !sandbox && !self.deductions.is_empty() {
            return allocations::reserve(connection, schema, submission, &self.deductions).await;
        }
        Ok(None)
    }
}
