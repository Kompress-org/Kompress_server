//! A taxed advance is deducted as negative lines on the final invoice.
//! Read the original VAT bases from the issued XML, never from an editable
//! table or an item description.

use std::collections::{BTreeMap, HashMap};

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

#[cfg(test)]
mod tests;

#[derive(Default)]
pub(super) struct Plan {
    issued: Option<String>,
    deductions: Vec<i64>,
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
        "Another final invoice already uses this advance. Check its delivery before deducting the advance again.",
    )
}

fn key(seller: &str, number: &str) -> String {
    crate::digest::sha256_hex(format!("{}\0{number}", seller.to_ascii_lowercase()).as_bytes())
}

struct Reference<'a> {
    number: &'a str,
    date: Option<&'a str>,
}

fn references<'a>(root: Node<'a>, seller: &str) -> Result<BTreeMap<String, Reference<'a>>, Issue> {
    let mut references = BTreeMap::new();
    for reference in root.children(CAC, "BillingReference") {
        let invalid = || issue("Enter the invoice number for each preceding invoice.");
        let invoice = reference
            .one(CAC, "InvoiceDocumentReference")
            .map_err(|_| invalid())?;
        let number = invoice.value("ID").map_err(|_| invalid())?;
        let date = if invoice.children(CBC, "IssueDate").next().is_some() {
            Some(invoice.value("IssueDate").map_err(|_| invalid())?)
        } else {
            None
        };
        if references
            .insert(key(seller, number), Reference { number, date })
            .is_some()
        {
            return Err(issue("List each preceding invoice only once."));
        }
    }
    Ok(references)
}

#[derive(Eq, Hash, PartialEq)]
struct Base {
    net: IsoMoney,
    category: String,
    rate: Option<Decimal>,
}

impl Base {
    fn new(net: IsoMoney, category: Node<'_>) -> Option<Self> {
        let rate = if category.children(CBC, "Percent").next().is_some() {
            Some(parse_decimal_exact(category.value("Percent").ok()?).ok()?)
        } else {
            None
        };
        Some(Self {
            net,
            category: category.value("ID").ok()?.into(),
            rate,
        })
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
        || original.value("ID").ok() != Some(reference.number)
        || reference
            .date
            .is_some_and(|date| Some(date) != original.value("IssueDate").ok())
        || !routing::participant(original.0, "AccountingCustomerParty")
            .is_ok_and(|original| original.eq_ignore_ascii_case(buyer))
        || original.value("DocumentCurrencyCode").ok() != Some(currency)
    {
        return Err(issue(
            "Check the original advance number, issue date, buyer and invoice currency.",
        ));
    }
    let invalid = || {
        issue(
            "The original advance needs a positive taxable amount and VAT category for every VAT breakdown.",
        )
    };
    let vat = original
        .children(CAC, "TaxTotal")
        .next()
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

fn check_lines(root: Node<'_>, currency: &str, expected: Vec<Base>, issues: &mut Vec<Issue>) {
    if expected.is_empty() {
        return;
    }
    // Two advances may have identical bases. Each needs its own line.
    let mut remaining = HashMap::new();
    for base in expected {
        *remaining.entry(base).or_insert(0_u32) += 1;
    }
    for line in root.children(CAC, "InvoiceLine") {
        let Some(count) =
            Base::negative_line(line, currency).and_then(|base| remaining.get_mut(&base))
        else {
            continue;
        };
        if *count == 0 {
            issues.push(issue(
                "A negative line deducts the same advance VAT base twice.",
            ));
            return;
        }
        let quantity = line
            .value("InvoicedQuantity")
            .ok()
            .and_then(|value| parse_decimal_exact(value).ok());
        let price = line
            .one(CAC, "Price")
            .ok()
            .and_then(|price| price.money("PriceAmount", currency));
        if quantity != Some(-Decimal::ONE)
            || !price.is_some_and(|price| *price.amount() > Decimal::ZERO)
        {
            issues.push(issue(
                "Use quantity -1 and a positive price for each deducted advance VAT base.",
            ));
            return;
        }
        *count -= 1;
    }
    if remaining.values().any(|count| *count > 0) {
        issues.push(issue("Deduct each advance VAT base once with quantity -1, a positive price, and the original net amount, VAT category and rate."));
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
}

#[derive(sqlx::FromRow)]
struct Original {
    id: i64,
    advance_key: String,
    xml: String,
    document_sha256: String,
    status: String,
    sandbox: bool,
    used_elsewhere: bool,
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
        DocumentType::TaxInvoice => {
            plan.issued = root.value("ID").ok().map(|number| key(&seller, number));
            return Ok(plan);
        }
        DocumentType::CommercialInvoice | DocumentType::FactoredInvoice => {}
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
        "SELECT DISTINCT ON (d.advance_key) d.id, d.advance_key, d.xml, d.document_sha256, d.status,
                COALESCE(c.sandbox, FALSE) AS sandbox, f.id IS NOT NULL AS used_elsewhere
         FROM einvoicing_deliveries d
         JOIN einvoicing_channels c ON c.schema_id = d.schema_id AND c.id = $2
         LEFT JOIN einvoicing_deliveries f ON f.schema_id = d.schema_id AND f.id = d.advance_settled_by
              AND NOT f.retried AND f.status NOT IN ('rejected', 'tested')
              AND (f.source_table_id, f.record_id) <> ($3, $4)
         WHERE d.schema_id = $1 AND d.advance_key = ANY($5) AND NOT d.retried
         ORDER BY d.advance_key, (d.advance_sandbox = COALESCE(c.sandbox, FALSE)) DESC,
                  (d.status IN ('accepted', 'tested')) DESC, d.id DESC",
    )
    .bind(schema).bind(channel.id).bind(channel.table_id).bind(record)
    .bind(references.keys().cloned().collect::<Vec<_>>())
    .fetch_all(connection).await.map_err(crate::error::database)?;
    let mut expected = Vec::new();
    for original in originals {
        let status = DeliveryStatus::parse(&original.status)?;
        if !(status == DeliveryStatus::Accepted
            || original.sandbox && status == DeliveryStatus::Tested)
        {
            issues.push(issue("A local advance must be accepted before it can be deducted. Sandbox receipts can only be used in the sandbox."));
            continue;
        }
        if original.used_elsewhere && !original.sandbox {
            issues.push(used());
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
            &references[&original.advance_key],
            &buyer,
            currency,
        ) {
            Ok(bases) => {
                expected.extend(bases);
                plan.deductions.push(original.id);
            }
            Err(error) => issues.push(error),
        }
    }
    check_lines(root, currency, expected, issues);
    Ok(plan)
}

impl Plan {
    /// Run in the same transaction as the pending submission, before sending.
    /// Updating the original serializes competing claims. A refused attempt
    /// releases its claim, and an exact replay takes over its predecessor's.
    pub(super) async fn reserve(
        &self,
        connection: &mut PgConnection,
        schema: i64,
        submission: i64,
        sandbox: bool,
    ) -> Result<Option<Issue>, Status> {
        if let Some(key) = &self.issued {
            let result = sqlx::query(
                "UPDATE einvoicing_deliveries SET advance_key = $3, advance_sandbox = $4
                 WHERE schema_id = $1 AND id = $2",
            )
            .bind(schema)
            .bind(submission)
            .bind(key)
            .bind(sandbox)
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
        if !sandbox && !self.deductions.is_empty() {
            let reserved = sqlx::query(
                "UPDATE einvoicing_deliveries d SET advance_settled_by = $2
                 WHERE d.schema_id = $1 AND d.id = ANY($3) AND d.status = 'accepted'
                   AND NOT d.advance_sandbox AND NOT d.retried
                   AND (d.advance_settled_by IS NULL OR EXISTS (
                       SELECT 1 FROM einvoicing_deliveries f
                       WHERE f.schema_id = $1 AND f.id = d.advance_settled_by
                         AND (f.retried OR f.status IN ('rejected', 'tested'))
                   ))",
            )
            .bind(schema)
            .bind(submission)
            .bind(&self.deductions)
            .execute(connection)
            .await
            .map_err(crate::error::database)?;
            if reserved.rows_affected() != self.deductions.len() as u64 {
                return Ok(Some(used()));
            }
        }
        Ok(None)
    }
}
