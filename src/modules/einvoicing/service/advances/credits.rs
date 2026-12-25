//! A credit to a receipt consumes its credited VAT bases. A credit to a
//! final can release that final's deductions only after a complete reversal.
use std::collections::BTreeMap;

use common::iso_money::{IsoMoney, parse_decimal_exact};
use rust_decimal::Decimal;
use sqlx::PgConnection;
use tonic::Status;

use super::{
    CAC, CBC, Channel, DeliveryStatus, Issue, Node, Plan, Usage, Vat, bases, issue,
    positive_bases, routing, xml,
};

#[derive(PartialEq)]
struct Line<'a> {
    quantity: Decimal,
    unit: &'a str,
    net: IsoMoney,
    vat: Vat,
}

fn lines<'a>(
    document: Node<'a>,
    line_name: &'static str,
    quantity: &'static str,
    currency: &str,
) -> Option<BTreeMap<&'a str, Line<'a>>> {
    let mut result = BTreeMap::new();
    for line in document.children(CAC, line_name) {
        let id = line.value("ID").ok()?;
        let amount = line.one(CBC, quantity).ok()?;
        let unit = amount.0.attributes.iter()
            .find(|(attr, _)| attr.namespace.is_none() && attr.local == "unitCode")?;
        let category = line.one(CAC, "Item").ok()?.one(CAC, "ClassifiedTaxCategory").ok()?;
        let item = Line {
            quantity: parse_decimal_exact(amount.text().ok()?).ok()?,
            unit: unit.1.as_str(),
            net: line.money("LineExtensionAmount", currency)?,
            vat: Vat::of(category)?,
        };
        if result.insert(id, item).is_some() {
            return None;
        }
    }
    (!result.is_empty()).then_some(result)
}

#[derive(PartialEq)]
struct Taxes {
    total: IsoMoney,
    breakdown: BTreeMap<Vat, (IsoMoney, IsoMoney)>,
}

fn taxes(document: Node<'_>, currency: &str) -> Option<Taxes> {
    let mut totals = document.children(CAC, "TaxTotal")
        .filter(|tax| tax.children(CAC, "TaxSubtotal").next().is_some());
    let tax = totals.next()?;
    if totals.next().is_some() {
        return None;
    }
    let mut breakdown = BTreeMap::new();
    for sub in tax.children(CAC, "TaxSubtotal") {
        let vat = Vat::of(sub.one(CAC, "TaxCategory").ok()?)?;
        let amounts = (sub.money("TaxableAmount", currency)?, sub.money("TaxAmount", currency)?);
        if breakdown.insert(vat, amounts).is_some() {
            return None;
        }
    }
    Some(Taxes { total: tax.money("TaxAmount", currency)?, breakdown })
}

// Totals alone are insufficient, especially when negative deductions make
// the balance payable smaller than the value of the credited goods.
fn full_reversal(original: Node<'_>, credit: Node<'_>, currency: &str) -> Option<bool> {
    let invoice = original.one(CAC, "LegalMonetaryTotal").ok()?;
    let note = credit.one(CAC, "LegalMonetaryTotal").ok()?;
    for field in ["LineExtensionAmount", "TaxExclusiveAmount", "TaxInclusiveAmount", "PayableAmount"] {
        if invoice.money(field, currency)? != note.money(field, currency)? {
            return Some(false);
        }
    }
    let zero = crate::column_types::money::zero(currency).ok()?;
    for field in ["AllowanceTotalAmount", "ChargeTotalAmount", "PrepaidAmount", "PayableRoundingAmount"] {
        let amount = |node: Node<'_>| {
            if node.children(CBC, field).next().is_none() {
                Some(zero)
            } else {
                node.money(field, currency)
            }
        };
        if amount(invoice)? != amount(note)? {
            return Some(false);
        }
    }
    Some(taxes(original, currency)? == taxes(credit, currency)?
        && lines(original, "InvoiceLine", "InvoicedQuantity", currency)?
            == lines(credit, "CreditNoteLine", "CreditedQuantity", currency)?)
}

#[derive(sqlx::FromRow)]
struct Original {
    id: i64,
    status: String,
    is_advance: bool,
    has_deductions: bool,
    xml: String,
    document_sha256: String,
}

fn ambiguous() -> Issue {
    issue("Credit one accepted original invoice at a time. Check its number, issue date, seller, buyer and currency.")
}

pub(super) async fn plan(
    connection: &mut PgConnection,
    schema: i64,
    channel: &Channel,
    record: i64,
    credit: Node<'_>,
    seller: &str,
    issues: &mut Vec<Issue>,
) -> Result<Plan, Status> {
    let mut plan = Plan::default();
    let references = match super::references(credit, seller) {
        Ok(references) if references.is_empty() => return Ok(plan),
        Ok(references) => references,
        Err(error) => {
            issues.push(error);
            return Ok(plan);
        }
    };
    // Never choose the latest row when two local invoices share a number.
    // Include unrelated invoices when checking for ambiguous references.
    let originals = sqlx::query_as::<_, Original>(
        "SELECT d.id, d.status, d.is_advance, d.xml, d.document_sha256,
                EXISTS (SELECT 1 FROM einvoicing_advance_allocations a WHERE a.delivery_id = d.id) AS has_deductions
         FROM einvoicing_deliveries d
         JOIN einvoicing_channels c ON c.schema_id = d.schema_id AND c.id = $2
         WHERE d.schema_id = $1 AND d.billing_key = ANY($3) AND NOT d.retried
           AND NOT d.advance_sandbox AND NOT COALESCE(c.sandbox, FALSE)
           AND d.status NOT IN ('rejected', 'tested')",
    )
    .bind(schema)
    .bind(channel.id)
    .bind(references.keys().cloned().collect::<Vec<_>>())
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::database)?;
    if !originals.iter().any(|d| d.is_advance || d.has_deductions) {
        return Ok(plan);
    }
    let [original] = originals.as_slice() else {
        issues.push(ambiguous());
        return Ok(plan);
    };
    let Some(reference) = references.values().next() else {
        return Ok(plan);
    };
    if crate::digest::sha256_hex(original.xml.as_bytes()) != original.document_sha256 {
        return Err(crate::error::data_loss("Credited invoice XML digest mismatch"));
    }
    let issued = xml::parse(&original.xml)?;
    let invoice = Node(&issued);
    let (Ok(buyer), Ok(currency)) = (
        routing::participant(credit.0, "AccountingCustomerParty"),
        credit.value("DocumentCurrencyCode"),
    ) else {
        issues.push(ambiguous());
        return Ok(plan);
    };
    let single = credit.one(CAC, "BillingReference")
        .and_then(|reference| reference.one(CAC, "InvoiceDocumentReference"));
    if DeliveryStatus::parse(&original.status)? != DeliveryStatus::Accepted
        || !single.is_ok_and(|node| node.value("ID").ok() == Some(reference.number))
        || !reference.matches(invoice)
        || invoice.value("DocumentCurrencyCode").ok() != Some(currency)
        || !routing::participant(&issued, "AccountingSupplierParty").is_ok_and(|id| id.eq_ignore_ascii_case(seller))
        || !routing::participant(&issued, "AccountingCustomerParty").is_ok_and(|id| id.eq_ignore_ascii_case(&buyer))
    {
        issues.push(ambiguous());
        return Ok(plan);
    }
    if original.is_advance {
        let usage = Usage::load(connection, schema, &[original.id], Some((channel.table_id, record))).await?;
        let allocations = bases(invoice, reference, &buyer, currency).and_then(|bases| {
            usage.allocate(vec![(original.id, bases)], positive_bases(credit, currency)?)
        });
        match allocations {
            Ok(claims) => plan.deductions = claims,
            Err(error) => issues.push(error),
        }
    } else if full_reversal(invoice, credit, currency) == Some(true) {
        plan.credited_final = Some(original.id);
    }
    Ok(plan)
}

pub(super) async fn reserve(
    connection: &mut PgConnection,
    schema: i64,
    submission: i64,
    original: i64,
) -> Result<Option<Issue>, Status> {
    // The relationship is recorded before dispatch. It has no effect on
    // allocations until the provider's final outcome is accepted.
    let linked = sqlx::query(
        "UPDATE einvoicing_deliveries c SET credited_final_id = d.id
         FROM einvoicing_deliveries d
         WHERE c.schema_id = $1 AND c.id = $2 AND d.schema_id = $1 AND d.id = $3
           AND NOT d.retried AND NOT d.advance_sandbox AND d.status = 'accepted'
           AND NOT EXISTS (
               SELECT 1 FROM einvoicing_deliveries other
               WHERE other.schema_id = d.schema_id AND other.billing_key = d.billing_key
                 AND other.id <> d.id AND NOT other.retried AND NOT other.advance_sandbox
                 AND other.status NOT IN ('rejected', 'tested')
           )",
    )
    .bind(schema)
    .bind(submission)
    .bind(original)
    .execute(connection)
    .await
    .map_err(crate::error::database)?;
    Ok((linked.rows_affected() != 1).then(ambiguous))
}
