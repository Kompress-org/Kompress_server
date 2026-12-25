//! Compare the complete correction with what the provider accepted.

use super::{Channel, Issue, Severity, advances, routing, storage, xml};
use crate::modules::einvoicing::{
    format::tax::domestic_supplier,
    presets::DocumentType,
    received::{CAC, CBC},
    ubl::Node,
};
use crate::modules::xml::XmlElement;
use sqlx::PgConnection;
use tonic::Status;

// These sections are reused verbatim. Prefixes and whitespace between
// elements are immaterial, but values, units and currency attributes matter.
fn same(a: &XmlElement, b: &XmlElement) -> bool {
    a.name.namespace == b.name.namespace
        && a.name.local == b.name.local
        && a.text.trim() == b.text.trim()
        && a.attributes.len() == b.attributes.len()
        && a.attributes.iter().all(|(name, value)| {
            b.attributes.iter().any(|(other, actual)| {
                name.namespace == other.namespace && name.local == other.local && value == actual
            })
        })
        && a.children.len() == b.children.len()
        && a.children
            .iter()
            .zip(&b.children)
            .all(|(left, right)| same(left, right))
}

fn fields_match(
    a: Node<'_>,
    b: Node<'_>,
    fields: &[(&'static str, &'static str)],
) -> bool {
    fields.iter().all(|&(ns, name)| {
        let mut left = a.children(ns, name);
        b.children(ns, name).all(|field| left.next().is_some_and(|other| same(field.0, other.0)))
            && left.next().is_none()
    })
}

fn matches_original(current: Node<'_>, original: Node<'_>) -> bool {
    let Ok(number) = original.value("ID") else { return false };
    let mut found = false;
    let mut prior = original.children(CAC, "BillingReference");
    for reference in current.children(CAC, "BillingReference") {
        let Ok(invoice) = reference.one(CAC, "InvoiceDocumentReference") else { return false };
        if invoice.value("ID").ok() == Some(number) {
            if found || invoice.children(CBC, "IssueDate").any(|date| {
                date.text().ok() != original.value("IssueDate").ok()
            }) {
                return false;
            }
            found = true;
        } else if !prior.next().is_some_and(|other| same(reference.0, other.0)) {
            return false;
        }
    }
    if !found || prior.next().is_some() {
        return false;
    }
    for role in ["AccountingSupplierParty", "AccountingCustomerParty"] {
        let (Ok(before), Ok(after)) = (
            routing::participant(original.0, role),
            routing::participant(current.0, role),
        ) else {
            return false;
        };
        if !before.eq_ignore_ascii_case(&after) {
            return false;
        }
    }
    if !fields_match(current, original, &[
        (CBC, "DocumentCurrencyCode"), (CBC, "TaxCurrencyCode"),
        (CAC, "AllowanceCharge"), (CAC, "TaxTotal"), (CAC, "LegalMonetaryTotal"),
    ]) {
        return false;
    }
    let mut issued = original.children(CAC, "InvoiceLine");
    for line in current.children(CAC, "InvoiceLine") {
        let Some(before) = issued.next() else { return false };
        if !fields_match(line, before, &[
            (CBC, "ID"), (CBC, "InvoicedQuantity"), (CBC, "LineExtensionAmount"),
            (CAC, "Price"), (CAC, "AllowanceCharge"),
        ]) {
            return false;
        }
        let (Ok(item), Ok(old)) = (line.one(CAC, "Item"), before.one(CAC, "Item")) else {
            return false;
        };
        if !fields_match(item, old, &[(CAC, "ClassifiedTaxCategory")]) {
            return false;
        }
    }
    issued.next().is_none()
}

pub(super) async fn compare(
    connection: &mut PgConnection,
    schema: i64,
    channel: &Channel,
    record: i64,
    document: &XmlElement,
    issues: &mut Vec<Issue>,
) -> Result<(), Status> {
    let current = Node(document);
    if DocumentType::of(document) != Some(DocumentType::Correction) || !domestic_supplier(current) {
        return Ok(());
    }
    let Ok(seller) = routing::participant(document, "AccountingSupplierParty") else {
        return Ok(());
    };
    let keys = current.children(CAC, "BillingReference")
        .filter_map(|reference| reference.one(CAC, "InvoiceDocumentReference").ok())
        .filter_map(|invoice| invoice.value("ID").ok())
        .map(|number| advances::key(&seller, number))
        .collect::<Vec<_>>();
    // A reference can precede or follow the copied advance references.
    // Match by issued identity, never by the position of a child row.
    let originals = sqlx::query_as::<_, (String, String)>(
        "SELECT xml, document_sha256 FROM einvoicing_deliveries
         WHERE schema_id = $1 AND source_table_id = $2 AND record_id <> $3
           AND billing_key = ANY($4) AND NOT retried AND status = 'accepted' AND NOT advance_sandbox",
    )
    .bind(schema).bind(channel.table_id).bind(record).bind(keys)
    .fetch_all(connection).await.map_err(crate::error::database)?;
    let mut matches = 0;
    for (xml, digest) in originals {
        storage::verify_xml(&xml, &digest)?;
        if matches_original(current, Node(&xml::parse(&xml)?)) {
            matches += 1;
        }
    }
    if matches != 1 {
        issues.push(Issue {
            severity: Severity::Error,
            path: "cac:BillingReference".into(),
            message: "Reference one accepted original and preserve its electronic addresses, currency, lines, discounts, VAT, totals and advance references.".into(),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::modules::einvoicing::tests::database::EXPECTED;

    #[test]
    fn correction_can_fix_names_and_streets_but_preserves_the_financial_document() {
        let reference = |number: &str| format!(
            "<cac:BillingReference><cac:InvoiceDocumentReference><cbc:ID>{number}</cbc:ID></cac:InvoiceDocumentReference></cac:BillingReference>"
        );
        let original = EXPECTED.replace(
            "<cac:AccountingSupplierParty>",
            &format!("{}<cac:AccountingSupplierParty>", reference("ADV-1")),
        );
        let after = original.replace(">380<", ">384<").replace("FA-2027-0001", "OP-1")
            .replace("Consulting", "Consultation").replace("Hlavná 1", "Hlavná 2")
            .replace("<cac:AccountingSupplierParty>", &format!("{}<cac:AccountingSupplierParty>", reference("FA-2027-0001")));
        let issued = xml::parse(&original).unwrap();
        let matches = |s: &str| matches_original(Node(&xml::parse(s).unwrap()), Node(&issued));
        assert!(matches(&after));
        for change in [
            after.replace(&reference("ADV-1"), ""),
            after.replace("2020123456", "2020123457"),
            after.replace("currencyID=\"EUR\"", "currencyID=\"CZK\""),
            after.replace("<cbc:PriceAmount currencyID=\"EUR\">", "<cbc:PriceAmount currencyID=\"EUR\">2"),
            after.replace("</cbc:InvoicedQuantity>", "1</cbc:InvoicedQuantity>"),
        ] {
            assert_ne!(change, after);
            assert!(!matches(&change));
        }
    }
}
