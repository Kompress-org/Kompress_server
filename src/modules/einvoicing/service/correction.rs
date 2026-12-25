//! A 384 can be drafted before its original is accepted. Its copied header
//! may then describe an older version than the lines read through the link.

use super::{Issue, Severity, routing, xml};
use crate::modules::einvoicing::{
    format::tax::domestic_supplier,
    presets::DocumentType,
    received::{CAC, CBC},
    ubl::Node,
};
use crate::modules::xml::XmlElement;
use sqlx::PgConnection;
use tonic::Status;

mod export;
pub(crate) use export::correction_export;

/// Identify the preset's linked correction by its UBL structure. Other
/// mappings can have unrelated linked repeats or independent correction lines.
pub(super) fn source(
    template: &xml::service::Template,
    document: &XmlElement,
    issues: &mut Vec<Issue>,
) -> Option<i64> {
    if DocumentType::of(document) != Some(DocumentType::Correction)
        || !domestic_supplier(Node(document))
    {
        return None;
    }
    let child = |name| {
        template
            .root
            .children
            .iter()
            .find(|e| e.matches(Some(CAC), name))
    };
    let line = child("InvoiceLine")?
        .repeat
        .filter(|repeat| repeat.exports)?;
    let vat = child("TaxTotal")?
        .children
        .iter()
        .find(|e| e.matches(Some(CAC), "TaxSubtotal"))?
        .repeat
        .filter(|repeat| repeat.exports)?;
    // The ordinary invoice owns both sets of rows and can list multiple
    // advances. Typing 384 there would bypass the accepted original.
    if template.scopes[line.scope].via.is_none() && template.scopes[vat.scope].via.is_none()
        && template.root.children.iter().any(|element| {
            element.matches(Some(CAC), "BillingReference") && element.index == 2
                && element.repeat.is_some_and(|repeat| repeat.exports)
        })
    {
        issues.push(Issue {
            severity: Severity::Error,
            path: "cbc:InvoiceTypeCode".into(),
            message: "Create a correction linked to the accepted original invoice.".into(),
        });
        return None;
    }
    let link = template.scopes[line.scope].via.as_deref()?;
    if template.scopes[vat.scope].via.as_deref() != Some(link) {
        return None;
    }
    template.scopes[0]
        .linked
        .iter()
        .find(|(column, _)| column == link)
        .map(|(_, table)| table.id)
}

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

fn matches_original(current: Node<'_>, original: Node<'_>) -> bool {
    let mut references = current.children(CAC, "BillingReference");
    let Some(reference) = references.next()
        .and_then(|reference| reference.one(CAC, "InvoiceDocumentReference").ok())
    else {
        return false;
    };
    if !original
        .value("ID")
        .is_ok_and(|number| reference.value("ID").ok() == Some(number))
        || reference.children(CBC, "IssueDate").next().is_some()
            && reference.value("IssueDate").ok() != original.value("IssueDate").ok()
    {
        return false;
    }
    // The correction identifies the invoice first. Keep its own preceding
    // references (including each settled advance) in the original order.
    for prior in original.children(CAC, "BillingReference") {
        if !references.next().is_some_and(|other| same(prior.0, other.0)) {
            return false;
        }
    }
    if references.next().is_some() {
        return false;
    }
    // The header can correct the primary account. The linked extra accounts
    // and supporting documents come first, followed by any new rows.
    for (name, skip) in [("AdditionalDocumentReference", 0), ("PaymentMeans", 1)] {
        let mut supplied = current.children(CAC, name).skip(skip);
        for issued in original.children(CAC, name).skip(skip) {
            if !supplied.next().is_some_and(|other| same(issued.0, other.0)) {
                return false;
            }
        }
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
    for (namespace, name) in [
        (CBC, "DocumentCurrencyCode"),
        (CBC, "TaxCurrencyCode"),
        (CAC, "AllowanceCharge"),
        (CAC, "TaxTotal"),
        (CAC, "LegalMonetaryTotal"),
        (CAC, "InvoiceLine"),
    ] {
        let mut issued = original.children(namespace, name);
        for field in current.children(namespace, name) {
            if !issued.next().is_some_and(|other| same(field.0, other.0)) {
                return false;
            }
        }
        if issued.next().is_some() {
            return false;
        }
    }
    true
}

pub(super) async fn compare(
    connection: &mut PgConnection,
    schema: i64,
    delivery: i64,
    current: &XmlElement,
    issues: &mut Vec<Issue>,
) -> Result<(), Status> {
    let (xml, digest) = sqlx::query_as::<_, (String, String)>(
        "SELECT xml, document_sha256 FROM einvoicing_deliveries WHERE schema_id = $1 AND id = $2",
    )
    .bind(schema)
    .bind(delivery)
    .fetch_one(connection)
    .await
    .map_err(crate::error::database)?;
    if crate::digest::sha256_hex(xml.as_bytes()) != digest {
        return Err(crate::error::data_loss(
            "Delivered invoice XML digest mismatch",
        ));
    }
    if !matches_original(Node(current), Node(&xml::parse(&xml)?)) {
        issues.push(Issue {
            severity: Severity::Error,
            path: "cac:BillingReference".into(),
            message: "The linked invoice changed. Create the correction from the accepted original to preserve its number, parties, currency, lines and totals.".into(),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::modules::einvoicing::tests::database::{EXPECTED, build_preset};
    use crate::modules::xml::tests::database::{PROFILE, setup};

    #[sqlx::test(migrations = false)]
    async fn only_the_linked_correction_reads_the_originals_financial_snapshot(pool: sqlx::PgPool) {
        let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        let invoice = xml::service::template(&db, PROFILE, "Peppol invoice")
            .await
            .unwrap();
        let correction = xml::service::template(&db, PROFILE, "Peppol correction")
            .await
            .unwrap();
        let document = xml::parse(&EXPECTED.replace(">380<", ">384<")).unwrap();
        let mut issues = Vec::new();
        assert_eq!(
            source(&correction, &document, &mut issues),
            Some(invoice.scopes[0].table_id)
        );
        assert_eq!(source(&correction, &xml::parse(EXPECTED).unwrap(), &mut issues), None);
        let german = xml::parse(&EXPECTED.replace(">380<", ">384<").replace(">SK<", ">DE<")).unwrap();
        assert_eq!(source(&invoice, &german, &mut issues), None);
        let mut independent = invoice.clone();
        independent.root.children.retain(|e| !e.matches(Some(CAC), "BillingReference") || e.index == 1);
        assert_eq!(source(&independent, &document, &mut issues), None);
        assert!(issues.is_empty());
        assert_eq!(source(&invoice, &document, &mut issues), None);
        assert_eq!(issues[0].path, "cbc:InvoiceTypeCode");
    }

    #[test]
    fn a_correction_must_keep_all_references_attachments_and_extra_accounts() {
        let reference = |number: &str| format!(
            "<cac:BillingReference><cac:InvoiceDocumentReference><cbc:ID>{number}</cbc:ID></cac:InvoiceDocumentReference></cac:BillingReference>"
        );
        let original = EXPECTED.replace(
            "<cac:AccountingSupplierParty>",
            &format!("{}{}<cac:AdditionalDocumentReference><cbc:ID>Proof</cbc:ID></cac:AdditionalDocumentReference><cac:AccountingSupplierParty>",
                reference("ADV-1"), reference("ADV-2")),
        ).replace(
            "<cac:TaxTotal>",
            "<cac:PaymentMeans><cac:PayeeFinancialAccount><cbc:ID>SK2</cbc:ID></cac:PayeeFinancialAccount></cac:PaymentMeans><cac:TaxTotal>",
        );
        let after = original.replace(">380<", ">384<").replace("FA-2027-0001", "OP-1")
            .replacen("<cac:BillingReference>", &format!("{}<cac:BillingReference>", reference("FA-2027-0001")), 1);
        let issued = xml::parse(&original).unwrap();
        let matches = |s: &str| matches_original(Node(&xml::parse(s).unwrap()), Node(&issued));
        assert!(matches(&after));
        for stale in [
            after.replace(&reference("ADV-1"), ""),
            after.replace("ADV-2", "ADV-3"),
            after.replace("Proof", "Other"),
            after.replace("SK2", "SK3"),
            after.replace("Consulting", "Unrequested edit"),
            after.replace(">10</cbc:InvoicedQuantity>", ">9</cbc:InvoicedQuantity>"),
        ] {
            assert_ne!(stale, after);
            assert!(!matches(&stale));
        }
    }

    #[test]
    fn a_draft_can_correct_details_but_must_match_the_final_issued_amounts_and_reference() {
        let issued = xml::parse(EXPECTED).unwrap();
        let correction = EXPECTED
            .replace("FA-2027-0001", "OP-1")
            .replace(">380<", ">384<")
            .replace("Dlhá 2", "Nová 8")
            .replace("2027-01-19", "2027-01-24")
            .replace(
                "<cac:AccountingSupplierParty>",
                r#"<cac:BillingReference>
              <cac:InvoiceDocumentReference><cbc:ID>FA-2027-0001</cbc:ID>
              <cbc:IssueDate>2027-01-05</cbc:IssueDate></cac:InvoiceDocumentReference>
            </cac:BillingReference><cac:AccountingSupplierParty>"#,
            );
        let valid = |xml: &str| matches_original(Node(&xml::parse(xml).unwrap()), Node(&issued));
        assert!(valid(&correction));
        for stale in [
            correction.replace("FA-2027-0001", "FA-2027-0002"),
            correction.replace("2020654321", "3012345678"),
            correction.replace("2027-01-05", "2027-01-04"),
            correction.replace("EUR", "USD"),
            correction.replace(">0.00</cbc:PrepaidAmount>", ">10.00</cbc:PrepaidAmount>"),
            correction.replace(">184.50</cbc:PayableAmount>", ">174.50</cbc:PayableAmount>"),
            correction.replace(">23</cbc:Percent>", ">20</cbc:Percent>"),
            correction.replace(">12.00</cbc:PriceAmount>", ">15.00</cbc:PriceAmount>"),
        ] {
            assert!(!valid(&stale));
        }
    }
}
