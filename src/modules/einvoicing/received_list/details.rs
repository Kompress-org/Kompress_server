//! What the list shows and searches about a received document, read from its
//! stored XML.

use common::proto::kompress::einvoicing::ReceivedKind;
use jiff::{Timestamp, civil::Date};
use jiff_sqlx::ToSqlx;
use sqlx::PgConnection;
use tonic::Status;

use super::super::received::{self, CAC, CREDIT_NOTE, Header, INVOICE};
use super::super::ubl::Node;
use crate::db::DatabaseContext;
use crate::modules::xml::{self, XmlElement};

struct Details {
    kind: ReceivedKind,
    issue_date: Option<Date>,
    due_date: Option<Date>,
    ibans: Vec<String>,
}

impl Details {
    /// Empty without a readable XML, such as of a document not fetched yet.
    fn read(xml: &str) -> Self {
        let Ok(document) = xml::parse(xml) else {
            return Self {
                kind: ReceivedKind::Unspecified,
                issue_date: None,
                due_date: None,
                ibans: Vec::new(),
            };
        };
        let root = Node(&document);
        // Several payments can be due on their own days. The first one counts.
        let first_payment = || {
            root.children(CAC, "PaymentMeans")
                .filter_map(|means| date(means.value("PaymentDueDate")))
                .min()
        };
        let mut ibans = Vec::<String>::new();
        let accounts = root
            .children(CAC, "PaymentMeans")
            .flat_map(|means| means.children(CAC, "PayeeFinancialAccount"));
        for number in accounts.filter_map(|account| account.value("ID").ok()) {
            if !ibans.iter().any(|known| known == number) {
                ibans.push(number.to_owned());
            }
        }
        Self {
            kind: kind(&document),
            issue_date: date(root.value("IssueDate")),
            due_date: date(root.value("DueDate")).or_else(first_payment),
            ibans,
        }
    }
}

/// What this is and the accounts it is paid to, of a document without details yet.
pub(in crate::modules::einvoicing) fn accounts(xml: &str) -> (ReceivedKind, Vec<String>) {
    let details = Details::read(xml);
    (details.kind, details.ibans)
}

fn kind(document: &XmlElement) -> ReceivedKind {
    if received::self_billed(document) {
        return ReceivedKind::SelfBilling;
    }
    match (
        document.name.namespace.as_deref(),
        document.name.local.as_str(),
    ) {
        (Some(INVOICE), "Invoice") => match Node(document).value("InvoiceTypeCode") {
            Ok("80" | "84" | "383") => ReceivedKind::DebitNote,
            _ => ReceivedKind::Invoice,
        },
        (Some(CREDIT_NOTE), "CreditNote") => ReceivedKind::CreditNote,
        _ => ReceivedKind::Unspecified,
    }
}

/// An XML date may carry a time zone after its ten characters.
fn date(value: Result<&str, Status>) -> Option<Date> {
    value.ok()?.get(..10)?.parse().ok()
}

/// Kept in the transaction that keeps the document. A document that could not
/// be fetched before is complete from now on.
pub(in crate::modules::einvoicing) async fn keep(
    connection: &mut PgConnection,
    id: i64,
    xml: &str,
    header: &Header,
    metadata: &serde_json::Value,
) -> Result<(), Status> {
    let details = Details::read(xml);
    let search = [
        header.supplier.as_str(),
        header.number.as_deref().unwrap_or_default(),
        metadata["senderParticipantId"].as_str().unwrap_or_default(),
    ];
    sqlx::query(
        "INSERT INTO einvoicing_received_details (inbox_id, kind, issue_date, due_date, ibans, received_at, search_text, supplier_name)
         SELECT inbox.id, $2::INTEGER, $3::DATE, $4::DATE, $5::TEXT[],
                COALESCE($6::TIMESTAMPTZ, inbox.received_at), received_search_fold($7::TEXT), $8::TEXT
         FROM e_inbox inbox WHERE inbox.id = $1
         ON CONFLICT (inbox_id) DO UPDATE
         SET kind = EXCLUDED.kind, issue_date = EXCLUDED.issue_date, due_date = EXCLUDED.due_date, ibans = EXCLUDED.ibans,
             received_at = EXCLUDED.received_at, search_text = EXCLUDED.search_text, supplier_name = EXCLUDED.supplier_name
         WHERE einvoicing_received_details.kind = 0",
    )
    .bind(id).bind(details.kind as i32)
    .bind(details.issue_date.map(|day| day.to_sqlx())).bind(details.due_date.map(|day| day.to_sqlx()))
    .bind(&details.ibans)
    .bind(received::receipt_time(metadata).map(|at| at.to_sqlx()))
    .bind(search.join("\n")).bind(&header.supplier)
    .execute(connection).await.map_err(crate::error::database)?;
    Ok(())
}

/// A later page of the postman can bring the time of receipt.
pub(in crate::modules::einvoicing) async fn note_receipt(
    connection: &mut PgConnection,
    id: i64,
    at: Timestamp,
) -> Result<(), Status> {
    sqlx::query("UPDATE einvoicing_received_details SET received_at = $2 WHERE inbox_id = $1 AND received_at <> $2")
        .bind(id).bind(at.to_sqlx())
        .execute(connection).await.map_err(crate::error::database)?;
    Ok(())
}

/// Documents kept before there were details. Nobody is asked about them.
pub(in crate::modules::einvoicing) async fn fill(db: &DatabaseContext) -> Result<(), Status> {
    let step = db.setup_pause.step().await;
    let missing = sqlx::query_scalar::<_, i64>(
        "SELECT inbox.id FROM e_inbox inbox
         WHERE inbox.settled_at IS NOT NULL
           AND NOT EXISTS (SELECT 1 FROM einvoicing_received_details WHERE inbox_id = inbox.id)
         ORDER BY inbox.id DESC",
    )
    .fetch_all(db.pool())
    .await
    .map_err(crate::error::database)?;
    drop(step);
    for id in missing {
        let _step = db.setup_pause.step().await;
        // One document that can not be read must not hold the others.
        if let Err(error) = fill_one(db, id).await {
            tracing::warn!(id, code = ?error.code(), "Could not read the details of a received document");
        }
    }
    Ok(())
}

async fn fill_one(db: &DatabaseContext, id: i64) -> Result<(), Status> {
    let (xml, metadata) = sqlx::query_as::<_, (String, serde_json::Value)>(
        "SELECT xml, metadata FROM e_inbox WHERE id = $1",
    )
    .bind(id)
    .fetch_one(db.pool())
    .await
    .map_err(crate::error::database)?;
    let mut connection = db.acquire().await.map_err(crate::error::database)?;
    keep(
        &mut connection,
        id,
        &xml,
        &received::header(&xml),
        &metadata,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::modules::einvoicing::presets::SELF_BILLING;
    use crate::modules::einvoicing::tests::database::FULL_INVOICE;

    const CREDIT: &str = r#"<CreditNote xmlns="urn:oasis:names:specification:ubl:schema:xsd:CreditNote-2"
        xmlns:a="urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2"
        xmlns:b="urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2">
        <b:ID>CN-1</b:ID><b:IssueDate>2026-12-20+01:00</b:IssueDate><b:CreditNoteTypeCode>381</b:CreditNoteTypeCode>
        <a:PaymentMeans><b:PaymentDueDate>2027-01-20</b:PaymentDueDate>
            <a:PayeeFinancialAccount><b:ID>SK31 1200 0000 1987 4263 7541</b:ID></a:PayeeFinancialAccount></a:PaymentMeans>
        <a:PaymentMeans><b:PaymentDueDate>2027-01-05</b:PaymentDueDate>
            <a:PayeeFinancialAccount><b:ID>SK31 1200 0000 1987 4263 7541</b:ID></a:PayeeFinancialAccount></a:PaymentMeans>
        <a:PaymentMeans><a:PayeeFinancialAccount><b:ID>CZ6508000000192000145399</b:ID></a:PayeeFinancialAccount></a:PaymentMeans>
    </CreditNote>"#;

    #[test]
    fn details_come_from_the_stored_xml_alone() {
        let invoice = Details::read(FULL_INVOICE);
        assert_eq!(invoice.kind, ReceivedKind::Invoice);
        assert_eq!(invoice.issue_date, Some(jiff::civil::date(2027, 1, 10)));
        assert_eq!(invoice.due_date, Some(jiff::civil::date(2027, 2, 10)));

        let credit = Details::read(CREDIT);
        assert_eq!(credit.kind, ReceivedKind::CreditNote);
        assert_eq!(credit.issue_date, Some(jiff::civil::date(2026, 12, 20)));
        assert_eq!(credit.due_date, Some(jiff::civil::date(2027, 1, 5)));
        assert_eq!(
            credit.ibans,
            ["SK31 1200 0000 1987 4263 7541", "CZ6508000000192000145399"]
        );

        let undated = Details::read(
            &CREDIT
                .replace("2027-01-", "soon-")
                .replace("2026-12-20", "20.12.2026"),
        );
        assert!(undated.issue_date.is_none() && undated.due_date.is_none());
        assert_eq!(undated.ibans.len(), 2);
    }

    #[test]
    fn only_the_self_billing_process_makes_a_self_billed_document() {
        let own = |code: &str, customization: &str| {
            let xml = CREDIT.replace(
                "<b:ID>CN-1",
                &format!("<b:CustomizationID>{customization}</b:CustomizationID><b:ID>CN-1"),
            );
            Details::read(&xml.replace(">381<", &format!(">{code}<"))).kind
        };
        assert_eq!(own("261", SELF_BILLING), ReceivedKind::SelfBilling);
        assert_eq!(own("261", "other"), ReceivedKind::CreditNote);
        for unreadable in ["", "<Invoice/>", "not xml"] {
            assert_eq!(Details::read(unreadable).kind, ReceivedKind::Unspecified);
        }
    }
}
