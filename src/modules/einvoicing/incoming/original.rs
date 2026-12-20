//! Resolve a Slovak corrective invoice against a verified business decision.

use futures::TryStreamExt;
use sqlx::{FromRow, Postgres, Row, Transaction};
use tonic::Status;
use uuid::Uuid;

use super::super::correction::{self, Reference};
use super::super::incoming_snapshot::{CorrectionReview, Original};
use super::{REVIEW_COLUMNS, State, Stored, api, verify_review, verify_xml};

/// Serialize approvals with lookups by the same invoice number. A row lock
/// alone cannot prevent another receipt becoming a second matching original.
pub(super) async fn lock_number(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    number: &str,
) -> Result<(), Status> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('einvoice-original:' || $1, $2))")
        .bind(number)
        .bind(schema_id)
        .execute(&mut **tx)
        .await
        .map_err(crate::error::database)?;
    Ok(())
}

fn candidate(
    row: &sqlx::postgres::PgRow,
    reference: &Reference,
) -> Result<Option<(i64, String, String)>, Status> {
    let state: State = row
        .try_get("review_status")
        .map_err(crate::error::internal)?;
    let evidence = Stored::from_row(row).map_err(crate::error::internal)?;
    let xml_sha256 = row.get("xml_sha256");
    let verified =
        verify_review(row, &evidence, xml_sha256, state).map_err(|error| error.status())?;
    let damaged = || crate::error::data_loss("Invalid original invoice evidence");
    let invoice = verified.invoice.ok_or_else(damaged)?;
    if invoice.kind() != api::ReceivedKind::Invoice
        || invoice.number != reference.original_number
        || !invoice
            .supplier_id
            .eq_ignore_ascii_case(&reference.supplier_id)
        || !invoice
            .customer_id
            .eq_ignore_ascii_case(&reference.customer_id)
        || reference
            .original_issue_date
            .is_some_and(|date| invoice.issue_date != date.to_string())
    {
        return Ok(None);
    }
    if row.get::<Option<Uuid>, _>("decided_by").is_none()
        || row
            .get::<Option<jiff_sqlx::Timestamp>, _>("decided_at")
            .is_none()
        || (state == State::Journaled) != row.get::<Option<i64>, _>("journal_id").is_some()
    {
        return Err(damaged());
    }
    let xml: &str = row.get("xml");
    verify_xml(xml, xml_sha256)?;
    Ok(Some((
        row.get("id"),
        evidence.invoice_sha256.ok_or_else(damaged)?,
        xml.to_owned(),
    )))
}

pub(super) async fn resolve(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    xml: &str,
) -> Result<(CorrectionReview, String), Status> {
    let invalid = |e: Status| (CorrectionReview::Invalid, e.message().to_string());
    let reference = match correction::reference(xml) {
        Ok(Some(reference)) => reference,
        Ok(None) => {
            return Err(crate::error::data_loss(
                "Missing corrective invoice reference",
            ));
        }
        Err(error) => return Ok(invalid(error)),
    };
    lock_number(tx, schema_id, &reference.original_number).await?;
    let mut rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT id, {REVIEW_COLUMNS} FROM e_inbox
         WHERE schema_id = $1 AND invoice_number = $2 AND settled_at IS NOT NULL
           AND review_status IN ('approved', 'journaled')
         FOR SHARE"
    )))
    .bind(schema_id)
    .bind(&reference.original_number)
    .fetch(&mut **tx);
    let mut found = None;
    while let Some(row) = rows.try_next().await.map_err(crate::error::database)? {
        match candidate(&row, &reference) {
            Ok(None) => continue,
            Ok(Some(original)) if found.is_none() => found = Some(original),
            Ok(Some(_)) => {
                return Ok((
                    CorrectionReview::Invalid,
                    crate::i18n::text("server-receipt-original-ambiguous"),
                ));
            }
            Err(error)
                if matches!(
                    error.code(),
                    tonic::Code::DataLoss | tonic::Code::FailedPrecondition
                ) =>
            {
                return Ok((
                    CorrectionReview::Unmatched,
                    crate::i18n::text("server-receipt-original-damaged"),
                ));
            }
            Err(error) => return Err(error),
        }
    }
    let Some((id, snapshot_sha256, original)) = found else {
        return Ok((
            CorrectionReview::Unmatched,
            crate::i18n::text("server-receipt-original-missing"),
        ));
    };
    match correction::compare(&original, xml) {
        Ok(comparison) => Ok((
            CorrectionReview::Linked(Original {
                id,
                snapshot_sha256,
                comparison,
            }),
            String::new(),
        )),
        Err(error) => Ok(invalid(error)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::DatabaseContext;
    use crate::digest::sha256_hex;
    use crate::modules::einvoicing::tests::database::{CHANNEL, EXPECTED, build_preset, listed};
    use crate::modules::einvoicing::{incoming, incoming_invoice, official, service, storage};
    use crate::modules::xml::tests::database::{PROFILE, setup};

    fn correction_xml() -> String {
        EXPECTED
            .replace("FA-2027-0001", "COR-2027-0002")
            .replace(">380<", ">384<")
            .replace("<cbc:IssueDate>2027-01-05", "<cbc:IssueDate>2027-01-12")
            .replace(
                "<cac:AccountingSupplierParty>",
                concat!(
                    "<cac:BillingReference><cac:InvoiceDocumentReference>",
                    "<cbc:ID>FA-2027-0001</cbc:ID>",
                    "</cac:InvoiceDocumentReference></cac:BillingReference>",
                    "<cac:AccountingSupplierParty>"
                ),
            )
            .replace("20270001</cbc:PaymentID>", "20270002</cbc:PaymentID>")
    }

    fn approval(item: &api::ReceivedDocument) -> api::DecideReceivedDocumentRequest {
        api::DecideReceivedDocumentRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
            id: item.id,
            xml_sha256: item.xml_sha256.clone(),
            snapshot_sha256: item.snapshot_sha256.clone(),
            decision: api::ReceivedDecision::Approve.into(),
            ..Default::default()
        }
    }

    async fn receive(
        db: &DatabaseContext,
        schema: i64,
        channel: &storage::Channel,
        provider: &str,
        xml: &str,
    ) -> api::ReceivedDocument {
        let mut tx = db.begin().await.unwrap();
        let id: i64 = sqlx::query_scalar(
            "INSERT INTO e_inbox (schema_id, channel_id, provider_document_id, metadata, xml, xml_sha256, receiver)
             VALUES ($1, $2, $3, $4, $5, $6, '0245:2020654321') RETURNING id"
        )
        .bind(schema).bind(channel.id).bind(provider).bind(listed(provider)).bind(xml)
        .bind(sha256_hex(xml.as_bytes())).fetch_one(&mut *tx).await.unwrap();
        let claimed = storage::claim_received(&mut tx, schema, channel.id, id, false)
            .await
            .unwrap()
            .unwrap();
        let (state, evidence) = incoming::evaluate(&mut tx, schema, &claimed).await.unwrap();
        storage::settle_received(
            &mut tx,
            storage::Settled {
                schema_id: schema,
                channel_id: channel.id,
                id,
                xml_sha256: &claimed.xml_sha256,
                state,
                evidence,
                archive_id: None,
            },
        )
        .await
        .unwrap();
        incoming::commit(tx, channel, id).await.unwrap()
    }

    #[test]
    fn correction_cannot_be_a_payable_or_be_decoded_as_an_older_invoice() {
        let xml = correction_xml();
        let invoice = incoming_invoice::parse(&xml).unwrap();
        let digest = sha256_hex(xml.as_bytes());
        let comparison = CorrectionReview::Linked(Original {
            id: 21,
            snapshot_sha256: "a".repeat(64),
            comparison: correction::compare(EXPECTED, &xml).unwrap(),
        });
        let (state, mut evidence) = Stored::seal_review(
            &digest,
            Some(invoice),
            "",
            official::Report::passed(),
            Some(comparison),
        )
        .unwrap();
        let verified = evidence.verify(&digest, state).unwrap();
        assert!(verified.original().unwrap().comparison.payment_sensitive());
        let projected = verified.invoice.unwrap();
        assert_eq!(projected.kind(), api::ReceivedKind::Correction);
        assert_eq!(projected.gross.as_ref().unwrap().amount, "184.50");
        assert_eq!(
            incoming::journal(&projected, &Default::default())
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );
        evidence.decided_snapshot_sha256 = evidence.invoice_sha256.clone();
        assert!(evidence.verify(&digest, State::CorrectionAccepted).is_ok());
        assert!(evidence.verify(&digest, State::Approved).is_err());
        assert!(evidence.verify(&digest, State::Journaled).is_err());

        let (_, legacy) = Stored::seal(
            &digest,
            None,
            "unsupported type",
            official::Report::passed(),
        )
        .unwrap();
        let blocked = legacy.verify(&digest, State::Blocked).unwrap();
        assert!(blocked.needs_recheck(State::Blocked, &xml).unwrap());
        assert!(!blocked.needs_recheck(State::Blocked, EXPECTED).unwrap());
        assert!(
            Stored::seal(
                &digest,
                Some(incoming_invoice::parse(&xml).unwrap()),
                "",
                official::Report::passed()
            )
            .is_err()
        );
    }

    #[sqlx::test(migrations = false)]
    async fn correction_waits_for_the_original_and_acceptance_is_terminal(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &["xml", "einvoicing"]).await;
        build_preset(&db).await;
        let mut conn = db.acquire().await.unwrap();
        let schema = service::require_enabled(&mut conn, PROFILE).await.unwrap();
        let channel = storage::load_channel(&mut conn, schema, CHANNEL)
            .await
            .unwrap();
        drop(conn);
        let xml = correction_xml();
        let correction = receive(&db, schema, &channel, "correction", &xml).await;
        assert_eq!(correction.status(), api::ReceivedStatus::Blocked);
        assert_eq!(correction.validation(), api::ReceivedValidation::V5Blocked);
        assert!(correction.validation_refresh_required);
        let refresh = api::RefreshReceivedDocumentRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
            id: correction.id,
            xml_sha256: correction.xml_sha256.clone(),
            snapshot_sha256: correction.snapshot_sha256.clone(),
        };
        let original = receive(&db, schema, &channel, "original", EXPECTED).await;
        assert!(
            incoming::refresh(&db, writer.actor, &refresh)
                .await
                .is_err()
        );
        let approved = incoming::decide(&db, writer.actor, &approval(&original))
            .await
            .unwrap();
        let mut tx = db.begin().await.unwrap();
        let (other_profile, _) = resolve(&mut tx, schema + 1, &xml).await.unwrap();
        assert!(matches!(other_profile, CorrectionReview::Unmatched));
        tx.rollback().await.unwrap();
        let current = incoming::refresh(&db, writer.actor, &refresh)
            .await
            .unwrap();
        assert_eq!(current.status(), api::ReceivedStatus::Pending);
        assert_eq!(current.correction_original_id, Some(original.id));
        assert_eq!(current.xml_sha256, correction.xml_sha256);
        assert_ne!(current.snapshot_sha256, correction.snapshot_sha256);
        let report = current.correction.as_ref().unwrap();
        assert_eq!(report.original_xml_sha256, original.xml_sha256);
        assert_eq!(report.changes.len(), 1);
        assert!(report.changes[0].payment_sensitive);
        assert!(
            incoming::decide(&db, writer.actor, &approval(&correction))
                .await
                .is_err()
        );
        let mut decision = approval(&current);
        assert!(
            incoming::decide(&db, writer.actor, &decision)
                .await
                .is_err()
        );
        decision.acknowledge_payment_change = true;
        let accepted = incoming::decide(&db, writer.actor, &decision)
            .await
            .unwrap();
        assert_eq!(accepted.status(), api::ReceivedStatus::CorrectionAccepted);
        assert!(accepted.payment_change_acknowledged);
        assert_eq!(accepted.decided_by, writer.actor.to_string());
        assert!(!accepted.decided_at.is_empty());
        assert!(accepted.journal_id.is_none());
        assert_eq!(
            incoming::decide(&db, writer.actor, &decision)
                .await
                .unwrap(),
            accepted
        );
        let request = api::CreateReceivedJournalRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
            id: accepted.id,
            xml_sha256: accepted.xml_sha256.clone(),
            snapshot_sha256: accepted.snapshot_sha256.clone(),
            ..Default::default()
        };
        let (indexer, _) = tokio::sync::mpsc::channel(1);
        assert_eq!(
            incoming::preview_journal(&db, &request)
                .await
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );
        assert_eq!(
            incoming::create_journal(&db, &indexer, writer.actor, &request)
                .await
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );
        let duplicate = receive(&db, schema, &channel, "duplicate", &xml).await;
        decision.id = duplicate.id;
        assert_eq!(
            incoming::decide(&db, writer.actor, &decision)
                .await
                .unwrap_err()
                .code(),
            tonic::Code::AlreadyExists
        );
        decision.decision = api::ReceivedDecision::Reject.into();
        decision.reason = "Duplicate".into();
        decision.acknowledge_payment_change = false;
        assert_eq!(
            incoming::decide(&db, writer.actor, &decision)
                .await
                .unwrap()
                .status(),
            api::ReceivedStatus::Rejected
        );
        let unchanged = service::get_received(
            &db,
            &api::GetReceivedDocumentRequest {
                profile_name: PROFILE.into(),
                channel: CHANNEL.into(),
                id: original.id,
            },
        )
        .await
        .unwrap();
        assert_eq!(unchanged.xml, EXPECTED);
        assert_eq!(unchanged.document.unwrap(), approved);
    }

    #[sqlx::test(migrations = false)]
    async fn approval_rechecks_the_unique_original_under_lock(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &["xml", "einvoicing"]).await;
        build_preset(&db).await;
        let mut conn = db.acquire().await.unwrap();
        let schema = service::require_enabled(&mut conn, PROFILE).await.unwrap();
        let channel = storage::load_channel(&mut conn, schema, CHANNEL)
            .await
            .unwrap();
        drop(conn);
        let original = receive(&db, schema, &channel, "first", EXPECTED).await;
        incoming::decide(&db, writer.actor, &approval(&original))
            .await
            .unwrap();
        let xml = correction_xml();
        let current = receive(&db, schema, &channel, "correction", &xml).await;
        assert_eq!(current.status(), api::ReceivedStatus::Pending);
        let mut decision = approval(&current);
        decision.acknowledge_payment_change = true;
        let second = receive(
            &db,
            schema,
            &channel,
            "other-issue",
            &EXPECTED.replace("<cbc:IssueDate>2027-01-05", "<cbc:IssueDate>2027-01-06"),
        )
        .await;
        incoming::decide(&db, writer.actor, &approval(&second))
            .await
            .unwrap();
        assert_eq!(
            incoming::decide(&db, writer.actor, &decision)
                .await
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );
        let changed = receive(
            &db,
            schema,
            &channel,
            "financial-change",
            &xml.replace(
                "</cbc:ID></cac:InvoiceDocumentReference>",
                "</cbc:ID><cbc:IssueDate>2027-01-05</cbc:IssueDate></cac:InvoiceDocumentReference>",
            )
            .replace(">10</cbc:InvoicedQuantity>", ">20</cbc:InvoicedQuantity>")
            .replace(">12.00</cbc:PriceAmount>", ">6.00</cbc:PriceAmount>"),
        )
        .await;
        assert_eq!(changed.status(), api::ReceivedStatus::Blocked);
        assert!(changed.correction.is_none());
        assert!(changed.discrepancies.is_empty());
    }
}
