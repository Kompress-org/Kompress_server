//! Resolve a Slovak corrective invoice against a verified business decision.

use futures::TryStreamExt;
use sqlx::{FromRow, PgConnection, Postgres, Row, Transaction};
use tonic::Status;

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
           AND review_status IN ('approved', 'journaled', 'closed_without_posting')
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

pub(super) async fn has_accepted(
    connection: &mut PgConnection,
    schema_id: i64,
    original_id: i64,
) -> Result<bool, Status> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM e_inbox
                        WHERE schema_id = $1 AND correction_original_id = $2 AND review_status = 'correction_accepted')",
    )
    .bind(schema_id).bind(original_id)
    .fetch_one(connection).await.map_err(crate::error::database)
}

// An acceptance explicitly points at the payment instructions it replaces.
// The tip of that chain is authoritative regardless of receive and issue dates.
pub(super) async fn active_payment(
    connection: &mut PgConnection,
    schema_id: i64,
    original_id: i64,
    original_xml_sha256: &str,
) -> Result<Option<(i64, api::InvoiceCorrection)>, Status> {
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT id, {REVIEW_COLUMNS} FROM e_inbox
         WHERE schema_id = $1 AND correction_original_id = $2
           AND review_status = 'correction_accepted' AND payment_change_acknowledged
           AND NOT EXISTS (
               SELECT 1 FROM e_inbox newer
               WHERE newer.schema_id = $1 AND newer.correction_original_id = $2
                 AND newer.review_status = 'correction_accepted' AND newer.payment_change_acknowledged
                 AND newer.replaces_payment_correction_id = e_inbox.id
           )
         LIMIT 2"
    )))
    .bind(schema_id).bind(original_id)
    .fetch_all(connection).await.map_err(crate::error::database)?;
    let damaged = || crate::error::data_loss("Invalid payment correction chain");
    let row = match rows.as_slice() {
        [] => return Ok(None),
        [row] => row,
        _ => return Err(damaged()),
    };
    let digest = row.get("xml_sha256");
    verify_xml(row.get("xml"), digest)?;
    let evidence = Stored::from_row(row).map_err(crate::error::internal)?;
    let review = verify_review(row, &evidence, digest, State::CorrectionAccepted)
        .map_err(|error| error.status())?;
    let link = review.original().ok_or_else(damaged)?;
    if link.id != original_id || link.comparison.original_xml_sha256 != original_xml_sha256 {
        return Err(damaged());
    }
    let mut payment = link.comparison.to_proto();
    payment.changes.retain(|change| change.payment_sensitive);
    Ok(Some((row.get("id"), payment)))
}

/// Current decisions are separate from the immutable XML and snapshot.
pub(in crate::modules::einvoicing) async fn apply_context(
    connection: &mut PgConnection,
    schema_id: i64,
    document: &mut api::ReceivedDocument,
    link: Option<&Original>,
) -> Result<(), Status> {
    let (id, xml_sha256) = if let Some(link) = link {
        (link.id, &link.comparison.original_xml_sha256)
    } else {
        document.has_accepted_correction = has_accepted(connection, schema_id, document.id).await?;
        if !document.has_accepted_correction {
            return Ok(());
        }
        (document.id, &document.xml_sha256)
    };
    if let Some((id, change)) = active_payment(connection, schema_id, id, xml_sha256).await? {
        document.active_payment_correction_id = Some(id);
        document.active_payment_correction = Some(change);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::DatabaseContext;
    use crate::digest::sha256_hex;
    use crate::modules::einvoicing::incoming_snapshot::Sealed;
    use crate::modules::einvoicing::tests::database::{CHANNEL, EXPECTED, build_preset, listed, receive_documents};
    use crate::modules::einvoicing::{incoming, incoming_invoice, service, storage};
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
            review_revision: item.review_revision,
            decision: api::ReceivedDecision::Approve.into(),
            ..Default::default()
        }
    }

    async fn receive(
        db: &DatabaseContext,
        actor: uuid::Uuid,
        schema: i64,
        channel: &storage::Channel,
        provider: &str,
        xml: &str,
    ) -> api::ReceivedDocument {
        let mut tx = db.begin().await.unwrap();
        storage::keep_received(&mut tx, storage::NewReceived {
            schema_id: schema,
            channel_id: channel.id,
            actor,
            receiver: "0245:2020654321",
            provider_document_id: provider,
            metadata: &listed(provider),
            xml,
            archive: false,
        }).await.unwrap();
        let storage::Progress::Kept(id) = storage::received_progress(&mut tx, channel.id, provider)
            .await.unwrap() else {
            panic!("expected an unsettled receipt");
        };
        let claimed = storage::claim_received(&mut tx, schema, channel.id, id, false)
            .await
            .unwrap()
            .unwrap();
        let review = incoming::evaluate(&mut tx, schema, &claimed).await.unwrap();
        storage::settle_received(
            &mut tx,
            storage::Settled {
                schema_id: schema,
                channel_id: channel.id,
                id,
                xml_sha256: &claimed.xml_sha256,
                review,
                import_id: None, archive_id: None,
            },
        )
        .await
        .unwrap();
        incoming::commit(tx, channel, id).await.unwrap()
    }

    #[test]
    fn correction_requires_linked_evidence_and_cannot_be_posted() {
        let xml = correction_xml();
        let invoice = incoming_invoice::parse(&xml).unwrap();
        let digest = sha256_hex(xml.as_bytes());
        let comparison = CorrectionReview::Linked(Original {
            id: 21,
            snapshot_sha256: "a".repeat(64),
            comparison: correction::compare(EXPECTED, &xml).unwrap(),
        });
        let mut evidence = Sealed::new(&digest, Some(invoice), "", Some(comparison)).unwrap().evidence;
        let verified = evidence.verify(&digest, State::Pending).unwrap();
        assert_eq!(verified.validation, api::ReceivedValidation::CorrectionPassed);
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

        assert!(evidence.verify(&digest, State::ClosedWithoutPosting).is_err());
        assert!(Sealed::new(&digest, Some(incoming_invoice::parse(&xml).unwrap()), "", None).is_err());
    }

    #[test]
    fn correction_keeps_the_same_line_warnings_and_requires_its_original() {
        let with_warning = |xml: &str| xml.replace(">30.00</cbc:PriceAmount>", ">30.01</cbc:PriceAmount>");
        let source = with_warning(EXPECTED);
        let xml = with_warning(&correction_xml());
        let digest = sha256_hex(xml.as_bytes());
        let invoice = incoming_invoice::parse(&xml).unwrap();
        let comparison = CorrectionReview::Linked(Original {
            id: 21,
            snapshot_sha256: "a".repeat(64),
            comparison: correction::compare(&source, &xml).unwrap(),
        });
        let sealed = Sealed::new(&digest, Some(invoice), "", Some(comparison)).unwrap();
        let review = sealed.evidence.verify(&digest, State::Pending).unwrap();
        assert_eq!(sealed.validation, api::ReceivedValidation::CorrectionWarnings);
        assert_eq!(review.validation, sealed.validation);
        assert_eq!(review.discrepancies, incoming_invoice::parse(&source).unwrap().discrepancies());
        assert_eq!(review.original().unwrap().comparison.original_xml_sha256, sha256_hex(source.as_bytes()));
    }

    #[sqlx::test(migrations = false)]
    async fn matched_correction_requires_opening_the_full_review(pool: sqlx::PgPool) {
        use crate::modules::einvoicing::tests::database::configure_supplier_pair;

        let (db, writer) = setup(&pool, &["xml", "einvoicing"]).await;
        build_preset(&db).await;
        let xml = correction_xml();
        configure_supplier_pair(&db, EXPECTED.into(), xml.clone()).await;
        let mut conn = db.acquire().await.unwrap();
        let schema = service::require_enabled(&mut conn, PROFILE).await.unwrap();
        let channel = storage::load_channel(&mut conn, schema, CHANNEL).await.unwrap();
        drop(conn);
        let original = receive(&db, writer.actor, schema, &channel, "original", EXPECTED).await;
        incoming::decide(&db, writer.actor, &approval(&original)).await.unwrap();

        let received = receive_documents(&db, writer.actor, false, &api::ReceiveDocumentsRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), archive: false,
        }).await.unwrap();
        assert!(received.failures.is_empty(), "{:?}", received.failures);
        let summary = received.documents.iter().find(|row| row.provider_document_id == "in-2").unwrap();
        let page = service::list_received(&db, &api::ListReceivedDocumentsRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), ..Default::default()
        }).await.unwrap();
        assert_eq!(page.documents.iter().find(|row| row.id == summary.id), Some(summary));
        assert_eq!(summary.status(), api::ReceivedStatus::Pending);
        assert_eq!(summary.validation(), api::ReceivedValidation::Unspecified);
        assert!(summary.snapshot_sha256.is_empty());
        assert!(summary.correction.is_none() && summary.correction_original_id.is_none());
        let mut decision = approval(summary);
        decision.acknowledge_payment_change = true;
        assert_eq!(incoming::decide(&db, writer.actor, &decision).await.unwrap_err().code(), tonic::Code::FailedPrecondition);

        let opened = service::get_received(&db, &api::GetReceivedDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), id: summary.id,
        }).await.unwrap();
        assert_eq!(opened.xml, xml);
        assert_eq!(opened.invoice.unwrap().kind(), api::ReceivedKind::Correction);
        let review = opened.document.unwrap();
        assert_eq!(review.validation(), api::ReceivedValidation::CorrectionPassed);
        assert_eq!(review.correction_original_id, Some(original.id));
        assert_eq!(review.correction.as_ref().unwrap().original_xml_sha256, original.xml_sha256);
        assert!(!review.snapshot_sha256.is_empty());
        decision.snapshot_sha256 = review.snapshot_sha256;
        let accepted = incoming::decide(&db, writer.actor, &decision).await.unwrap();
        assert_eq!(accepted.status(), api::ReceivedStatus::CorrectionAccepted);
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
        let correction = receive(&db, writer.actor, schema, &channel, "correction", &xml).await;
        assert_eq!(correction.status(), api::ReceivedStatus::Blocked);
        assert_eq!(correction.validation(), api::ReceivedValidation::CorrectionBlocked);
        let mut recheck = api::RecheckReceivedDocumentRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
            id: correction.id,
            xml_sha256: correction.xml_sha256.clone(),
            snapshot_sha256: correction.snapshot_sha256.clone(),
            review_revision: correction.review_revision,
        };
        let original = receive(&db, writer.actor, schema, &channel, "original", EXPECTED).await;
        let rechecked = incoming::recheck(&db, writer.actor, &recheck).await.unwrap();
        assert_eq!(rechecked.status(), api::ReceivedStatus::Blocked);
        assert_eq!(rechecked.snapshot_sha256, correction.snapshot_sha256);
        assert_eq!(rechecked.review_revision, correction.review_revision + 1);
        let approved = incoming::decide(&db, writer.actor, &approval(&original))
            .await
            .unwrap();
        let mut tx = db.begin().await.unwrap();
        let (other_profile, _) = resolve(&mut tx, schema + 1, &xml).await.unwrap();
        assert!(matches!(other_profile, CorrectionReview::Unmatched));
        tx.rollback().await.unwrap();
        assert!(incoming::recheck(&db, writer.actor, &recheck).await.is_err());
        recheck.review_revision = rechecked.review_revision;
        let current = incoming::recheck(&db, writer.actor, &recheck)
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
            review_revision: accepted.review_revision,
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
        let duplicate = receive(&db, writer.actor, schema, &channel, "duplicate", &xml).await;
        let mut decision = approval(&duplicate);
        decision.acknowledge_payment_change = true;
        decision.replaces_payment_correction_id = Some(accepted.id);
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
        decision.replaces_payment_correction_id = None;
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
        let unchanged = unchanged.document.unwrap();
        assert_eq!(unchanged.status(), api::ReceivedStatus::Approved);
        assert_eq!(unchanged.snapshot_sha256, approved.snapshot_sha256);
        assert_eq!(unchanged.review_revision, approved.review_revision);
        assert!(unchanged.has_accepted_correction);
        assert_eq!(unchanged.active_payment_correction_id, Some(accepted.id));
        assert_eq!(unchanged.active_payment_correction, accepted.correction);
        let withdraw = api::WithdrawReceivedDecisionRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
            id: approved.id,
            xml_sha256: approved.xml_sha256,
            snapshot_sha256: approved.snapshot_sha256,
            review_revision: approved.review_revision,
            reason: "Wrong decision".into(),
        };
        assert_eq!(
            incoming::withdraw(&db, writer.actor, &withdraw).await.unwrap_err().code(),
            tonic::Code::FailedPrecondition
        );
    }

    #[sqlx::test(migrations = false)]
    async fn payment_provider_changes_require_confirmation_and_explicit_replacement(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &["xml", "einvoicing"]).await;
        build_preset(&db).await;
        let mut conn = db.acquire().await.unwrap();
        let schema = service::require_enabled(&mut conn, PROFILE).await.unwrap();
        let channel = storage::load_channel(&mut conn, schema, CHANNEL).await.unwrap();
        drop(conn);

        let with_provider = |xml: &str, id: &str| {
            xml.replace("</cac:PayeeFinancialAccount>", &format!(
                "<cac:FinancialInstitutionBranch><cbc:ID>{id}</cbc:ID></cac:FinancialInstitutionBranch></cac:PayeeFinancialAccount>"
            ))
        };
        let source = with_provider(EXPECTED, "TATRSKBX");
        let original = receive(&db, writer.actor, schema, &channel, "original", &source).await;
        incoming::decide(&db, writer.actor, &approval(&original)).await.unwrap();
        let correction = correction_xml().replace("20270002", "20270001");
        let mut active = None;
        for (provider, xml, after) in [
            ("replace", with_provider(&correction, "1100"), "1100"),
            ("remove", correction.replace("COR-2027-0002", "COR-2027-0003"), ""),
        ] {
            let item = receive(&db, writer.actor, schema, &channel, provider, &xml).await;
            assert_eq!(item.validation(), api::ReceivedValidation::CorrectionPassed);
            assert_eq!(item.active_payment_correction_id, active);
            let comparison = item.correction.as_ref().unwrap();
            assert_eq!(comparison.changes.len(), 1);
            let change = &comparison.changes[0];
            assert!(change.payment_sensitive);
            assert!(change.path.ends_with("/cac:FinancialInstitutionBranch/cbc:ID"));
            assert_eq!(change.before, "TATRSKBX");
            assert_eq!(change.after, after);

            let mut decision = approval(&item);
            decision.replaces_payment_correction_id = active;
            assert_eq!(
                incoming::decide(&db, writer.actor, &decision).await.unwrap_err().code(),
                tonic::Code::FailedPrecondition
            );
            decision.acknowledge_payment_change = true;
            if active.is_some() {
                decision.replaces_payment_correction_id = None;
                assert_eq!(
                    incoming::decide(&db, writer.actor, &decision).await.unwrap_err().code(),
                    tonic::Code::FailedPrecondition
                );
                decision.replaces_payment_correction_id = active;
            }
            let accepted = incoming::decide(&db, writer.actor, &decision).await.unwrap();
            assert_eq!(accepted.status(), api::ReceivedStatus::CorrectionAccepted);
            assert!(accepted.payment_change_acknowledged);
            assert_eq!(accepted.replaces_payment_correction_id, active);
            assert_eq!(accepted.active_payment_correction, item.correction);
            assert_eq!(accepted.active_payment_correction_id, Some(item.id));
            active = Some(item.id);
        }
    }

    #[sqlx::test(migrations = false)]
    async fn payment_replacements_require_the_current_acceptance_and_keep_history(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &["xml", "einvoicing"]).await;
        build_preset(&db).await;
        let mut conn = db.acquire().await.unwrap();
        let schema = service::require_enabled(&mut conn, PROFILE).await.unwrap();
        let channel = storage::load_channel(&mut conn, schema, CHANNEL).await.unwrap();
        drop(conn);
        let original = receive(&db, writer.actor, schema, &channel, "original", EXPECTED).await;
        incoming::decide(&db, writer.actor, &approval(&original)).await.unwrap();
        let first = correction_xml();
        let second = first.replace("COR-2027-0002", "COR-2027-0003").replace("20270002", "20270003");
        let mut a = approval(&receive(&db, writer.actor, schema, &channel, "first", &first).await);
        let mut b = approval(&receive(&db, writer.actor, schema, &channel, "second", &second).await);
        a.acknowledge_payment_change = true;
        b.acknowledge_payment_change = true;
        let (one, two) = tokio::join!(
            incoming::decide(&db, writer.actor, &a),
            incoming::decide(&db, writer.actor, &b),
        );
        let (accepted, error, mut retry) = match (one, two) {
            (Ok(accepted), Err(error)) => (accepted, error, b),
            (Err(error), Ok(accepted)) => (accepted, error, a),
            _ => panic!("exactly one initial payment change must succeed"),
        };
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert_eq!(accepted.active_payment_correction_id, Some(accepted.id));
        assert_eq!(accepted.replaces_payment_correction_id, None);
        retry.replaces_payment_correction_id = Some(original.id);
        assert!(incoming::decide(&db, writer.actor, &retry).await.is_err());
        retry.replaces_payment_correction_id = Some(accepted.id);
        let replaced = incoming::decide(&db, writer.actor, &retry).await.unwrap();
        assert_eq!(replaced.active_payment_correction_id, Some(replaced.id));
        assert_eq!(replaced.replaces_payment_correction_id, Some(accepted.id));

        let address = first.replace("COR-2027-0002", "COR-2027-0004")
            .replace("20270002", "20270001").replace("Hlavná 1", "Hlavná 2");
        let address = receive(&db, writer.actor, schema, &channel, "address", &address).await;
        let mut decision = approval(&address);
        decision.replaces_payment_correction_id = Some(replaced.id);
        assert!(incoming::decide(&db, writer.actor, &decision).await.is_err());
        decision.replaces_payment_correction_id = None;
        let updated = incoming::decide(&db, writer.actor, &decision).await.unwrap();
        assert_eq!(updated.status(), api::ReceivedStatus::CorrectionAccepted);
        assert!(!updated.payment_change_acknowledged);
        assert_eq!(updated.active_payment_correction_id, Some(replaced.id));

        for id in [original.id, accepted.id] {
            let item = service::get_received(&db, &api::GetReceivedDocumentRequest {
                profile_name: PROFILE.into(), channel: CHANNEL.into(), id,
            }).await.unwrap().document.unwrap();
            assert_eq!(item.active_payment_correction_id, Some(replaced.id));
            assert_eq!(item.active_payment_correction, replaced.correction);
            if id == accepted.id {
                assert_eq!(item.snapshot_sha256, accepted.snapshot_sha256);
                assert_eq!(item.status(), api::ReceivedStatus::CorrectionAccepted);
            }
        }
        let active_id = replaced.id;
        for item in [accepted, replaced, updated] {
            let events = service::list_received_history(&db, &api::ListReceivedHistoryRequest {
                profile_name: PROFILE.into(), channel: CHANNEL.into(), id: item.id,
                ..Default::default()
            }).await.unwrap().events;
            assert_eq!(events.len(), 2);
            assert_eq!(events[0].kind(), api::ReceivedHistoryKind::CorrectionAccepted);
            assert_eq!(events[0].payment_change_acknowledged, item.payment_change_acknowledged);
            assert_eq!(events[0].replaces_payment_correction_id, item.replaces_payment_correction_id);
            assert_eq!(events[0].snapshot_sha256, item.snapshot_sha256);
            assert_eq!(events[0].actor, writer.actor.to_string());
        }

        sqlx::query("UPDATE e_inbox SET invoice_snapshot = NULL WHERE schema_id = $1 AND id = $2")
            .bind(schema).bind(active_id).execute(&pool).await.unwrap();
        let detail = service::get_received(&db, &api::GetReceivedDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), id: original.id,
        }).await.unwrap();
        assert_eq!(detail.xml, EXPECTED);
        assert!(detail.invoice.is_none());
        let damaged = detail.document.unwrap();
        assert_eq!(damaged.validation(), api::ReceivedValidation::Damaged);
        assert!(damaged.snapshot_sha256.is_empty());
    }

    #[sqlx::test(migrations = false)]
    async fn a_closed_zero_invoice_can_still_receive_a_correction(pool: sqlx::PgPool) {
        use crate::modules::einvoicing::tests::database::receive_supplier_pair;

        let (db, writer) = setup(&pool, &["xml", "einvoicing", "accounting"]).await;
        let zero = |xml: &str| {
            xml.replace(">150.00<", ">0.00<").replace(">34.50<", ">0.00<")
                .replace(">184.50<", ">0.00<").replace(">120.00<", ">0.00<")
                .replace(">12.00<", ">0.00<").replace(">30.00<", ">0.00<")
        };
        let pair = receive_supplier_pair(&db, writer.actor, "EUR", zero(EXPECTED), zero(&correction_xml())).await;
        let original = incoming::decide(&db, writer.actor, &approval(&pair[0])).await.unwrap();
        let closed = incoming::close_without_posting(&db, writer.actor, &api::CloseReceivedWithoutPostingRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
            id: original.id,
            xml_sha256: original.xml_sha256,
            snapshot_sha256: original.snapshot_sha256,
            review_revision: original.review_revision,
            reason: "Free sample".into(),
            confirm_no_impact: true,
        }).await.unwrap();
        assert_eq!(closed.status(), api::ReceivedStatus::ClosedWithoutPosting);
        let correction = &pair[1];
        assert_eq!(correction.status(), api::ReceivedStatus::Blocked);
        let current = incoming::recheck(&db, writer.actor, &api::RecheckReceivedDocumentRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
            id: correction.id,
            xml_sha256: correction.xml_sha256.clone(),
            snapshot_sha256: correction.snapshot_sha256.clone(),
            review_revision: correction.review_revision,
        }).await.unwrap();
        let mut decision = approval(&current);
        decision.acknowledge_payment_change = true;
        let accepted = incoming::decide(&db, writer.actor, &decision).await.unwrap();
        assert_eq!(accepted.correction_original_id, Some(closed.id));
        assert_eq!(accepted.status(), api::ReceivedStatus::CorrectionAccepted);
        assert!(accepted.journal_id.is_none());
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
        let original = receive(&db, writer.actor, schema, &channel, "first", EXPECTED).await;
        incoming::decide(&db, writer.actor, &approval(&original))
            .await
            .unwrap();
        let xml = correction_xml();
        let current = receive(&db, writer.actor, schema, &channel, "correction", &xml).await;
        assert_eq!(current.status(), api::ReceivedStatus::Pending);
        let mut decision = approval(&current);
        decision.acknowledge_payment_change = true;
        let second = receive(
            &db,
            writer.actor,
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
            writer.actor,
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
