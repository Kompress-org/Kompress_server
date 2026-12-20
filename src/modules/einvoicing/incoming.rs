//! One immutable source, an evidence-bound decision and at most one journal.

mod original;

pub(super) use original::apply_context;

use common::proto::kompress::accounting::{JournalLineInput, JournalSide, PostJournalRequest};
use common::proto::kompress::einvoicing as api;
use prost::Message;
use rust_decimal::Decimal;
use sqlx::{FromRow, Postgres, Row, Transaction};
use tokio::sync::mpsc;
use tonic::Status;
use uuid::Uuid;

use super::incoming_snapshot::{CorrectionReview, Kind, Original, Stored, Unreadable, VerifiedReview};
use super::invoice_validation::InvoiceV3;
use super::{incoming_invoice, service, storage};
use crate::column_types::money::{self, IsoMoney, money_to_proto, read_money_proto_in};
use crate::currency_conversion::ConversionResult;
use crate::db::DatabaseContext;
use crate::digest::sha256_hex;
use crate::modules::accounting::{posting, relations};
use crate::search::{IndexCommand, IndexCommandData, notify_indexer};

#[derive(Clone, Copy, PartialEq, Eq, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case", no_pg_array)]
pub(super) enum State {
    Pending,
    Approved,
    Rejected,
    Journaled,
    Blocked,
    ClosedWithoutPosting,
    CorrectionAccepted,
}

impl State {
    pub(super) fn proto(self) -> api::ReceivedStatus {
        match self {
            Self::Pending => api::ReceivedStatus::Pending,
            Self::Approved => api::ReceivedStatus::Approved,
            Self::Rejected => api::ReceivedStatus::Rejected,
            Self::Journaled => api::ReceivedStatus::Journaled,
            Self::Blocked => api::ReceivedStatus::Blocked,
            Self::CorrectionAccepted => api::ReceivedStatus::CorrectionAccepted,
            Self::ClosedWithoutPosting => api::ReceivedStatus::ClosedWithoutPosting,
        }
    }
}

pub(super) fn verify_xml(xml: &str, digest: &str) -> Result<(), Status> {
    if sha256_hex(xml.as_bytes()) != digest {
        return Err(crate::error::data_loss(
            "Received invoice XML digest mismatch",
        ));
    }
    Ok(())
}

pub(super) async fn evaluate(
    tx: &mut Transaction<'_, Postgres>, schema_id: i64, receipt: &storage::Claimed,
) -> Result<(State, Stored), Status> {
    verify_xml(&receipt.xml, &receipt.xml_sha256)?;
    let (invoice, mut error) = match project(receipt) {
        Ok(invoice) if invoice.blocked() => {
            (Some(invoice), crate::i18n::text("server-receipt-calculation-blocked"))
        }
        Ok(invoice) => (Some(invoice), String::new()),
        Err(status) if status.code() == tonic::Code::Internal => return Err(status),
        Err(status) => (None, status.message().to_string()),
    };
    let correction = if invoice.as_ref().map_or_else(
        || crate::modules::xml::parse(&receipt.xml).is_ok_and(|doc| super::correction::is_correction(&doc)),
        |value| matches!(value.kind, Kind::Correction),
    ) {
        let comparison = if error.is_empty() {
            let (comparison, problem) = original::resolve(tx, schema_id, &receipt.xml).await?;
            error = problem;
            comparison
        } else {
            CorrectionReview::Invalid
        };
        if let (Some(value), CorrectionReview::Linked(link)) = (&invoice, &comparison)
            && !fits_review(receipt, value, link.comparison.to_proto().encoded_len())
        {
            let evidence = Stored::seal_review(
                &receipt.xml_sha256, None, &crate::i18n::text("server-receipt-too-large"), Some(CorrectionReview::Invalid),
            )?;
            return Ok((State::Blocked, evidence));
        }
        Some(comparison)
    } else {
        None
    };
    let state = if error.is_empty() { State::Pending } else { State::Blocked };
    let evidence = Stored::seal_review(&receipt.xml_sha256, invoice, &error, correction)?;
    Ok((state, evidence))
}

fn fits_review(receipt: &storage::Claimed, invoice: &InvoiceV3, comparison_bytes: usize) -> bool {
    // GetReceivedDocument also carries the original XML. Leave space for
    // receipt metadata within the service's 110 MiB response limit.
    let warnings = api::ReceivedDocument {
        vat_differences: invoice.vat_differences.iter().map(|item| item.to_proto()).collect(),
        discrepancies: invoice.discrepancies(),
        ..Default::default()
    };
    receipt.xml.len() + invoice.to_proto().encoded_len() + warnings.encoded_len() + comparison_bytes <= 109 * 1024 * 1024
}

fn project(receipt: &storage::Claimed) -> Result<InvoiceV3, Status> {
    let invoice = incoming_invoice::parse(&receipt.xml)?;
    if !fits_review(receipt, &invoice, 0) {
        return Err(Status::resource_exhausted(
            "Invoice too large for interactive review.",
        ));
    }
    if !invoice.customer_id.eq_ignore_ascii_case(&receipt.receiver) {
        return Err(Status::failed_precondition(format!(
            "The document is addressed to {}, but the channel receives for {}.",
            invoice.customer_id, receipt.receiver
        )));
    }
    for (field, participant) in [
        ("senderParticipantId", &invoice.supplier_id),
        ("receiverParticipantId", &invoice.customer_id),
    ] {
        if let Some(value) = receipt.metadata.get(field)
            && !value
                .as_str()
                .is_some_and(|id| id.eq_ignore_ascii_case(participant))
        {
            return Err(Status::failed_precondition(format!(
                "The provider's {field} does not match the invoice."
            )));
        }
    }
    Ok(invoice)
}

struct Review {
    review_status: State,
    revision: i64,
    decided_by: Option<Uuid>,
    rejection_reason: String,
    invoice: Option<api::ReceivedInvoice>,
    correction: Option<(Original, String)>,
    replaces_payment_correction_id: Option<i64>,
    validation: api::ReceivedValidation,
    vat_differences: Vec<api::ReceivedVatDifference>,
    discrepancies: Vec<api::ReceivedDiscrepancy>,
    journal_request_sha256: Option<String>,
}

impl Review {
    // The same snapshot can be approved again after a withdrawal. The revision
    // binds both the decision and any subsequent posting to this review cycle.
    fn require_revision(&self, revision: i64) -> Result<(), Status> {
        if revision != self.revision {
            return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-receipt-review-again"));
        }
        Ok(())
    }

    fn follows(&self, revision: i64) -> bool {
        revision > 0 && revision == self.revision - 1
    }

    fn invoice(&self) -> Result<&api::ReceivedInvoice, Status> {
        self.invoice.as_ref().ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-receipt-review-again")
        })
    }

    fn needs_refresh(&self) -> bool {
        use api::ReceivedValidation::{V1Passed, V2Passed, V2VatRounding};
        self.review_status == State::Pending && matches!(self.validation, V1Passed | V2Passed | V2VatRounding)
    }
}

/// Acknowledgements use the existing decision and posting actors, times and
/// evidence bindings. Neither a stale list flag nor an incomplete decision is actionable.
pub(super) fn verify_review(
    row: &sqlx::postgres::PgRow,
    evidence: &Stored,
    xml_sha256: &str,
    state: State,
) -> Result<VerifiedReview, Unreadable> {
    let review = evidence.verify(xml_sha256, state)?;
    let accepted = state == State::CorrectionAccepted;
    let approved = accepted || matches!(state, State::Approved | State::Journaled | State::ClosedWithoutPosting);
    let original = review.original();
    let payment = accepted && original.is_some_and(|link| link.comparison.payment_sensitive());
    let decided = approved || state == State::Rejected;
    let posted = state == State::Journaled;
    if row.get::<i64, _>("review_revision") < 1
        || row.get::<bool, _>("payment_change_acknowledged") != payment
        || row.get::<Option<i64>, _>("correction_original_id") != original.filter(|_| accepted).map(|link| link.id)
        || (row.get::<Option<i64>, _>("replaces_payment_correction_id").is_some() && !payment)
        || row.get::<bool, _>("vat_acknowledged") != (approved && evidence.has_vat_rounding)
        || row.get::<bool, _>("journal_vat_acknowledged") != (posted && evidence.has_vat_rounding)
        || row.get::<bool, _>("calculation_acknowledged") != (approved && evidence.has_calculation_warning)
        || row.get::<bool, _>("journal_calculation_acknowledged") != (posted && evidence.has_calculation_warning)
        || row.get::<Option<Uuid>, _>("decided_by").is_some() != decided
        || row.get::<Option<jiff_sqlx::Timestamp>, _>("decided_at").is_some() != decided
        || row.get::<&str, _>("rejection_reason").trim().is_empty() == (state == State::Rejected)
        || row.get::<Option<Uuid>, _>("journaled_by").is_some() != posted
        || row.get::<Option<jiff_sqlx::Timestamp>, _>("journaled_at").is_some() != posted
        || row.get::<Option<i64>, _>("journal_id").is_some() != posted
        || row.get::<Option<&str>, _>("journal_request_sha256").is_some() != posted
        || (state == State::ClosedWithoutPosting && review.invoice.as_ref().is_none_or(|invoice| {
            accounting(invoice, review.validation) != api::ReceivedAccounting::NoImpact
        }))
    {
        return Err(Unreadable::Damaged);
    }
    Ok(review)
}

fn require_vat_acknowledgement(required: bool, confirmed: bool) -> Result<(), Status> {
    match (required, confirmed) {
        (true, false) => Err(crate::i18n::status(
            tonic::Code::FailedPrecondition, "server-receipt-vat-acknowledge",
        )),
        (false, true) => Err(crate::i18n::status(
            tonic::Code::InvalidArgument, "server-receipt-vat-unexpected",
        )),
        _ => Ok(()),
    }
}

fn require_calculation_acknowledgement(required: bool, confirmed: bool) -> Result<(), Status> {
    match (required, confirmed) {
        (true, false) => Err(crate::i18n::status(
            tonic::Code::FailedPrecondition, "server-receipt-calculation-acknowledge",
        )),
        (false, true) => Err(crate::i18n::status(
            tonic::Code::InvalidArgument, "server-receipt-calculation-unexpected",
        )),
        _ => Ok(()),
    }
}

const REVIEW_COLUMNS: &str =
    "review_status, review_revision, decided_by, decided_at, rejection_reason, invoice_snapshot, invoice_identity, invoice_sha256,
     invoice_number, decided_snapshot_sha256, review_error, journal_request_sha256,
     has_vat_rounding, vat_acknowledged, journal_vat_acknowledged, journaled_by, journaled_at, journal_id,
     has_calculation_warning, calculation_acknowledged, journal_calculation_acknowledged,
     correction_original_id, payment_change_acknowledged, replaces_payment_correction_id,
     xml, xml_sha256, settled_at IS NOT NULL AS settled";

async fn lock_review(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    name: &str,
    id: i64,
    expected: &str,
    expected_snapshot: &str,
) -> Result<(i64, storage::Channel, Review, Vec<u8>), Status> {
    let schema_id = service::require_enabled(tx, profile).await?;
    let channel = storage::load_channel(tx, schema_id, name).await?;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {REVIEW_COLUMNS} FROM e_inbox WHERE schema_id = $1 AND channel_id = $2 AND id = $3 FOR UPDATE"
    )))
    .bind(schema_id).bind(channel.id).bind(id)
    .fetch_optional(&mut **tx).await.map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-5e2a9c7d1b84"))?;
    if !row.get::<bool, _>("settled") {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-13dc91c81ccd",
        ));
    }
    let xml_sha256 = row.get("xml_sha256");
    verify_xml(row.get("xml"), xml_sha256)?;
    let review_status = row.try_get("review_status").map_err(crate::error::internal)?;
    let evidence = Stored::from_row(&row).map_err(crate::error::internal)?;
    let stale = || crate::i18n::status(tonic::Code::FailedPrecondition, "server-receipt-review-again");
    let verified = verify_review(&row, &evidence, xml_sha256, review_status)
        .map_err(|error| error.status())?;
    if xml_sha256 != expected || evidence.invoice_sha256.as_deref() != Some(expected_snapshot) {
        return Err(stale());
    }
    let review = Review {
        review_status,
        revision: row.get("review_revision"),
        decided_by: row.get("decided_by"),
        rejection_reason: row.get("rejection_reason"),
        invoice: verified.invoice,
        correction: match verified.correction {
            Some(CorrectionReview::Linked(link)) => Some((link, row.get("xml"))),
            _ => None,
        },
        replaces_payment_correction_id: row.get("replaces_payment_correction_id"),
        validation: verified.validation,
        vat_differences: verified.vat_differences,
        discrepancies: verified.discrepancies,
        journal_request_sha256: row.get("journal_request_sha256"),
    };
    // A re-evaluation preserves the original review bytes in the history.
    Ok((schema_id, channel, review, evidence.invoice_snapshot.ok_or_else(stale)?))
}

async fn commit(
    mut tx: Transaction<'_, Postgres>,
    channel: &storage::Channel,
    id: i64,
) -> Result<api::ReceivedDocument, Status> {
    let document = storage::received_with_xml(&mut tx, channel, id)
        .await?
        .and_then(|found| found.document)
        .ok_or_else(|| crate::error::internal("Inbox receipt disappeared"))?;
    // A detail read intentionally returns damaged receipts for inspection.
    // A write must roll back instead of committing an unreadable review.
    match document.validation() {
        api::ReceivedValidation::UnsupportedVersion => return Err(Unreadable::UnsupportedVersion.status()),
        api::ReceivedValidation::Damaged | api::ReceivedValidation::Unspecified => {
            return Err(Unreadable::Damaged.status());
        }
        _ => {}
    }
    tx.commit().await.map_err(crate::error::database)?;
    Ok(document)
}

/// A blocked receipt may have no projected invoice at all. Verify the frozen
/// result first, then evaluate the original XML and routing data again.
pub(super) async fn refresh(
    db: &DatabaseContext,
    actor: Uuid,
    request: &api::RefreshReceivedDocumentRequest,
) -> Result<api::ReceivedDocument, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let (schema_id, channel, review, snapshot) = lock_review(
        &mut tx, &request.profile_name, &request.channel, request.id,
        &request.xml_sha256, &request.snapshot_sha256,
    ).await?;
    review.require_revision(request.review_revision)?;
    let kind = if review.review_status == State::Blocked {
        api::ReceivedHistoryKind::Rechecked
    } else if review.needs_refresh() {
        api::ReceivedHistoryKind::Refreshed
    } else {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-receipt-refresh-unavailable"));
    };
    drop(review);
    let original = sqlx::query_as::<_, storage::Claimed>(
        "SELECT provider_document_id, metadata, xml, xml_sha256, receiver, archive_requested AS archive
         FROM e_inbox WHERE schema_id = $1 AND channel_id = $2 AND id = $3",
    )
    .bind(schema_id).bind(channel.id).bind(request.id)
    .fetch_one(&mut *tx).await.map_err(crate::error::internal)?;
    let (state, evidence) = evaluate(&mut tx, schema_id, &original).await?;
    drop(original);
    let validation = evidence.validation(state);
    sqlx::query(
        "UPDATE e_inbox SET invoice_snapshot = $4, invoice_identity = $5, invoice_sha256 = $6,
                            invoice_number = $7, review_status = $8, review_error = $9,
                            has_vat_rounding = $10, has_calculation_warning = $11,
                            review_revision = review_revision + 1
         WHERE schema_id = $1 AND channel_id = $2 AND id = $3",
    )
    .bind(schema_id).bind(channel.id).bind(request.id)
    .bind(evidence.invoice_snapshot).bind(evidence.invoice_identity).bind(evidence.invoice_sha256)
    .bind(evidence.invoice_number).bind(state).bind(evidence.review_error)
    .bind(evidence.has_vat_rounding).bind(evidence.has_calculation_warning)
    .execute(&mut *tx).await.map_err(crate::error::database)?;
    storage::append_history(
        &mut tx, schema_id, channel.id, request.id, kind, Some(actor), "", Some(&snapshot), validation,
    ).await?;
    drop(snapshot);
    commit(tx, &channel, request.id).await
}

fn required_reason(reason: &str) -> Result<&str, Status> {
    let reason = reason.trim();
    if reason.is_empty() || reason.contains('\0') || reason.chars().count() > 1000 {
        return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-receipt-reason"));
    }
    Ok(reason)
}

pub(super) async fn decide(
    db: &DatabaseContext,
    actor: Uuid,
    request: &api::DecideReceivedDocumentRequest,
) -> Result<api::ReceivedDocument, Status> {
    let (next, kind, reason) = match api::ReceivedDecision::try_from(request.decision) {
        Ok(api::ReceivedDecision::Approve) if request.reason.trim().is_empty() => {
            (State::Approved, api::ReceivedHistoryKind::Approved, "")
        }
        Ok(api::ReceivedDecision::Reject) => {
            (State::Rejected, api::ReceivedHistoryKind::Rejected, required_reason(&request.reason)?)
        }
        _ => {
            return Err(Status::invalid_argument(
                "Approve the invoice or reject it with a reason.",
            ));
        }
    };
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let (schema_id, channel, review, _) = lock_review(
        &mut tx,
        &request.profile_name,
        &request.channel,
        request.id,
        &request.xml_sha256,
        &request.snapshot_sha256,
    )
    .await?;
    if next == State::Approved && review.needs_refresh() {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-receipt-refresh-required"));
    }
    require_vat_acknowledgement(
        next == State::Approved && !review.vat_differences.is_empty(),
        request.acknowledge_vat_rounding,
    )?;
    require_calculation_acknowledgement(
        next == State::Approved && !review.discrepancies.is_empty(),
        request.acknowledge_calculation_warning,
    )?;
    let payment_change = next == State::Approved && review.correction.as_ref()
        .is_some_and(|(link, _)| link.comparison.payment_sensitive());
    if request.acknowledge_payment_change != payment_change
        || (!payment_change && request.replaces_payment_correction_id.is_some())
    {
        return Err(if payment_change {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-receipt-payment-acknowledge")
        } else {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-receipt-payment-unexpected")
        });
    }
    let (next, kind) = if next == State::Approved && review.correction.is_some() {
        (State::CorrectionAccepted, api::ReceivedHistoryKind::CorrectionAccepted)
    } else {
        (next, kind)
    };
    if review.review_status == next
        && review.replaces_payment_correction_id == request.replaces_payment_correction_id
        && review.follows(request.review_revision)
        && review.decided_by == Some(actor)
        && review.rejection_reason == reason
    {
        return commit(tx, &channel, request.id).await;
    }
    review.require_revision(request.review_revision)?;
    if review.review_status != State::Pending {
        return Err(Status::failed_precondition(
            "Only a pending, readable invoice can be decided.",
        ));
    }
    let original_id = match next {
        State::CorrectionAccepted => {
            let stale = || crate::i18n::status(tonic::Code::FailedPrecondition, "server-receipt-original-changed");
            let (expected, xml) = review.correction.as_ref().ok_or_else(stale)?;
            let (current, _) = original::resolve(&mut tx, schema_id, xml).await?;
            if !matches!(current, CorrectionReview::Linked(ref link) if link == expected) {
                return Err(stale());
            }
            // resolve holds the original number lock until commit. Never let a
            // concurrent payment acceptance change what this reviewer confirmed.
            if payment_change {
                let active = original::active_payment(
                    &mut tx, schema_id, expected.id, &expected.comparison.original_xml_sha256,
                ).await?;
                if active.map(|(id, _)| id) != request.replaces_payment_correction_id {
                    return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-receipt-payment-changed"));
                }
            }
            Some(expected.id)
        }
        State::Approved => {
            let invoice = review.invoice()?;
            if invoice.kind() == api::ReceivedKind::Invoice {
                original::lock_number(&mut tx, schema_id, &invoice.number).await?;
            }
            None
        }
        _ => None,
    };
    sqlx::query(
        "UPDATE e_inbox SET review_status = $4, decided_by = $5, decided_at = statement_timestamp(),
                            rejection_reason = $6, decided_snapshot_sha256 = invoice_sha256,
                            vat_acknowledged = $7, calculation_acknowledged = $8,
                            correction_original_id = $9, payment_change_acknowledged = $10,
                            replaces_payment_correction_id = $11,
                            review_revision = review_revision + 1
         WHERE schema_id = $1 AND channel_id = $2 AND id = $3",
    )
    .bind(schema_id)
    .bind(channel.id)
    .bind(request.id)
    .bind(next)
    .bind(actor)
    .bind(reason)
    .bind(request.acknowledge_vat_rounding)
    .bind(request.acknowledge_calculation_warning)
    .bind(original_id)
    .bind(request.acknowledge_payment_change)
    .bind(request.replaces_payment_correction_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| {
        if error.as_database_error().and_then(|db| db.constraint())
            == Some("einvoicing_approved_invoice_key")
        {
            crate::i18n::status(tonic::Code::AlreadyExists, "server-27d1d4b6dceb")
        } else {
            crate::error::database(error)
        }
    })?;
    storage::append_history(
        &mut tx, schema_id, channel.id, request.id, kind, Some(actor), reason, None, review.validation,
    ).await?;
    commit(tx, &channel, request.id).await
}

pub(super) async fn withdraw(
    db: &DatabaseContext,
    actor: Uuid,
    request: &api::WithdrawReceivedDecisionRequest,
) -> Result<api::ReceivedDocument, Status> {
    let reason = required_reason(&request.reason)?;
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let (schema_id, channel, review, _) = lock_review(
        &mut tx, &request.profile_name, &request.channel, request.id,
        &request.xml_sha256, &request.snapshot_sha256,
    ).await?;
    review.require_revision(request.review_revision)?;
    if !matches!(review.review_status, State::Approved | State::Rejected) {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-receipt-withdraw-unavailable"));
    }
    // The row lock above conflicts with the original's FOR SHARE on acceptance.
    if review.review_status == State::Approved && original::has_accepted(&mut tx, schema_id, request.id).await? {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-receipt-original-referenced"));
    }
    sqlx::query(
        "UPDATE e_inbox SET review_status = $4, decided_by = NULL, decided_at = NULL,
                            decided_snapshot_sha256 = NULL, rejection_reason = '',
                            vat_acknowledged = FALSE, calculation_acknowledged = FALSE,
                            review_revision = review_revision + 1
         WHERE schema_id = $1 AND channel_id = $2 AND id = $3",
    )
    .bind(schema_id).bind(channel.id).bind(request.id).bind(State::Pending)
    .execute(&mut *tx).await.map_err(crate::error::database)?;
    storage::append_history(
        &mut tx, schema_id, channel.id, request.id, api::ReceivedHistoryKind::Withdrawn,
        Some(actor), reason, None, review.validation,
    ).await?;
    commit(tx, &channel, request.id).await
}

/// A prepayment can reduce the amount due to zero. Offsetting entries can
/// reduce even gross to zero while still requiring accounting treatment.
pub(super) fn accounting(
    invoice: &api::ReceivedInvoice,
    validation: api::ReceivedValidation,
) -> api::ReceivedAccounting {
    use api::ReceivedAccounting::{Journal, NeedsReview, NoImpact};
    use common::proto::kompress::common::Money;

    let Ok(gross) = read_money_proto_in(invoice.gross.as_ref(), &invoice.currency) else {
        return NeedsReview;
    };
    if !gross.amount().is_zero() {
        return Journal;
    }
    let zero = |amount: &Money| {
        read_money_proto_in(Some(amount), &invoice.currency).is_ok_and(|value| value.amount().is_zero())
    };
    let adjustment_is_zero = |item: &api::ReceivedAdjustment| {
        item.amount.as_ref().is_some_and(zero) && item.base.as_ref().is_none_or(zero)
    };
    if validation == api::ReceivedValidation::V3Passed
        && invoice.net.as_ref().is_some_and(zero)
        && invoice.tax.as_ref().is_some_and(zero)
        && invoice.payable.as_ref().is_some_and(zero)
        && invoice.prepaid.as_ref().is_none_or(zero)
        && invoice.rounding.as_ref().is_none_or(zero)
        && invoice.allowances.as_ref().is_none_or(zero)
        && invoice.charges.as_ref().is_none_or(zero)
        && invoice.adjustments.iter().all(adjustment_is_zero)
        && !invoice.vat_breakdown.is_empty()
        && invoice.vat_breakdown.iter().all(|vat| {
            vat.taxable.as_ref().is_some_and(zero) && vat.tax.as_ref().is_some_and(zero)
        })
        && !invoice.lines.is_empty()
        && invoice.lines.iter().all(|line| {
            line.net.as_ref().is_some_and(zero)
                && line.unit_price.as_ref().is_some_and(zero)
                && line.gross_price.as_ref().is_none_or(zero)
                && line.price_discount.as_ref().is_none_or(zero)
                && line.adjustments.iter().all(adjustment_is_zero)
        })
    {
        NoImpact
    } else {
        NeedsReview
    }
}

pub(super) async fn close_without_posting(
    db: &DatabaseContext,
    actor: Uuid,
    request: &api::CloseReceivedWithoutPostingRequest,
) -> Result<api::ReceivedDocument, Status> {
    let reason = required_reason(&request.reason)?;
    if !request.confirm_no_impact {
        return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-receipt-close-confirm"));
    }
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let (schema_id, channel, review, _) = lock_review(
        &mut tx, &request.profile_name, &request.channel, request.id,
        &request.xml_sha256, &request.snapshot_sha256,
    ).await?;
    review.require_revision(request.review_revision)?;
    if review.review_status != State::Approved
        || accounting(review.invoice()?, review.validation) != api::ReceivedAccounting::NoImpact
    {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-receipt-close-unavailable"));
    }
    accounting_relations(&mut tx, &request.profile_name, schema_id).await?;
    sqlx::query(
        "UPDATE e_inbox SET review_status = $4, review_revision = review_revision + 1
         WHERE schema_id = $1 AND channel_id = $2 AND id = $3",
    )
    .bind(schema_id).bind(channel.id).bind(request.id).bind(State::ClosedWithoutPosting)
    .execute(&mut *tx).await.map_err(crate::error::database)?;
    storage::append_history(
        &mut tx, schema_id, channel.id, request.id, api::ReceivedHistoryKind::ClosedWithoutPosting,
        Some(actor), reason, None, review.validation,
    ).await?;
    commit(tx, &channel, request.id).await
}

/// Gross is the invoice amount. Payment adjustments can change the amount
/// due without changing what the accountant must allocate on this invoice.
fn journal(
    invoice: &api::ReceivedInvoice,
    request: &api::CreateReceivedJournalRequest,
) -> Result<PostJournalRequest, Status> {
    let credit_note = match api::ReceivedKind::try_from(invoice.kind) {
        Ok(api::ReceivedKind::Invoice) => false,
        Ok(api::ReceivedKind::CreditNote) => true,
        Ok(api::ReceivedKind::Correction) => return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition, "server-receipt-correction-not-postable",
        )),
        _ => return Err(crate::error::data_loss("Unknown invoice kind")),
    };
    let currency = &invoice.currency;
    let gross = read_money_proto_in(invoice.gross.as_ref(), currency)?;
    if gross.amount().is_zero() {
        return Err(Status::failed_precondition(
            "A zero gross amount cannot be journaled.",
        ));
    }
    // Negative postings are contra amounts on the same side of each account.
    let (supplier_side, allocation_side) = if credit_note {
        (JournalSide::Debit, JournalSide::Credit)
    } else {
        (JournalSide::Credit, JournalSide::Debit)
    };
    let total = *gross.amount();
    let supplier = request.supplier_account.trim();
    let mut lines = vec![JournalLineInput {
        account: supplier.to_owned(),
        side: supplier_side.into(),
        amount: invoice.gross.clone(),
        conversion_options: request.conversion_options.clone(),
        ..Default::default()
    }];
    let mut allocated = Decimal::ZERO;
    for split in &request.allocations {
        let value = read_money_proto_in(split.amount.as_ref(), currency)?;
        if value.amount().is_zero() || value.amount().is_sign_negative() != total.is_sign_negative()
        {
            return Err(Status::invalid_argument(
                "Each allocation must have the same sign as the invoice gross.",
            ));
        }
        if split.account.trim() == supplier {
            return Err(Status::invalid_argument(
                "Allocate to accounts other than the supplier account.",
            ));
        }
        let current = allocated.normalize();
        let amount = value.amount().normalize();
        allocated = current
            .checked_add(amount)
            .filter(|sum| sum.scale() >= current.scale().max(amount.scale()))
            .ok_or_else(|| Status::invalid_argument("The allocations exceed decimal precision."))?;
        lines.push(JournalLineInput {
            account: split.account.trim().to_owned(),
            side: allocation_side.into(),
            amount: split.amount.clone(),
            description: split.description.clone(),
            conversion_options: request.conversion_options.clone(),
        });
    }
    if allocated != total {
        return Err(Status::invalid_argument(
            "Allocations must add up to the invoice gross.",
        ));
    }
    Ok(PostJournalRequest {
        profile_name: request.profile_name.clone(),
        journal_id: None,
        journal_name: request.journal_name.clone(),
        accounting_date: request.accounting_date.clone(),
        currency: invoice.currency.clone(),
        description: format!("{} · {}", invoice.number, invoice.supplier)
            .chars()
            .take(1000)
            .collect(),
        lines,
    })
}

async fn journal_context(
    tx: &mut Transaction<'_, Postgres>,
    request: &api::CreateReceivedJournalRequest,
) -> Result<(relations::AccountingRelations, storage::Channel, Review), Status> {
    let (schema_id, channel, review, _) = lock_review(
        tx,
        &request.profile_name,
        &request.channel,
        request.id,
        &request.xml_sha256,
        &request.snapshot_sha256,
    )
    .await?;
    if review.correction.is_some() {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-receipt-correction-not-postable"));
    }
    let relations = accounting_relations(tx, &request.profile_name, schema_id).await?;
    Ok((relations, channel, review))
}

async fn accounting_relations(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    schema_id: i64,
) -> Result<relations::AccountingRelations, Status> {
    let relations = relations::resolve_accounting_relations_in_transaction(tx, profile).await?;
    if relations.schema_id() != schema_id {
        return Err(crate::error::internal("Inconsistent accounting profile"));
    }
    Ok(relations)
}

fn approved_journal(
    review: &Review,
    request: &api::CreateReceivedJournalRequest,
) -> Result<PostJournalRequest, Status> {
    review.require_revision(request.review_revision)?;
    if review.review_status != State::Approved {
        return Err(Status::failed_precondition(
            "Only an approved invoice without a journal can be posted.",
        ));
    }
    if request.conversion_options.is_none() && !request.rounding_account.is_empty() {
        return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-invoice-rounding-account"));
    }
    journal(review.invoice()?, request)
}

fn review_conversion_again() -> Status {
    crate::i18n::status(tonic::Code::FailedPrecondition, "server-invoice-conversion-review")
}

/// One invoice uses one direct quote. The provider may return different
/// evidence after a correction even when the rounded amounts are identical.
fn conversion_review(
    request: &api::CreateReceivedJournalRequest,
    conversions: &[ConversionResult],
) -> Result<api::ReceivedJournalConversion, Status> {
    let (supplier, allocations) = conversions.split_first().ok_or_else(review_conversion_again)?;
    let rate = &supplier.details;
    if allocations.len() != request.allocations.len() || allocations.iter().any(|entry| {
        entry.module_id != supplier.module_id
            || entry.original.currency() != supplier.original.currency()
            || entry.converted.currency() != supplier.converted.currency()
            || entry.details.source_id != rate.source_id
            || entry.details.rate_date != rate.rate_date
            || entry.details.source_units != rate.source_units
            || entry.details.target_units != rate.target_units
            || entry.details.evidence != rate.evidence
    }) {
        return Err(review_conversion_again());
    }
    let total = money::sum(
        supplier.converted.currency().iso_alpha_code,
        allocations.iter().map(|line| line.converted),
    )?;
    let difference = money::subtract(supplier.converted, total)?;
    let rounding_account = request.rounding_account.trim();
    if !rounding_account.is_empty() {
        if difference.amount().is_zero() || rounding_account == request.supplier_account.trim() {
            return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-invoice-rounding-account"));
        }
        posting::AccountNumber::parse(rounding_account).map_err(Status::invalid_argument)?;
    }
    let mut review = api::ReceivedJournalConversion {
        source_id: rate.source_id.clone(),
        rate_date: rate.rate_date.map(|date| date.to_string()).unwrap_or_default(),
        original_units: rate.source_units.map(|units| {
            money_to_proto(&IsoMoney::from_decimal(units, supplier.original.currency()))
        }),
        accounting_units: rate.target_units.map(|units| {
            money_to_proto(&IsoMoney::from_decimal(units, supplier.converted.currency()))
        }),
        supplier_amount: Some(money_to_proto(&supplier.converted)),
        allocation_amounts: allocations.iter().map(|line| money_to_proto(&line.converted)).collect(),
        difference: Some(money_to_proto(&difference)),
        rounding_account: rounding_account.to_string(),
        review_sha256: String::new(),
    };
    if difference.amount().is_zero() || !rounding_account.is_empty() {
        let mut inputs = request.clone();
        inputs.conversion_review_sha256.clear();
        // This confirmation is given only after the accountant sees the preview.
        inputs.acknowledge_vat_rounding = false;
        inputs.acknowledge_calculation_warning = false;
        let bytes = serde_json::to_vec(&(inputs, &review, supplier.module_id, &rate.evidence))
            .map_err(crate::error::internal)?;
        review.review_sha256 = sha256_hex(&bytes);
    }
    Ok(review)
}

pub(super) async fn preview_journal(
    db: &DatabaseContext,
    request: &api::CreateReceivedJournalRequest,
) -> Result<api::ReceivedJournalPreview, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let (relations, _, review) = journal_context(&mut tx, request).await?;
    require_vat_acknowledgement(false, request.acknowledge_vat_rounding)?;
    require_calculation_acknowledgement(false, request.acknowledge_calculation_warning)?;
    let post = approved_journal(&review, request)?;
    let accounting_currency = relations::accounting_currency(&mut tx, &relations).await?;
    let conversion = if request.conversion_options.is_some() {
        let quotes = posting::preview_journal_conversions(&mut tx, &relations, &post, &accounting_currency).await?;
        Some(conversion_review(request, &quotes)?)
    } else {
        None
    };
    tx.rollback().await.map_err(crate::error::database)?;
    Ok(api::ReceivedJournalPreview {
        accounting_currency, conversion, vat_differences: review.vat_differences,
        discrepancies: review.discrepancies,
    })
}

pub(super) async fn create_journal(
    db: &DatabaseContext,
    indexer: &mpsc::Sender<IndexCommand>,
    actor: Uuid,
    request: &api::CreateReceivedJournalRequest,
) -> Result<api::ReceivedDocument, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let (relations, channel, review) = journal_context(&mut tx, request).await?;
    let schema_id = relations.schema_id();
    require_vat_acknowledgement(!review.vat_differences.is_empty(), request.acknowledge_vat_rounding)?;
    require_calculation_acknowledgement(!review.discrepancies.is_empty(), request.acknowledge_calculation_warning)?;
    let digest = sha256_hex(&request.encode_to_vec());
    if review.review_status == State::Journaled
        && review.follows(request.review_revision)
        && review.journal_request_sha256.as_ref() == Some(&digest)
    {
        return commit(tx, &channel, request.id).await;
    }
    let post = approved_journal(&review, request)?;
    if request.conversion_options.is_some() == request.conversion_review_sha256.is_empty() {
        return Err(review_conversion_again());
    }
    let allocation_side = post.lines.get(1).map(JournalLineInput::side)
        .ok_or_else(|| crate::error::internal("Missing invoice allocation"))?;
    let (id, conversions) = posting::post_journal_with_conversions(&mut tx, post, Some(actor)).await?;
    // Check the actual evidence before commit, never a second lookup after posting.
    if request.conversion_options.is_some() {
        let reviewed = conversion_review(request, &conversions)?;
        if reviewed.review_sha256 != request.conversion_review_sha256 {
            return Err(review_conversion_again());
        }
        if !reviewed.rounding_account.is_empty() {
            let adjustment = PostJournalRequest {
                profile_name: request.profile_name.clone(),
                journal_id: Some(id),
                accounting_date: request.accounting_date.clone(),
                // An append with no currency uses the journal's accounting currency.
                lines: vec![JournalLineInput {
                    account: reviewed.rounding_account,
                    side: allocation_side.into(),
                    amount: reviewed.difference,
                    description: crate::i18n::text("server-invoice-rounding-line"),
                    conversion_options: None,
                }],
                ..Default::default()
            };
            posting::post_journal_in_transaction(&mut tx, adjustment, Some(actor)).await?;
        }
    }
    // Per-line currency conversion can round differently from the total.
    let balanced: bool = sqlx::query_scalar(
        "SELECT COALESCE(balance = 0, FALSE) FROM journal_books WHERE schema_id = $1 AND id = $2",
    )
    .bind(relations.schema_id())
    .bind(id)
    .fetch_one(&mut *tx)
    .await
    .map_err(crate::error::internal)?;
    if !balanced {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-invoice-conversion-balance"));
    }
    sqlx::query(
        "UPDATE e_inbox SET review_status = $4, journal_id = $5, journaled_by = $6,
                            journaled_at = statement_timestamp(), journal_request_sha256 = $7,
                            journal_vat_acknowledged = $8, journal_calculation_acknowledged = $9,
                            review_revision = review_revision + 1
         WHERE schema_id = $1 AND channel_id = $2 AND id = $3",
    )
    .bind(schema_id)
    .bind(channel.id)
    .bind(request.id)
    .bind(State::Journaled)
    .bind(id)
    .bind(actor)
    .bind(digest)
    .bind(request.acknowledge_vat_rounding)
    .bind(request.acknowledge_calculation_warning)
    .execute(&mut *tx)
    .await
    .map_err(crate::error::database)?;
    storage::append_history(
        &mut tx, schema_id, channel.id, request.id, api::ReceivedHistoryKind::Journaled,
        Some(actor), "", None, review.validation,
    ).await?;
    let document = commit(tx, &channel, request.id).await?;
    notify_indexer(
        indexer,
        IndexCommand::AddOrUpdate(IndexCommandData {
            profile_name: request.profile_name.clone(),
            table_name: common::search::JOURNAL_TABLE_NAME.to_string(),
            row_id: id,
        }),
    );
    Ok(document)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::modules::einvoicing::tests::database::EXPECTED;
    use common::proto::kompress::common::Money;

    fn amount(value: &str) -> Option<Money> {
        Some(Money {
            currency: "EUR".into(),
            amount: value.into(),
        })
    }

    #[test]
    fn a_revised_quote_invalidates_confirmation_even_at_the_same_rounded_amount() {
        let mut request = api::CreateReceivedJournalRequest {
            allocations: vec![api::ReceivedAllocation {
                account: "518".into(), amount: amount("-12.00"), ..Default::default()
            }],
            supplier_account: "321".into(),
            ..Default::default()
        };
        let quote = |revision: i64| ConversionResult {
            original: money::money("-12.00", "EUR").unwrap(),
            converted: money::money("-24.00", "USD").unwrap(),
            module_id: "exchange_rates",
            details: crate::currency_conversion::ConversionDetails {
                source_units: Some(Decimal::ONE),
                target_units: Some(2.into()),
                evidence: serde_json::json!({ "custom_rate_row_revision": revision }),
                ..Default::default()
            },
        };
        let preview = conversion_review(&request, &[quote(1), quote(1)]).unwrap();
        request.conversion_review_sha256 = preview.review_sha256.clone();
        assert!(!preview.review_sha256.is_empty());
        assert_eq!(conversion_review(&request, &[quote(1), quote(1)]).unwrap(), preview);
        assert!(conversion_review(&request, &[quote(1), quote(2)]).is_err());
        let changed = conversion_review(&request, &[quote(2), quote(2)]).unwrap();
        assert_ne!(changed.review_sha256, preview.review_sha256);
        request.rounding_account = "548".into();
        assert!(conversion_review(&request, &[quote(1), quote(1)]).is_err());
    }

    #[test]
    fn signed_allocations_preserve_turnover_and_use_gross() {
        use JournalSide::{Credit, Debit};
        use api::ReceivedKind::{CreditNote, Invoice};
        for (kind, gross, supplier, split) in [
            (Invoice, "12.00", Credit, Debit),
            (Invoice, "-12.00", Credit, Debit),
            (CreditNote, "12.00", Debit, Credit),
            (CreditNote, "-12.00", Debit, Credit),
        ] {
            let invoice = api::ReceivedInvoice {
                kind: kind.into(),
                currency: "EUR".into(),
                supplier: "Ž".repeat(1200),
                gross: amount(gross),
                payable: amount("0.00"),
                ..Default::default()
            };
            let mut request = api::CreateReceivedJournalRequest {
                supplier_account: "321".into(),
                allocations: vec![api::ReceivedAllocation {
                    account: "518".into(),
                    amount: amount(gross),
                    ..Default::default()
                }],
                ..Default::default()
            };
            let post = journal(&invoice, &request).unwrap();
            assert!(post.journal_id.is_none());
            assert!(post.description.chars().count() <= 1000);
            assert_eq!(post.lines[0].side(), supplier);
            assert_eq!(post.lines[1].side(), split);
            assert!(post.lines.iter().all(|line| line.amount == invoice.gross));
            request.allocations[0].amount.as_mut().unwrap().currency = "USD".into();
            assert!(journal(&invoice, &request).is_err());
            for value in ["0.00", "11.99", "-11.99"] {
                request.allocations[0].amount = amount(value);
                assert!(journal(&invoice, &request).is_err());
            }
            // Even an exactly balanced pair must not hide a mixed-sign split.
            request.allocations[0].amount = amount(if gross.starts_with('-') {
                "-13.00"
            } else {
                "13.00"
            });
            request.allocations.push(api::ReceivedAllocation {
                account: "343".into(),
                amount: amount(if gross.starts_with('-') {
                    "1.00"
                } else {
                    "-1.00"
                }),
                ..Default::default()
            });
            assert!(journal(&invoice, &request).is_err());
        }
    }

    #[test]
    fn receipt_identity_and_evidence_bind_the_original_invoice() {
        let mut receipt = storage::Claimed {
            xml: EXPECTED.into(),
            xml_sha256: sha256_hex(EXPECTED.as_bytes()),
            metadata: serde_json::json!({}),
            provider_document_id: "one".into(),
            receiver: "0245:2020654321".into(),
            archive: false,
        };
        use super::super::incoming_snapshot::{Amount, Kind, Unreadable};

        let seal = |invoice| Stored::seal(&receipt.xml_sha256, Some(invoice), "").unwrap();
        let original = seal(project(&receipt).unwrap());
        let invoice = original.verify(&receipt.xml_sha256, State::Pending).unwrap().invoice.unwrap();
        assert_eq!(invoice, project(&receipt).unwrap().to_proto());
        assert!(matches!(original.verify("another XML", State::Pending), Err(Unreadable::Damaged)));
        let mut invoice = project(&receipt).unwrap();
        invoice.review.invoice.gross = Amount(read_money_proto_in(amount("1.00").as_ref(), "EUR").unwrap());
        let mut changed = seal(invoice);
        assert_eq!(changed.invoice_identity, original.invoice_identity);
        assert_ne!(changed.invoice_sha256, original.invoice_sha256);
        changed.invoice_sha256 = original.invoice_sha256;
        assert!(matches!(changed.verify(&receipt.xml_sha256, State::Pending), Err(Unreadable::Damaged)));
        let mut credit = project(&receipt).unwrap();
        credit.review.invoice.kind = Kind::CreditNote;
        assert_ne!(seal(credit).invoice_identity, original.invoice_identity);
        for field in ["senderParticipantId", "receiverParticipantId"] {
            receipt.metadata = serde_json::json!({ (field): "0245:1111111111" });
            assert!(project(&receipt).is_err());
        }
        assert!(verify_xml("<corrupted/>", &receipt.xml_sha256).is_err());
    }
}
