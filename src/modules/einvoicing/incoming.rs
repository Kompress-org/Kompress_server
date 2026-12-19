//! An inbox receipt has one immutable invoice, one decision and at most one journal.

use common::proto::kompress::accounting::{JournalLineInput, JournalSide, PostJournalRequest};
use common::proto::kompress::einvoicing as api;
use prost::Message;
use rust_decimal::Decimal;
use sqlx::{Postgres, Transaction, types::Json};
use tokio::sync::mpsc;
use tonic::Status;
use uuid::Uuid;

use super::{incoming_invoice, service, storage};
use crate::column_types::money::read_money_proto_in;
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
}

impl State {
    pub(super) fn proto(self) -> api::ReceivedStatus {
        match self {
            Self::Pending => api::ReceivedStatus::Pending,
            Self::Approved => api::ReceivedStatus::Approved,
            Self::Rejected => api::ReceivedStatus::Rejected,
            Self::Journaled => api::ReceivedStatus::Journaled,
            Self::Blocked => api::ReceivedStatus::Blocked,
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

pub(super) fn project(receipt: &storage::Claimed) -> Result<api::ReceivedInvoice, Status> {
    let invoice = incoming_invoice::parse(&receipt.xml)?;
    // GetReceivedDocument also carries the original XML. Leave space for
    // receipt metadata within the service's 110 MiB response limit.
    if receipt.xml.len() + invoice.encoded_len() > 109 * 1024 * 1024 {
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

/// Scope the supplier's document number by kind and date. The partial
/// unique index spans every receiving channel in the same profile.
pub(super) fn identity(invoice: &api::ReceivedInvoice) -> Result<String, Status> {
    let key = serde_json::to_vec(&(
        invoice.supplier_id.to_ascii_lowercase(),
        invoice.kind,
        invoice.number.trim(),
        &invoice.issue_date,
    ))
    .map_err(crate::error::internal)?;
    Ok(sha256_hex(&key))
}

/// Bind the frozen review data to its source and duplicate key. A future
/// parser change must not reinterpret a document someone already approved.
pub(super) fn projection_digest(
    xml_sha256: &str,
    identity: Option<&str>,
    invoice: &api::ReceivedInvoice,
) -> Result<String, Status> {
    let encoded =
        serde_json::to_vec(&(xml_sha256, identity, invoice)).map_err(crate::error::internal)?;
    Ok(sha256_hex(&encoded))
}

pub(super) fn projection_matches(
    xml_sha256: &str,
    key: Option<&str>,
    invoice: Option<&api::ReceivedInvoice>,
    expected: Option<&str>,
) -> Result<bool, Status> {
    let (Some(key), Some(invoice), Some(expected)) = (key, invoice, expected) else {
        return Ok(false);
    };
    Ok(identity(invoice)? == key && projection_digest(xml_sha256, Some(key), invoice)? == expected)
}

#[derive(sqlx::FromRow)]
struct Review {
    review_status: State,
    decided_by: Option<Uuid>,
    rejection_reason: String,
    invoice: Option<Json<api::ReceivedInvoice>>,
    invoice_identity: Option<String>,
    invoice_sha256: Option<String>,
    journal_request_sha256: Option<String>,
    xml: String,
    xml_sha256: String,
    settled: bool,
}

async fn lock_review(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    name: &str,
    id: i64,
    expected: &str,
) -> Result<(i64, storage::Channel, Review), Status> {
    let schema_id = service::require_enabled(tx, profile).await?;
    let channel = storage::load_channel(tx, schema_id, name).await?;
    let review = sqlx::query_as::<_, Review>(
        "SELECT review_status, decided_by, rejection_reason, invoice, invoice_identity, invoice_sha256,
                journal_request_sha256,
                xml, xml_sha256, settled_at IS NOT NULL AS settled
         FROM e_inbox WHERE schema_id = $1 AND channel_id = $2 AND id = $3 FOR UPDATE",
    )
    .bind(schema_id).bind(channel.id).bind(id)
    .fetch_optional(&mut **tx).await.map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-5e2a9c7d1b84"))?;
    if !review.settled {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-13dc91c81ccd",
        ));
    }
    verify_xml(&review.xml, &review.xml_sha256)?;
    if review.xml_sha256 != expected {
        return Err(Status::failed_precondition(
            "Review the current invoice before continuing.",
        ));
    }
    if review.review_status != State::Blocked
        && !projection_matches(
            &review.xml_sha256,
            review.invoice_identity.as_deref(),
            review.invoice.as_ref().map(|value| &value.0),
            review.invoice_sha256.as_deref(),
        )?
    {
        return Err(crate::error::data_loss(
            "Received invoice projection digest mismatch",
        ));
    }
    Ok((schema_id, channel, review))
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
    tx.commit().await.map_err(crate::error::database)?;
    Ok(document)
}

pub(super) async fn decide(
    db: &DatabaseContext,
    actor: Uuid,
    request: &api::DecideReceivedDocumentRequest,
) -> Result<api::ReceivedDocument, Status> {
    let reason = request.reason.trim();
    let next = match api::ReceivedDecision::try_from(request.decision) {
        Ok(api::ReceivedDecision::Approve) if reason.is_empty() => State::Approved,
        Ok(api::ReceivedDecision::Reject) if !reason.is_empty() => State::Rejected,
        _ => {
            return Err(Status::invalid_argument(
                "Approve the invoice or reject it with a reason.",
            ));
        }
    };
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let (schema_id, channel, review) = lock_review(
        &mut tx,
        &request.profile_name,
        &request.channel,
        request.id,
        &request.xml_sha256,
    )
    .await?;
    if review.review_status == next
        && review.decided_by == Some(actor)
        && review.rejection_reason == reason
    {
        return commit(tx, &channel, request.id).await;
    }
    if review.review_status != State::Pending || review.invoice.is_none() {
        return Err(Status::failed_precondition(
            "Only a pending, readable invoice can be decided.",
        ));
    }
    sqlx::query(
        "UPDATE e_inbox SET review_status = $4, decided_by = $5, decided_at = CURRENT_TIMESTAMP,
                            rejection_reason = $6
         WHERE schema_id = $1 AND channel_id = $2 AND id = $3",
    )
    .bind(schema_id)
    .bind(channel.id)
    .bind(request.id)
    .bind(next)
    .bind(actor)
    .bind(reason)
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
            ..Default::default()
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

pub(super) async fn create_journal(
    db: &DatabaseContext,
    indexer: &mpsc::Sender<IndexCommand>,
    actor: Uuid,
    request: &api::CreateReceivedJournalRequest,
) -> Result<api::ReceivedDocument, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let (schema_id, channel, review) = lock_review(
        &mut tx,
        &request.profile_name,
        &request.channel,
        request.id,
        &request.xml_sha256,
    )
    .await?;
    let relations =
        relations::resolve_accounting_relations_in_transaction(&mut tx, &request.profile_name)
            .await?;
    if relations.schema_id() != schema_id {
        return Err(crate::error::internal("Inconsistent accounting profile"));
    }
    let digest = sha256_hex(&request.encode_to_vec());
    if review.review_status == State::Journaled
        && review.journal_request_sha256.as_ref() == Some(&digest)
    {
        return commit(tx, &channel, request.id).await;
    }
    if review.review_status != State::Approved {
        return Err(Status::failed_precondition(
            "Only an approved invoice without a journal can be posted.",
        ));
    }
    let invoice = review
        .invoice
        .ok_or_else(|| crate::error::data_loss("Missing approved invoice"))?;
    let post = journal(&invoice.0, request)?;
    let id = posting::post_journal_in_transaction(&mut tx, post, Some(actor)).await?;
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
        return Err(Status::failed_precondition(
            "The converted allocations do not balance in the accounting currency.",
        ));
    }
    sqlx::query(
        "UPDATE e_inbox SET review_status = $4, journal_id = $5, journaled_by = $6,
                            journaled_at = CURRENT_TIMESTAMP, journal_request_sha256 = $7
         WHERE schema_id = $1 AND channel_id = $2 AND id = $3",
    )
    .bind(schema_id)
    .bind(channel.id)
    .bind(request.id)
    .bind(State::Journaled)
    .bind(id)
    .bind(actor)
    .bind(digest)
    .execute(&mut *tx)
    .await
    .map_err(crate::error::database)?;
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
        let mut invoice = project(&receipt).unwrap();
        let key = identity(&invoice).unwrap();
        let hash = projection_digest(&receipt.xml_sha256, Some(&key), &invoice).unwrap();
        let matches = |value: &api::ReceivedInvoice| {
            projection_matches(&receipt.xml_sha256, Some(&key), Some(value), Some(&hash)).unwrap()
        };
        assert!(matches(&invoice));
        invoice.gross = amount("1.00");
        assert!(!matches(&invoice));
        assert_eq!(identity(&invoice).unwrap(), key);
        invoice.kind = api::ReceivedKind::CreditNote.into();
        assert_ne!(identity(&invoice).unwrap(), key);
        for field in ["senderParticipantId", "receiverParticipantId"] {
            receipt.metadata = serde_json::json!({ (field): "0245:1111111111" });
            assert!(project(&receipt).is_err());
        }
        assert!(verify_xml("<corrupted/>", &receipt.xml_sha256).is_err());
    }
}
