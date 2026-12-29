//! Complete the original, its rows and archive before acknowledging
//! a transient listing or checkpointing a provider's durable feed.

use super::super::storage::{self, Channel, NewReceived, Progress};
use super::super::{archive, provider_failed, provider_status, received, received_list, service};
use super::{changed, problem::Problem, routing};
use crate::db::DatabaseContext;
use crate::modules::{legal_archive, xml};
use crate::search::IndexCommand;
use crate::tables_data::write_transaction;
use common::proto::kompress::einvoicing as api;
use digital_postman::{Approval, Direction, Failure, FailureKind, InboxItem, Kind, Page, Provider};
use jiff_sqlx::ToSqlx;
use sqlx::{Postgres, Transaction};
use tokio::sync::mpsc;
use tonic::Status;

fn approval(value: Option<Approval>) -> api::ProviderApproval {
    match value {
        Some(Approval::Approved) => api::ProviderApproval::Approved,
        Some(Approval::Pending) => api::ProviderApproval::Pending,
        Some(Approval::Rejected) => api::ProviderApproval::Rejected,
        None => api::ProviderApproval::Unspecified,
    }
}

// iPoštár can omit the environment from a specifically identified inbound
// transfer. Its network source has no bearing on the verified account mode.
fn matches_inbox_evidence(metadata: &serde_json::Value, id: &str, sandbox: Option<bool>) -> bool {
    let Some(sandbox) = sandbox else { return false };
    let Some(evidence) = metadata.get("evidence").and_then(serde_json::Value::as_object) else {
        return false;
    };
    let direction = match evidence.get("direction").map(serde_json::Value::as_str) {
        Some(Some("inbound")) => Some(Direction::Incoming),
        Some(Some("outbound")) => Some(Direction::Outgoing),
        Some(_) => return false,
        None => None,
    };
    let document = match evidence.get("id").map(serde_json::Value::as_u64) {
        Some(Some(number)) if number != 0 && number.to_string() == id => Some(number),
        Some(_) => return false,
        None => None,
    };
    if direction == Some(Direction::Outgoing) {
        return false;
    }
    match evidence.get("simulated") {
        Some(value) => value.as_bool() == Some(sandbox),
        None => document.is_some() && direction == Some(Direction::Incoming),
    }
}

#[test]
fn omitted_inbox_environment_requires_a_pinned_account_and_matching_inbound_id() {
    use serde_json::json;
    let metadata = json!({"evidence":{"id":73,"direction":"inbound","source":"PEPPOL","receipt":{"sent":true}}});
    assert!(matches_inbox_evidence(&metadata, "73", Some(true)));
    assert!(matches_inbox_evidence(&metadata, "73", Some(false)));
    assert!(!matches_inbox_evidence(&metadata, "73", None));
    assert!(!matches_inbox_evidence(&metadata, "74", Some(true)));
    for bad in [
        json!({}), json!({"evidence":null}), json!({"evidence":{"id":73}}),
        json!({"evidence":{"direction":"inbound"}}),
        json!({"evidence":{"id":"73","direction":"inbound"}}),
        json!({"evidence":{"id":73,"direction":"outbound"}}),
    ] {
        assert!(!matches_inbox_evidence(&bad, "73", Some(false)));
    }
}

#[test]
fn explicit_inbox_environment_must_be_boolean_and_match_the_pin() {
    use serde_json::json;
    let mut metadata = json!({"evidence":{"id":73,"direction":"inbound","simulated":true}});
    assert!(matches_inbox_evidence(&metadata, "73", Some(true)));
    assert!(!matches_inbox_evidence(&metadata, "73", Some(false)));
    for bad in [json!(false), json!(null), json!("true"), json!(1)] {
        metadata["evidence"]["simulated"] = bad;
        assert!(!matches_inbox_evidence(&metadata, "73", Some(true)));
    }
}

fn next_cursor<'a>(
    page: &'a Page<InboxItem>,
    current: Option<&str>,
) -> Result<Option<&'a str>, Status> {
    let next = page
        .next_cursor
        .as_deref()
        .filter(|value| !value.is_empty());
    if (page.has_more || !page.items.is_empty()) && (next.is_none() || next == current) {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-postman-cursor",
        ));
    }
    Ok(next)
}

#[test]
fn even_the_last_nonempty_page_requires_a_new_checkpoint() {
    let mut page = Page {
        items: vec![InboxItem {
            download_state: Default::default(),
            warnings: None,
            id: "4".into(),
            approval: Some(Some(Approval::Pending)),
            approval_at: None,
            received_at: None,
            updated_at: Some(jiff::Timestamp::UNIX_EPOCH),
        }],
        has_more: false,
        next_cursor: None,
    };
    assert!(next_cursor(&page, None).is_err());
    page.next_cursor = Some("next".into());
    assert!(next_cursor(&page, Some("next")).is_err());
    assert_eq!(next_cursor(&page, Some("prior")).unwrap(), Some("next"));
    page.items.clear();
    assert_eq!(next_cursor(&page, Some("next")).unwrap(), Some("next"));
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::modules::einvoicing) enum Fetch {
    Everything,
    /// Also proves that nothing is left behind.
    BeforeSwitch,
}

/// The first of a long catch-up are enough to show. The list pages the rest.
const SHOWN: usize = 100;

fn add(total: &mut api::ReceiveDocumentsResponse, page: api::ReceiveDocumentsResponse) {
    total.received_count += page.documents.iter().filter(|document| !document.not_fetched).count() as u32;
    let room = SHOWN.saturating_sub(total.documents.len());
    total.documents.extend(page.documents.into_iter().take(room));
    total.failures = page.failures;
    total.has_more = page.has_more;
    total.problem = page.problem;
    if !page.warning_notice.is_empty() {
        total.warning_notice = page.warning_notice;
    }
}

#[test]
fn a_long_catch_up_counts_everything_and_shows_the_first_hundred() {
    let page = |more| api::ReceiveDocumentsResponse {
        documents: vec![api::ReceivedDocument::default(); 70], has_more: more, ..Default::default()
    };
    let mut total = api::ReceiveDocumentsResponse::default();
    add(&mut total, api::ReceiveDocumentsResponse { warning_notice: "Later".into(), ..page(true) });
    assert!(total.has_more);
    add(&mut total, page(false));
    assert_eq!((total.received_count, total.documents.len(), total.has_more), (140, 100, false));
    assert_eq!(total.warning_notice, "Later");
}

/// Takes every page. A page's cursor is saved only after the page is done.
pub(in crate::modules::einvoicing) async fn receive(
    db: &DatabaseContext,
    indexer: &mpsc::Sender<IndexCommand>,
    writer: &xml::Writer,
    profile: &str,
    schema_id: i64,
    channel: &Channel,
    fetch: Fetch,
) -> Result<api::ReceiveDocumentsResponse, Status> {
    let (provider, sandbox) = super::connect(db, profile, schema_id, channel).await?;
    let inbox = Inbox {
        db,
        indexer,
        writer,
        profile,
        schema_id,
        channel,
        provider,
        sandbox,
        fetch,
    };
    let mut seen = std::collections::BTreeSet::new();
    let mut total = api::ReceiveDocumentsResponse::default();
    loop {
        inbox.current().await?;
        let mut response = api::ReceiveDocumentsResponse::default();
        if provider.capabilities().durable_cursor {
            let step = db.setup_pause.step().await;
            let cursor = sqlx::query_scalar::<_, Option<String>>(
                "SELECT inbox_cursor FROM einvoicing_channels WHERE schema_id = $1 AND id = $2 AND NOT disabled",
            )
            .bind(schema_id).bind(channel.id)
            .fetch_optional(db.pool()).await.map_err(crate::error::internal)?.ok_or_else(changed)?;
            drop(step);
            if !seen.insert(cursor.clone()) {
                total.has_more = true;
                return Ok(total);
            }
            let mut page = match provider.inbox(&channel.participant_id, cursor.as_deref()).await {
                Ok(page) => page,
                Err(failure) => {
                    // The finished pages stay finished. The next look goes on from here.
                    let problem = Problem::of(&failure).ok_or_else(|| provider_failed(failure))?;
                    total.problem = Some(problem.to_proto());
                    total.has_more = true;
                    return Ok(total);
                }
            };
            // Receive the whole page before an optional detail can use up the request budget.
            for item in &page.items {
                inbox.process(&item.id, Some(item), &mut response).await;
                if response.problem.is_some() {
                    break;
                }
            }
            if provider.capabilities().invoice_warnings && response.problem.is_none() {
                for item in page.items.iter_mut().filter(|item| item.warnings.is_none()) {
                    if response.failures.iter().any(|failure| failure.provider_document_id == item.id)
                        || response.documents.iter().any(|document| document.not_fetched && document.provider_document_id == item.id)
                    {
                        continue;
                    }
                    inbox.current().await?;
                    match provider.invoice_warnings(&item.id).await {
                        Ok(warnings) => item.warnings = warnings,
                        Err(error) => {
                            let stop = matches!(error.http_status, 401 | 403 | 429) || error.retryable;
                            if stop || response.warning_notice.is_empty() {
                                response.warning_notice = crate::i18n::text_args("server-postman-warnings",
                                    &[("detail", provider_failed(error).message().into())]);
                            }
                            if stop {
                                break;
                            }
                        }
                    }
                }
            }
            match checkpoint(db, schema_id, channel, cursor.as_deref(), &page, writer.user(), &mut response).await {
                // Another receive finished this page first. Go on from its cursor.
                Err(error) if error.code() == tonic::Code::Aborted => {
                    add(&mut total, response);
                    continue;
                }
                saved => saved?,
            }
        } else {
            // Acknowledgements change the listing. Restart from its head for the
            // next batch and stop if the provider makes no progress.
            let waiting = provider.waiting(&channel.participant_id).await.map_err(provider_status)?;
            response.has_more = waiting.has_more;
            match waiting.items.first() {
                Some(id) if seen.insert(Some(id.clone())) => response.has_more |= fetch == Fetch::BeforeSwitch,
                None if !waiting.has_more => {}
                _ => {
                    total.has_more = true;
                    return Ok(total);
                }
            }
            for id in waiting.items {
                inbox.process(&id, None, &mut response).await;
            }
        }
        if !response.failures.is_empty() || response.problem.is_some() {
            // Individual failures are text in the response. A concurrent switch
            // is a stale request, even if it happened while processing one item.
            inbox.current().await?;
            response.has_more = true;
            add(&mut total, response);
            return Ok(total);
        }
        add(&mut total, response);
        if !total.has_more {
            return Ok(total);
        }
    }
}

/// Keep provider state separate from import and archive references.
/// Serialize the checkpoint against other receives and channel changes. Even
/// settled rows can recur in a later page with a changed provider decision.
pub(in crate::modules::einvoicing) async fn checkpoint(
    db: &DatabaseContext,
    schema: i64,
    channel: &Channel,
    current: Option<&str>,
    page: &Page<InboxItem>,
    actor: Option<uuid::Uuid>,
    response: &mut api::ReceiveDocumentsResponse,
) -> Result<(), Status> {
    let next = next_cursor(page, current)?;
    let finished = response.failures.is_empty() && response.problem.is_none();
    let (complete, decisions) = write_transaction::retry(|| {
        checkpoint_attempt(db, schema, channel, current, next, &page.items, finished, actor)
    })
    .await?;
    for (id, approval, updated, warnings) in decisions {
        if let Some(document) = response
            .documents
            .iter_mut()
            .find(|row| row.provider_document_id == id)
        {
            document.provider_approval = approval.unwrap_or(api::ProviderApproval::Unspecified as i32);
            document.provider_updated_at = updated.to_string();
            document.warnings = received::provider_warnings(&warnings);
        }
    }
    response.has_more = !complete || page.has_more;
    Ok(())
}

/// The provider's latest decision on a settled document.
type Decision<'a> = (&'a str, Option<i32>, jiff::Timestamp, serde_json::Value);

/// Whether the whole page is settled, and what the provider decided on it.
async fn checkpoint_attempt<'a>(
    db: &DatabaseContext,
    schema: i64,
    channel: &Channel,
    current: Option<&str>,
    next: Option<&str>,
    items: &'a [InboxItem],
    finished: bool,
    actor: Option<uuid::Uuid>,
) -> Result<(bool, Vec<Decision<'a>>), Status> {
    let _step = db.setup_pause.step().await;
    let mut tx = write_transaction::begin(db).await?;
    sqlx::query(
        "SELECT id FROM einvoicing_channels
         WHERE schema_id = $1 AND id = $2 AND inbox_cursor IS NOT DISTINCT FROM $3 AND NOT disabled
         FOR UPDATE",
    )
    .bind(schema)
    .bind(channel.id)
    .bind(current)
    .fetch_optional(&mut *tx)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(changed)?;
    storage::lock_receiver(&mut tx, schema, channel).await?;
    let mut complete = finished;
    let mut decisions = Vec::new();
    for item in items {
        let at = item.updated_at.ok_or_else(changed)?;
        let mut extra = serde_json::json!({});
        if let Some(at) = item.received_at {
            extra["receivedAt"] = serde_json::json!(at);
        }
        if let Some(warnings) = &item.warnings {
            storage::add_warnings(&mut tx, channel.id, &item.id, warnings).await?;
        }
        if item.download_state.read.is_some() || item.download_state.downloaded.is_some() {
            extra["downloadState"] = serde_json::json!(item.download_state);
        }
        let state = sqlx::query_as::<_, (i64, Option<i32>, jiff_sqlx::Timestamp, serde_json::Value)>(
            // Beside a decision of ours only a newer one counts and never that the document waits there, by the
            // same rule as in `Journal::tell`.
            "UPDATE e_inbox
             SET provider_approval = CASE WHEN provider_updated_at > $5 OR EXISTS (
                     SELECT 1 FROM einvoicing_invoice_answers answers
                     WHERE answers.inbox_id = e_inbox.id AND (answers.journal ? 'kept' AND ($7::BOOLEAN
                         OR ($8::TIMESTAMPTZ > (answers.journal #>> '{decision,approvalAt}')::TIMESTAMPTZ) IS NOT TRUE)
                       OR COALESCE($4, 0) NOT IN (2, 3) AND answers.journal #>> '{decision,approvalBy}' IS NOT NULL
                         AND jsonb_path_exists(answers.journal, '$.entries[*] ? (@.decision_only == true)')))
                     THEN provider_approval ELSE COALESCE($4, provider_approval) END,
                 provider_updated_at = GREATEST(provider_updated_at, $5),
                 metadata = CASE WHEN provider_updated_at > $5 THEN metadata ELSE metadata || $6::jsonb END
             WHERE schema_id = $1 AND channel_id = $2 AND provider_document_id = $3 AND settled_at IS NOT NULL
             RETURNING id, provider_approval, provider_updated_at, metadata",
        )
        .bind(schema).bind(channel.id).bind(&item.id)
        .bind(item.approval.map(|told| approval(told) as i32)).bind(at.to_sqlx())
        .bind(extra)
        .bind(item.approval == Some(Some(Approval::Pending))).bind(item.approval_at.map(|at| at.to_sqlx()))
        .fetch_optional(&mut *tx).await.map_err(crate::error::internal)?;
        let Some((id, approval, updated, metadata)) = state else {
            complete = false;
            continue;
        };
        if let Some(at) = received::receipt_time(&metadata) {
            received_list::details::note_receipt(&mut tx, id, at).await?;
        }
        decisions.push((item.id.as_str(), approval, updated.to_jiff(), metadata));
    }
    if complete
        && let Some(next) = next
        && Some(next) != current
    {
        sqlx::query(
            "UPDATE einvoicing_channels SET inbox_cursor = $3 WHERE schema_id = $1 AND id = $2",
        )
        .bind(schema)
        .bind(channel.id)
        .bind(next)
        .execute(&mut *tx)
        .await
        .map_err(crate::error::internal)?;
    }
    write_transaction::commit(tx, actor).await?;
    Ok((complete, decisions))
}

/// What a receive did with one listed document.
enum Taken {
    /// Finished now.
    Finished(api::ReceivedDocument),
    /// Finished before; only the acknowledgement may be missing.
    Settled,
    /// Another receive is finishing it.
    Busy,
}

/// Why a listed document is still to be taken up.
enum Refused {
    /// The account or the connection. The rest of the page waits with it.
    Stop(Problem),
    /// Only this document, for now.
    Document(String),
}

impl From<Status> for Refused {
    fn from(status: Status) -> Self {
        Self::Document(status.message().into())
    }
}

/// What the listing itself says about a document. Later pages keep it current.
fn listed(mut metadata: serde_json::Value, item: Option<&InboxItem>) -> serde_json::Value {
    if let Some(at) = item.and_then(|item| item.received_at) {
        metadata["receivedAt"] = serde_json::json!(at);
    }
    // An empty list says nothing yet, so it takes nothing back.
    if let Some(warnings) = item.and_then(|item| item.warnings.as_deref()).filter(|warnings| !warnings.is_empty()) {
        metadata["invoiceWarnings"] = serde_json::json!(warnings);
    } else if let Some(fields) = metadata.as_object_mut() {
        fields.remove("invoiceWarnings");
    }
    metadata
}

/// One receive on a channel.
struct Inbox<'a> {
    db: &'a DatabaseContext,
    indexer: &'a mpsc::Sender<IndexCommand>,
    writer: &'a xml::Writer,
    profile: &'a str,
    schema_id: i64,
    channel: &'a Channel,
    provider: Provider<'a>,
    sandbox: Option<bool>,
    fetch: Fetch,
}

impl Inbox<'_> {
    async fn current(&self) -> Result<(), Status> {
        let _step = self.db.setup_pause.step().await;
        let mut tx = self.db.begin().await.map_err(crate::error::internal)?;
        if service::require_enabled(&mut tx, self.profile).await? != self.schema_id {
            return Err(changed());
        }
        storage::lock_receiver(&mut tx, self.schema_id, self.channel).await?;
        tx.rollback().await.map_err(crate::error::internal)
    }

    async fn process(&self, id: &str, item: Option<&InboxItem>, response: &mut api::ReceiveDocumentsResponse) {
        let failed = |error| api::ReceiveFailure {
            provider_document_id: id.into(),
            error,
        };
        match self.take_up(id, item).await {
            Ok(Taken::Finished(document)) => response.documents.push(document),
            Ok(Taken::Settled) => {}
            Ok(Taken::Busy) => {
                // A normal receive can leave this to the other worker. A switch
                // must not assume that worker will finish before disconnection.
                if self.fetch == Fetch::BeforeSwitch {
                    response.failures.push(failed(crate::i18n::text("server-postman-waiting")));
                }
                return;
            }
            Err(Refused::Document(error)) => {
                response.failures.push(failed(error));
                return;
            }
            Err(Refused::Stop(problem)) => {
                response.problem = Some(problem.to_proto());
                return;
            }
        }
        if self.provider.capabilities().acknowledgement {
            if let Err(status) = self.current().await {
                response.failures.push(failed(status.message().into()));
                return;
            }
            if let Err(failure) = self
                .provider
                .acknowledge(&self.channel.participant_id, id)
                .await
            {
                response.failures.push(failed(failure.message));
            }
        }
    }

    async fn progress(&self, id: &str) -> Result<Progress, Status> {
        let _step = self.db.setup_pause.step().await;
        let mut connection = self.db.acquire().await.map_err(crate::error::internal)?;
        storage::received_progress(&mut connection, self.channel.id, id).await
    }

    /// Keeps a document unless it is kept, then finishes it unless it is
    /// finished.
    async fn take_up(&self, id: &str, item: Option<&InboxItem>) -> Result<Taken, Refused> {
        let kept = match self.progress(id).await? {
            Progress::Settled => return Ok(Taken::Settled),
            Progress::Kept(kept) => kept,
            Progress::New => {
                self.current().await?;
                let (metadata, xml) = match self.provider.fetch(&self.channel.participant_id, id).await {
                    Ok((metadata, xml)) => (listed(metadata, item), xml),
                    // Without a durable cursor the document keeps waiting at the postman.
                    Err(failure) if !self.provider.capabilities().durable_cursor => {
                        return Err(Refused::Document(routing::receive_error(self.provider.kind(), failure)));
                    }
                    Err(failure) => return self.without_original(id, item, failure).await,
                };
                if self.provider.kind() == Kind::Ipostar && !matches_inbox_evidence(&metadata, id, self.sandbox) {
                    let sandbox = metadata.pointer("/evidence/simulated").and_then(serde_json::Value::as_bool);
                    let reason = crate::i18n::text(if (sandbox, self.sandbox) == (Some(true), Some(false)) {
                        "server-receipt-sandbox"
                    } else {
                        "server-receipt-evidence"
                    });
                    return self.keep_unfetched(id, &metadata, &reason).await;
                }
                write_transaction::retry(|| self.keep_attempt(id, &metadata, &xml)).await?;
                // A receive running at the same time may have kept it first.
                match self.progress(id).await? {
                    Progress::Kept(kept) => kept,
                    Progress::Settled => return Ok(Taken::Settled),
                    Progress::New => return Err(Refused::Document(crate::i18n::text("server-postman-not-kept"))),
                }
            }
        };
        let settlement = Settlement {
            db: self.db, indexer: self.indexer, writer: self.writer, profile: self.profile,
            schema_id: self.schema_id, channel: self.channel,
        };
        match settlement.finish(kept).await? {
            Some(document) => Ok(Taken::Finished(document)),
            None => match self.progress(id).await? {
                Progress::Settled => Ok(Taken::Settled),
                _ => Ok(Taken::Busy),
            },
        }
    }

    /// A passing failure leaves the document for the next look. A lasting one
    /// belongs to this document alone, so it gets its line in the list and the
    /// documents behind it can follow.
    async fn without_original(&self, id: &str, item: Option<&InboxItem>, failure: Failure) -> Result<Taken, Refused> {
        let passing = |failure: &Failure| Problem::of(failure).map(|problem| match failure.kind {
            // The postman works, only not for this document right now.
            FailureKind::Http if failure.http_status >= 500 => Refused::Document(problem.message()),
            _ => Refused::Stop(problem),
        });
        if let Some(refused) = passing(&failure) {
            return Err(refused);
        }
        let mut metadata = serde_json::json!({ "documentId": id });
        let evidence = match self.provider.evidence(Direction::Incoming, id).await {
            Ok(evidence) => Some(evidence),
            Err(failure) => match passing(&failure) {
                Some(refused) => return Err(refused),
                None => None,
            },
        };
        if let Some(evidence) = &evidence {
            metadata["senderParticipantId"] = serde_json::json!(evidence.sender_id);
            metadata["receiverParticipantId"] = serde_json::json!(evidence.receiver_id);
            metadata["evidence"] = serde_json::from_str(&evidence.raw).unwrap_or_default();
        }
        let reason = match (failure.kind, &evidence) {
            (FailureKind::TooLarge, _) => crate::i18n::text("server-receipt-size"),
            (FailureKind::Http, _) if matches!(failure.http_status, 404 | 410) => crate::i18n::text("server-receipt-gone"),
            (FailureKind::Http, _) => crate::i18n::text_args("server-receipt-refused", &[("detail", failure.message)]),
            (FailureKind::AccountMismatch, Some(evidence)) => crate::i18n::text_args("server-postman-route-recipient", &[
                ("recipient", evidence.receiver_id.clone()), ("account", self.channel.participant_id.clone()),
            ]),
            (_, None) => crate::i18n::text("server-receipt-evidence"),
            (_, Some(_)) => crate::i18n::text("server-receipt-not-xml"),
        };
        self.keep_unfetched(id, &listed(metadata, item), &reason).await
    }

    async fn keep_unfetched(&self, id: &str, metadata: &serde_json::Value, reason: &str) -> Result<Taken, Refused> {
        let kept = write_transaction::retry(|| async {
            let _step = self.db.setup_pause.step().await;
            let mut tx = write_transaction::begin(self.db).await?;
            storage::lock_receiver(&mut tx, self.schema_id, self.channel).await?;
            let Some(kept) = storage::keep_unfetched(&mut tx, self.document(id, metadata, ""), reason).await? else {
                return Ok(None);
            };
            let document = storage::received_summary(&mut tx, self.channel, kept).await?;
            write_transaction::commit(tx, self.writer.user()).await?;
            Ok(Some(document))
        }).await?;
        Ok(kept.map_or(Taken::Settled, Taken::Finished))
    }

    fn document<'d>(&'d self, id: &'d str, metadata: &'d serde_json::Value, xml: &'d str) -> NewReceived<'d> {
        NewReceived {
            schema_id: self.schema_id,
            channel_id: self.channel.id,
            actor: self.writer.actor,
            receiver: &self.channel.participant_id,
            provider_document_id: id,
            metadata,
            xml,
        }
    }

    /// Stores a fetched document as it came.
    async fn keep_attempt(
        &self,
        id: &str,
        metadata: &serde_json::Value,
        xml: &str,
    ) -> Result<(), Status> {
        let _step = self.db.setup_pause.step().await;
        let mut tx = write_transaction::begin(self.db).await?;
        storage::lock_receiver(&mut tx, self.schema_id, self.channel).await?;
        if self.provider.kind() == Kind::Ipostar {
            let pinned = sqlx::query_scalar::<_, Option<bool>>(
                "SELECT sandbox FROM einvoicing_channels WHERE schema_id = $1 AND id = $2",
            )
            .bind(self.schema_id).bind(self.channel.id)
            .fetch_one(&mut *tx).await.map_err(crate::error::internal)?;
            if pinned != self.sandbox {
                return Err(super::wrong_account());
            }
        }
        storage::keep_received(&mut tx, self.document(id, metadata, xml)).await?;
        write_transaction::commit(tx, self.writer.user()).await
    }
}

// Completing an already kept document needs no new provider access.
struct Settlement<'a> {
    db: &'a DatabaseContext,
    indexer: &'a mpsc::Sender<IndexCommand>,
    writer: &'a xml::Writer,
    profile: &'a str,
    schema_id: i64,
    channel: &'a Channel,
}

impl Settlement<'_> {
    // Keep the XML row insertion future out of the switch, receive and retry futures.
    fn import<'a>(
        &'a self,
        tx: &'a mut Transaction<'static, Postgres>,
        claimed: &'a storage::Claimed,
    ) -> futures::future::BoxFuture<'a, Result<xml::service::KeptImport, Status>> {
        Box::pin(import(self.db, tx, self.indexer, self.writer, self.profile, self.schema_id, claimed))
    }

    // Keep an observed difference separately. A later provider page may omit
    // warnings or replace its own list entirely. Never rewrite the evidence.
    async fn route(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        id: i64,
        claimed: &storage::Claimed,
    ) -> Result<Result<(), String>, Status> {
        match belongs(claimed, self.channel.protocol.postman()) {
            Ok(Sender::Matches) => Ok(Ok(())),
            Ok(Sender::Different) => {
                sqlx::query("UPDATE e_inbox SET metadata = metadata || jsonb_build_object('senderMismatch', TRUE)
                             WHERE schema_id = $1 AND channel_id = $2 AND id = $3")
                    .bind(self.schema_id).bind(self.channel.id).bind(id)
                    .execute(&mut **tx).await.map_err(crate::error::database)?;
                Ok(Ok(()))
            }
            Err(error) => Ok(Err(error)),
        }
    }

    /// Claim one receipt until its rows and archive entry commit.
    async fn finish(&self, id: i64) -> Result<Option<api::ReceivedDocument>, Status> {
        let Some((document, pending)) = write_transaction::retry(|| self.finish_attempt(id)).await? else {
            return Ok(None);
        };
        if let Some(pending) = pending {
            pending.notify(self.indexer, self.profile);
        }
        Ok(Some(document))
    }

    async fn finish_attempt(
        &self,
        id: i64,
    ) -> Result<Option<(api::ReceivedDocument, Option<xml::service::PendingImport>)>, Status> {
        let channel = self.channel;
        let _step = self.db.setup_pause.step().await;
        let mut tx = write_transaction::begin(self.db).await?;
        let schema_id = legal_archive::service::require_enabled(&mut tx, self.profile).await
            .inspect_err(|error| tracing::warn!(id, code = ?error.code(), "Receipt archive unavailable"))?;
        if schema_id != self.schema_id {
            return Err(changed());
        }
        storage::lock_receiver(&mut tx, self.schema_id, channel).await?;
        let Some(claimed) =
            storage::claim_received(&mut tx, self.schema_id, channel.id, id).await?
        else {
            tx.rollback().await.map_err(crate::error::internal)?;
            return Ok(None);
        };
        storage::verify_xml(&claimed.xml, &claimed.xml_sha256)?;
        let (import_id, import_error, pending) = match self.route(&mut tx, id, &claimed).await? {
            Ok(()) => {
                let imported = self.import(&mut tx, &claimed).await?;
                (Some(imported.import_id), imported.error, imported.pending)
            }
            Err(error) => (None, error, None),
        };
        let archive_id = archive::store_received(
            &mut tx, self.schema_id, channel, id, &claimed, self.writer.user(),
        ).await.inspect_err(|error| {
            tracing::warn!(id, code = ?error.code(), "Received invoice awaits archival");
        })?;
        storage::settle_received(
            &mut tx,
            storage::Settled {
                schema_id: self.schema_id,
                channel_id: channel.id,
                id,
                import_id,
                import_error: &import_error,
                archive_id,
            },
        )
        .await?;
        warnings::expect_more(&mut tx, channel, id, &claimed.metadata).await?;
        let document = storage::received_summary(&mut tx, channel, id).await?;
        write_transaction::commit(tx, self.writer.user()).await?;
        Ok(Some((document, pending)))
    }
}

async fn import(
    db: &DatabaseContext,
    tx: &mut Transaction<'static, Postgres>,
    indexer: &mpsc::Sender<IndexCommand>,
    writer: &xml::Writer,
    profile: &str,
    schema: i64,
    claimed: &storage::Claimed,
) -> Result<xml::service::KeptImport, Status> {
    let template = xml::service::template_for(&mut *tx, schema, received::INVOICE_MAPPING, &claimed.xml).await?;
    xml::service::import_kept_on(db, tx, indexer, writer, profile, &template, &claimed.xml).await
}

pub(in crate::modules::einvoicing) async fn import_again(
    db: &DatabaseContext,
    indexer: &mpsc::Sender<IndexCommand>,
    writer: &xml::Writer,
    request: &api::GetReceivedDocumentRequest,
) -> Result<api::ReceivedDocument, Status> {
    let profile = &request.profile_name;
    let (schema, channel) = service::load_channel(db, profile, &request.channel).await?;
    let unfetched = {
        let mut connection = db.acquire().await.map_err(crate::error::internal)?;
        storage::unfetched(&mut connection, channel.id, request.id).await?
    };
    if let Some(remote) = unfetched {
        let (provider, sandbox) = super::authenticate(db, profile, schema, &channel).await?;
        let inbox = Inbox {
            db, indexer, writer, profile, schema_id: schema, channel: &channel, provider, sandbox, fetch: Fetch::Everything,
        };
        return match inbox.take_up(&remote, None).await {
            Ok(Taken::Finished(document)) => Ok(document),
            Ok(Taken::Settled | Taken::Busy) => {
                let mut connection = db.acquire().await.map_err(crate::error::internal)?;
                storage::received_summary(&mut connection, &channel, request.id).await
            }
            Err(Refused::Stop(problem)) => Err(problem.into()),
            Err(Refused::Document(message)) => Err(Status::failed_precondition(message)),
        };
    }
    let settlement = Settlement { db, indexer, writer, profile, schema_id: schema, channel: &channel };
    if let Some(document) = settlement.finish(request.id).await? {
        return Ok(document);
    }
    let (document, pending) = write_transaction::retry(|| async {
        let mut tx = write_transaction::begin(db).await?;
        storage::lock_receiver(&mut tx, schema, &channel).await?;
        let claimed = storage::claim_again(&mut tx, schema, &channel, request.id).await?;
        storage::verify_xml(&claimed.xml, &claimed.xml_sha256)?;
        if !claimed.receiver.eq_ignore_ascii_case(&channel.participant_id) {
            return Err(changed());
        }
        settlement.route(&mut tx, request.id, &claimed).await?.map_err(Status::failed_precondition)?;
        let imported = settlement.import(&mut tx, &claimed).await?;
        storage::replace_import(&mut tx, request.id, imported.import_id, &imported.error).await?;
        let document = storage::received_summary(&mut tx, &channel, request.id).await?;
        write_transaction::commit(tx, Some(writer.actor)).await?;
        Ok((document, imported.pending))
    }).await?;
    if let Some(pending) = pending {
        pending.notify(indexer, profile);
    }
    Ok(document)
}

#[derive(Debug, PartialEq, Eq)]
enum Sender {
    Matches,
    Different,
}

fn belongs(claimed: &storage::Claimed, provider: Kind) -> Result<Sender, String> {
    let Ok(doc) = xml::parse(&claimed.xml) else {
        // Let the XML import record the parse error.
        return Ok(Sender::Matches);
    };
    let (sender, recipient) = routing::participants(&doc)?;
    let receiver = &claimed.receiver;
    if !recipient.eq_ignore_ascii_case(receiver) {
        return Err(crate::i18n::text_args("server-postman-route-recipient", &[
            ("recipient", recipient), ("account", receiver.to_string()),
        ]));
    }
    if let Some(value) = claimed.metadata.get("receiverParticipantId")
        && !value.as_str().is_some_and(|id| id.eq_ignore_ascii_case(&recipient))
    {
        return Err(crate::i18n::text("server-postman-route-to"));
    }
    if let Some(value) = claimed.metadata.get("senderParticipantId")
        && !value.as_str().is_some_and(|id| id.eq_ignore_ascii_case(&sender))
    {
        if provider == Kind::Ipostar && value.as_str().is_some_and(|id| !id.is_empty()) {
            return Ok(Sender::Different);
        }
        return Err(crate::i18n::text("server-postman-route-from"));
    }
    Ok(Sender::Matches)
}

#[cfg(test)]
mod self_billing;
pub(in crate::modules::einvoicing) mod background;
pub(in crate::modules::einvoicing) mod warnings;
