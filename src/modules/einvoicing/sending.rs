//! Where an issued invoice stands with its sending. One query decides both
//! what is shown and whether a send may go out.

use common::proto::kompress::document_data::DocumentRevisionRequest;
use common::proto::kompress::einvoicing::{self as api, InvoiceSendingState as State};
use sqlx::PgConnection;
use tonic::Status;

use super::postman::{Progress, Summary};
use super::protocol::Protocol;
use super::storage::{BLOCKING_DELIVERY, CONTRADICTED, DeliveryStatus};

pub(super) mod locks;

#[cfg(test)]
mod tests;

/// The deciding delivery of each edition: one that blocks a new send before
/// one that does not, and the edition's own before another version's.
///
/// A transport failure may have happened after acceptance. Only an identical
/// retry can reuse the original key and creation timestamp.
///
/// An unsent or rejected edition needs a person while it can be sent. Any other
/// outcome does until the invoice is known to be sent or is on its way, also
/// after a later issue without XML.
fn states(editions: &str) -> String {
    format!(
        "WITH edition AS ({editions}),
         state AS (
             SELECT edition.*, sent.*,
                    CASE WHEN sent.delivery_id IS NULL OR sent.status = 'rejected' THEN edition.latest
                         ELSE edition.last_xml AND NOT COALESCE(
                             (sent.status = 'accepted' AND (sent.progress IN ('sent', 'stored')
                                 OR (sent.progress IS NULL AND sent.protocol <> '{ipostar}')))
                             OR (sent.own AND ((sent.status = 'pending' AND NOT sent.overdue)
                                 OR (sent.status = 'accepted' AND sent.progress = 'open' AND NOT sent.overdue))), FALSE)
                    END AS needs_action
             FROM edition
             LEFT JOIN LATERAL (
                 SELECT delivery.id AS delivery_id, effective.status, delivery.progress,
                        delivery.created_at <= CURRENT_TIMESTAMP - CASE WHEN effective.status = 'accepted'
                            THEN INTERVAL '30 days' ELSE INTERVAL '15 minutes' END AS overdue,
                        channel.name AS channel, delivery.route->>'protocol' AS protocol,
                        relation.blocks, relation.own, relation.later
                 FROM einvoicing_deliveries delivery
                 JOIN einvoicing_channels channel ON channel.id = delivery.channel_id
                 CROSS JOIN LATERAL (
                     SELECT CASE WHEN {CONTRADICTED} THEN 'accepted' ELSE delivery.status END AS status
                 ) effective
                 CROSS JOIN LATERAL (
                     SELECT {blocking} AND (delivery.status <> 'failed'
                                OR (delivery.document_run_id, delivery.document_revision) IS DISTINCT FROM (edition.run_id, edition.revision)
                                OR delivery.retry_until IS NULL
                                OR delivery.retry_until <= clock_timestamp() + INTERVAL '10 minutes') AS blocks,
                            (delivery.document_run_id, delivery.document_revision) IS NOT DISTINCT FROM (edition.run_id, edition.revision)
                            OR delivery.document_sha256 = edition.xml_sha256 AS own,
                            COALESCE(delivery.document_run_id = edition.run_id
                                AND delivery.document_revision > edition.revision, FALSE) AS later
                 ) relation
                 WHERE delivery.schema_id = edition.schema_id AND delivery.source_table_id = edition.table_id
                   AND delivery.record_id = edition.record_id AND NOT delivery.retried
                   AND (relation.blocks OR relation.own)
                 ORDER BY relation.blocks DESC, relation.own DESC, delivery.id DESC LIMIT 1
             ) sent ON TRUE
         )
         SELECT run_id, revision, latest, due_date, needs_action,
                EXISTS (SELECT 1 FROM doc_draft_cycles draft
                        WHERE draft.schema_id = state.schema_id AND draft.document_run_id = state.run_id
                          AND draft.last_revision > state.revision
                          AND draft.finalized_at IS NULL AND draft.discarded_at IS NULL) AS newer_draft,
                delivery_id, status, progress, overdue, channel, protocol, blocks, own, later,
                (SELECT summary FROM einvoicing_tracking tracking
                 WHERE tracking.delivery_id = state.delivery_id ORDER BY tracking.id DESC LIMIT 1) AS tracking
         FROM state",
        blocking = *BLOCKING_DELIVERY,
        ipostar = Protocol::Ipostar.as_str(),
    )
}

/// Issued XML whose every source table is among the readable ones in `$2`.
const ISSUED: &str = "SELECT cycle.schema_id, (cycle.issued_sources->0->>'table_def_id')::BIGINT AS table_id,
            (cycle.issued_sources->0->>'record_id')::BIGINT AS record_id,
            cycle.document_run_id AS run_id, cycle.last_revision AS revision,
            cycle.invoice_xml_sha256 AS xml_sha256, cycle.invoice_due_date AS due_date, cycle.finalized_at,
            NOT EXISTS (SELECT 1 FROM doc_draft_cycles newer
                        WHERE newer.schema_id = cycle.schema_id AND newer.document_run_id = cycle.document_run_id
                          AND newer.last_revision > cycle.last_revision
                          AND newer.finalized_at IS NOT NULL AND newer.discarded_at IS NULL) AS latest,
            NOT EXISTS (SELECT 1 FROM doc_draft_cycles newer
                        WHERE newer.schema_id = cycle.schema_id AND newer.document_run_id = cycle.document_run_id
                          AND newer.last_revision > cycle.last_revision AND newer.invoice_xml_sha256 IS NOT NULL
                          AND newer.finalized_at IS NOT NULL AND newer.discarded_at IS NULL) AS last_xml
     FROM doc_draft_cycles cycle
     WHERE cycle.schema_id = $1 AND cycle.invoice_xml_sha256 IS NOT NULL
       AND cycle.finalized_at IS NOT NULL AND cycle.discarded_at IS NULL
       AND jsonb_array_length(cycle.issued_sources) > 0
       AND NOT EXISTS (SELECT 1 FROM jsonb_array_elements(cycle.issued_sources) source
                       WHERE ((source->>'table_def_id')::BIGINT = ANY($2)) IS NOT TRUE)";

#[derive(sqlx::FromRow)]
struct Row {
    run_id: i64,
    revision: i32,
    latest: bool,
    newer_draft: bool,
    due_date: Option<jiff_sqlx::Date>,
    needs_action: bool,
    delivery_id: Option<i64>,
    status: Option<String>,
    progress: Option<Progress>,
    overdue: Option<bool>,
    channel: Option<String>,
    protocol: Option<String>,
    blocks: Option<bool>,
    own: Option<bool>,
    later: Option<bool>,
    tracking: Option<Vec<u8>>,
}

pub(super) struct Delivery {
    pub id: i64,
    channel: String,
    environment: api::ProviderEnvironment,
}

pub(super) struct Sending {
    pub document_id: i64,
    pub revision: i32,
    pub state: State,
    /// A delivery of this source record already went out or may have.
    pub blocked: bool,
    pub newer_draft: bool,
    pub can_send: bool,
    can_credit: bool,
    pub needs_action: bool,
    due_date: Option<jiff::civil::Date>,
    pub delivery: Option<Delivery>,
}

impl Sending {
    fn read(row: Row) -> Result<Self, Status> {
        let blocked = row.blocks.unwrap_or(false);
        let mut state = State::NotSent;
        let mut delivery = None;
        if let (Some(id), Some(status), Some(channel), Some(protocol)) =
            (row.delivery_id, &row.status, &row.channel, &row.protocol)
        {
            let summary = row.tracking.as_deref().map(Summary::read).transpose()?;
            let evidence = Evidence {
                status: DeliveryStatus::parse(status)?,
                // Only iPoštár reports the transfer. Its missing report is unknown.
                progress: row.progress.or((Protocol::parse(protocol)? != Protocol::Ipostar).then_some(Progress::Sent)),
                overdue: row.overdue.unwrap_or(false),
                blocked,
                latest: row.latest,
            };
            let (own, later) = (row.own.unwrap_or(false), row.later.unwrap_or(false));
            if own || !later {
                state = if own { evidence.own_state() } else { evidence.earlier_state() };
                delivery = Some(Delivery {
                    id,
                    channel: channel.clone(),
                    environment: summary.as_ref().map_or(api::ProviderEnvironment::Unspecified, Summary::environment),
                });
            }
        }
        Ok(Self {
            document_id: row.run_id,
            revision: row.revision,
            state,
            blocked,
            newer_draft: row.newer_draft,
            can_credit: false,
            can_send: row.latest && !row.newer_draft && !blocked,
            needs_action: row.needs_action,
            due_date: row.due_date.map(|date| date.to_jiff()),
            delivery,
        })
    }

    /// `delivery_readable` decides whether the delivery behind the state is named.
    pub(super) fn to_proto(&self, profile: &str, delivery_readable: bool) -> api::InvoiceSending {
        let delivery = self.delivery.as_ref().filter(|_| delivery_readable);
        api::InvoiceSending {
            document_revision: Some(DocumentRevisionRequest {
                profile_name: profile.to_string(),
                document_id: self.document_id,
                expected_version_number: self.revision,
            }),
            state: self.state.into(),
            can_send: self.can_send,
            can_credit: self.can_credit,
            due_date: self.due_date.filter(|_| self.needs_action).map(|date| date.to_string()).unwrap_or_default(),
            delivery_id: delivery.map(|delivery| delivery.id),
            delivery_channel: delivery.map(|delivery| delivery.channel.clone()).unwrap_or_default(),
            environment: delivery.map_or(api::ProviderEnvironment::Unspecified, |delivery| delivery.environment).into(),
        }
    }
}

struct Evidence {
    status: DeliveryStatus,
    progress: Option<Progress>,
    /// Longer pending than any send lasts, so its outcome is unknown.
    overdue: bool,
    blocked: bool,
    latest: bool,
}

impl Evidence {
    fn own_state(&self) -> State {
        match (self.status, self.progress) {
            (DeliveryStatus::Pending, _) if self.overdue => State::Unconfirmed,
            (DeliveryStatus::Pending, _) => State::Sending,
            (DeliveryStatus::Unconfirmed, _) => State::Unconfirmed,
            (DeliveryStatus::Rejected, _) => State::Rejected,
            (DeliveryStatus::Failed, _) if self.blocked || !self.latest => State::Unconfirmed,
            (DeliveryStatus::Failed, _) => State::Failed,
            (DeliveryStatus::Accepted, Some(Progress::Open)) if self.overdue => State::Unconfirmed,
            (DeliveryStatus::Accepted, Some(Progress::Open)) => State::Sending,
            (DeliveryStatus::Accepted, Some(Progress::Sent)) => State::Sent,
            (DeliveryStatus::Accepted, Some(Progress::Stored)) => State::IssuedWithoutTransfer,
            (DeliveryStatus::Accepted, Some(Progress::Undelivered)) => State::NotDelivered,
            (DeliveryStatus::Accepted, Some(Progress::Contradictory) | None) => State::Unconfirmed,
        }
    }

    fn earlier_state(&self) -> State {
        match (self.status, self.progress) {
            (DeliveryStatus::Accepted, Some(Progress::Sent | Progress::Stored)) => State::EarlierSent,
            (DeliveryStatus::Accepted, Some(Progress::Undelivered)) => State::NotDelivered,
            _ => State::EarlierUnconfirmed,
        }
    }
}

/// One version of an invoice, issued or about to be.
pub(super) struct Edition<'a> {
    pub schema_id: i64,
    pub table_id: i64,
    pub record_id: i64,
    pub revision: &'a DocumentRevisionRequest,
    pub xml_sha256: &'a str,
    pub latest: bool,
}

pub(super) async fn of(connection: &mut PgConnection, edition: Edition<'_>) -> Result<Sending, Status> {
    let query = states(
        "SELECT $1::BIGINT AS schema_id, $2::BIGINT AS table_id, $3::BIGINT AS record_id, $4::BIGINT AS run_id,
                $5::INTEGER AS revision, $6::TEXT AS xml_sha256, NULL::DATE AS due_date,
                $7::BOOLEAN AS latest, $7::BOOLEAN AS last_xml",
    );
    let row = sqlx::query_as::<_, Row>(sqlx::AssertSqlSafe(query))
        .bind(edition.schema_id).bind(edition.table_id).bind(edition.record_id)
        .bind(edition.revision.document_id).bind(edition.revision.expected_version_number)
        .bind(edition.xml_sha256).bind(edition.latest)
        .fetch_one(connection).await.map_err(crate::error::internal)?;
    Sending::read(row)
}

/// Every table that supplied an issued invoice, of the given documents or all.
pub(super) async fn source_tables(
    connection: &mut PgConnection,
    schema_id: i64,
    documents: Option<&[i64]>,
) -> Result<Vec<i64>, Status> {
    sqlx::query_scalar(
        "SELECT DISTINCT (source->>'table_def_id')::BIGINT
         FROM doc_draft_cycles cycle CROSS JOIN LATERAL jsonb_array_elements(cycle.issued_sources) source
         WHERE cycle.schema_id = $1 AND cycle.invoice_xml_sha256 IS NOT NULL
           AND cycle.finalized_at IS NOT NULL AND cycle.discarded_at IS NULL
           AND source->>'table_def_id' IS NOT NULL AND ($2::BIGINT[] IS NULL OR cycle.document_run_id = ANY($2))",
    )
    .bind(schema_id).bind(documents)
    .fetch_all(connection).await.map_err(crate::error::internal)
}

/// States of the given issued invoices. One without XML, without a readable
/// source or not issued at all has none.
pub(super) async fn list(
    connection: &mut PgConnection,
    schema_id: i64,
    readable: &[i64],
    revisions: &[DocumentRevisionRequest],
) -> Result<Vec<Sending>, Status> {
    let (documents, versions): (Vec<_>, Vec<_>) = revisions.iter()
        .map(|revision| (revision.document_id, revision.expected_version_number)).unzip();
    let query = states(&format!(
        "{ISSUED} AND (cycle.document_run_id, cycle.last_revision) IN (SELECT * FROM unnest($3::BIGINT[], $4::INTEGER[]))"
    ));
    let mut sendings = sqlx::query_as::<_, Row>(sqlx::AssertSqlSafe(query))
        .bind(schema_id).bind(readable).bind(documents).bind(versions)
        .fetch_all(&mut *connection).await.map_err(crate::error::internal)?
        .into_iter().map(Sending::read).collect::<Result<Vec<_>, _>>()?;
    let (runs, versions): (Vec<_>, Vec<_>) = sendings.iter().filter(|s| s.state == State::Sent)
        .map(|s| (s.document_id, s.revision)).unzip();
    let eligible = super::credit::can_credit(connection, schema_id, &runs, &versions).await?;
    for sending in &mut sendings {
        sending.can_credit = eligible.contains_key(&(sending.document_id, sending.revision));
    }
    Ok(sendings)
}

/// Latest issues that need a person, oldest deadline first, and whether more
/// follow. The order uses only frozen values, so pages never shift.
pub(super) async fn needing_action(
    connection: &mut PgConnection,
    schema_id: i64,
    readable: &[i64],
    source_table: Option<&str>,
    after: Option<&DocumentRevisionRequest>,
    limit: usize,
) -> Result<(Vec<Sending>, bool), Status> {
    let after = match after {
        Some(after) => Some(sqlx::query_as::<_, (Option<jiff_sqlx::Date>, jiff_sqlx::Timestamp, i64)>(
            "SELECT invoice_due_date, finalized_at, document_run_id FROM doc_draft_cycles
             WHERE schema_id = $1 AND document_run_id = $2 AND last_revision = $3
               AND finalized_at IS NOT NULL AND discarded_at IS NULL",
        )
        .bind(schema_id).bind(after.document_id).bind(after.expected_version_number)
        .fetch_optional(&mut *connection).await.map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-2717993aecde"))?),
        None => None,
    };
    let (due_date, finalized_at, document) = match after {
        Some((due_date, finalized_at, document)) => (due_date, Some(finalized_at), Some(document)),
        None => (None, None, None),
    };
    let query = states(&format!(
        "{ISSUED} AND ($3::TEXT IS NULL OR EXISTS (
             SELECT 1 FROM jsonb_array_elements(cycle.issued_sources) source WHERE source->>'table_name' = $3))"
    ));
    let query = format!(
        "{query}
         WHERE needs_action AND ($6::BIGINT IS NULL OR (COALESCE(due_date, 'infinity'::DATE), finalized_at, run_id)
                                 > (COALESCE($4::DATE, 'infinity'::DATE), $5::TIMESTAMPTZ, $6::BIGINT))
         ORDER BY COALESCE(due_date, 'infinity'::DATE), finalized_at, run_id LIMIT $7"
    );
    let mut rows = sqlx::query_as::<_, Row>(sqlx::AssertSqlSafe(query))
        .bind(schema_id).bind(readable).bind(source_table)
        .bind(due_date).bind(finalized_at).bind(document).bind(limit as i64 + 1)
        .fetch_all(connection).await.map_err(crate::error::internal)?;
    let more = rows.len() > limit;
    rows.truncate(limit);
    Ok((rows.into_iter().map(Sending::read).collect::<Result<_, _>>()?, more))
}
