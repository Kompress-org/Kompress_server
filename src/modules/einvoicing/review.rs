//! One reviewed XML representation of a document revision.

use common::proto::kompress::document_data::{DocumentRevisionRequest, InvoiceXmlReview};
use jiff::civil::Date;
use common::iso_money::IsoMoney;
use common::proto::kompress::einvoicing::ProviderCheck;
use jiff_sqlx::ToSqlx;
use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use tonic::Status;

pub(super) use super::correction::posting::Records;
use super::format::{Checked, Format, Issue, Severity};
use super::protocol::Protocol;
use super::storage::{self, Channel};
use super::{LocalValidators, correction, incoming_invoice, postman::{self, routing}, service};
use crate::digest::sha256_hex;
use crate::documents::{self, DocumentDataSnapshotRow};
use crate::modules::xml;

#[cfg(all(test, unix))]
pub(super) mod issue_tests;

#[derive(Clone, Debug, PartialEq, Eq, sqlx::FromRow)]
pub(crate) struct FrozenInvoiceXml {
    pub channel_id: i64,
    pub channel: String,
    pub xml: String,
    pub xml_sha256: String,
    pub mapping: String,
    pub mapping_sha256: String,
    pub routing_sha256: String,
    pub validation: Option<Vec<u8>>,
    pub validation_sha256: Option<String>,
    pub number_key: Option<String>,
    pub issue_date: Option<jiff_sqlx::Date>,
    pub due_date: Option<jiff_sqlx::Date>,
    pub corrects_xml_sha256: Option<String>,
    pub correction: Option<Vec<u8>>,
    pub correction_sha256: Option<String>,
}

// Credentials can rotate without changing where the invoice goes. Never put
// secrets (or a digest of them) in data returned to the user.
fn routing_sha256(channel: &Channel) -> Result<String, Status> {
    let route = serde_json::to_vec(&(
        channel.id,
        &channel.name,
        &channel.mapping,
        channel.table_id,
        &channel.format,
        channel.protocol,
        &channel.endpoint,
        &channel.participant_id,
    ))
    .map_err(crate::error::internal)?;
    Ok(sha256_hex(&route))
}

impl FrozenInvoiceXml {
    // The mapping is saved as the exact text its digest covers.
    pub(super) fn mapping(&self) -> Result<xml::service::Mapping, Status> {
        serde_json::from_str(&self.mapping).map_err(crate::error::internal)
    }

    pub(super) fn rendered_mapping(&self) -> Result<xml::service::RenderedMapping, Status> {
        serde_json::from_str(&self.mapping).map_err(crate::error::internal)
    }

    pub(super) fn routed_to(&self, channel: &Channel) -> Result<bool, Status> {
        Ok(self.channel_id == channel.id && self.routing_sha256 == routing_sha256(channel)?)
    }

    pub(super) fn saved_correction(&self) -> Result<Option<correction::Correction>, Status> {
        let damaged = || crate::error::data_loss("Invalid issued correction evidence");
        match (&self.corrects_xml_sha256, &self.correction, &self.correction_sha256) {
            (None, None, None) => Ok(None),
            // A credit note links the original but has no 384 field comparison.
            (Some(_), None, None) if correction::is_credit_note(&xml::parse(&self.xml)?) => Ok(None),
            (Some(original), Some(bytes), Some(expected))
                if bytes.first() == Some(&1)
                    && correction_digest(&self.xml_sha256, original, bytes) == *expected =>
            {
                let saved: correction::Correction = serde_json::from_slice(&bytes[1..]).map_err(|_| damaged())?;
                if saved.original_xml_sha256 != *original || saved.changes.is_empty() {
                    return Err(damaged());
                }
                Ok(Some(saved))
            }
            _ => Err(damaged()),
        }
    }
}

fn correction_digest(xml: &str, original: &str, evidence: &[u8]) -> String {
    sha256_hex(&[xml.as_bytes(), original.as_bytes(), evidence].concat())
}

fn seal_correction(xml: &str, value: &correction::Correction) -> Result<(Vec<u8>, String), Status> {
    let mut bytes = vec![1];
    serde_json::to_writer(&mut bytes, value).map_err(crate::error::internal)?;
    let digest = correction_digest(xml, &value.original_xml_sha256, &bytes);
    Ok((bytes, digest))
}

/// Only resolved, validated 380s become reference candidates. A correction
/// keeps its own number, together with the digest of the original XML.
#[derive(Default, PartialEq, Eq)]
pub(super) struct Evidence {
    pub number_key: Option<String>,
    pub issue_date: Option<Date>,
    pub correction: Option<correction::Correction>,
    pub credited_invoice: Option<String>,
}

impl Evidence {
    pub fn original_sha256(&self) -> Option<&str> {
        self.correction.as_ref().map(|value| value.original_xml_sha256.as_str())
            .or(self.credited_invoice.as_deref())
    }
}

fn number_key(supplier: &str, customer: &str, number: &str) -> Result<String, Status> {
    let data = serde_json::to_vec(&(
        supplier.to_ascii_lowercase(), customer.to_ascii_lowercase(), number.trim(),
    )).map_err(crate::error::internal)?;
    Ok(sha256_hex(&data))
}

pub(super) struct Sources<'a> {
    pub schema_id: i64,
    pub table_id: i64,
    pub record_id: i64,
    pub tables: &'a [i64],
}

pub(super) enum NumberUse {
    Invoice,
    NewCorrection,
    IssuedCorrection,
}

const REFERENCE: &str = "cac:BillingReference/cac:InvoiceDocumentReference/cbc:ID";

fn block(checked: &mut Checked, path: &str, message: impl Into<String>) {
    checked.issues.push(Issue {
        severity: Severity::Error,
        path: path.into(),
        message: message.into(),
    });
}

/// Fail closed on missing, inaccessible or ambiguous references. The only
/// original used for comparison is a frozen issue.
pub(super) async fn evidence(
    connection: &mut PgConnection,
    sources: Sources<'_>,
    document: &xml::XmlElement,
    content: &str,
    checked: &mut Checked,
    issued: Option<&FrozenInvoiceXml>,
    records: Records<'_>,
) -> Result<Evidence, Status> {
    let saved = issued.map(FrozenInvoiceXml::saved_correction).transpose()?.flatten();
    if checked.can_send() && correction::is_correction(document)
        && correction::posting::was_posted(connection, sources.schema_id, records).await?
    {
        block(checked, "cbc:InvoiceTypeCode", crate::i18n::text("server-correction-posted"));
    }
    let mut evidence = current_evidence(connection, sources, document, content, checked, issued.map(|value| value.xml_sha256.as_str())).await?;
    if let Some(issue) = issued
        && (evidence.correction != saved || evidence.original_sha256() != issue.corrects_xml_sha256.as_deref())
    {
        if checked.can_send() {
            block(checked, REFERENCE, crate::i18n::text("server-correction-original"));
        }
        // Even when the original cannot be resolved today, show the changes
        // frozen at issuance and never offer a different original for delivery.
        evidence.correction = saved;
    }
    Ok(evidence)
}

async fn current_evidence(
    connection: &mut PgConnection,
    sources: Sources<'_>,
    document: &xml::XmlElement,
    content: &str,
    checked: &mut Checked,
    issued: Option<&str>,
) -> Result<Evidence, Status> {
    if !checked.requires_provider || !checked.can_send() {
        return Ok(Evidence::default());
    }
    let credit = match correction::credit_reference(document) {
        Ok(value) => value,
        Err(error) => {
            block(checked, REFERENCE, error.message());
            return Ok(Evidence::default());
        }
    };
    if credit.is_none() && !correction::is_correction(document) {
        let Some(original) = correction::read_original(document)? else { return Ok(Evidence::default()) };
        let key = number_key(&original.supplier_id, &original.customer_id, &original.number)?;
        if storage::number_conflicts(connection, sources.schema_id, &key, None, NumberUse::Invoice).await? {
            block(checked, "cbc:ID", crate::i18n::text("server-correction-number"));
            return Ok(Evidence::default());
        }
        return Ok(Evidence {
            number_key: Some(key),
            issue_date: Some(original.issue_date),
            ..Default::default()
        });
    }
    let is_credit = credit.is_some();
    let reference = match credit.map_or_else(|| correction::read_reference(document), Ok) {
        Ok(reference) => reference,
        Err(error) => {
            block(checked, REFERENCE, error.message());
            return Ok(Evidence::default());
        }
    };
    let key = number_key(&reference.supplier_id, &reference.customer_id, &reference.original_number)?;
    let own_key = number_key(&reference.supplier_id, &reference.customer_id, &reference.number)?;
    let kind = if issued.is_some() { NumberUse::IssuedCorrection } else { NumberUse::NewCorrection };
    if storage::number_conflicts(connection, sources.schema_id, &own_key, Some(&key), kind).await? {
        block(checked, "cbc:ID", crate::i18n::text("server-correction-number"));
        return Ok(Evidence::default());
    }
    let Some(xml) = storage::original_invoice(connection, &sources, &key, reference.original_issue_date).await? else {
        block(checked, REFERENCE, crate::i18n::text("server-correction-original"));
        return Ok(Evidence::default());
    };
    if is_credit {
        let invoice = xml::parse(&xml)?;
        let Some(original) = correction::read_original(&invoice)? else {
            block(checked, REFERENCE, crate::i18n::text("server-correction-original"));
            return Ok(Evidence::default());
        };
        if original.issue_date > reference.issue_date || original.number != reference.original_number
            || original.customer_id != reference.customer_id || original.supplier_id != reference.supplier_id
        {
            block(checked, REFERENCE, crate::i18n::text("server-correction-mismatch"));
            return Ok(Evidence::default());
        }
        let digest = sha256_hex(xml.as_bytes());
        if !super::credit::within_limit(connection, sources.schema_id, &invoice, &digest, document, issued).await? {
            block(checked, "cac:LegalMonetaryTotal/cbc:PayableAmount", crate::i18n::text("server-credit-limit"));
            return Ok(Evidence::default());
        }
        return Ok(Evidence {
            number_key: Some(own_key),
            issue_date: Some(reference.issue_date),
            credited_invoice: Some(digest),
            ..Default::default()
        });
    }
    let correction = match correction::compare(&xml, content) {
        Ok(value) => value,
        Err(error) => {
            block(checked, REFERENCE, error.message());
            return Ok(Evidence::default());
        }
    };
    Ok(Evidence {
        number_key: Some(own_key),
        issue_date: Some(reference.issue_date),
        correction: Some(correction),
        ..Default::default()
    })
}

pub(super) fn check_content(
    channel: &Channel,
    format: &Format,
    content: &str,
    today: Date,
    sending_at: Option<jiff::Timestamp>,
) -> Result<(Checked, xml::XmlElement), Status> {
    let document = xml::parse(content)?;
    // The user's day controls the configured deadline. The Slovak issue
    // date is compared only when reviewing an unsent document for delivery.
    let sending_on = sending_at.map(|now| now.in_tz("Europe/Bratislava").map(|time| time.date()))
        .transpose().map_err(crate::error::internal)?;
    let outgoing = incoming_invoice::validate_outgoing(&document, channel.protocol, sending_on);
    let check_deadline = outgoing.is_none() || sending_on.is_some();
    let mut checked = format.check(&document, check_deadline.then_some(today));
    if let Some(issues) = outgoing {
        checked.issues.extend(issues);
        checked.requires_provider = true;
    }
    Ok((checked, document))
}

pub(super) fn validate(
    channel: &Channel,
    format: &Format,
    content: &str,
    today: Date,
    sending_at: Option<jiff::Timestamp>,
) -> Result<(Checked, xml::XmlElement), Status> {
    let (mut checked, document) = check_content(channel, format, content, today, sending_at)?;
    if checked.requires_provider
        && let Err(issue) = routing::Metadata::review(&document, jiff::Timestamp::now(), &channel.participant_id)
    {
        checked.issues.push(issue);
    }
    Ok((checked, document))
}

pub(super) struct Preview {
    pub invoice: FrozenInvoiceXml,
    pub checked: Checked,
    pub evidence: Evidence,
    pub review_sha256: String,
}

pub(super) fn payable(document: &xml::XmlElement) -> Result<IsoMoney, Status> {
    let root = incoming_invoice::Node(document);
    root.one(super::received::CAC, "LegalMonetaryTotal")?
        .amount("PayableAmount", root.value("DocumentCurrencyCode")?)
}

/// Several credit notes can together credit the whole invoice.
fn fully_credited(original: &xml::XmlElement, credits: &[String]) -> Result<bool, Status> {
    let credits = credits.iter().map(|credit| xml::parse(credit)).collect::<Result<Vec<_>, _>>()?;
    if !credits.iter().any(correction::is_credit_note) {
        return Ok(false);
    }
    let mut open = payable(original)?;
    for credit in credits.iter().filter(|credit| correction::is_credit_note(credit)) {
        let Ok(rest) = open.sub(payable(credit)?) else { return Ok(false) };
        open = rest;
    }
    Ok(open.is_zero())
}

async fn deleted(tx: &mut Transaction<'_, Postgres>, table: i64, record: i64) -> Result<bool, Status> {
    let relation = crate::catalog::shared::table_source::load(&mut **tx, table).await?.read_sql();
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT deleted FROM {relation} WHERE id = $1")))
        .bind(record).fetch_one(&mut **tx).await.map_err(crate::error::internal)
}

async fn sent_credits(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    original: &str,
) -> Result<Vec<String>, Status> {
    let rows = sqlx::query_as::<_, (i64, i64, String)>(sqlx::AssertSqlSafe(format!(
        "SELECT (c.issued_sources->0->>'table_def_id')::bigint, (c.issued_sources->0->>'record_id')::bigint, c.invoice_xml
         FROM doc_draft_cycles c
         WHERE c.schema_id = $1 AND c.corrects_xml_sha256 = $2 AND c.invoice_xml IS NOT NULL
           AND c.finalized_at IS NOT NULL AND c.discarded_at IS NULL
           AND NOT EXISTS (SELECT 1 FROM doc_draft_cycles newer
                           WHERE newer.schema_id = c.schema_id AND newer.document_run_id = c.document_run_id
                             AND newer.last_revision > c.last_revision AND newer.invoice_xml IS NOT NULL
                             AND newer.finalized_at IS NOT NULL AND newer.discarded_at IS NULL)
           AND EXISTS (SELECT 1 FROM einvoicing_deliveries d
                       WHERE d.schema_id = c.schema_id AND d.document_run_id = c.document_run_id
                         AND d.document_revision = c.last_revision AND d.status = 'accepted' AND NOT d.retried
                         AND (d.progress IN ('sent', 'stored') OR (d.progress IS NULL AND d.route->>'protocol' <> '{}')))",
        Protocol::Ipostar.as_str(),
    ))).bind(schema).bind(original).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    let mut credits = Vec::new();
    for (table, record, xml) in rows {
        if !deleted(tx, table, record).await? {
            credits.push(xml);
        }
    }
    Ok(credits)
}

// Issue repeats this check with the shared source row locked.
async fn already_invoiced(
    tx: &mut Transaction<'_, Postgres>,
    draft: &DocumentDataSnapshotRow,
) -> Result<bool, Status> {
    let root = &draft.source_records[0];
    for source in draft.source_records.iter().filter(|row| row.collection_link_column_id.is_some()) {
        let previous = sqlx::query_as::<_, (i64, i64, String, String, bool)>(sqlx::AssertSqlSafe(format!(
            "SELECT (c.issued_sources->0->>'table_def_id')::bigint, (c.issued_sources->0->>'record_id')::bigint,
                    c.invoice_xml, c.invoice_xml_sha256,
                    EXISTS (SELECT 1 FROM einvoicing_deliveries delivery
                            WHERE delivery.schema_id = c.schema_id AND delivery.document_run_id = c.document_run_id
                              AND {blocking})
             FROM doc_draft_cycles c
             WHERE c.schema_id = $1 AND c.finalized_at IS NOT NULL AND c.discarded_at IS NULL
               AND c.invoice_xml IS NOT NULL AND c.corrects_xml_sha256 IS NULL
               AND NOT EXISTS (SELECT 1 FROM doc_draft_cycles newer
                               WHERE newer.schema_id = c.schema_id AND newer.document_run_id = c.document_run_id
                                 AND newer.last_revision > c.last_revision AND newer.invoice_xml IS NOT NULL
                                 AND newer.finalized_at IS NOT NULL AND newer.discarded_at IS NULL)
               AND EXISTS (SELECT 1 FROM jsonb_array_elements(c.issued_sources) s
                           WHERE (s->>'table_def_id')::bigint = $2 AND (s->>'record_id')::bigint = $3
                             AND s->>'collection_link_column_id' IS NOT NULL)",
            blocking = *storage::BLOCKING_DELIVERY,
        ))).bind(draft.schema_id).bind(source.table_def_id).bind(source.record_id)
            .fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
        for (table, record, xml, digest, sent) in previous {
            if (table, record) == (root.table_def_id, root.record_id) {
                continue;
            }
            let original = xml::parse(&xml)?;
            if correction::is_correction(&original) || correction::is_credit_note(&original)
                || (!sent && deleted(tx, table, record).await?)
                || fully_credited(&original, &sent_credits(tx, draft.schema_id, &digest).await?)?
            {
                continue;
            }
            return Ok(true);
        }
    }
    Ok(false)
}

/// Render from the visual document's data, including its captured links.
/// A changed destination or validation contract also requires another review.
pub(super) async fn preview(
    tx: &mut Transaction<'_, Postgres>,
    draft: &DocumentDataSnapshotRow,
    channel: &Channel,
    format: &Format,
    today: Date,
    sending_at: Option<jiff::Timestamp>,
) -> Result<Preview, Status> {
    let (xml, mapping) = documents::render_invoice_xml(tx, draft, &channel.mapping)
        .await
        .map_err(documents::status)?;
    let (mut checked, document) = validate(channel, format, &xml, today, sending_at)?;
    let root = draft.source_records.first().ok_or_else(|| crate::error::internal("missing invoice source"))?;
    if let Some(problem) = crate::modules::vat::review_problem(tx, root).await? {
        checked.issues.push(Issue {
            severity: Severity::Error,
            path: String::new(),
            message: problem.message().to_owned(),
        });
    }
    let tables = draft.source_records.iter().map(|source| source.table_def_id).collect::<Vec<_>>();
    let evidence = evidence(tx, Sources {
        schema_id: draft.schema_id, table_id: root.table_def_id, record_id: root.record_id, tables: &tables,
    }, &document, &xml, &mut checked, None, Records(&channel.mapping, &draft.source_records)).await?;
    if !correction::is_credit_note(&document) && !correction::is_correction(&document)
        && already_invoiced(tx, draft).await?
    {
        checked.issues.push(Issue {
            severity: Severity::Error,
            path: String::new(),
            message: crate::i18n::text("server-invoice-source-used"),
        });
    }
    let xml_sha256 = sha256_hex(xml.as_bytes());
    let (correction, correction_sha256) = evidence.correction.as_ref()
        .map(|value| seal_correction(&xml_sha256, value)).transpose()?.unzip();
    let mapping = serde_json::to_string(&mapping).map_err(crate::error::internal)?;
    let invoice = FrozenInvoiceXml {
        channel_id: channel.id,
        channel: channel.name.clone(),
        mapping_sha256: sha256_hex(mapping.as_bytes()),
        mapping,
        xml_sha256,
        routing_sha256: routing_sha256(channel)?,
        xml,
        validation: None,
        validation_sha256: None,
        number_key: evidence.number_key.clone(),
        issue_date: evidence.issue_date.map(|date| date.to_sqlx()),
        due_date: checked.due_date.map(|date| date.to_sqlx()),
        corrects_xml_sha256: evidence.original_sha256().map(str::to_owned),
        correction,
        correction_sha256,
    };
    let review = serde_json::to_vec(&(
        draft.schema_id,
        draft.document_run_id,
        draft.version_number,
        draft.template_version_id,
        &draft.data_sha256,
        &invoice.xml_sha256,
        &invoice.mapping_sha256,
        &invoice.routing_sha256,
        format.to_proto(),
        &invoice.corrects_xml_sha256,
        &invoice.correction_sha256,
    ))
    .map_err(crate::error::internal)?;
    let review_sha256 = if checked.can_send() {
        sha256_hex(&review)
    } else {
        String::new()
    };
    Ok(Preview {
        invoice,
        checked,
        evidence,
        review_sha256,
    })
}

fn stale_review() -> Status {
    crate::i18n::status(tonic::Code::Aborted, "server-eaf7a715ee6a")
}

#[derive(Clone, Copy)]
pub(super) enum ValidationPhase {
    Review,
    Send,
}

/// Runs only after the snapshot transaction has been released. A provider
/// connection is returned only for the payload it has just accepted.
impl Checked {
    pub(super) async fn validate_local(&mut self, content: &str, validators: LocalValidators) -> bool {
        let configured = !validators.is_empty();
        self.official = validators.validate(content).await;
        if let Some(report) = &self.official {
            self.issues.extend(report.findings());
        } else if configured {
            self.provider_check = ProviderCheck::Unavailable;
            self.issues.push(Issue {
                severity: Severity::Warning, path: String::new(),
                message: crate::i18n::text("server-invoice-local-unavailable"),
            });
        }
        configured && self.official.is_none()
    }

    pub(super) async fn validate_external<'a>(
        &mut self,
        db: &PgPool,
        profile: &str,
        schema: i64,
        channel: &'a Channel,
        content: &str,
        validators: LocalValidators,
        phase: ValidationPhase,
    ) -> Option<(digital_postman::Provider<'a>, Option<bool>)> {
        if !self.requires_provider {
            return None;
        }
        let local_unavailable = self.validate_local(content, validators).await;
        let local_failed = self.official.as_ref().is_some_and(|report| report.has_errors());
        if channel.protocol.postman().is_none() {
            self.provider_check = match &self.official {
                Some(_) if local_failed => ProviderCheck::Failed,
                Some(_) => ProviderCheck::Passed,
                None if local_unavailable => ProviderCheck::Unavailable,
                None => ProviderCheck::Unspecified,
            };
            return None;
        }
        self.provider_check = if local_failed { ProviderCheck::Failed } else { ProviderCheck::Unavailable };
        if channel.disabled || service::ready(channel).is_err() {
            return None;
        }
        let Ok(document) = xml::parse(content) else {
            self.provider_check = ProviderCheck::Failed;
            return None;
        };
        let Ok(metadata) = routing::Metadata::review(&document, jiff::Timestamp::now(), &channel.participant_id) else {
            self.provider_check = ProviderCheck::Failed;
            return None;
        };
        let result = async {
            let (provider, sandbox) = postman::connect(db, profile, schema, channel).await?;
            let report = routing::validate(&provider, &metadata.sender_participant_id, content).await?;
            Ok::<_, Status>((provider, sandbox, report))
        }.await;
        let (provider, sandbox, report) = match result {
            Ok(validated) => validated,
            Err(error) => {
                let (severity, message) = match phase {
                    ValidationPhase::Review => (Severity::Warning, crate::i18n::text("server-invoice-review-unavailable")),
                    ValidationPhase::Send => (Severity::Error, error.message().to_owned()),
                };
                self.issues.push(Issue { severity, path: String::new(), message });
                return None;
            }
        };
        self.omitted = report.omitted;
        self.issues.extend(report.issues);
        self.provider_check = if !report.accepted || local_failed {
            ProviderCheck::Failed
        } else if local_unavailable {
            ProviderCheck::Unavailable
        } else {
            ProviderCheck::Passed
        };
        (self.provider_check == ProviderCheck::Passed).then_some((provider, sandbox))
    }
}

async fn reviewed_preview(
    tx: &mut Transaction<'_, Postgres>,
    draft: &DocumentDataSnapshotRow,
    review: &InvoiceXmlReview,
    expected: Option<&Channel>,
) -> Result<(Preview, Channel), Status> {
    let schema = service::require_enabled(tx, &draft.profile_name).await?;
    if schema != draft.schema_id {
        return Err(stale_review());
    }
    if expected.is_some() {
        storage::lock_channel(tx, schema, &review.channel).await.map_err(|error| {
            if error.code() == tonic::Code::NotFound { stale_review() } else { error }
        })?;
    }
    // Compare the entire account before selecting the document's mapping.
    // Credentials stay in memory and never enter the public review digest.
    let account = storage::load_channel(tx, schema, &review.channel).await?;
    if expected.is_some_and(|prepared| prepared != &account) {
        return Err(stale_review());
    }
    let channel = account.clone().for_document(tx, draft).await?;
    let (_, format) = storage::load_format(tx, &channel.format).await?;
    // The local date affects deadline warnings only.
    let result = preview(tx, draft, &channel, &format, jiff::Zoned::now().date(), None).await?;
    if review.review_sha256.is_empty() || result.review_sha256 != review.review_sha256 {
        return Err(stale_review());
    }
    Ok((result, account))
}

/// Only the server can pair a helper response with its input.
pub(crate) struct InvoiceIssue {
    review: InvoiceXmlReview,
    local: Option<(Preview, Channel)>,
}

impl InvoiceIssue {
    pub(crate) async fn prepare(
        db: &PgPool,
        revision: &DocumentRevisionRequest,
        review: InvoiceXmlReview,
    ) -> Self {
        Self::with_validators(db, revision, review, LocalValidators::load(db).await).await
    }

    async fn with_validators(
        db: &PgPool,
        revision: &DocumentRevisionRequest,
        review: InvoiceXmlReview,
        validators: LocalValidators,
    ) -> Self {
        let local = if let Some((mut result, channel, schema)) = Self::candidate(db, revision, &review).await {
            result.checked.validate_external(
                db, &revision.profile_name, schema, &channel, &result.invoice.xml, validators, ValidationPhase::Review,
            ).await;
            Some((result, channel))
        } else {
            None
        };
        Self { review, local }
    }

    // Leave stale-source refreshes to the locked transaction. A missing
    // candidate can never authorize a Peppol issue.
    async fn candidate(
        db: &PgPool,
        revision: &DocumentRevisionRequest,
        review: &InvoiceXmlReview,
    ) -> Option<(Preview, Channel, i64)> {
        let mut tx = db.begin().await.ok()?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx).await.ok()?;
        let (draft, _) = documents::invoice_revision_on(&mut tx, revision).await.ok()?;
        if draft.state != documents::DocumentState::Draft {
            return None;
        }
        let (result, channel) = reviewed_preview(&mut tx, &draft, review, None).await.ok()?;
        tx.rollback().await.ok()?;
        Some((result, channel, draft.schema_id))
    }

    pub(crate) fn requires_reauthorization(&self) -> bool {
        // Even a failed helper may have taken time while permissions changed.
        self.local.as_ref().is_some_and(|(result, _)| result.checked.requires_provider)
    }

    /// Called in the same transaction that verifies and freezes the document.
    pub(crate) async fn freeze(
        self,
        tx: &mut Transaction<'_, Postgres>,
        draft: &DocumentDataSnapshotRow,
    ) -> Result<FrozenInvoiceXml, Status> {
        let (local, account) = self.local.ok_or_else(stale_review)?;
        let (current, _) = reviewed_preview(tx, draft, &self.review, Some(&account)).await?;
        // The review covers the revision and format rules. Also compare the
        // exact UTF-8 bytes, digest, channel and route before adding evidence.
        if local.review_sha256 != current.review_sha256 || local.invoice != current.invoice {
            return Err(stale_review());
        }
        if !local.checked.can_send() {
            return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-invoice-review-failed"));
        }
        let mut invoice = current.invoice;
        if current.checked.requires_provider
            && let Some(report) = local.checked.official
            && report.is_current(jiff::Timestamp::now())
            && let Some((bytes, digest)) = report.seal(&invoice.xml_sha256)
        {
            invoice.validation = Some(bytes);
            invoice.validation_sha256 = Some(digest);
        }
        Ok(invoice)
    }
}

#[test]
fn issued_correction_evidence_is_bound_to_both_documents_and_the_reviewed_changes() {
    let value = correction::Correction {
        original_number: "INV-1".into(),
        original_issue_date: "2027-01-05".into(),
        original_xml_sha256: sha256_hex(b"original"),
        changes: vec![correction::Change {
            path: "cbc:BuyerReference".into(),
            before: "PO-77".into(),
            after: "PO-78".into(),
            payment_sensitive: false,
        }],
    };
    let xml_sha256 = sha256_hex(b"correction");
    let (bytes, digest) = seal_correction(&xml_sha256, &value).unwrap();
    let invoice = FrozenInvoiceXml {
        mapping: serde_json::to_string(&xml::tests::invoice_mapping()).unwrap(),
        mapping_sha256: String::new(),
        channel_id: 1,
        channel: "invoice".into(),
        routing_sha256: String::new(),
        xml: "correction".into(),
        xml_sha256,
        validation: None,
        validation_sha256: None,
        number_key: None,
        issue_date: None,
        due_date: None,
        corrects_xml_sha256: Some(value.original_xml_sha256.clone()),
        correction: Some(bytes),
        correction_sha256: Some(digest),
    };
    assert_eq!(invoice.saved_correction().unwrap(), Some(value));
    let mut changed = invoice.clone();
    changed.correction.as_mut().unwrap().push(b' ');
    assert!(changed.saved_correction().is_err());
    let mut changed = invoice.clone();
    changed.corrects_xml_sha256 = Some(sha256_hex(b"unrelated"));
    assert!(changed.saved_correction().is_err());
    let mut changed = invoice;
    changed.xml_sha256 = sha256_hex(b"replacement");
    assert!(changed.saved_correction().is_err());
}

#[test]
fn an_issued_route_allows_credentials_to_rotate_but_pins_the_destination() {
    let mut channel = Channel {
        credit: None,
        id: 1,
        name: "invoice".into(),
        format: "BIS".into(),
        mapping: "UBL".into(),
        table_id: 17,
        endpoint: "https://sender.invalid".into(),
        headers: Default::default(),
        protocol: Protocol::SapiSk,
        credentials: Default::default(),
        participant_id: "0245:1234567890".into(),
        disabled: false,
    };
    let invoice = FrozenInvoiceXml {
        mapping: serde_json::to_string(&xml::tests::invoice_mapping()).unwrap(),
        mapping_sha256: String::new(),
        channel_id: channel.id,
        channel: channel.name.clone(),
        routing_sha256: routing_sha256(&channel).unwrap(),
        xml: "<Invoice/>".into(),
        xml_sha256: sha256_hex(b"<Invoice/>"),
        validation: None,
        validation_sha256: None,
        number_key: None,
        issue_date: None,
        due_date: None,
        corrects_xml_sha256: None,
        correction: None,
        correction_sha256: None,
    };
    channel
        .credentials
        .insert("client_secret".into(), "rotated".into());
    assert!(invoice.routed_to(&channel).unwrap());
    let recreated = Channel {
        id: 2,
        ..channel.clone()
    };
    assert!(!invoice.routed_to(&recreated).unwrap());
    let changed = Channel {
        participant_id: "0245:9876543210".into(),
        ..channel.clone()
    };
    assert!(!invoice.routed_to(&changed).unwrap());
    channel.endpoint = "https://another.invalid".into();
    assert!(!invoice.routed_to(&channel).unwrap());
}

#[test]
fn sk_invoice_send_warning_uses_bratislava_midnight_and_stops_after_dispatch() {
    use super::tests::database::{EXPECTED, peppol_format};
    use jiff::civil::date;

    let channel = Channel {
        credit: None,
        id: 1, name: "invoice".into(), format: "BIS".into(), mapping: "UBL".into(), table_id: 17,
        endpoint: String::new(), headers: Default::default(), protocol: Protocol::SapiSk,
        credentials: Default::default(), participant_id: "0245:2020123456".into(), disabled: false,
    };
    let format = Format::from_proto(&peppol_format()).unwrap();
    let check = |xml: &str, instant: Option<&str>, local_day| {
        check_content(&channel, &format, xml, local_day, instant.map(|s| s.parse().unwrap())).unwrap().0
    };
    for (time, warn) in [
        ("2027-01-04T22:59:59Z", true), ("2027-01-04T23:00:00Z", false),
        ("2027-01-05T22:59:59Z", false), ("2027-01-05T23:00:00Z", true),
    ] {
        let checked = check(EXPECTED, Some(time), date(2027, 1, 5));
        assert!(checked.can_send(), "{:?}", checked.issues);
        assert_eq!(checked.issues.iter().any(|issue| issue.path == "cbc:IssueDate"
            && issue.severity == Severity::Warning), warn, "{time}");
    }
    let summer = EXPECTED.replace("2027-01-05", "2027-07-05");
    assert!(check(&summer, Some("2027-07-04T22:00:00Z"), date(2027, 7, 4)).issues.is_empty());
    let foreign = EXPECTED.replacen(">SK<", ">CZ<", 1).replacen("0245", "0088", 1);
    assert!(check(&foreign, Some("2027-01-06T12:00:00Z"), date(2027, 1, 6)).issues.is_empty());
    let sent = check(EXPECTED, None, date(2028, 1, 5));
    assert!(sent.issues.is_empty());
    assert_eq!(sent.due_date, Some(date(2027, 1, 20)));
}

#[test]
fn balanced_peppol_xml_requires_a_provider_regardless_of_local_diagnostics() {
    use common::proto::kompress::einvoicing as api;
    use super::received::INVOICE;
    use super::tests::database::EXPECTED;

    let channel = Channel {
        credit: None,
        id: 1,
        name: "invoice".into(),
        format: "BIS".into(),
        mapping: "UBL".into(),
        table_id: 17,
        endpoint: "https://sender.invalid".into(),
        headers: Default::default(),
        protocol: Protocol::HttpPost,
        credentials: Default::default(),
        participant_id: String::new(),
        disabled: false,
    };
    let format = Format::from_proto(&api::Format {
        name: "BIS".into(),
        root_element: "Invoice".into(),
        namespaces: vec![api::Namespace { prefix: String::new(), uri: INVOICE.into() }],
        ..Default::default()
    }).unwrap();
    let xml = EXPECTED.replace(r#"unitCode="HUR""#, r#"unitCode="INVALID""#);
    let (checked, _) = validate(&channel, &format, &xml, jiff::civil::date(2027, 1, 10), None).unwrap();
    assert!(checked.issues.is_empty(), "{:?}", checked.issues);
    assert!(checked.can_send());
    assert!(checked.requires_provider);

    let invalid = xml.replace(">12.00</cbc:PriceAmount>", ">15.00</cbc:PriceAmount>");
    let (checked, _) = validate(&channel, &format, &invalid, jiff::civil::date(2027, 1, 10), None).unwrap();
    assert!(checked.requires_provider);
    assert!(checked.can_send());
    assert!(checked.issues.is_empty());
}
