//! A manual issue is one immutable data snapshot with zero, one or two original files.
//! The caller seals the source records in the same transaction. Marking the invoice
//! sent records a separate user action and never creates a provider delivery.

use common::proto::kompress::einvoicing as api;
use jiff::{Timestamp, civil::Date};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{PgConnection, Postgres, Transaction};
use tonic::{Code, Status};
use uuid::Uuid;

use super::{answers, archive, outgoing, service};
use crate::auth::rbac::{self, action};
use crate::db::DatabaseContext;
use crate::digest::sha256_hex;
use crate::modules::{legal_archive::{self, EntryKind}, xml};
use crate::tables_data::write_transaction;

#[cfg(test)]
mod tests;

pub(super) struct Issue<'a> {
    pub invoice: &'a api::PreparedInvoice,
    pub preview: &'a api::OutgoingInvoicePreview,
    pub request: &'a api::IssueOutgoingInvoiceRequest,
    pub snapshot: &'a Value,
}

impl<'a> Issue<'a> {
    /// The document as the person reviewed and approved it.
    fn confirm(&self) -> Result<&'a api::InvoiceDocumentRequest, Status> {
        let request = self.request;
        let preview = self.preview;
        let document = request.document.as_ref()
            .filter(|document| document.record_id == self.invoice.record_id && !preview.review_sha256.is_empty()
                && request.review_sha256 == preview.review_sha256)
            .ok_or_else(|| crate::i18n::status(Code::Aborted, "server-document-review-again"))?;
        let refuse = |key| crate::i18n::status(Code::FailedPrecondition, key);
        if !preview.can_issue {
            return Err(refuse("server-review-required"));
        }
        if preview.requires_validation_override && !request.accept_validation_errors {
            return Err(refuse("server-manual-override"));
        }
        if (preview.pdf.is_empty() || preview.xml.is_empty()) && !request.confirm_missing_file {
            return Err(refuse("server-manual-missing"));
        }
        Ok(document)
    }
}

#[derive(Serialize, Deserialize)]
struct Original {
    archive_id: i64,
    sha256: String,
}

// The small, immutable part needed by the list. Never load the invoice rows
// or either file to display a page of history.
#[derive(Serialize, Deserialize)]
struct Summary {
    invoice: api::PreparedInvoice,
    issued_by: String,
    table_ids: Vec<i64>,
    mapping: String,
    xml: Option<Original>,
    pdf: Option<Original>,
    xml_unavailable: String,
    pdf_unavailable: String,
    draft_kinds: Vec<api::DraftKind>,
}

struct Archive {
    schema: i64,
    table: i64,
    record: i64,
    actor: Uuid,
    at: Timestamp,
    until: Date,
    title: String,
}

impl Archive {
    async fn save(
        &self, tx: &mut PgConnection, kind: EntryKind, media: &str, content: Vec<u8>, metadata: Value,
    ) -> Result<i64, Status> {
        legal_archive::service::store_with_retention_on(tx, self.schema, legal_archive::service::Store {
            kind,
            title: self.title.clone(),
            media_type: media.into(),
            content,
            search_text: self.title.clone(),
            source: Some((self.table, self.record)),
            metadata,
            archived_by: Some(self.actor),
        }, self.until, self.at).await
    }

    async fn file(
        &self, tx: &mut PgConnection, kind: EntryKind, media: &str, content: &[u8], origin: &Value,
    ) -> Result<Option<Original>, Status> {
        if content.is_empty() {
            return Ok(None);
        }
        let archive_id = self.save(tx, kind, media, content.to_vec(), origin.clone()).await?;
        Ok(Some(Original { archive_id, sha256: sha256_hex(content) }))
    }
}

pub(super) async fn exists(
    db: &mut PgConnection, schema: i64, table: i64, record: i64,
) -> Result<bool, Status> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM einvoicing_issues WHERE schema_id = $1 AND source_table_id = $2 AND record_id = $3)",
    ).bind(schema).bind(table).bind(record).fetch_one(db).await.map_err(crate::error::database)
}

/// The manual issue of this invoice, which keeps its original files.
pub(super) async fn of(db: &mut PgConnection, schema: i64, table: i64, record: i64) -> Result<Option<i64>, Status> {
    sqlx::query_scalar("SELECT id FROM einvoicing_issues WHERE schema_id = $1 AND source_table_id = $2 AND record_id = $3")
        .bind(schema).bind(table).bind(record).fetch_optional(db).await.map_err(crate::error::database)
}

/// Archived metadata is immutable, so every entry keeps the key it always had.
fn archived(message: &impl Serialize, name: &str, key: &str) -> Value {
    let mut value = json!(message);
    if let Some(fields) = value.as_object_mut() && let Some(field) = fields.remove(name) {
        fields.insert(key.into(), field);
    }
    value
}

pub(super) async fn store(
    tx: &mut Transaction<'_, Postgres>, schema: i64, table: i64, actor: Uuid, input: Issue<'_>,
) -> Result<api::IssuedInvoice, Status> {
    let profile = &input.confirm()?.profile_name;
    let Issue { invoice, preview, request, snapshot } = input;
    if legal_archive::service::require_enabled(tx, profile).await? != schema {
        return Err(crate::error::internal("Invoice and archive profiles differ"));
    }
    let record = invoice.record_id;
    let table_ids: Vec<i64> = serde_json::from_value(snapshot["table_ids"].clone()).map_err(crate::error::internal)?;
    if !table_ids.contains(&table) {
        return Err(crate::error::internal("Invoice source missing from snapshot"));
    }
    let (today, at) = legal_archive::storage::clock(tx).await?;
    let issue_date = invoice.issue_date.parse::<Date>()
        .map_err(|_| crate::i18n::status(Code::FailedPrecondition, "server-invoice-issue-date"))?;
    let year = today.max(issue_date).year();
    let until = Date::new(year + 10, 12, 31).unwrap_or(Date::MAX)
        .max(archive::retention_date(&preview.xml, today));
    let title = if invoice.number.trim().is_empty() {
        format!("{profile} #{record} {}", invoice.customer)
    } else {
        format!("{profile} {} {}", invoice.number, invoice.customer)
    };
    let archive = Archive { schema, table, record, actor, at, until, title };
    let data = serde_json::to_vec(snapshot).map_err(crate::error::internal)?;
    let mut origin = json!({
        "origin": "manual_invoice",
        "source": snapshot["origin"],
        "profile": profile,
        "source_profile": invoice.source_profile,
        "review_sha256": preview.review_sha256,
        "data_sha256": sha256_hex(&data),
        "template": archived(&preview.template, "template_revision_id", "template_version_id"),
        "mapping": snapshot["mapping"],
    });
    let xml = archive.file(tx, EntryKind::Xml, "application/xml", preview.xml.as_bytes(), &origin).await?;
    let pdf = archive.file(tx, EntryKind::Document, "application/pdf", &preview.pdf, &origin).await?;
    let draft_kinds = xml::parse(&preview.xml).ok().map(|document| {
        service::draft::choices(&document).into_iter().map(|(kind, _)| kind).collect()
    }).unwrap_or_default();
    let mut header = invoice.clone();
    header.templates.clear();
    let summary = Summary {
        invoice: header,
        issued_by: answers::username(&mut **tx, actor).await?,
        table_ids,
        mapping: snapshot["mapping"].as_str().unwrap_or_default().into(),
        xml,
        pdf,
        xml_unavailable: preview.xml_unavailable.clone(),
        pdf_unavailable: preview.pdf_unavailable.clone(),
        draft_kinds,
    };
    origin["summary"] = serde_json::to_value(&summary).map_err(crate::error::internal)?;
    origin["confirmed_missing_file"] = request.confirm_missing_file.into();
    origin["pdf_render_failed"] = (preview.template.is_some() && preview.pdf.is_empty()).into();
    origin["accepted_validation_errors"] = (preview.requires_validation_override && request.accept_validation_errors).into();
    origin["official_validation"] = archived(&preview.official_validation, "problems", "issues");
    origin["issues"] = json!(preview.problems);
    let archive_id = archive.save(tx, EntryKind::File, "application/json", data, origin).await?;
    let id = sqlx::query_scalar(
        "INSERT INTO einvoicing_issues (schema_id, source_table_id, record_id, archive_id)
         VALUES ($1, $2, $3, $4) ON CONFLICT (schema_id, source_table_id, record_id) DO NOTHING RETURNING id",
    ).bind(schema).bind(table).bind(record).bind(archive_id)
        .fetch_optional(&mut **tx).await.map_err(crate::error::database)?
        .ok_or_else(|| crate::i18n::status(Code::AlreadyExists, "server-manual-duplicate"))?;
    Ok(summary.invoice(id, archive_id, at, None))
}

impl Summary {
    fn invoice(&self, id: i64, archive_id: i64, at: Timestamp, sent: Option<(Timestamp, String)>) -> api::IssuedInvoice {
        let state = if sent.is_some() {
            api::ManualInvoiceState::MarkedSent
        } else {
            api::ManualInvoiceState::Issued
        };
        let (sent_at, sent_by) = sent.map(|(at, by)| (at.to_string(), by)).unwrap_or_default();
        api::IssuedInvoice {
            id,
            invoice: Some(self.invoice.clone()),
            archive_id,
            issued_at: at.to_string(),
            issued_by: self.issued_by.clone(),
            sent_at,
            sent_by,
            xml_sha256: self.xml.as_ref().map(|file| file.sha256.clone()).unwrap_or_default(),
            pdf_sha256: self.pdf.as_ref().map(|file| file.sha256.clone()).unwrap_or_default(),
            state: state.into(),
            draft_kinds: self.draft_kinds.iter().copied().map(Into::into).collect(),
        }
    }
}

#[derive(sqlx::FromRow)]
struct Stored {
    id: i64,
    source_table_id: i64,
    archive_id: i64,
    content_sha256: String,
    archived_at: jiff_sqlx::Timestamp,
    summary: sqlx::types::Json<Summary>,
    sent_at: Option<jiff_sqlx::Timestamp>,
    sent_name: Option<String>,
}

#[derive(Clone, Copy)]
enum Access {
    Hidden,
    Read,
    MarkSent,
}

impl Stored {
    fn invoice(&self) -> api::IssuedInvoice {
        let sent = self.sent_at.as_ref().map(|at| at.to_jiff()).zip(self.sent_name.clone());
        self.summary.invoice(self.id, self.archive_id, self.archived_at.to_jiff(), sent)
    }

    async fn authorize(&self, tx: &mut Transaction<'_, Postgres>, role: &str) -> Result<(), Status> {
        rbac::authorize_catalogue_read_on(tx, role, self.source_table_id).await?;
        outgoing::authorize_snapshot(tx, role, &json!({ "table_ids": self.summary.table_ids })).await
    }

    async fn access(&self, tx: &mut Transaction<'_, Postgres>, role: &str) -> Result<Access, Status> {
        match self.authorize(tx, role).await {
            Ok(()) => {}
            Err(error) if error.code() == Code::PermissionDenied => return Ok(Access::Hidden),
            Err(error) => return Err(error),
        }
        match rbac::authorize_catalogue_on(tx, role, self.source_table_id, action::UPDATE).await {
            Ok(()) => Ok(Access::MarkSent),
            Err(error) if error.code() == Code::PermissionDenied => Ok(Access::Read),
            Err(error) => Err(error),
        }
    }
}

const PAGE: usize = 25;

async fn load(
    tx: &mut PgConnection, schema: i64, before: i64, issue: Option<i64>,
) -> Result<Vec<Stored>, Status> {
    sqlx::query_as(
        "SELECT i.id, i.source_table_id, i.archive_id, a.content_sha256, a.archived_at,
                a.metadata->'summary' AS summary, sent.sent_at, sent.sent_name
         FROM einvoicing_issues i
         JOIN legal_archive a ON a.id = i.archive_id AND a.schema_id = i.schema_id
             AND a.source_table_id = i.source_table_id AND a.source_record_id = i.record_id
         LEFT JOIN einvoicing_manual_sends sent ON sent.issue_id = i.id
         WHERE i.schema_id = $1 AND ($2::BIGINT = 0 OR i.id < $2) AND ($3::BIGINT IS NULL OR i.id = $3)
         ORDER BY i.id DESC LIMIT $4",
    ).bind(schema).bind(before).bind(issue).bind(PAGE as i64 + 1)
        .fetch_all(tx).await.map_err(crate::error::database)
}

async fn one(
    tx: &mut Transaction<'_, Postgres>, role: &str, request: &api::IssuedInvoiceRequest,
) -> Result<(i64, Stored), Status> {
    let schema = service::require_enabled(tx, &request.profile_name).await?;
    let issue = load(tx, schema, 0, Some(request.issue_id)).await?.pop()
        .ok_or_else(|| crate::i18n::status(Code::NotFound, "server-manual-not-found"))?;
    issue.authorize(tx, role).await?;
    Ok((schema, issue))
}

pub(super) async fn list(
    db: &DatabaseContext, role: &str, request: &api::ListIssuedInvoicesRequest,
) -> Result<api::ListIssuedInvoicesResponse, Status> {
    if request.before_id < 0 {
        return Err(crate::i18n::status(Code::InvalidArgument, "server-postman-page"));
    }
    let mut tx = db.begin().await.map_err(crate::error::database)?;
    let schema = service::require_enabled(&mut tx, &request.profile_name).await?;
    let mut rows = load(&mut tx, schema, request.before_id, None).await?;
    let next_before_id = if rows.len() > PAGE {
        rows.truncate(PAGE);
        rows[PAGE - 1].id
    } else {
        0
    };
    let mut invoices = Vec::new();
    // Most invoices on a page use the same tables. Resolve each distinct
    // set of grants once, including denials.
    let mut grants = std::collections::BTreeMap::new();
    let mut may_mark_sent = true;
    for row in rows {
        let key = (row.source_table_id, row.summary.table_ids.clone());
        let access = if let Some(access) = grants.get(&key) {
            *access
        } else {
            let access = row.access(&mut tx, role).await?;
            grants.insert(key, access);
            access
        };
        match access {
            Access::Hidden => continue,
            Access::Read => may_mark_sent = false,
            Access::MarkSent => {}
        }
        invoices.push(row.invoice());
    }
    tx.rollback().await.map_err(crate::error::database)?;
    Ok(api::ListIssuedInvoicesResponse {
        may_mark_sent: may_mark_sent && !invoices.is_empty(),
        invoices,
        next_before_id,
    })
}

async fn content(
    tx: &mut PgConnection, schema: i64, id: i64, expected: &str,
) -> Result<Vec<u8>, Status> {
    let bytes: Vec<u8> = sqlx::query_scalar(
        "SELECT content FROM legal_archive WHERE schema_id = $1 AND id = $2 AND content_sha256 = $3",
    ).bind(schema).bind(id).bind(expected).fetch_optional(tx).await.map_err(crate::error::database)?
        .ok_or_else(|| crate::error::data_loss("Missing archived invoice content"))?;
    if sha256_hex(&bytes) != expected {
        return Err(crate::error::data_loss("Archived invoice digest mismatch"));
    }
    Ok(bytes)
}

impl Original {
    async fn xml(&self, tx: &mut PgConnection, schema: i64) -> Result<String, Status> {
        String::from_utf8(content(tx, schema, self.archive_id, &self.sha256).await?)
            .map_err(crate::error::data_loss)
    }
}

/// A correction refers to an actual original. A later rendering is never promoted to one.
pub(super) async fn original(
    tx: &mut Transaction<'_, Postgres>, schema: i64, table: i64, record: i64,
) -> Result<Option<(String, String)>, Status> {
    let summary = sqlx::query_scalar::<_, sqlx::types::Json<Summary>>(
        "SELECT a.metadata->'summary'
         FROM einvoicing_issues i JOIN legal_archive a ON a.id = i.archive_id AND a.schema_id = i.schema_id
         WHERE i.schema_id = $1 AND i.source_table_id = $2 AND i.record_id = $3",
    ).bind(schema).bind(table).bind(record).fetch_optional(&mut **tx).await.map_err(crate::error::database)?;
    let Some(sqlx::types::Json(Summary { xml: Some(file), mapping, .. })) = summary else {
        return Ok(None);
    };
    Ok(Some((file.xml(tx, schema).await?, mapping)))
}

pub(super) async fn get(
    db: &DatabaseContext, role: &str, request: &api::IssuedInvoiceRequest,
) -> Result<api::IssuedInvoiceFiles, Status> {
    let mut tx = db.begin().await.map_err(crate::error::database)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx).await.map_err(crate::error::database)?;
    let (schema, row) = one(&mut tx, role, request).await?;
    let mut files = api::IssuedInvoiceFiles {
        issue: Some(row.invoice()),
        xml_unavailable: row.summary.xml_unavailable.clone(),
        pdf_unavailable: row.summary.pdf_unavailable.clone(),
        ..Default::default()
    };
    if let Some(xml) = &row.summary.xml {
        files.xml = xml.xml(&mut tx, schema).await?;
    }
    if let Some(pdf) = &row.summary.pdf {
        files.pdf = content(&mut tx, schema, pdf.archive_id, &pdf.sha256).await?;
    }
    let print = if row.summary.xml.is_none() || row.summary.pdf.is_none() {
        let data = content(&mut tx, schema, row.archive_id, &row.content_sha256).await?;
        let snapshot = serde_json::from_slice(&data).map_err(crate::error::data_loss)?;
        outgoing::authorize_snapshot(&mut tx, role, &snapshot).await?;
        outgoing::render_missing(
            &mut tx, role, &request.profile_name, &snapshot, request.template.as_ref(), &mut files,
        ).await?
    } else {
        None
    };
    tx.rollback().await.map_err(crate::error::database)?;
    if let Some(print) = print {
        let date = &row.summary.invoice.issue_date;
        match print.pdf(date, crate::documents::autogenerate::frozen::Purpose::Preview).await {
            Ok(rendered) => {
                files.pdf = rendered.content;
                files.derived_pdf = true;
                files.pdf_unavailable.clear();
            }
            Err(error) if outgoing::missing_pdf(&error) => files.pdf_unavailable = error.message().into(),
            Err(error) => return Err(error),
        }
    }
    Ok(files)
}

pub(super) async fn mark_sent(
    db: &DatabaseContext, role: &str, actor: Uuid, request: &api::IssuedInvoiceRequest,
) -> Result<api::IssuedInvoice, Status> {
    write_transaction::retry(|| async {
        let mut tx = write_transaction::begin(db).await?;
        let (schema, row) = one(&mut tx, role, request).await?;
        rbac::authorize_catalogue_on(&mut tx, role, row.source_table_id, action::UPDATE).await?;
        // A retry or a second person must preserve the first declaration and its time.
        sqlx::query(
            "INSERT INTO einvoicing_manual_sends (issue_id, sent_by, sent_name)
             SELECT $1, id, username FROM users WHERE id = $2
             ON CONFLICT (issue_id) DO NOTHING",
        ).bind(row.id).bind(actor).execute(&mut *tx).await.map_err(crate::error::database)?;
        let saved = load(&mut tx, schema, 0, Some(row.id)).await?.pop()
            .filter(|issue| issue.sent_at.is_some())
            .ok_or_else(|| crate::error::internal("Missing manual send declaration"))?;
        write_transaction::commit(tx, Some(actor)).await?;
        Ok(saved.invoice())
    }).await
}
