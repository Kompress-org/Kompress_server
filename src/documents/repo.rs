use crate::digest::sha256_hex;
use anyhow::Result;
use jiff::Timestamp;
use serde_json::Value;
use sqlx::{PgPool, Postgres, Transaction};
use tonic::Status;
use uuid::Uuid;

use super::{DocumentFormat, DocumentTemplateVersionRow, templates};
use crate::catalog::repo::profiles::GLOBAL_SCHEMA_NAME;
use crate::modules::einvoicing::{FrozenInvoiceXml, InvoiceIssue};
use common::proto::kompress::document_data::{DocumentRevisionRequest, IssuedInvoiceXml};
use common::proto::kompress::document_data::{DocumentEdition, DocumentOutput, PrepareDocumentRequest, RenderedDocumentPdf, SourceRecord};
use common::typst_contract::RenderInput;

#[derive(Clone, Copy, Debug, Eq, PartialEq, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case")]
pub enum DocumentDataChangeKind {
    Generated,
    UserAdjustment,
}

impl From<DocumentDataChangeKind>
    for common::proto::kompress::document_data::DocumentDataChangeKind
{
    fn from(value: DocumentDataChangeKind) -> Self {
        match value {
            DocumentDataChangeKind::Generated => Self::Generated,
            DocumentDataChangeKind::UserAdjustment => Self::UserAdjustment,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DocumentState {
    Draft,
    Finalized,
}

#[derive(Clone, Debug)]
pub struct DocumentDataSnapshotRow {
    pub id: i64,
    pub document_run_id: i64,
    pub schema_id: i64,
    pub profile_name: String,
    pub source_records: Vec<SourceRecord>,
    pub template_version_id: i64,
    pub data: Value,
    pub data_sha256: String,
    pub change_kind: DocumentDataChangeKind,
    pub version_number: i32,
    pub document_version: i32,
    pub draft_version: i32,
    pub history: Vec<DocumentEdition>,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
    pub state: DocumentState,
    pub finalized_at: Option<Timestamp>,
    pub invoice_xml: Option<IssuedInvoiceXml>,
}

#[derive(Clone, Debug)]
pub struct FinalizeDocumentInput {
    pub profile_name: String,
    pub document_run_id: i64,
    pub expected_version_number: i32,
}

/// A finalized revision with its output, ready for the legal archive.
#[derive(Clone, Debug)]
pub(crate) struct IssuedDocument {
    pub snapshot: DocumentDataSnapshotRow,
    pub template_version: DocumentTemplateVersionRow,
    pub output: DocumentOutput,
}

pub(crate) struct ProfileContext {
    pub schema_id: i64,
    pub profile_name: String,
    pub format: DocumentFormat,
}

pub(crate) async fn profile_context(
    tx: &mut Transaction<'_, Postgres>,
    name: &str,
) -> Result<ProfileContext> {
    let name =
        crate::table_definition::operations::post_table_definition::validate_user_profile(name)?;
    let selected = crate::capabilities::for_profile_on(&mut **tx, &name).await?;
    let format = selected.document_format()?.ok_or_else(|| {
        crate::i18n::status(tonic::Code::FailedPrecondition, "server-d2d30028c9fb")
    })?;
    let id = crate::catalog::repo::profiles::id_by_name(&mut **tx, &name)
        .await?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-5fc2b18cb67e"))?;
    Ok(ProfileContext {
        schema_id: id,
        profile_name: name,
        format,
    })
}

pub(super) const MAX_SOURCE_RECORDS: usize = 4096;
pub(super) const MAX_COLLECTION_ROWS: usize = 500;

pub(super) fn validate_source_limits(sources: &[SourceRecord]) -> Result<()> {
    if sources.len() > MAX_SOURCE_RECORDS
        || serde_json::to_vec(sources)?.len() > 4 * 1024 * 1024
    {
        return Err(
            crate::i18n::status(tonic::Code::InvalidArgument, "server-6b84561c0fdc").into(),
        );
    }
    Ok(())
}

pub(super) fn validate_collection_size(key: &str, count: usize) -> Result<()> {
    if count > MAX_COLLECTION_ROWS {
        return Err(crate::i18n::status_args(
            tonic::Code::ResourceExhausted,
            "server-document-collection-limit",
            &[("collection", key.to_owned()), ("limit", MAX_COLLECTION_ROWS.to_string())],
        ).into());
    }
    Ok(())
}

pub(super) async fn enabled_root(
    tx: &mut Transaction<'_, Postgres>,
    context: &ProfileContext,
    name: &str,
    expected_version: i64,
) -> Result<i64> {
    if expected_version <= 0 {
        return Err(
            crate::i18n::status(tonic::Code::InvalidArgument, "server-18a8417bf4b0").into(),
        );
    }
    let selected = sqlx::query!(
        "SELECT applied_template_version_id, root_table_definition_id FROM active_templates WHERE schema_id = $2 AND lower(btrim(template_name)) = lower(btrim($1)) FOR SHARE",
        name.trim(),
        context.schema_id,
    ).fetch_optional(&mut **tx).await?;
    let selected = selected.ok_or_else(|| {
        crate::i18n::status(tonic::Code::FailedPrecondition, "server-5ae78ac553a4")
    })?;
    let version_id = selected.applied_template_version_id;
    let root_id = selected.root_table_definition_id;
    if version_id != expected_version {
        return Err(
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-974d13f37c62").into(),
        );
    }
    Ok(root_id)
}

/// A normal open follows the current issue. Writes always target the working head.
#[derive(Clone, Copy)]
pub(super) enum SnapshotSelection {
    Current,
    Working,
    Revision(i32),
}

pub(super) async fn record_document(
    db: &PgPool,
    request: PrepareDocumentRequest,
) -> Result<Option<DocumentDataSnapshotRow>> {
    let mut tx = db.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ").execute(&mut *tx).await?;
    let context = profile_context(&mut tx, &request.profile_name).await?;
    let template = request.expected_template_version_id;
    let root = enabled_root(&mut tx, &context, &request.template_name, template).await?;
    let selected = sqlx::query_as::<_, (i64, i32)>(
        "SELECT cycle.document_run_id, cycle.last_revision
         FROM doc_draft_cycles cycle
         JOIN doc_snapshots snapshot ON snapshot.schema_id = cycle.schema_id
           AND snapshot.document_run_id = cycle.document_run_id AND snapshot.version_number = cycle.last_revision
         JOIN doc_versions saved ON saved.id = snapshot.template_version_id
         JOIN doc_versions applied ON applied.id = $2 AND applied.template_id = saved.template_id
         WHERE cycle.schema_id = $1 AND cycle.discarded_at IS NULL
           AND (snapshot.source_records->0->>'table_def_id')::bigint = $3
           AND (snapshot.source_records->0->>'record_id')::bigint = $4
         ORDER BY (cycle.finalized_at IS NOT NULL) DESC, cycle.document_version DESC LIMIT 1",
    )
    .bind(context.schema_id).bind(template).bind(root).bind(request.record_id)
    .fetch_optional(&mut *tx).await?;
    let snapshot = match selected {
        Some((run, revision)) => snapshot_on(&mut tx, &context, run, SnapshotSelection::Revision(revision)).await?,
        None => None,
    };
    tx.commit().await?;
    Ok(snapshot)
}

// All draft, issue and archive transitions serialize on the same permanent ID.
async fn lock_run(
    tx: &mut Transaction<'_, Postgres>,
    context: &ProfileContext,
    run: i64,
) -> Result<()> {
    sqlx::query("SELECT id FROM doc_runs WHERE id = $1 AND schema_id = $2 FOR UPDATE")
        .bind(run).bind(context.schema_id).execute(&mut **tx).await?;
    Ok(())
}

// Read the head after taking the lock so a concurrent save cannot be skipped.
async fn lock_latest(
    tx: &mut Transaction<'_, Postgres>,
    context: &ProfileContext,
    run: i64,
    expected: i32,
) -> Result<DocumentDataSnapshotRow> {
    lock_run(tx, context, run).await?;
    let snapshot = snapshot_on(tx, context, run, SnapshotSelection::Working).await?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-2717993aecde"))?;
    require_version(&snapshot, expected)?;
    Ok(snapshot)
}

fn require_draft(snapshot: &DocumentDataSnapshotRow) -> Result<()> {
    if snapshot.state != DocumentState::Draft {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-2c06c3a6c5f8").into());
    }
    Ok(())
}

pub async fn refresh_document_draft(
    db: &PgPool,
    input: FinalizeDocumentInput,
    apply_template_version_id: Option<i64>,
    actor: Option<Uuid>,
) -> Result<DocumentDataSnapshotRow> {
    let mut tx = db.begin().await?;
    let context = profile_context(&mut tx, &input.profile_name).await?;
    let run = input.document_run_id;
    let head = lock_latest(&mut tx, &context, run, input.expected_version_number).await?;
    let template = if let Some(selected) = apply_template_version_id {
        let enabled: i64 = sqlx::query_scalar(
            "SELECT enabled.applied_template_version_id FROM active_templates enabled
             JOIN doc_versions previous ON previous.template_id = enabled.template_id
             WHERE enabled.schema_id = $1 AND previous.id = $2 FOR SHARE OF enabled",
        ).bind(context.schema_id).bind(head.template_version_id).fetch_one(&mut *tx).await?;
        if enabled != selected {
            return Err(crate::i18n::status(tonic::Code::Aborted, "server-974d13f37c62").into());
        }
        selected
    } else {
        head.template_version_id
    };
    let draft = super::autogenerate::refresh(&mut tx, &context, &head, template, actor).await?;
    tx.commit().await?;
    Ok(draft)
}

/// Caller holds the run lock. Discarded attempts still own their revision numbers.
pub(super) async fn next_draft_revision(
    tx: &mut Transaction<'_, Postgres>,
    context: &ProfileContext,
    head: &DocumentDataSnapshotRow,
) -> Result<i32> {
    if head.state == DocumentState::Draft {
        return next_number(head.version_number);
    }
    let run = head.document_run_id;
    let last: i32 = sqlx::query_scalar(
        "SELECT MAX(version_number) FROM doc_snapshots WHERE schema_id = $1 AND document_run_id = $2",
    ).bind(context.schema_id).bind(run).fetch_one(&mut **tx).await?;
    let revision = next_number(last)?;
    begin_cycle(tx, context, run, next_number(head.document_version)?, revision).await?;
    Ok(revision)
}

pub async fn discard_document_draft(
    db: &PgPool,
    input: FinalizeDocumentInput,
) -> Result<DocumentDataSnapshotRow> {
    let mut tx = db.begin().await?;
    let context = profile_context(&mut tx, &input.profile_name).await?;
    let run = input.document_run_id;
    let draft = lock_latest(&mut tx, &context, run, input.expected_version_number).await?;
    require_draft(&draft)?;
    if draft.document_version == 1 {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-eaf7a715ee6a").into());
    }
    let issued = snapshot_on(&mut tx, &context, run, SnapshotSelection::Current).await?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-2717993aecde"))?;
    if issued.template_version_id == draft.template_version_id {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-document-edit-record").into());
    }
    // Undo only the layout choice. Record edits must remain visible.
    let result = super::autogenerate::refresh(
        &mut tx, &context, &draft, issued.template_version_id, None,
    ).await?;
    tx.commit().await?;
    Ok(result)
}

pub(super) async fn retire_draft(
    tx: &mut Transaction<'_, Postgres>,
    context: &ProfileContext,
    draft: &DocumentDataSnapshotRow,
) -> Result<()> {
    sqlx::query(
        "UPDATE doc_draft_cycles SET discarded_at = CURRENT_TIMESTAMP
         WHERE schema_id = $1 AND document_run_id = $2 AND last_revision = $3
           AND finalized_at IS NULL AND discarded_at IS NULL",
    ).bind(context.schema_id).bind(draft.document_run_id).bind(draft.version_number)
        .execute(&mut **tx).await?;
    Ok(())
}

fn next_number(number: i32) -> Result<i32> {
    number.checked_add(1)
        .ok_or_else(|| crate::i18n::status(tonic::Code::OutOfRange, "server-dfca77b4076d").into())
}

fn require_version(snapshot: &DocumentDataSnapshotRow, expected: i32) -> Result<()> {
    if expected <= 0 || snapshot.version_number != expected {
        return Err(
            crate::i18n::status(tonic::Code::Aborted, "server-eaf7a715ee6a").into(),
        );
    }
    Ok(())
}

pub(super) fn ensure_format(context: &ProfileContext, template: &DocumentTemplateVersionRow) -> Result<()> {
    if context.format != template.format {
        return Err(
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-009b753047c5").into(),
        );
    }
    Ok(())
}

pub async fn get_document_output(
    db: &PgPool,
    profile: &str,
    run: i64,
    revision: i32,
) -> Result<DocumentOutput> {
    let mut tx = db.begin().await?;
    let context = profile_context(&mut tx, profile).await?;
    let output = issued_output_on(&mut tx, &context, run, revision).await?;
    tx.commit().await?;
    Ok(output)
}

async fn issued_output_on(
    tx: &mut Transaction<'_, Postgres>,
    context: &ProfileContext,
    run: i64,
    revision: i32,
) -> Result<DocumentOutput> {
    let (content, output_sha256): (Vec<u8>, String) = sqlx::query_as(
        "SELECT issued_output, output_sha256 FROM doc_draft_cycles
         WHERE schema_id = $1 AND document_run_id = $2 AND last_revision = $3
           AND finalized_at IS NOT NULL AND discarded_at IS NULL",
    ).bind(context.schema_id).bind(run).bind(revision)
        .fetch_optional(&mut **tx).await?
        .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-document-finalize-first"))?;
    if sha256_hex(&content) != output_sha256 {
        return Err(crate::error::data_loss("Issued document output digest mismatch").into());
    }
    Ok(DocumentOutput {
        content,
        format: common::proto::kompress::document_data::DocumentFormat::from(context.format) as i32,
        output_sha256,
    })
}

/// Only the active draft head may be previewed. Issued XML is read by exact
/// revision, including when a newer issue or draft exists.
pub(crate) async fn has_issued_invoice(
    tx: &mut sqlx::PgConnection,
    schema: i64,
    table: i64,
    record: i64,
) -> Result<bool, Status> {
    // Any row can be unlocked, also where no profile has ever used documents.
    let installed: bool = sqlx::query_scalar("SELECT to_regclass('doc_draft_cycles') IS NOT NULL")
        .fetch_one(&mut *tx).await.map_err(crate::error::internal)?;
    if !installed {
        return Ok(false);
    }
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM doc_draft_cycles
                        WHERE schema_id = $1 AND invoice_xml IS NOT NULL AND finalized_at IS NOT NULL AND discarded_at IS NULL
                          AND (issued_sources->0->>'table_def_id')::bigint = $2
                          AND (issued_sources->0->>'record_id')::bigint = $3)",
    )
    .bind(schema).bind(table).bind(record)
    .fetch_one(tx).await.map_err(crate::error::internal)
}

pub(crate) async fn invoice_revision_on(
    tx: &mut Transaction<'_, Postgres>,
    revision: &DocumentRevisionRequest,
) -> Result<(DocumentDataSnapshotRow, Option<FrozenInvoiceXml>)> {
    read_invoice_revision_on(tx, revision, None).await
}

pub(crate) async fn read_invoice_revision_on(
    tx: &mut Transaction<'_, Postgres>,
    revision: &DocumentRevisionRequest,
    role: Option<&str>,
) -> Result<(DocumentDataSnapshotRow, Option<FrozenInvoiceXml>)> {
    let run = revision.document_id;
    let version = revision.expected_version_number;
    if run <= 0 || version <= 0 {
        return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-22104cfc3a60").into());
    }
    let context = profile_context(tx, &revision.profile_name).await?;
    let snapshot = snapshot_on(tx, &context, run, SnapshotSelection::Revision(version)).await?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-2717993aecde"))?;
    if let Some(role) = role {
        let tables = snapshot.source_records.iter().map(|s| s.table_def_id).collect::<std::collections::BTreeSet<_>>();
        for table in tables {
            crate::auth::rbac::authorize_catalogue_read_on(tx, role, table).await?;
        }
    }
    if snapshot.state == DocumentState::Draft {
        if !snapshot.history.last().is_some_and(|head| !head.finalized && head.last_revision == version) {
            return Err(crate::i18n::status(tonic::Code::Aborted, "server-eaf7a715ee6a").into());
        }
        return Ok((snapshot, None));
    }
    let Some(summary) = &snapshot.invoice_xml else {
        return Ok((snapshot, None));
    };
    let frozen = sqlx::query_as::<_, FrozenInvoiceXml>(
        "SELECT invoice_xml AS xml, invoice_xml_sha256 AS xml_sha256, invoice_channel_id AS channel_id,
                invoice_channel AS channel, invoice_routing_sha256 AS routing_sha256,
                invoice_mapping AS mapping, invoice_mapping_sha256 AS mapping_sha256,
                invoice_validation AS validation, invoice_validation_sha256 AS validation_sha256,
                invoice_number_key AS number_key, invoice_issue_date AS issue_date, invoice_due_date AS due_date, corrects_xml_sha256,
                invoice_correction AS correction, invoice_correction_sha256 AS correction_sha256
         FROM doc_draft_cycles
         WHERE schema_id = $1 AND document_run_id = $2 AND last_revision = $3
           AND finalized_at IS NOT NULL AND discarded_at IS NULL",
    ).bind(context.schema_id).bind(run).bind(version).fetch_one(&mut **tx).await?;
    if sha256_hex(frozen.xml.as_bytes()) != summary.xml_sha256 || frozen.xml_sha256 != summary.xml_sha256
        || frozen.channel != summary.channel
        || sha256_hex(frozen.mapping.as_bytes()) != summary.mapping_sha256
    {
        return Err(crate::error::data_loss("Issued invoice XML digest mismatch").into());
    }
    Ok((snapshot, Some(frozen)))
}

/// Publish only the latest revision of the active draft.
pub async fn finalize_document(
    db: &PgPool,
    input: FinalizeDocumentInput,
    actor: Uuid,
    pdf: Option<RenderedDocumentPdf>,
) -> Result<Timestamp> {
    finalize_with_outputs(db, input, actor, pdf, None).await
}

pub(super) async fn finalize_with_outputs(
    db: &PgPool,
    input: FinalizeDocumentInput,
    actor: Uuid,
    pdf: Option<RenderedDocumentPdf>,
    invoice_xml: Option<InvoiceIssue>,
) -> Result<Timestamp> {
    let mut tx = db.begin().await?;
    let context = profile_context(&mut tx, &input.profile_name).await?;
    let run = input.document_run_id;
    let draft = lock_latest(&mut tx, &context, run, input.expected_version_number).await?;
    require_draft(&draft)?;
    let sources = super::autogenerate::preserve_reviewed_sources(
        &mut tx, &context, &draft, actor, invoice_xml.as_ref(),
    ).await?;
    // Only now are the reviewed rows locked, in the order row writers lock them.
    let problem = match draft.source_records.first() {
        Some(root) if invoice_xml.is_none() || sources.is_none() => crate::modules::vat::review_problem(&mut tx, root).await?,
        _ => None,
    };
    let Some(sources) = sources else {
        tx.commit().await.map_err(crate::error::database)?;
        return Err(problem.unwrap_or_else(|| crate::i18n::status(tonic::Code::Aborted, "server-document-review-again")).into());
    };
    if let Some(problem) = problem {
        return Err(problem.into());
    }
    let output = issue_output(&mut tx, &context, &draft, pdf).await?;
    let invoice = match invoice_xml {
        Some(issue) => Some(issue.freeze(&mut tx, &draft).await?),
        None => None,
    };
    let finalized_at = mark_finalized(&mut tx, &context, &draft, sources, actor, &output, invoice.as_ref()).await?;
    tx.commit().await.map_err(crate::error::database)?;
    Ok(finalized_at)
}

async fn mark_finalized(
    tx: &mut Transaction<'_, Postgres>,
    context: &ProfileContext,
    draft: &DocumentDataSnapshotRow,
    sources: Vec<SourceRecord>,
    actor: Uuid,
    output: &[u8],
    invoice: Option<&FrozenInvoiceXml>,
) -> Result<Timestamp> {
    templates::release(tx, draft.template_version_id).await?;
    let root = sources.first().ok_or_else(|| crate::error::data_loss("Missing document root"))?;
    // The database clock can move back after the row was locked.
    let at: jiff_sqlx::Timestamp = sqlx::query_scalar(
        "UPDATE doc_draft_cycles SET finalized_at = GREATEST(clock_timestamp(), (
             SELECT min(held_since) FROM table_row_locks
             WHERE schema_id = $1 AND table_definition_id = $22 AND row_id = $23
         )), issued_sources = $4,
             issued_output = $5, output_sha256 = $6, invoice_xml = $7, invoice_xml_sha256 = $8,
             invoice_channel_id = $9, invoice_channel = $10, invoice_routing_sha256 = $11,
             invoice_validation = $12, invoice_validation_sha256 = $13,
             invoice_number_key = $14, invoice_issue_date = $15, corrects_xml_sha256 = $16,
             invoice_correction = $17, invoice_correction_sha256 = $18, invoice_due_date = $19,
             invoice_mapping = $20, invoice_mapping_sha256 = $21
         WHERE schema_id = $1 AND document_run_id = $2 AND last_revision = $3
           AND finalized_at IS NULL AND discarded_at IS NULL RETURNING finalized_at",
    ).bind(context.schema_id).bind(draft.document_run_id).bind(draft.version_number)
        .bind(serde_json::to_value(&sources)?).bind(output).bind(sha256_hex(output))
        .bind(invoice.map(|value| &value.xml)).bind(invoice.map(|value| &value.xml_sha256))
        .bind(invoice.map(|value| value.channel_id)).bind(invoice.map(|value| &value.channel))
        .bind(invoice.map(|value| &value.routing_sha256))
        .bind(invoice.and_then(|value| value.validation.as_deref()))
        .bind(invoice.and_then(|value| value.validation_sha256.as_deref()))
        .bind(invoice.and_then(|value| value.number_key.as_deref()))
        .bind(invoice.and_then(|value| value.issue_date))
        .bind(invoice.and_then(|value| value.corrects_xml_sha256.as_deref()))
        .bind(invoice.and_then(|value| value.correction.as_deref()))
        .bind(invoice.and_then(|value| value.correction_sha256.as_deref()))
        .bind(invoice.and_then(|value| value.due_date))
        .bind(invoice.map(|value| &value.mapping))
        .bind(invoice.map(|value| &value.mapping_sha256))
        .bind(root.table_def_id).bind(root.record_id)
        .fetch_one(&mut **tx).await?;
    // Links to doc_runs pin the issue number, independent of the number of draft saves.
    if draft.document_version == 1 {
        sqlx::query(
            "UPDATE doc_runs SET finalized_at = $3, updated_at = $3
             WHERE schema_id = $1 AND id = $2",
        ).bind(context.schema_id).bind(draft.document_run_id).bind(at).execute(&mut **tx).await?;
    } else {
        let target = crate::catalog::shared::table_resolution::resolve_visible_table(
            &mut **tx, &context.profile_name, super::tables::RUNS,
        ).await?;
        let source = crate::catalog::shared::table_source::load(&mut **tx, target.table_definition_id).await?;
        let saved = crate::tables_data::operations::row_versioning::save_row_version_in_tx(
            tx, &target, &source, draft.document_run_id, actor,
        ).await?;
        anyhow::ensure!(saved.current_version == i64::from(draft.document_version), "Document issue and row version differ");
    }
    Ok(at.to_jiff())
}

/// Serialize archive retries on the run, but always read the selected issue.
pub(crate) async fn issued_document_for_archive(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    run: i64,
    revision: i32,
) -> Result<IssuedDocument> {
    let context = profile_context(tx, profile).await?;
    lock_run(tx, &context, run).await?;
    let output = issued_output_on(tx, &context, run, revision).await?;
    let snapshot = snapshot_on(tx, &context, run, SnapshotSelection::Revision(revision))
        .await?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-2717993aecde"))?;
    let template_version = templates::get_on(tx, snapshot.template_version_id)
        .await?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-138a80aa6486"))?;
    Ok(IssuedDocument { snapshot, template_version, output })
}

async fn issue_output(
    tx: &mut Transaction<'_, Postgres>,
    context: &ProfileContext,
    snapshot: &DocumentDataSnapshotRow,
    pdf: Option<RenderedDocumentPdf>,
) -> Result<Vec<u8>> {
    let template = templates::get_on(tx, snapshot.template_version_id)
        .await?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-138a80aa6486"))?;
    ensure_format(context, &template)?;
    let output = match context.format {
        DocumentFormat::PlainText => {
            if pdf.is_some() {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-9610f6fca09e",
                )
                .into());
            }
            crate::modules::documents_text::template::render(&template.source_code, &snapshot.data)?
                .into_bytes()
        }
        DocumentFormat::Typst => {
            let invalid_pdf = || crate::i18n::status(tonic::Code::InvalidArgument, "server-ca51195c613f");
            let pdf = pdf.ok_or_else(invalid_pdf)?;
            if pdf.renderer_version != template.renderer_version {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-b743e2e42990",
                )
                .into());
            }
            if pdf.content.len() > 32 * 1024 * 1024
                || !pdf.content.starts_with(b"%PDF-")
                || !pdf.content.trim_ascii_end().ends_with(b"%%EOF")
            {
                return Err(invalid_pdf().into());
            }
            // Serialize exactly as snapshot_to_document does for the client.
            let input = RenderInput {
                snapshot_id: snapshot.id,
                template_version_id: template.id,
                template_source: &template.source_code,
                data_json: &snapshot.data.to_string(),
            };
            if !input.matches_pdf(&pdf) {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-document-pdf-mismatch",
                )
                .into());
            }
            pdf.content
        }
    };
    Ok(output)
}

pub async fn get_latest_snapshot_for_run(
    db: &PgPool,
    profile: &str,
    run: i64,
) -> Result<Option<DocumentDataSnapshotRow>> {
    get_snapshot_version_for_run(db, profile, run, None).await
}

pub async fn get_snapshot_version_for_run(
    db: &PgPool,
    profile: &str,
    run: i64,
    version: Option<i32>,
) -> Result<Option<DocumentDataSnapshotRow>> {
    if run <= 0 || version.is_some_and(|version| version <= 0) {
        return Err(
            crate::i18n::status(tonic::Code::InvalidArgument, "server-22104cfc3a60").into(),
        );
    }
    let mut tx = db.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ").execute(&mut *tx).await?;
    let context = profile_context(&mut tx, profile).await?;
    let selection = version.map_or(SnapshotSelection::Current, SnapshotSelection::Revision);
    let snapshot = snapshot_on(&mut tx, &context, run, selection).await?;
    tx.commit().await?;
    Ok(snapshot)
}

pub async fn list_documents(
    db: &PgPool,
    profile: &str,
    template_name: Option<&str>,
    source_profile: Option<&str>,
    source_table: Option<&str>,
    source_record: Option<i64>,
    limit: i64,
) -> Result<Vec<DocumentDataSnapshotRow>> {
    let filter = DocumentFilter { template_name, source_profile, source_table, source_record, ..Default::default() };
    Ok(list_documents_page(db, profile, filter, limit).await?.0)
}

#[derive(Default)]
pub(super) struct DocumentFilter<'a> {
    pub template_name: Option<&'a str>,
    pub source_profile: Option<&'a str>,
    pub source_table: Option<&'a str>,
    pub source_record: Option<i64>,
    pub runs: Option<&'a [i64]>,
    pub schema_id: Option<i64>,
    /// Only documents whose every source table is among these.
    pub readable: Option<&'a [i64]>,
    pub reads_all_tables: bool,
}

/// Tables a document of the profile can take its data from.
pub(super) async fn source_tables(db: &PgPool, profile: &str) -> Result<Vec<i64>> {
    Ok(sqlx::query_scalar(
        "SELECT definition.id FROM table_definitions definition JOIN schemas schema ON schema.id = definition.schema_id
         WHERE schema.name IN ($1, $2) AND NOT definition.deleted",
    )
    .bind(profile).bind(GLOBAL_SCHEMA_NAME).fetch_all(db).await?)
}

/// The newest documents, and whether the limit left out older ones.
pub(super) async fn list_documents_page(
    db: &PgPool,
    profile: &str,
    filter: DocumentFilter<'_>,
    limit: i64,
) -> Result<(Vec<DocumentDataSnapshotRow>, bool)> {
    let limit = limit.clamp(1, 1000) as usize;
    let mut tx = db.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ").execute(&mut *tx).await?;
    let context = profile_context(&mut tx, profile).await?;
    // Check only candidates for this page (including the "more" row).
    // If a design is hidden, refill its places from the same database snapshot.
    let mut hidden = Vec::new();
    let mut checked = std::collections::HashSet::new();
    let mut rows = loop {
        let rows = page_candidates(&mut tx, &context, &filter, limit, &hidden).await?;
        let Some(readable) = filter.readable.filter(|_| !filter.reads_all_tables) else { break rows };
        let previous = hidden.len();
        for row in &rows {
            let version = row.template_version_id;
            if row.finalized_at.is_some() || !checked.insert(version) {
                continue;
            }
            let root = row.source_records[0]["table_def_id"].as_i64()
                .ok_or_else(|| crate::error::data_loss("Missing document root"))?;
            match super::autogenerate::source_tables(&mut tx, context.schema_id, version, root).await.map_err(status) {
                Ok(tables) if tables.iter().all(|id| readable.contains(id)) => continue,
                Ok(_) => {}
                Err(error) if crate::catalog::shared::collection_route::unresolved(&error) => {}
                Err(error) => return Err(error.into()),
            }
            hidden.push(version);
        }
        if hidden.len() == previous {
            break rows;
        }
    };
    let has_more = rows.len() > limit;
    rows.truncate(limit);
    let mut result = rows
        .into_iter()
        .map(|row| decode_snapshot(row, &context))
        .collect::<Result<Vec<_>>>()?;
    load_history(&mut tx, &context, &mut result).await?;
    tx.commit().await?;
    Ok((result, has_more))
}

async fn page_candidates(
    tx: &mut Transaction<'_, Postgres>,
    context: &ProfileContext,
    filter: &DocumentFilter<'_>,
    limit: usize,
    hidden: &[i64],
) -> Result<Vec<SnapshotRecord>> {
    Ok(sqlx::query_as::<_, SnapshotRecord>(
        "SELECT snapshot.id, snapshot.document_run_id,
                CASE WHEN snapshot.version_number = cycle.last_revision
                     THEN COALESCE(cycle.issued_sources, snapshot.source_records)
                     ELSE snapshot.source_records END AS source_records,
                snapshot.template_version_id,
                snapshot.data, snapshot.data_sha256, snapshot.change_kind, snapshot.version_number, snapshot.created_at,
                cycle.document_version, cycle.first_revision, cycle.finalized_at,
                cycle.invoice_channel, cycle.invoice_xml_sha256,
                cycle.invoice_mapping::json->>'name' AS mapping_name, cycle.invoice_mapping_sha256
         FROM doc_runs run
         JOIN LATERAL (
             SELECT last_revision, first_revision, document_version, issued_sources, finalized_at,
                    invoice_channel, invoice_xml_sha256, invoice_mapping, invoice_mapping_sha256
             FROM doc_draft_cycles
             WHERE schema_id = run.schema_id AND document_run_id = run.id AND discarded_at IS NULL
             ORDER BY (finalized_at IS NOT NULL) DESC, document_version DESC LIMIT 1
         ) cycle ON TRUE
         JOIN doc_snapshots snapshot ON snapshot.schema_id = run.schema_id
           AND snapshot.document_run_id = run.id AND snapshot.version_number = cycle.last_revision
         JOIN doc_versions version ON version.id = snapshot.template_version_id
         JOIN doc_templates template ON template.id = version.template_id
         WHERE run.schema_id = $6 AND ($7::bigint[] IS NULL OR run.id = ANY($7))
           AND ($8::bigint IS NULL OR run.schema_id = $8)
           AND (cycle.finalized_at IS NOT NULL OR snapshot.template_version_id <> ALL($10))
           AND ($9::bigint[] IS NULL OR (
               jsonb_array_length(COALESCE(cycle.issued_sources, snapshot.source_records)) > 0
               AND NOT EXISTS (SELECT 1 FROM jsonb_array_elements(COALESCE(cycle.issued_sources, snapshot.source_records)) source
                               WHERE ((source->>'table_def_id')::bigint = ANY($9)) IS NOT TRUE)))
           AND ($1::text IS NULL OR template.template_name = $1)
           AND ($2::text IS NULL AND $3::text IS NULL AND $4::bigint IS NULL OR EXISTS (
               SELECT 1 FROM jsonb_array_elements(snapshot.source_records) source
               WHERE ($2::text IS NULL OR source->>'profile_name' = $2)
                 AND ($3::text IS NULL OR source->>'table_name' = $3)
                 AND ($4::bigint IS NULL OR (source->>'record_id')::bigint = $4)))
         ORDER BY COALESCE(cycle.finalized_at, snapshot.created_at) DESC, run.id DESC LIMIT $5",
    )
    .bind(filter.template_name).bind(filter.source_profile).bind(filter.source_table).bind(filter.source_record)
    .bind(limit as i64 + 1).bind(context.schema_id).bind(filter.runs)
    .bind(filter.schema_id).bind(filter.readable).bind(hidden)
    .fetch_all(&mut **tx).await?)
}

pub(super) async fn snapshot_on(
    tx: &mut Transaction<'_, Postgres>,
    context: &ProfileContext,
    run: i64,
    selection: SnapshotSelection,
) -> Result<Option<DocumentDataSnapshotRow>> {
    let version = match selection {
        SnapshotSelection::Revision(number) => Some(number),
        SnapshotSelection::Current | SnapshotSelection::Working => None,
    };
    let row = sqlx::query_as::<_, SnapshotRecord>(
        "SELECT snapshot.id, snapshot.document_run_id,
                CASE WHEN snapshot.version_number = cycle.last_revision
                     THEN COALESCE(cycle.issued_sources, snapshot.source_records)
                     ELSE snapshot.source_records END AS source_records,
                snapshot.template_version_id,
                snapshot.data, snapshot.data_sha256, snapshot.change_kind, snapshot.version_number, snapshot.created_at,
                cycle.document_version, cycle.first_revision,
                CASE WHEN snapshot.version_number = cycle.last_revision THEN cycle.finalized_at END AS finalized_at,
                cycle.invoice_channel, cycle.invoice_xml_sha256,
                cycle.invoice_mapping::json->>'name' AS mapping_name, cycle.invoice_mapping_sha256
         FROM doc_draft_cycles cycle
         JOIN doc_snapshots snapshot ON snapshot.document_run_id = cycle.document_run_id
           AND snapshot.schema_id = cycle.schema_id AND snapshot.version_number = COALESCE($2, cycle.last_revision)
         WHERE cycle.schema_id = $3 AND cycle.document_run_id = $1 AND cycle.discarded_at IS NULL
           AND snapshot.version_number BETWEEN cycle.first_revision AND cycle.last_revision
         ORDER BY ($4 AND cycle.finalized_at IS NOT NULL) DESC, cycle.document_version DESC LIMIT 1",
    ).bind(run).bind(version).bind(context.schema_id).bind(matches!(selection, SnapshotSelection::Current))
        .fetch_optional(&mut **tx).await?;
    let Some(row) = row else { return Ok(None) };
    let mut snapshot = decode_snapshot(row, context)?;
    load_history(tx, context, std::slice::from_mut(&mut snapshot)).await?;
    Ok(Some(snapshot))
}

async fn load_history(
    tx: &mut Transaction<'_, Postgres>,
    context: &ProfileContext,
    snapshots: &mut [DocumentDataSnapshotRow],
) -> Result<()> {
    if snapshots.is_empty() {
        return Ok(());
    }
    let mut histories: std::collections::HashMap<_, _> = snapshots.iter_mut()
        .map(|snapshot| (snapshot.document_run_id, &mut snapshot.history)).collect();
    let runs: Vec<_> = histories.keys().copied().collect();
    let cycles = sqlx::query_as::<_, (i64, i32, i32, i32, bool, Option<i32>, Option<i64>)>(
        "SELECT cycle.document_run_id, cycle.document_version, cycle.first_revision, cycle.last_revision,
                cycle.finalized_at IS NOT NULL, issued.version_number,
                (cycle.issued_sources->0->>'row_version')::bigint
         FROM doc_draft_cycles cycle
         JOIN doc_snapshots snapshot ON snapshot.schema_id = cycle.schema_id
           AND snapshot.document_run_id = cycle.document_run_id AND snapshot.version_number = cycle.last_revision
         LEFT JOIN doc_template_releases issued ON issued.revision_id = snapshot.template_version_id
           AND cycle.finalized_at IS NOT NULL
         WHERE cycle.schema_id = $1 AND cycle.document_run_id = ANY($2) AND cycle.discarded_at IS NULL
         ORDER BY cycle.document_run_id, cycle.document_version",
    ).bind(context.schema_id).bind(&runs).fetch_all(&mut **tx).await?;
    for (run, document_version, first_revision, last_revision, finalized, template_version, row_version) in cycles {
        if let Some(history) = histories.get_mut(&run) {
            history.push(DocumentEdition {
                document_version, first_revision, last_revision, finalized, template_version, row_version,
            });
        }
    }
    Ok(())
}

async fn begin_cycle(
    tx: &mut Transaction<'_, Postgres>,
    context: &ProfileContext,
    run: i64,
    document_version: i32,
    first: i32,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO doc_draft_cycles (schema_id, document_run_id, document_version, first_revision, last_revision)
         VALUES ($1, $2, $3, $4, $4)",
    ).bind(context.schema_id).bind(run).bind(document_version).bind(first).execute(&mut **tx).await?;
    Ok(())
}

pub(super) async fn insert_snapshot(
    tx: &mut Transaction<'_, Postgres>,
    context: &ProfileContext,
    run: i64,
    version: i32,
    template: i64,
    sources: &super::autogenerate::DocumentSources,
    data: &Value,
    actor: Option<Uuid>,
) -> Result<DocumentDataSnapshotRow> {
    crate::tables_data::operations::row_versioning::protect_version_links(tx, &sources.copied).await?;
    if version == 1 {
        begin_cycle(tx, context, run, 1, 1).await?;
    }
    let hash = sha256_hex(&serde_json::to_vec(data)?);
    let _: i64 = sqlx::query_scalar!(
        "INSERT INTO doc_snapshots (document_run_id, template_version_id, source_records, data, data_sha256, change_kind, version_number, created_by, schema_id) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) RETURNING id",
        run, template, serde_json::to_value(&sources.records)?, data, hash,
        DocumentDataChangeKind::Generated as _, version, actor, context.schema_id,
    )
        .fetch_one(&mut **tx).await?;
    let edition: i32 = sqlx::query_scalar(
        "UPDATE doc_draft_cycles SET last_revision = $3
         WHERE schema_id = $1 AND document_run_id = $2 AND finalized_at IS NULL AND discarded_at IS NULL
           AND last_revision IN ($3, $3 - 1) RETURNING document_version",
    ).bind(context.schema_id).bind(run).bind(version)
        .fetch_one(&mut **tx).await?;
    if edition == 1 {
        sqlx::query("UPDATE doc_runs SET updated_at = CURRENT_TIMESTAMP WHERE id = $1 AND schema_id = $2")
            .bind(run).bind(context.schema_id).execute(&mut **tx).await?;
    }
    snapshot_on(tx, context, run, SnapshotSelection::Revision(version))
        .await?
        .ok_or_else(|| anyhow::anyhow!("Inserted snapshot not found"))
}

#[derive(sqlx::FromRow)]
struct SnapshotRecord {
    document_version: i32,
    first_revision: i32,
    id: i64,
    document_run_id: i64,
    source_records: Value,
    template_version_id: i64,
    data: Value,
    data_sha256: String,
    change_kind: DocumentDataChangeKind,
    version_number: i32,
    created_at: jiff_sqlx::Timestamp,
    finalized_at: Option<jiff_sqlx::Timestamp>,
    invoice_channel: Option<String>,
    invoice_xml_sha256: Option<String>,
    mapping_name: Option<String>,
    invoice_mapping_sha256: Option<String>,
}

fn decode_snapshot(
    row: SnapshotRecord,
    context: &ProfileContext,
) -> Result<DocumentDataSnapshotRow> {
    let finalized_at = row.finalized_at.map(|at| at.to_jiff());
    let created = row.created_at.to_jiff();
    let invoice_xml = match (finalized_at, row.invoice_channel, row.invoice_xml_sha256, row.mapping_name, row.invoice_mapping_sha256) {
        (None, ..) | (_, None, None, None, None) => None,
        (_, Some(channel), Some(xml_sha256), Some(mapping_name), Some(mapping_sha256)) => {
            Some(IssuedInvoiceXml { channel, xml_sha256, mapping_name, mapping_sha256 })
        }
        _ => return Err(crate::error::data_loss("Incomplete issued invoice XML metadata").into()),
    };
    Ok(DocumentDataSnapshotRow {
        id: row.id,
        document_run_id: row.document_run_id,
        schema_id: context.schema_id,
        profile_name: context.profile_name.clone(),
        source_records: serde_json::from_value(row.source_records)?,
        template_version_id: row.template_version_id,
        data: row.data,
        data_sha256: row.data_sha256,
        change_kind: row.change_kind,
        version_number: row.version_number,
        document_version: row.document_version,
        draft_version: row.version_number - row.first_revision + 1,
        history: Vec::new(),
        invoice_xml,
        created_at: created,
        updated_at: created,
        state: if finalized_at.is_some() {
            DocumentState::Finalized
        } else {
            DocumentState::Draft
        },
        finalized_at,
    })
}

pub(super) fn validate_data(template: &DocumentTemplateVersionRow, data: &Value) -> Result<()> {
    if !data.is_object() || serde_json::to_vec(data)?.len() > 16 * 1024 * 1024 {
        return Err(
            crate::i18n::status(tonic::Code::InvalidArgument, "server-bf86e89e03df").into(),
        );
    }
    for path in template.format.fields(&template.source_code)? {
        let segments = common::typst_contract::path_segments(&path)?;
        validate_field(data, &segments)?;
    }
    if template.format == DocumentFormat::PlainText {
        crate::modules::documents_text::template::render(&template.source_code, data)?;
    }
    Ok(())
}

fn validate_field(data: &Value, path: &[String]) -> Result<()> {
    let Some((segment, remaining)) = path.split_first() else {
        return Ok(());
    };
    let key = segment.strip_suffix("[]").unwrap_or(segment);
    let value = data.get(key).ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-ac771a1d80f8",
            &[("v0", path.join("."))],
        )
    })?;
    if segment.ends_with("[]") {
        let values = value.as_array().ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-f0ba8d655b68",
                &[("v0", format!("{}", key))],
            )
        })?;
        validate_collection_size(key, values.len())?;
        for value in values {
            validate_field(value, remaining)?;
        }
    } else {
        validate_field(value, remaining)?;
    }
    Ok(())
}

pub(crate) fn status(error: anyhow::Error) -> Status {
    crate::error::from_error(error.as_ref())
}

pub(crate) struct ResolvedTemplateBinding<'a> {
    pub schema_id: i64,
    pub version_id: i64,
    pub field_path: &'a str,
    pub ordinal: i32,
    pub table_id: i64,
    pub column_id: i64,
    pub source_table_id: Option<i64>,
    pub source_column_id: Option<i64>,
    pub module_role: Option<crate::capabilities::contracts::ModuleColumnRole>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct SourceColumn {
    pub table: i64,
    pub column: i64,
}

/// A directly bound LOOKUP keeps its own column id for output and follows the
/// underlying link for source history and access checks.
pub(super) struct LookupInput {
    pub link: i64,
    pub via: Option<(SourceColumn, String)>,
    pub target: SourceColumn,
    pub version_column: String,
}

pub(super) async fn lookup_inputs(
    tx: &mut sqlx::PgConnection,
    columns: &[i64],
) -> Result<std::collections::HashMap<i64, LookupInput>, Status> {
    use common::proto::kompress::table_definition::LinkMode;
    #[derive(sqlx::FromRow)]
    struct Projection {
        output_column_id: i64,
        link_column_id: i64,
        linked_table_id: i64,
        source_column_id: i64,
        version_column_name: String,
        parent_table: Option<i64>,
        parent_column: Option<i64>,
        parent_version: Option<String>,
        supported: bool,
        input: String,
        link: String,
    }
    let rows = sqlx::query_as::<_, Projection>(
        "WITH RECURSIVE inputs AS (
             SELECT output_column_id, link_column_id, source_column_id
             FROM table_definition_link_projections WHERE output_column_id = ANY($1) AND mode = $2
             UNION
             SELECT p.output_column_id, p.link_column_id, p.source_column_id
             FROM inputs i JOIN table_definition_link_projections p ON p.output_column_id = i.source_column_id
             WHERE p.mode = $2
         )
         SELECT p.output_column_id, COALESCE(parent.column_id, l.column_id) AS link_column_id,
                l.linked_table_id, p.source_column_id, l.version_column_name,
                parent.linked_table_id AS parent_table, projected.source_column_id AS parent_column,
                parent.version_column_name AS parent_version, output.display_name AS input, via.display_name AS link,
                l.mode = $2 AND NOT EXISTS (SELECT 1 FROM table_definition_links WHERE column_id = p.output_column_id)
                    AND (projected.output_column_id IS NULL OR (
                        projected.mode = $2 AND parent.mode = $2 AND output_link.mode = $2
                        AND NOT EXISTS (SELECT 1 FROM table_definition_link_projections
                                        WHERE output_column_id IN (parent.column_id, l.column_id))
                    )) AS supported
         FROM inputs p
         LEFT JOIN table_definition_link_projections projected ON projected.output_column_id = p.link_column_id
         LEFT JOIN table_definition_links parent ON parent.column_id = projected.link_column_id
         JOIN table_definition_links output_link ON output_link.column_id = p.link_column_id
         JOIN table_definition_links l ON l.column_id = COALESCE(projected.source_column_id, p.link_column_id)
         JOIN table_definition_columns output ON output.id = p.output_column_id
         JOIN table_definition_columns via ON via.id = p.link_column_id",
    )
    .bind(columns)
    .bind(LinkMode::Lookup as i16)
    .fetch_all(&mut *tx).await.map_err(crate::error::internal)?;
    let mut inputs = std::collections::HashMap::new();
    for row in rows {
        if !row.supported {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument, "server-input-requires-copied",
                &[("input", row.input), ("link", row.link)],
            ));
        }
        inputs.insert(row.output_column_id, LookupInput {
            link: row.link_column_id,
            via: row.parent_table.zip(row.parent_column).zip(row.parent_version)
                .map(|((table, column), version)| (SourceColumn { table, column }, version)),
            target: SourceColumn { table: row.linked_table_id, column: row.source_column_id },
            version_column: row.version_column_name,
        });
    }
    Ok(inputs)
}

// A binding identifies the first source column by ID. Only a qualified field
// on that source continues through its named links. Other paths are document
// structure chosen by the author of an explicit mapping.
pub(super) async fn linked_path(
    tx: &mut sqlx::PgConnection,
    schema: i64,
    path: &str,
    first: SourceColumn,
) -> Result<Vec<SourceColumn>, Status> {
    use common::alias::{canonical_alias, canonical_table_name};

    let segments = common::typst_contract::path_segments(path)
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
    let start = segments.iter().rposition(|part| part.ends_with("[]")).map_or(0, |i| i + 1);
    let mut route = vec![first];
    let relative = &segments[start..];
    if relative.len() < 3 {
        return Ok(route);
    }
    let qualified = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM table_definitions t
         JOIN table_definition_columns c ON c.table_definition_id = t.id
         WHERE t.id = $1 AND c.id = $2 AND t.canonical_table_name = $3 AND c.canonical_display_name = $4)",
    )
    .bind(first.table).bind(first.column)
    .bind(canonical_table_name(&relative[0])).bind(canonical_alias(&relative[1]))
    .fetch_one(&mut *tx).await.map_err(crate::error::internal)?;
    if !qualified {
        return Ok(route);
    }
    let mut current = first;
    for pair in relative[1..].windows(2) {
        let name = &pair[1];
        let target = sqlx::query_as::<_, (i64, String, Option<i64>)>(
            "SELECT target.id, target.table_name, c.id
             FROM table_definition_links link
             JOIN table_definitions target ON target.id = link.linked_table_id
             LEFT JOIN table_definition_columns c ON c.table_definition_id = target.id
               AND c.child_link_column_id IS NULL AND c.canonical_display_name = $3
             WHERE link.source_table_id = $1 AND link.column_id = $2 AND target.deleted = FALSE
               AND (target.schema_id = $4 OR target.is_global = TRUE)",
        )
        .bind(current.table).bind(current.column).bind(canonical_alias(name)).bind(schema)
        .fetch_optional(&mut *tx).await.map_err(crate::error::internal)?;
        let (table, target_name, column) = target.ok_or_else(|| crate::i18n::status_args(
            tonic::Code::InvalidArgument, "server-template-c84faf41eb59",
            &[("v0", pair[0].clone())],
        ))?;
        let column = column.ok_or_else(|| crate::i18n::status_args(
            tonic::Code::InvalidArgument, "server-template-88cb172e1f43",
            &[("v0", target_name), ("v1", name.clone())],
        ))?;
        current = SourceColumn { table, column };
        route.push(current);
    }
    Ok(route)
}

pub(crate) async fn store_template_binding(
    tx: &mut Transaction<'_, Postgres>,
    binding: ResolvedTemplateBinding<'_>,
) -> Result<(), Status> {
    if binding.source_table_id.is_some() != binding.source_column_id.is_some() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-e4136314fb1f",
        ));
    }
    if let (Some(table), Some(column)) = (binding.source_table_id, binding.source_column_id) {
        // Each frozen edge captures its own ledger position. Live edges
        // are reviewed with the rest of the draft at issuance.
        linked_path(tx, binding.schema_id, binding.field_path, SourceColumn { table, column }).await?;
    }
    if binding.source_table_id.is_some() || binding.module_role.is_some() {
        crate::table_definition::operations::link_column_projection::require_copied_input(
            &mut **tx, binding.column_id, false, binding.field_path,
        ).await?;
    } else {
        lookup_inputs(tx, &[binding.column_id]).await?;
    }
    let existing = sqlx::query!(
        r#"SELECT ordinal, table_definition_id, column_definition_id, source_table_definition_id, source_column_definition_id, module_role AS "module_role: crate::capabilities::contracts::ModuleColumnRole" FROM doc_bindings WHERE schema_id = $1 AND template_version_id = $2 AND field_path = $3 FOR UPDATE"#,
        binding.schema_id,
        binding.version_id,
        binding.field_path,
    )
        .fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    let expected = (
        binding.ordinal,
        binding.table_id,
        binding.column_id,
        binding.source_table_id,
        binding.source_column_id,
        binding.module_role,
    );
    if let Some(existing) = existing {
        if (
            existing.ordinal,
            existing.table_definition_id,
            existing.column_definition_id,
            existing.source_table_definition_id,
            existing.source_column_definition_id,
            existing.module_role,
        ) != expected {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-3a439e4b6fbd",
                &[("v0", format!("{}", binding.field_path))],
            ));
        }
    } else {
        sqlx::query!(
            r#"INSERT INTO doc_bindings
               (schema_id, template_version_id, field_path, ordinal, table_definition_id,
                column_definition_id, source_table_definition_id, source_column_definition_id, module_role)
               VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)"#,
            binding.schema_id, binding.version_id, binding.field_path, binding.ordinal,
            binding.table_id, binding.column_id, binding.source_table_id, binding.source_column_id,
            binding.module_role as _,
        ).execute(&mut **tx).await.map_err(crate::error::internal)?;
    }
    let managed: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM active_templates t JOIN table_definitions d ON d.id = $3
                        WHERE t.schema_id = $1 AND t.applied_template_version_id = $2
                          AND t.root_table_definition_id IN (d.id, d.root_table_definition_id))",
    ).bind(binding.schema_id).bind(binding.version_id).bind(binding.table_id)
        .fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    if managed {
        sqlx::query!("UPDATE table_definition_columns SET invoice_template_managed = TRUE WHERE id = $1 AND table_definition_id = $2", binding.column_id, binding.table_id).execute(&mut **tx).await.map_err(crate::error::internal)?;
    }
    Ok(())
}

pub(crate) async fn ensure_enabled_template(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    template_id: i64,
    version_id: i64,
    template_name: &str,
    input_table_name: &str,
    root_table_id: i64,
) -> Result<(), Status> {
    let existing = sqlx::query!(
        "SELECT template_id, applied_template_version_id, input_table_name, root_table_definition_id FROM active_templates WHERE schema_id = $1 AND lower(btrim(template_name)) = lower(btrim($2)) FOR UPDATE",
        schema_id,
        template_name,
    ).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    if let Some(existing) = existing {
        if existing.template_id != template_id
            || existing.applied_template_version_id != version_id
            || existing.input_table_name != input_table_name
            || existing.root_table_definition_id != root_table_id
        {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-c5009bec0306",
                &[("v0", format!("{}", template_name))],
            ));
        }
        return Ok(());
    }
    sqlx::query!(
        r#"INSERT INTO active_templates
           (template_id, applied_template_version_id, template_name, input_table_name, root_table_definition_id, schema_id)
           VALUES ($1, $2, $3, $4, $5, $6)"#,
        template_id, version_id, template_name, input_table_name, root_table_id, schema_id,
    )
        .execute(&mut **tx).await.map_err(crate::error::internal)?;
    Ok(())
}
