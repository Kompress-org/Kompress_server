use crate::digest::sha256_hex;
use crate::tables_data::write_transaction;
use anyhow::Result;
use jiff::Timestamp;
use serde_json::Value;
use sqlx::{PgPool, Postgres, Transaction};
use tonic::Status;
use uuid::Uuid;

use super::{DocumentFormat, DocumentTemplateVersionRow, rendering, templates};
use common::proto::kompress::document_data::{DocumentEdition, DocumentOutput, DocumentPdf, PrepareDocumentRequest, SourceRecord, TextTemplateAttachment};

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
}

impl DocumentDataSnapshotRow {
    /// Earlier drafts of an issue are history and no longer need their template.
    pub fn is_working_draft(&self) -> bool {
        self.state == DocumentState::Draft && !self.history.iter().any(|edition| {
            edition.finalized && (edition.first_revision..=edition.last_revision).contains(&self.version_number)
        })
    }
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
}

pub(crate) async fn profile_context(
    tx: &mut Transaction<'_, Postgres>,
    name: &str,
) -> Result<ProfileContext> {
    let name =
        crate::table_definition::operations::post_table_definition::validate_user_profile(name)?;
    super::format::require_on(&mut **tx, &name).await?;
    let id = crate::catalog::repo::profiles::id_by_name(&mut **tx, &name)
        .await?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-5fc2b18cb67e"))?;
    Ok(ProfileContext {
        schema_id: id,
        profile_name: name,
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
    role: &str,
    actor: Option<Uuid>,
    request: PrepareDocumentRequest,
) -> Result<Option<DocumentDataSnapshotRow>, Status> {
    if request.record_id <= 0 {
        return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-57d4f5dfa7bf"));
    }
    write_transaction::retry(|| async {
        record_document_attempt(db, role, actor, &request).await.map_err(status)
    }).await
}

async fn record_document_attempt(
    db: &PgPool,
    role: &str,
    actor: Option<Uuid>,
    request: &PrepareDocumentRequest,
) -> Result<Option<DocumentDataSnapshotRow>> {
    let mut tx = write_transaction::begin(db).await?;
    let snapshot = record_document_on(&mut tx, role, actor, request).await?;
    write_transaction::commit(tx, actor).await?;
    Ok(snapshot)
}

pub(crate) async fn record_document_on(
    tx: &mut Transaction<'_, Postgres>,
    role: &str,
    actor: Option<Uuid>,
    request: &PrepareDocumentRequest,
) -> Result<Option<DocumentDataSnapshotRow>> {
    let context = profile_context(tx, &request.profile_name).await?;
    let template = request.expected_template_version_id;
    let root = enabled_root(tx, &context, &request.template_name, template).await?;
    crate::auth::rbac::authorize_catalogue_read_on(tx, role, root).await?;
    let attached = saved_attachment(tx, context.schema_id, template).await?.is_some();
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
    .fetch_optional(&mut **tx).await?;
    let snapshot = match selected {
        Some((run, revision)) => {
            if attached {
                lock_run(tx, &context, run).await?;
            }
            snapshot_on(tx, &context, run, SnapshotSelection::Revision(revision)).await?
        }
        None => None,
    };
    if snapshot.is_none() || (attached && snapshot.as_ref().is_some_and(|head| head.state == DocumentState::Draft)) {
        let opened = super::autogenerate::open_attachment(
            tx, &context, role, actor, request, root, snapshot,
        ).await?;
        return Ok(Some(opened));
    }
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
    write_transaction::retry(|| async {
        refresh_attempt(db, &input, apply_template_version_id, actor).await.map_err(status)
    }).await.map_err(Into::into)
}

async fn refresh_attempt(
    db: &PgPool,
    input: &FinalizeDocumentInput,
    apply_template_version_id: Option<i64>,
    actor: Option<Uuid>,
) -> Result<DocumentDataSnapshotRow> {
    let mut tx = write_transaction::begin(db).await?;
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
            let stale = crate::i18n::status(tonic::Code::Aborted, "server-974d13f37c62");
            return Err(crate::modules::stale_change(stale).into());
        }
        selected
    } else {
        head.template_version_id
    };
    let draft = super::autogenerate::refresh(&mut tx, &context, &head, template, actor).await?;
    write_transaction::commit(tx, actor).await?;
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
    write_transaction::retry(|| async {
        discard_attempt(db, &input).await.map_err(status)
    }).await.map_err(Into::into)
}

async fn discard_attempt(
    db: &PgPool,
    input: &FinalizeDocumentInput,
) -> Result<DocumentDataSnapshotRow> {
    let mut tx = write_transaction::begin(db).await?;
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
    write_transaction::commit(tx, None).await?;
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
        let stale = crate::i18n::status(tonic::Code::Aborted, "server-eaf7a715ee6a");
        return Err(crate::modules::stale_change(stale).into());
    }
    Ok(())
}

pub(super) fn ensure_visible(context: &ProfileContext, template: &DocumentTemplateVersionRow) -> Result<()> {
    if template.profile_id.is_some_and(|schema| schema != context.schema_id) {
        return Err(crate::i18n::status(tonic::Code::NotFound, "server-d35ccdf171cb").into());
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
    #[derive(sqlx::FromRow)]
    struct StoredOutput {
        issued_output: Vec<u8>,
        output_sha256: String,
        format: DocumentFormat,
        printable_pdf: Option<Vec<u8>>,
        printable_sha256: Option<String>,
        printable_pages: Option<i32>,
        pdf_renderer_version: Option<String>,
    }
    let stored = sqlx::query_as::<_, StoredOutput>(
        "SELECT c.issued_output, c.output_sha256, t.format, c.printable_pdf, c.printable_sha256,
                c.printable_pages, c.pdf_renderer_version
         FROM doc_draft_cycles c
         JOIN doc_snapshots s ON s.schema_id = c.schema_id AND s.document_run_id = c.document_run_id
           AND s.version_number = c.last_revision
         JOIN doc_versions v ON v.id = s.template_version_id
         JOIN doc_templates t ON t.id = v.template_id
         WHERE c.schema_id = $1 AND c.document_run_id = $2 AND c.last_revision = $3
           AND c.finalized_at IS NOT NULL AND c.discarded_at IS NULL",
    ).bind(context.schema_id).bind(run).bind(revision)
        .fetch_optional(&mut **tx).await?
        .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-document-finalize-first"))?;
    if sha256_hex(&stored.issued_output) != stored.output_sha256 {
        return Err(crate::error::data_loss("Issued document output digest mismatch").into());
    }
    let version = stored.pdf_renderer_version.unwrap_or_default();
    let printable_pdf = match (stored.printable_pdf, stored.printable_sha256, stored.printable_pages) {
        (None, None, None) => None,
        (Some(content), Some(hash), Some(pages)) if pages > 0 && hash == sha256_hex(&content) => {
            Some(DocumentPdf { content, renderer_version: version.clone(), pages: pages as u32 })
        }
        _ => return Err(crate::error::data_loss("Issued document PDF digest mismatch").into()),
    };
    Ok(DocumentOutput {
        content: stored.issued_output,
        format: common::proto::kompress::document_data::DocumentFormat::from(stored.format) as i32,
        output_sha256: stored.output_sha256,
        printable_pdf,
        pdf_renderer_version: version,
    })
}

/// Publish only the latest revision of the active draft.
pub async fn finalize_document(
    db: &PgPool,
    input: FinalizeDocumentInput,
    actor: Uuid,
    expected_closure: Option<common::proto::kompress::document_data::IssueClosure>,
) -> Result<Timestamp> {
    let prepared = prepare_issue(db, &input).await?;
    let finalized = write_transaction::retry(|| async {
        finalize_attempt(db, &input, actor, prepared.as_ref(), expected_closure.as_ref()).await.map_err(status)
    }).await?;
    // The replacement draft is committed. A fresh review belongs to the caller.
    finalized.ok_or_else(|| crate::i18n::status(tonic::Code::Aborted, "server-document-review-again").into())
}

async fn finalize_attempt(
    db: &PgPool,
    input: &FinalizeDocumentInput,
    actor: Uuid,
    prepared: Option<&PreparedOutput>,
    expected_closure: Option<&common::proto::kompress::document_data::IssueClosure>,
) -> Result<Option<Timestamp>> {
    let mut tx = write_transaction::begin(db).await?;
    let finalized = finalize_on(&mut tx, db, input, actor, prepared, expected_closure, IssuedBy::Person).await?;
    write_transaction::commit(tx, Some(actor)).await?;
    Ok(finalized)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum IssuedBy {
    Person,
    /// The module that owns the record closes it in the same transaction.
    Module,
}

/// Without a time nothing was issued. The current data are saved as a new
/// draft to review, so the transaction still has to be committed.
pub(crate) async fn finalize_on(
    tx: &mut Transaction<'_, Postgres>,
    db: &PgPool,
    input: &FinalizeDocumentInput,
    actor: Uuid,
    prepared: Option<&PreparedOutput>,
    expected_closure: Option<&common::proto::kompress::document_data::IssueClosure>,
    by: IssuedBy,
) -> Result<Option<Timestamp>> {
    let context = profile_context(tx, &input.profile_name).await?;
    let run = input.document_run_id;
    let draft = lock_latest(tx, &context, run, input.expected_version_number).await?;
    let closure = super::issue::action(tx, &draft, true).await?;
    require_draft(&draft)?;
    if by == IssuedBy::Person {
        super::attached::require_closed(tx, &draft).await?;
    }
    if closure.as_ref().map(|action| &action.rule) != expected_closure {
        return Err(crate::i18n::status(tonic::Code::Aborted, "server-document-rule-changed").into());
    }
    let Some(sources) = super::autogenerate::preserve_reviewed_sources(tx, &context, &draft, actor).await? else {
        return Ok(None);
    };
    let module_text;
    let output = match (by, prepared) {
        (IssuedBy::Person, Some(output)) if output.snapshot_id == draft.id => output,
        (IssuedBy::Module, None) => {
            // The invoice module issues native text in its own transaction.
            let template = read_template(tx, &context, &draft).await?;
            module_text = PreparedOutput::text(&draft, &template)?;
            &module_text
        }
        _ => return Err(crate::i18n::status(tonic::Code::Aborted, "server-document-review-again").into()),
    };
    let finalized_at = mark_finalized(tx, &context, &draft, sources, actor, output).await?;
    if let Some(closure) = closure {
        closure.apply(tx, db, &context, actor, run, finalized_at).await?;
    }
    Ok(Some(finalized_at))
}

async fn mark_finalized(
    tx: &mut Transaction<'_, Postgres>,
    context: &ProfileContext,
    draft: &DocumentDataSnapshotRow,
    sources: Vec<SourceRecord>,
    actor: Uuid,
    output: &PreparedOutput,
) -> Result<Timestamp> {
    let printable = output.printable_pdf.as_ref();
    templates::release(tx, draft.template_version_id).await?;
    let at: jiff_sqlx::Timestamp = sqlx::query_scalar(
        "UPDATE doc_draft_cycles SET finalized_at = CURRENT_TIMESTAMP, issued_sources = $4,
             issued_output = $5, output_sha256 = $6, printable_pdf = $7,
             printable_sha256 = $8, printable_pages = $9, pdf_renderer_version = $10
         WHERE schema_id = $1 AND document_run_id = $2 AND last_revision = $3
           AND finalized_at IS NULL AND discarded_at IS NULL RETURNING finalized_at",
    ).bind(context.schema_id).bind(draft.document_run_id).bind(draft.version_number)
        .bind(serde_json::to_value(sources)?).bind(&output.content).bind(sha256_hex(&output.content))
        .bind(printable.map(|pdf| pdf.content.as_slice())).bind(printable.map(|pdf| sha256_hex(&pdf.content)))
        .bind(printable.map(|pdf| i32::try_from(pdf.pages)).transpose()?).bind(output.compiler.as_deref())
        .fetch_one(&mut **tx).await?;
    // Links to doc_runs pin the issue number, independent of the number of draft saves.
    if draft.document_version == 1 {
        sqlx::query(
            "UPDATE doc_runs SET finalized_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
             WHERE schema_id = $1 AND id = $2",
        ).bind(context.schema_id).bind(draft.document_run_id).execute(&mut **tx).await?;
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

pub(crate) struct PreparedOutput {
    snapshot_id: i64,
    content: Vec<u8>,
    printable_pdf: Option<DocumentPdf>,
    compiler: Option<String>,
}

impl PreparedOutput {
    fn text(snapshot: &DocumentDataSnapshotRow, template: &DocumentTemplateVersionRow) -> Result<Self> {
        if template.format != DocumentFormat::PlainText {
            return Err(Status::failed_precondition("This document requires a prepared PDF").into());
        }
        let text = crate::modules::documents::template::render(&template.source_code, &snapshot.data)?;
        Ok(Self {
            snapshot_id: snapshot.id, content: text.into_bytes(), printable_pdf: None, compiler: None,
        })
    }
}

async fn read_template(
    tx: &mut Transaction<'_, Postgres>,
    context: &ProfileContext,
    snapshot: &DocumentDataSnapshotRow,
) -> Result<DocumentTemplateVersionRow> {
    let template = templates::get_on(tx, snapshot.template_version_id)
        .await?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-138a80aa6486"))?;
    ensure_visible(context, &template)?;
    Ok(template)
}

/// Release the read transaction before starting a compiler. The write transaction
/// then checks the immutable snapshot ID, draft revision, rules and source rows.
async fn prepare_issue(db: &PgPool, input: &FinalizeDocumentInput) -> Result<Option<PreparedOutput>> {
    let mut tx = db.begin().await?;
    let context = profile_context(&mut tx, &input.profile_name).await?;
    let draft = snapshot_on(&mut tx, &context, input.document_run_id, SnapshotSelection::Working)
        .await?.ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-2717993aecde"))?;
    require_version(&draft, input.expected_version_number)?;
    if draft.state == DocumentState::Finalized {
        // Preserve the locked distinction between a closed record and an
        // already-issued revision without rendering either of them again.
        return Ok(None);
    }
    let template = read_template(&mut tx, &context, &draft).await?;
    tx.commit().await?;
    let output = match template.format {
        DocumentFormat::PlainText => {
            let mut output = PreparedOutput::text(&draft, &template)?;
            if let Some(layout) = &template.pdf_layout {
                let text = std::str::from_utf8(&output.content)?;
                let pdf = rendering::render(rendering::Input::Text(text, layout)).await?;
                output.compiler = Some(pdf.renderer_version.clone());
                output.printable_pdf = Some(pdf);
            }
            output
        }
        DocumentFormat::Typst => {
            let data = draft.data.to_string();
            let pdf = rendering::render(rendering::Input::Typst(&template.source_code, &data)).await?;
            PreparedOutput {
                snapshot_id: draft.id, content: pdf.content, printable_pdf: None, compiler: Some(pdf.renderer_version),
            }
        }
    };
    Ok(Some(output))
}

pub async fn get_latest_snapshot_for_run(
    db: &PgPool,
    profile: &str,
    run: i64,
) -> Result<Option<DocumentDataSnapshotRow>> {
    get_snapshot_version_for_run(db, profile, run, None).await
}

pub(super) async fn last_issue(
    db: &PgPool,
    profile: &str,
    run: i64,
) -> Result<Option<DocumentDataSnapshotRow>> {
    let Some(mut issue) = get_latest_snapshot_for_run(db, profile, run).await?
        .filter(|snapshot| snapshot.state == DocumentState::Finalized)
    else { return Ok(None) };
    issue.history.retain(|edition| edition.finalized);
    Ok(Some(issue))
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
    let mut tx = db.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ").execute(&mut *tx).await?;
    let context = profile_context(&mut tx, profile).await?;
    let rows = sqlx::query_as::<_, SnapshotRecord>(
        "SELECT snapshot.id, snapshot.document_run_id,
                CASE WHEN snapshot.version_number = cycle.last_revision
                     THEN COALESCE(cycle.issued_sources, snapshot.source_records)
                     ELSE snapshot.source_records END AS source_records,
                snapshot.template_version_id,
                snapshot.data, snapshot.data_sha256, snapshot.change_kind, snapshot.version_number, snapshot.created_at,
                cycle.document_version, cycle.first_revision, cycle.finalized_at
         FROM doc_runs run
         JOIN LATERAL (
             SELECT last_revision, first_revision, document_version, issued_sources, finalized_at
             FROM doc_draft_cycles
             WHERE schema_id = run.schema_id AND document_run_id = run.id AND discarded_at IS NULL
             ORDER BY (finalized_at IS NOT NULL) DESC, document_version DESC LIMIT 1
         ) cycle ON TRUE
         JOIN doc_snapshots snapshot ON snapshot.schema_id = run.schema_id
           AND snapshot.document_run_id = run.id AND snapshot.version_number = cycle.last_revision
         JOIN doc_versions version ON version.id = snapshot.template_version_id
         JOIN doc_templates template ON template.id = version.template_id
         WHERE run.schema_id = $6 AND ($1::text IS NULL OR template.template_name = $1)
           AND ($2::text IS NULL AND $3::text IS NULL AND $4::bigint IS NULL OR EXISTS (
               SELECT 1 FROM jsonb_array_elements(snapshot.source_records) source
               WHERE ($2::text IS NULL OR source->>'profile_name' = $2)
                 AND ($3::text IS NULL OR source->>'table_name' = $3)
                 AND ($4::bigint IS NULL OR (source->>'record_id')::bigint = $4)))
         ORDER BY COALESCE(cycle.finalized_at, snapshot.created_at) DESC, run.id DESC LIMIT $5",
    )
    .bind(template_name).bind(source_profile).bind(source_table).bind(source_record)
    .bind(limit.clamp(1, 1000)).bind(context.schema_id)
    .fetch_all(&mut *tx).await?;
    let mut result = rows
        .into_iter()
        .map(|row| decode_snapshot(row, &context))
        .collect::<Result<Vec<_>>>()?;
    load_history(&mut tx, &context, &mut result).await?;
    tx.commit().await?;
    Ok(result)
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
                CASE WHEN snapshot.version_number = cycle.last_revision THEN cycle.finalized_at END AS finalized_at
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
}

fn decode_snapshot(
    row: SnapshotRecord,
    context: &ProfileContext,
) -> Result<DocumentDataSnapshotRow> {
    let finalized_at = row.finalized_at.map(|at| at.to_jiff());
    let created = row.created_at.to_jiff();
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
    /// The columns a longer name goes on through, after the source column.
    pub later_column_ids: Vec<i64>,
    pub module_role: Option<crate::capabilities::contracts::ModuleColumnRole>,
}

#[derive(Clone, Copy)]
pub(super) struct SourceColumn {
    pub table: i64,
    pub column: i64,
}

#[derive(Clone, Copy, PartialEq)]
pub(super) enum PathStart {
    ExplicitMapping,
    BoundColumn,
}

// The names of a field are followed once, when it is bound. Only a qualified
// field on its first column continues through its named links. Other paths are
// document structure chosen by the author of an explicit mapping.
pub(super) async fn linked_path(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    path: &str,
    first: SourceColumn,
    origin: PathStart,
) -> Result<Vec<SourceColumn>, Status> {
    use common::alias::{canonical_alias, canonical_table_name};

    let segments = common::typst_contract::path_segments(path)
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
    let start = segments.iter().rposition(|part| part.ends_with("[]")).map_or(0, |i| i + 1);
    let mut route = vec![first];
    let relative = &segments[start..];
    if relative.len() <= 2 {
        return Ok(route);
    }
    let qualified = origin != PathStart::ExplicitMapping || sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM table_definitions t
         JOIN table_definition_columns c ON c.table_definition_id = t.id
         WHERE t.id = $1 AND c.id = $2 AND t.canonical_table_name = $3 AND c.canonical_display_name = $4)",
    )
    .bind(first.table).bind(first.column)
    .bind(canonical_table_name(&relative[0])).bind(canonical_alias(&relative[1]))
    .fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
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
               AND ($5::text IS NULL OR c.display_name = $5)
             WHERE link.source_table_id = $1 AND link.column_id = $2 AND target.deleted = FALSE
               AND (target.schema_id = $4 OR target.is_global = TRUE)",
        )
        .bind(current.table).bind(current.column).bind(canonical_alias(name)).bind(schema)
        .bind((origin == PathStart::BoundColumn).then_some(name))
        .fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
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

/// The columns one field is read through after its bound link, by catalog
/// identity. Renaming any of them changes nothing.
pub(super) struct SourceRoute {
    pub columns: Vec<SourceColumn>,
    /// One of the columns was removed.
    pub lost: bool,
}

pub(super) async fn source_routes(
    connection: &mut sqlx::PgConnection,
    schema: i64,
    version: i64,
) -> Result<std::collections::HashMap<String, SourceRoute>, Status> {
    let steps = sqlx::query_as::<_, (String, Option<i64>, Option<i64>)>(
        "SELECT b.field_path, t.id, c.id FROM doc_bindings b
         CROSS JOIN LATERAL unnest(b.source_column_definition_id || b.later_column_ids) WITH ORDINALITY step(id, place)
         LEFT JOIN (table_definition_columns c JOIN table_definitions t ON t.id = c.table_definition_id AND NOT t.deleted)
           ON c.id = step.id
         WHERE b.schema_id = $1 AND b.template_version_id = $2 AND b.source_column_definition_id IS NOT NULL
         ORDER BY b.ordinal, step.place",
    ).bind(schema).bind(version).fetch_all(connection).await.map_err(crate::error::database)?;
    let mut routes = std::collections::HashMap::new();
    for (path, table, column) in steps {
        let route = routes.entry(path).or_insert_with(|| SourceRoute { columns: Vec::new(), lost: false });
        match (table, column) {
            (Some(table), Some(column)) => route.columns.push(SourceColumn { table, column }),
            _ => route.lost = true,
        }
    }
    Ok(routes)
}

pub(super) async fn lost_column(connection: &mut sqlx::PgConnection, version: i64, attached: bool, field: &str) -> Status {
    let template = sqlx::query_scalar::<_, String>(
        "SELECT t.template_name FROM doc_templates t JOIN doc_versions v ON v.template_id = t.id WHERE v.id = $1",
    ).bind(version).fetch_one(connection).await;
    match template {
        Ok(template) => crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            if attached { "server-document-lost-column" } else { "server-document-lost-source" },
            &[("template", template), ("field", field.to_owned())],
        ),
        Err(error) => crate::error::database(error),
    }
}

// Keep catalog identities inside the profile. The desktop, profile copies and
// blueprints need the current public names, never another profile's IDs.
#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct StoredList {
    pub(super) collection_path: String,
    pub(super) link_column_id: i64,
}

pub(super) async fn stored_lists(
    connection: &mut sqlx::PgConnection,
    schema: i64,
    tables: &TextTemplateAttachment,
) -> Result<sqlx::types::Json<Vec<StoredList>>, Status> {
    let mut links = Vec::with_capacity(tables.lists.len());
    for list in &tables.lists {
        let link_column_id = sqlx::query_scalar(
            "SELECT c.id FROM table_definition_columns c
             JOIN table_definitions t ON t.id = c.table_definition_id
             JOIN table_definition_links l ON l.column_id = c.id
             WHERE (t.schema_id = $1 OR t.is_global) AND t.table_name = $2 AND c.display_name = $3
               AND NOT t.deleted AND c.child_link_column_id IS NULL ORDER BY t.is_global LIMIT 1",
        ).bind(schema).bind(&list.table_name).bind(&list.parent_link)
            .fetch_optional(&mut *connection).await.map_err(crate::error::database)?
            .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-c490d938d980"))?;
        links.push(StoredList { collection_path: list.collection_path.clone(), link_column_id });
    }
    Ok(sqlx::types::Json(links))
}

/// An attachment under its current names. Lists whose link column was removed
/// are kept apart, so the template can still be shown and detached.
pub(super) struct SavedAttachment {
    pub template: String,
    pub tables: TextTemplateAttachment,
    pub lost_lists: Vec<String>,
}

pub(super) async fn attachment(
    connection: &mut sqlx::PgConnection,
    schema: i64,
    version: i64,
) -> Result<Option<TextTemplateAttachment>, Status> {
    let Some(saved) = saved_attachment(connection, schema, version).await? else { return Ok(None) };
    if let Some(list) = saved.lost_lists.first() {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition, "server-document-lost-column",
            &[("template", saved.template), ("field", list.clone())],
        ));
    }
    Ok(Some(saved.tables))
}

pub(super) async fn saved_attachment(
    connection: &mut sqlx::PgConnection,
    schema: i64,
    version: i64,
) -> Result<Option<SavedAttachment>, Status> {
    let Some((template, root_table, sqlx::types::Json(stored))) = sqlx::query_as::<_, (String, String, sqlx::types::Json<Vec<StoredList>>)>(
        "SELECT a.template_name, a.input_table_name, a.existing_tables FROM active_templates a JOIN doc_versions v ON v.template_id = a.template_id
         WHERE a.schema_id = $1 AND v.id = $2 AND a.existing_tables IS NOT NULL",
    ).bind(schema).bind(version).fetch_optional(&mut *connection).await.map_err(crate::error::database)?
    else { return Ok(None) };
    resolve_attachment(connection, schema, template, root_table, stored).await.map(Some)
}

pub(super) async fn resolve_attachment(
    connection: &mut sqlx::PgConnection,
    schema: i64,
    template: String,
    root_table: String,
    stored: Vec<StoredList>,
) -> Result<SavedAttachment, Status> {
    let mut lists = Vec::with_capacity(stored.len());
    let mut lost_lists = Vec::new();
    if !stored.is_empty() {
        let ids = stored.iter().map(|list| list.link_column_id).collect::<Vec<_>>();
        let names = sqlx::query_as::<_, (i64, String, String)>(
            "SELECT c.id, t.table_name, c.display_name FROM table_definition_columns c
             JOIN table_definitions t ON t.id = c.table_definition_id
             WHERE (t.schema_id = $1 OR t.is_global) AND NOT t.deleted AND c.id = ANY($2)",
        ).bind(schema).bind(&ids).fetch_all(connection).await.map_err(crate::error::database)?;
        for list in stored {
            let Some((_, table, link)) = names.iter().find(|row| row.0 == list.link_column_id) else {
                lost_lists.push(list.collection_path);
                continue;
            };
            lists.push(common::proto::kompress::document_data::TextTemplateList {
                collection_path: list.collection_path, table_name: table.clone(), parent_link: link.clone(),
            });
        }
    }
    Ok(SavedAttachment { template, tables: TextTemplateAttachment { root_table, lists }, lost_lists })
}

/// Include empty parent collections even if the template has fields only on their children.
pub(super) async fn bound_tables(db: &PgPool, schema: i64, version: i64) -> Result<Vec<i64>, Status> {
    sqlx::query_scalar(
        "SELECT table_definition_id FROM doc_bindings WHERE schema_id = $1 AND template_version_id = $2
         UNION SELECT c.table_definition_id FROM active_templates a
         CROSS JOIN LATERAL jsonb_to_recordset(a.existing_tables) l(link_column_id BIGINT)
         JOIN table_definition_columns c ON c.id = l.link_column_id
         WHERE a.schema_id = $1 AND a.applied_template_version_id = $2",
    ).bind(schema).bind(version).fetch_all(db).await.map_err(crate::error::database)
}

/// The columns of a table that show a live value through a link: the column, its
/// link, the linked table and the column read there.
pub(super) async fn shown_columns(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
) -> Result<Vec<(i64, i64, i64, i64)>, Status> {
    sqlx::query_as(
        "SELECT p.output_column_id, p.link_column_id, l.linked_table_id, p.source_column_id
         FROM table_definition_link_projections p
         JOIN table_definition_links l ON l.column_id = p.link_column_id
         WHERE l.source_table_id = $1 AND p.mode = $2",
    ).bind(table).bind(common::proto::kompress::table_definition::LinkMode::Lookup as i16)
        .fetch_all(&mut **tx).await.map_err(crate::error::database)
}

/// Replaces a shown column at the start of a route by the link and the column it reads.
/// The link behind a shown column can itself be shown through another one.
pub(super) fn follow_shown(route: &mut Vec<SourceColumn>, shown: &[(i64, i64, i64, i64)]) {
    let table = route[0].table;
    while let Some(&(_, link, linked, source)) = shown.iter().find(|row| row.0 == route[0].column) {
        route.splice(..1, [SourceColumn { table, column: link }, SourceColumn { table: linked, column: source }]);
    }
}

/// The profile, attached template and column that keep one of these columns in place.
pub(super) async fn column_use(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    columns: &[(i64, String)],
) -> Result<Option<(String, String, String)>, Status> {
    let attached = sqlx::query_as::<_, (i64, i64, String, String, sqlx::types::Json<Vec<StoredList>>)>(
        "SELECT a.schema_id, a.template_id, s.name, a.template_name, COALESCE(a.existing_tables, '[]'::jsonb) FROM active_templates a
         JOIN schemas s ON s.id = a.schema_id
         JOIN table_definitions t ON t.id = $1 AND (t.is_global OR t.schema_id = a.schema_id)
         ORDER BY s.name, a.template_name",
    ).bind(table).fetch_all(&mut **tx).await.map_err(crate::error::database)?;
    if let Some((profile, name, column)) = sqlx::query_as::<_, (String, String, String)>(
        "SELECT s.name, a.template_name, c.display_name FROM doc_issue_rules r
         JOIN active_templates a ON a.id = r.enabled_id JOIN schemas s ON s.id = a.schema_id
         JOIN table_definition_columns c ON c.id IN (r.posting_column_id, r.state_column_id, r.link_column_id)
         WHERE c.table_definition_id = $1 AND c.id = ANY($2) LIMIT 1",
    ).bind(table).bind(columns.iter().map(|(id, _)| *id).collect::<Vec<_>>())
        .fetch_optional(&mut **tx).await.map_err(crate::error::database)? {
        return Ok(Some((profile, name, column)));
    }
    let shown = shown_columns(tx, table).await?;
    for (schema, template, profile, name, lists) in attached {
        let mut used = lists.0.iter().map(|list| list.link_column_id).collect::<std::collections::HashSet<_>>();
        // Documents issued from an earlier text still read their own bindings.
        let bindings = sqlx::query_as::<_, (String, i64, i64, Option<i64>, Vec<i64>)>(
            "SELECT b.field_path, b.table_definition_id, b.column_definition_id,
                    b.source_column_definition_id, b.later_column_ids
             FROM doc_bindings b JOIN doc_versions v ON v.id = b.template_version_id
             WHERE b.schema_id = $1 AND v.template_id = $2",
        ).bind(schema).bind(template).fetch_all(&mut **tx).await.map_err(crate::error::database)?;
        for (path, owner, column, source, later) in bindings {
            let read = std::iter::once(column).chain(source).chain(later).collect::<Vec<_>>();
            if source.is_some() && owner == table {
                // A column shown through a link is bound to that link, but the text names it.
                // Another column can have that name by now, so it has to read the same columns.
                let parts = common::typst_contract::path_segments(&path)
                    .map_err(|error| Status::invalid_argument(error.to_string()))?;
                let start = parts.iter().rposition(|part| part.ends_with("[]")).map_or(0, |i| i + 1);
                let names = parts.get(start + 1..).unwrap_or_default();
                for (id, _) in columns.iter().filter(|(_, name)| names.first() == Some(name)) {
                    let mut route = vec![SourceColumn { table, column: *id }];
                    follow_shown(&mut route, &shown);
                    if route.len() + names.len() == read.len() + 1
                        && route.iter().zip(&read).all(|(step, column)| step.column == *column)
                    {
                        used.insert(*id);
                    }
                }
            }
            used.extend(read);
        }
        if let Some((_, column)) = columns.iter().find(|(id, _)| used.contains(id)) {
            return Ok(Some((profile, name, column.clone())));
        }
    }
    Ok(None)
}

pub(crate) async fn store_template_binding(
    tx: &mut Transaction<'_, Postgres>,
    binding: ResolvedTemplateBinding<'_>,
    attached: bool,
) -> Result<(), Status> {
    if binding.source_table_id.is_some() != binding.source_column_id.is_some() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-e4136314fb1f",
        ));
    }
    persist_binding(tx, &binding).await?;
    // The columns of an existing table stay the person's own.
    if attached {
        return Ok(());
    }
    sqlx::query!("UPDATE table_definition_columns SET invoice_template_managed = TRUE WHERE id = $1 AND table_definition_id = $2", binding.column_id, binding.table_id).execute(&mut **tx).await.map_err(crate::error::internal)?;
    Ok(())
}

pub(super) async fn persist_binding(
    tx: &mut Transaction<'_, Postgres>,
    binding: &ResolvedTemplateBinding<'_>,
) -> Result<(), Status> {
    // Explicit source paths participate in preview validation and issuance.
    // A projected scalar has no separate source record and still needs COPIED.
    crate::table_definition::operations::link_column_projection::require_copied_input(
        &mut **tx, binding.column_id, false, binding.field_path,
    ).await?;
    // Each frozen edge captures its own ledger position. Live edges
    // are reviewed with the rest of the draft at issuance.
    let mut link = binding.column_id;
    for column in binding.source_column_id.into_iter().chain(binding.later_column_ids.iter().copied()) {
        let joined = sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM table_definition_links l
             JOIN table_definition_columns c ON c.table_definition_id = l.linked_table_id
             WHERE l.column_id = $1 AND c.id = $2)",
        ).bind(link).bind(column).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if !joined {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument, "server-template-c84faf41eb59",
                &[("v0", binding.field_path.to_owned())],
            ));
        }
        link = column;
    }
    let existing = sqlx::query_as::<_, (i32, i64, i64, Option<i64>, Option<i64>, Vec<i64>, Option<crate::capabilities::contracts::ModuleColumnRole>)>(
        "SELECT ordinal, table_definition_id, column_definition_id, source_table_definition_id,
                source_column_definition_id, later_column_ids, module_role
         FROM doc_bindings WHERE schema_id = $1 AND template_version_id = $2 AND field_path = $3 FOR UPDATE",
    ).bind(binding.schema_id).bind(binding.version_id).bind(binding.field_path)
        .fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    let expected = (
        binding.ordinal,
        binding.table_id,
        binding.column_id,
        binding.source_table_id,
        binding.source_column_id,
        binding.later_column_ids.clone(),
        binding.module_role,
    );
    if let Some(existing) = existing {
        if existing != expected {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-3a439e4b6fbd",
                &[("v0", format!("{}", binding.field_path))],
            ));
        }
    } else {
        sqlx::query(
            "INSERT INTO doc_bindings
               (schema_id, template_version_id, field_path, ordinal, table_definition_id, column_definition_id,
                source_table_definition_id, source_column_definition_id, later_column_ids, module_role)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
        ).bind(binding.schema_id).bind(binding.version_id).bind(binding.field_path).bind(binding.ordinal)
            .bind(binding.table_id).bind(binding.column_id).bind(binding.source_table_id).bind(binding.source_column_id)
            .bind(&binding.later_column_ids).bind(binding.module_role)
            .execute(&mut **tx).await.map_err(crate::error::internal)?;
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
    existing_tables: Option<&TextTemplateAttachment>,
    created_tables: &[i64],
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
            || attachment(tx, schema_id, version_id).await?.as_ref() != existing_tables
        {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-c5009bec0306",
                &[("v0", format!("{}", template_name))],
            ));
        }
        return Ok(());
    }
    let links = match existing_tables {
        Some(tables) => Some(stored_lists(tx, schema_id, tables).await?),
        None => None,
    };
    // Family membership alone is not proof of ownership. A blueprint can reuse
    // a pre-existing table, and a partial copy can omit some family members.
    let generated = if existing_tables.is_none() && created_tables.contains(&root_table_id) {
        sqlx::query_scalar::<_, i64>(
            "SELECT id FROM table_definitions WHERE schema_id = $1
               AND (id = $2 OR root_table_definition_id = $2) AND id = ANY($3) ORDER BY id",
        ).bind(schema_id).bind(root_table_id).bind(created_tables)
            .fetch_all(&mut **tx).await.map_err(crate::error::database)?
    } else {
        Vec::new()
    };
    sqlx::query(
        "INSERT INTO active_templates
           (template_id, applied_template_version_id, template_name, input_table_name,
            root_table_definition_id, schema_id, existing_tables, generated_table_ids)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
    ).bind(template_id).bind(version_id).bind(template_name).bind(input_table_name)
        .bind(root_table_id).bind(schema_id).bind(links)
        .bind(generated)
        .execute(&mut **tx).await.map_err(crate::error::internal)?;
    Ok(())
}
