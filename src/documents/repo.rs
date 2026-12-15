use crate::digest::sha256_hex;
use anyhow::Result;
use jiff::Timestamp;
use serde_json::Value;
use sqlx::{PgPool, Postgres, Transaction};
use tonic::Status;
use uuid::Uuid;

use super::{DocumentFormat, DocumentTemplateVersionRow, templates};
use common::proto::kompress::document_data::SourceRecord;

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
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
    pub state: DocumentState,
    pub finalized_at: Option<Timestamp>,
}

#[derive(Clone, Debug)]
pub struct GeneratedDocumentInput {
    pub profile_name: String,
    pub source_records: Vec<SourceRecord>,
    pub template_name: String,
    pub expected_template_version_id: i64,
    pub data: Value,
    pub created_by: Option<Uuid>,
}

#[derive(Clone, Debug)]
pub struct GeneratedDocumentResult {
    pub template_version: DocumentTemplateVersionRow,
    pub snapshot: DocumentDataSnapshotRow,
}

#[derive(Clone, Debug)]
pub struct DocumentDataSnapshotInput {
    pub profile_name: String,
    pub document_run_id: i64,
    pub expected_version_number: i32,
    pub data: Value,
    pub changed_by: Option<Uuid>,
}

#[derive(Clone, Debug)]
pub struct FinalizeDocumentInput {
    pub profile_name: String,
    pub document_run_id: i64,
    pub expected_version_number: i32,
}

/// A finalized revision with its output, ready for the legal archive.
#[derive(Clone, Debug)]
pub(crate) struct FrozenDocument {
    pub snapshot: DocumentDataSnapshotRow,
    pub template_version: DocumentTemplateVersionRow,
    pub format: DocumentFormat,
    pub output: Vec<u8>,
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

pub async fn generate_document(
    db: &PgPool,
    input: GeneratedDocumentInput,
) -> Result<GeneratedDocumentResult> {
    let mut tx = db.begin().await?;
    let context = profile_context(&mut tx, &input.profile_name).await?;
    validate_source_limits(&input.source_records)?;
    let primary = input
        .source_records
        .first()
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-b76d2a8f96ea"))?;
    let version_id = input.expected_template_version_id;
    let root_id = enabled_root(&mut tx, &context, &input.template_name, version_id).await?;
    let belongs: bool = sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM table_definitions WHERE deleted = FALSE AND id = $1 AND schema_id = $2 AND (id = $3 OR root_table_definition_id = $3)) AS "belongs!""#,
        primary.table_def_id,
        context.schema_id,
        root_id,
    ).fetch_one(&mut *tx).await?;
    if !belongs {
        return Err(
            crate::i18n::status(tonic::Code::InvalidArgument, "server-64b0e1557af2").into(),
        );
    }
    validate_sources(&mut tx, &context, &input.source_records).await?;
    let template = templates::get_on(&mut tx, version_id)
        .await?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-138a80aa6486"))?;
    ensure_format(&context, &template)?;
    validate_data(&template, &input.data)?;
    let run_id: i64 = sqlx::query_scalar!(
        "INSERT INTO doc_runs (created_by, schema_id) VALUES ($1, $2) RETURNING id",
        input.created_by,
        context.schema_id,
    )
    .fetch_one(&mut *tx)
    .await?;
    let snapshot = insert_snapshot(
        &mut tx,
        &context,
        run_id,
        1,
        version_id,
        &input.source_records,
        &input.data,
        DocumentDataChangeKind::Generated,
        input.created_by,
    )
    .await?;
    tx.commit().await?;
    Ok(GeneratedDocumentResult {
        template_version: template,
        snapshot,
    })
}

pub async fn save_snapshot_version(
    db: &PgPool,
    input: DocumentDataSnapshotInput,
) -> Result<DocumentDataSnapshotRow> {
    let mut tx = db.begin().await?;
    let context = profile_context(&mut tx, &input.profile_name).await?;
    lock_draft(&mut tx, &context, input.document_run_id).await?;
    let previous = snapshot_on(&mut tx, &context, input.document_run_id, None)
        .await?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-2717993aecde"))?;
    require_version(&previous, input.expected_version_number)?;
    let template = templates::get_on(&mut tx, previous.template_version_id)
        .await?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-138a80aa6486"))?;
    ensure_format(&context, &template)?;
    validate_data(&template, &input.data)?;
    let next = previous
        .version_number
        .checked_add(1)
        .ok_or_else(|| crate::i18n::status(tonic::Code::OutOfRange, "server-dfca77b4076d"))?;
    let snapshot = insert_snapshot(
        &mut tx,
        &context,
        input.document_run_id,
        next,
        template.id,
        &previous.source_records,
        &input.data,
        DocumentDataChangeKind::UserAdjustment,
        input.changed_by,
    )
    .await?;
    tx.commit().await?;
    Ok(snapshot)
}

async fn lock_draft(
    tx: &mut Transaction<'_, Postgres>,
    context: &ProfileContext,
    run: i64,
) -> Result<()> {
    let row = sqlx::query_scalar!(
        r#"SELECT finalized_at AS "finalized_at: jiff_sqlx::Timestamp" FROM doc_runs WHERE id = $1 AND schema_id = $2 FOR UPDATE"#,
        run,
        context.schema_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    match row {
        None => Err(crate::i18n::status(tonic::Code::NotFound, "server-2717993aecde").into()),
        Some(Some(_)) => {
            Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-2c06c3a6c5f8").into())
        }
        Some(None) => Ok(()),
    }
}

fn require_version(snapshot: &DocumentDataSnapshotRow, expected: i32) -> Result<()> {
    if expected <= 0 || snapshot.version_number != expected {
        return Err(
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-eaf7a715ee6a").into(),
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

pub async fn render_text_document(
    db: &PgPool,
    profile: &str,
    run: i64,
    expected: i32,
) -> Result<(String, String)> {
    let mut tx = db.begin().await?;
    let context = profile_context(&mut tx, profile).await?;
    if context.format != DocumentFormat::PlainText {
        return Err(
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-f10d8f9861e6").into(),
        );
    }
    let snapshot = snapshot_on(&mut tx, &context, run, None)
        .await?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-2717993aecde"))?;
    require_version(&snapshot, expected)?;
    let template = templates::get_on(&mut tx, snapshot.template_version_id)
        .await?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-d35ccdf171cb"))?;
    ensure_format(&context, &template)?;
    let output =
        crate::modules::documents_text::template::render(&template.source_code, &snapshot.data)?;
    tx.commit().await?;
    Ok((output, snapshot.data_sha256))
}

/// Freezes the document at its current revision.
pub async fn finalize_document(db: &PgPool, input: FinalizeDocumentInput) -> Result<Timestamp> {
    let mut tx = db.begin().await?;
    let context = profile_context(&mut tx, &input.profile_name).await?;
    lock_draft(&mut tx, &context, input.document_run_id).await?;
    let snapshot = snapshot_on(&mut tx, &context, input.document_run_id, None)
        .await?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-2717993aecde"))?;
    require_version(&snapshot, input.expected_version_number)?;
    let finalized_at = mark_finalized(&mut tx, &context, input.document_run_id).await?;
    tx.commit().await?;
    Ok(finalized_at)
}

async fn mark_finalized(
    tx: &mut Transaction<'_, Postgres>,
    context: &ProfileContext,
    run: i64,
) -> Result<Timestamp> {
    let finalized_at: jiff_sqlx::Timestamp = sqlx::query_scalar!(
        r#"UPDATE doc_runs SET finalized_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
         WHERE id = $1 AND schema_id = $2 RETURNING finalized_at AS "finalized_at!: jiff_sqlx::Timestamp""#,
        run,
        context.schema_id,
    )
    .fetch_one(&mut **tx)
    .await?;
    Ok(finalized_at.to_jiff())
}

/// The output of the expected revision, finalizing the document first when
/// it is a draft. Plain text is rendered here; Typst output is the caller's
/// PDF, checked against the pinned renderer version. Runs in the caller's
/// transaction so the archive entry and the finalization commit together.
pub(crate) async fn freeze_document(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    run: i64,
    expected: i32,
    rendered_output: Vec<u8>,
    renderer_version: &str,
) -> Result<FrozenDocument> {
    let context = profile_context(tx, profile).await?;
    let finalized = sqlx::query_scalar!(
        r#"SELECT finalized_at AS "finalized_at: jiff_sqlx::Timestamp" FROM doc_runs WHERE id = $1 AND schema_id = $2 FOR UPDATE"#,
        run,
        context.schema_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(finalized) = finalized else {
        return Err(crate::i18n::status(tonic::Code::NotFound, "server-2717993aecde").into());
    };
    let mut snapshot = snapshot_on(tx, &context, run, None)
        .await?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-2717993aecde"))?;
    require_version(&snapshot, expected)?;
    let template = templates::get_on(tx, snapshot.template_version_id)
        .await?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-138a80aa6486"))?;
    ensure_format(&context, &template)?;
    let output = match context.format {
        DocumentFormat::PlainText => {
            if !rendered_output.is_empty() || !renderer_version.is_empty() {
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
            if renderer_version != template.renderer_version {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-b743e2e42990",
                )
                .into());
            }
            if !rendered_output.starts_with(b"%PDF-") || rendered_output.len() > 32 * 1024 * 1024 {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-ca51195c613f",
                )
                .into());
            }
            rendered_output
        }
    };
    let finalized_at = match finalized {
        Some(at) => at.to_jiff(),
        None => mark_finalized(tx, &context, run).await?,
    };
    snapshot.state = DocumentState::Finalized;
    snapshot.finalized_at = Some(finalized_at);
    Ok(FrozenDocument {
        snapshot,
        template_version: template,
        format: context.format,
        output,
    })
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
    let context = profile_context(&mut tx, profile).await?;
    let snapshot = snapshot_on(&mut tx, &context, run, version).await?;
    tx.commit().await?;
    Ok(snapshot)
}

pub async fn list_documents(
    db: &PgPool,
    profile: &str,
    template_name: Option<&str>,
    source_profile: Option<&str>,
    source_table: Option<&str>,
    limit: i64,
) -> Result<Vec<DocumentDataSnapshotRow>> {
    let mut tx = db.begin().await?;
    let context = profile_context(&mut tx, profile).await?;
    let rows = sqlx::query_as!(
        SnapshotRecord,
        r#"SELECT snapshot.id, snapshot.document_run_id, snapshot.source_records, snapshot.template_version_id,
                  snapshot.data, snapshot.data_sha256, snapshot.change_kind AS "change_kind: DocumentDataChangeKind",
                  snapshot.version_number, snapshot.created_at AS "created_at: jiff_sqlx::Timestamp",
                  run.finalized_at AS "finalized_at: jiff_sqlx::Timestamp"
           FROM doc_runs run
           JOIN LATERAL (SELECT * FROM doc_snapshots candidate WHERE candidate.schema_id = run.schema_id AND candidate.document_run_id = run.id ORDER BY version_number DESC LIMIT 1) snapshot ON TRUE
           JOIN doc_versions version ON version.id = snapshot.template_version_id
           JOIN doc_templates template ON template.id = version.template_id
           WHERE run.schema_id = $5 AND ($1::text IS NULL OR template.template_name = $1)
             AND ($2::text IS NULL AND $3::text IS NULL OR EXISTS (
                 SELECT 1 FROM jsonb_array_elements(snapshot.source_records) source
                 WHERE ($2::text IS NULL OR source->>'profile_name' = $2)
                   AND ($3::text IS NULL OR source->>'table_name' = $3)))
           ORDER BY run.updated_at DESC, run.id DESC LIMIT $4"#,
        template_name, source_profile, source_table, limit.clamp(1, 1000), context.schema_id,
    ).fetch_all(&mut *tx).await?;
    let result = rows
        .into_iter()
        .map(|row| decode_snapshot(row, &context))
        .collect::<Result<_>>()?;
    tx.commit().await?;
    Ok(result)
}

pub(super) async fn snapshot_on(
    tx: &mut Transaction<'_, Postgres>,
    context: &ProfileContext,
    run: i64,
    version: Option<i32>,
) -> Result<Option<DocumentDataSnapshotRow>> {
    let row = sqlx::query_as!(
        SnapshotRecord,
        r#"SELECT snapshot.id, snapshot.document_run_id, snapshot.source_records, snapshot.template_version_id,
                  snapshot.data, snapshot.data_sha256, snapshot.change_kind AS "change_kind: DocumentDataChangeKind",
                  snapshot.version_number, snapshot.created_at AS "created_at: jiff_sqlx::Timestamp",
                  run.finalized_at AS "finalized_at: jiff_sqlx::Timestamp"
           FROM doc_snapshots snapshot
           JOIN doc_runs run ON run.id = snapshot.document_run_id AND run.schema_id = snapshot.schema_id
           WHERE run.schema_id = $3 AND run.id = $1 AND ($2::integer IS NULL OR snapshot.version_number = $2)
           ORDER BY snapshot.version_number DESC LIMIT 1"#,
        run,
        version,
        context.schema_id,
    ).fetch_optional(&mut **tx).await?;
    row.map(|row| decode_snapshot(row, context)).transpose()
}

pub(super) async fn insert_snapshot(
    tx: &mut Transaction<'_, Postgres>,
    context: &ProfileContext,
    run: i64,
    version: i32,
    template: i64,
    sources: &[SourceRecord],
    data: &Value,
    change: DocumentDataChangeKind,
    actor: Option<Uuid>,
) -> Result<DocumentDataSnapshotRow> {
    let hash = sha256_hex(&serde_json::to_vec(data)?);
    let _: i64 = sqlx::query_scalar!(
        "INSERT INTO doc_snapshots (document_run_id, template_version_id, source_records, data, data_sha256, change_kind, version_number, created_by, schema_id) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) RETURNING id",
        run, template, serde_json::to_value(sources)?, data, hash,
        change as _, version, actor, context.schema_id,
    )
        .fetch_one(&mut **tx).await?;
    sqlx::query!(
        "UPDATE doc_runs SET updated_at = CURRENT_TIMESTAMP WHERE id = $1 AND schema_id = $2",
        run,
        context.schema_id,
    )
    .execute(&mut **tx)
    .await?;
    snapshot_on(tx, context, run, Some(version))
        .await?
        .ok_or_else(|| anyhow::anyhow!("Inserted snapshot not found"))
}

struct SnapshotRecord {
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

async fn validate_sources(
    tx: &mut Transaction<'_, Postgres>,
    context: &ProfileContext,
    sources: &[SourceRecord],
) -> Result<()> {
    let mut sources = sources.iter().collect::<Vec<_>>();
    sources.sort_by_key(|source| (source.table_def_id, source.record_id));
    let mut seen = std::collections::HashSet::new();
    for source in sources {
        if source.table_def_id <= 0
            || source.record_id <= 0
            || !seen.insert((source.table_def_id, source.record_id))
        {
            return Err(
                crate::i18n::status(tonic::Code::InvalidArgument, "server-57d4f5dfa7bf").into(),
            );
        }
        let owner = sqlx::query_scalar!(
            r#"SELECT definition.id FROM table_definitions definition
               JOIN schemas profile ON profile.id = definition.schema_id
               WHERE definition.deleted = FALSE
                 AND definition.id = $1 AND definition.canonical_table_name = lower(btrim($2))
                 AND profile.name = $3 AND (definition.schema_id = $4 OR definition.is_global = TRUE)
                 FOR SHARE OF definition"#,
            source.table_def_id, &source.table_name, &source.profile_name, context.schema_id,
        )
            .fetch_optional(&mut **tx).await?;
        owner.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-a62a418b41b5")
        })?;
        let qualified = crate::catalog::shared::table_source::load(&mut **tx, source.table_def_id)
            .await?
            .read_sql();
        let exists = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
            "SELECT id FROM {qualified} source_row WHERE id = $1 AND deleted = FALSE FOR SHARE"
        )))
        .bind(source.record_id)
        .fetch_optional(&mut **tx)
        .await?
        .is_some();
        if !exists {
            return Err(
                crate::i18n::status(tonic::Code::InvalidArgument, "server-46ac361f49a7").into(),
            );
        }
    }
    Ok(())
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

#[derive(Clone, Copy)]
pub(super) struct SourceColumn {
    pub table: i64,
    pub column: i64,
}

// A binding identifies the first source column by ID. Only a qualified field
// on that source continues through its named links. Other paths are document
// structure chosen by the author of an explicit mapping.
pub(super) async fn linked_path(
    tx: &mut Transaction<'_, Postgres>,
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
             WHERE link.source_table_id = $1 AND link.column_id = $2 AND target.deleted = FALSE
               AND (target.schema_id = $4 OR target.is_global = TRUE)",
        )
        .bind(current.table).bind(current.column).bind(canonical_alias(name)).bind(schema)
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
        let route = linked_path(tx, binding.schema_id, binding.field_path, SourceColumn { table, column }).await?;
        for source in route {
            crate::table_definition::operations::link_column_projection::validate_ledger_input(
                &mut **tx, source.column, true,
            ).await?;
        }
    }
    crate::table_definition::operations::link_column_projection::require_copied_input(
        &mut **tx, binding.column_id, binding.source_table_id.is_some(), binding.field_path,
    ).await?;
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
    sqlx::query!("UPDATE table_definition_columns SET invoice_template_managed = TRUE WHERE id = $1 AND table_definition_id = $2", binding.column_id, binding.table_id).execute(&mut **tx).await.map_err(crate::error::internal)?;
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
