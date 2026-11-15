use crate::digest::sha256_hex;
use anyhow::Result;
use jiff::Timestamp;
use serde_json::Value;
use sqlx::{PgPool, Postgres, Row, Transaction};
use tonic::Status;
use uuid::Uuid;

use super::{DocumentFormat, DocumentTemplateVersionRow, templates};
use common::proto::komp_ac::document_data::SourceRecord;

#[derive(Clone, Copy, Debug, Eq, PartialEq, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case")]
pub enum DocumentDataChangeKind {
    Generated,
    UserAdjustment,
}

impl From<DocumentDataChangeKind>
    for common::proto::komp_ac::document_data::DocumentDataChangeKind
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
    let id = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(&name)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-5fc2b18cb67e"))?;
    Ok(ProfileContext {
        schema_id: id,
        profile_name: name,
        format,
    })
}

pub async fn generate_document(
    db: &PgPool,
    input: GeneratedDocumentInput,
) -> Result<GeneratedDocumentResult> {
    let mut tx = db.begin().await?;
    let context = profile_context(&mut tx, &input.profile_name).await?;
    if input.source_records.len() > 4096
        || serde_json::to_vec(&input.source_records)?.len() > 4 * 1024 * 1024
    {
        return Err(
            crate::i18n::status(tonic::Code::InvalidArgument, "server-6b84561c0fdc").into(),
        );
    }
    let primary = input
        .source_records
        .first()
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-b76d2a8f96ea"))?;
    if input.expected_template_version_id <= 0 {
        return Err(
            crate::i18n::status(tonic::Code::InvalidArgument, "server-18a8417bf4b0").into(),
        );
    }
    let selected: Option<(i64, i64)> = sqlx::query_as(
        "SELECT applied_template_version_id, root_table_definition_id FROM active_templates WHERE schema_id = $2 AND lower(btrim(template_name)) = lower(btrim($1)) FOR SHARE",
    ).bind(input.template_name.trim()).bind(context.schema_id).fetch_optional(&mut *tx).await?;
    let (version_id, root_id) = selected.ok_or_else(|| {
        crate::i18n::status(tonic::Code::FailedPrecondition, "server-5ae78ac553a4")
    })?;
    if version_id != input.expected_template_version_id {
        return Err(
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-974d13f37c62").into(),
        );
    }
    let belongs: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM table_definitions WHERE id = $1 AND schema_id = $2 AND (id = $3 OR root_table_definition_id = $3) AND deleted = FALSE)",
    ).bind(primary.table_def_id).bind(context.schema_id).bind(root_id).fetch_one(&mut *tx).await?;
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
    let run_id: i64 = sqlx::query_scalar(
        "INSERT INTO doc_runs (created_by, schema_id) VALUES ($1, $2) RETURNING id",
    )
    .bind(input.created_by)
    .bind(context.schema_id)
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
    let row: Option<(Option<jiff_sqlx::Timestamp>,)> = sqlx::query_as(
        "SELECT finalized_at FROM doc_runs WHERE id = $1 AND schema_id = $2 FOR UPDATE",
    )
    .bind(run)
    .bind(context.schema_id)
    .fetch_optional(&mut **tx)
    .await?;
    match row {
        None => Err(crate::i18n::status(tonic::Code::NotFound, "server-2717993aecde").into()),
        Some((Some(_),)) => {
            Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-2c06c3a6c5f8").into())
        }
        Some((None,)) => Ok(()),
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

fn ensure_format(context: &ProfileContext, template: &DocumentTemplateVersionRow) -> Result<()> {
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
    let finalized_at: jiff_sqlx::Timestamp = sqlx::query_scalar(
        "UPDATE doc_runs SET finalized_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
         WHERE id = $1 AND schema_id = $2 RETURNING finalized_at",
    )
    .bind(run)
    .bind(context.schema_id)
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
    let finalized: Option<(Option<jiff_sqlx::Timestamp>,)> = sqlx::query_as(
        "SELECT finalized_at FROM doc_runs WHERE id = $1 AND schema_id = $2 FOR UPDATE",
    )
    .bind(run)
    .bind(context.schema_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some((finalized,)) = finalized else {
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
    let rows = sqlx::query(
        r#"SELECT snapshot.*, run.finalized_at FROM doc_runs run
           JOIN LATERAL (SELECT * FROM doc_snapshots candidate WHERE candidate.schema_id = run.schema_id AND candidate.document_run_id = run.id ORDER BY version_number DESC LIMIT 1) snapshot ON TRUE
           JOIN doc_versions version ON version.id = snapshot.template_version_id
           JOIN doc_templates template ON template.id = version.template_id
           WHERE run.schema_id = $5 AND ($1::text IS NULL OR template.template_name = $1)
             AND ($2::text IS NULL AND $3::text IS NULL OR EXISTS (
                 SELECT 1 FROM jsonb_array_elements(snapshot.source_records) source
                 WHERE ($2::text IS NULL OR source->>'profile_name' = $2)
                   AND ($3::text IS NULL OR source->>'table_name' = $3)))
           ORDER BY run.updated_at DESC, run.id DESC LIMIT $4"#,
    ).bind(template_name).bind(source_profile).bind(source_table).bind(limit.clamp(1, 1000)).bind(context.schema_id).fetch_all(&mut *tx).await?;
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
    let row = sqlx::query(
        "SELECT snapshot.*, run.finalized_at FROM doc_snapshots snapshot JOIN doc_runs run ON run.id = snapshot.document_run_id AND run.schema_id = snapshot.schema_id WHERE run.schema_id = $3 AND run.id = $1 AND ($2::integer IS NULL OR snapshot.version_number = $2) ORDER BY snapshot.version_number DESC LIMIT 1",
    ).bind(run).bind(version).bind(context.schema_id).fetch_optional(&mut **tx).await?;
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
    let _: i64 = sqlx::query_scalar(
        "INSERT INTO doc_snapshots (document_run_id, template_version_id, source_records, data, data_sha256, change_kind, version_number, created_by, schema_id) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) RETURNING id",
    ).bind(run).bind(template).bind(serde_json::to_value(sources)?).bind(data).bind(hash).bind(change).bind(version).bind(actor).bind(context.schema_id)
        .fetch_one(&mut **tx).await?;
    sqlx::query(
        "UPDATE doc_runs SET updated_at = CURRENT_TIMESTAMP WHERE id = $1 AND schema_id = $2",
    )
    .bind(run)
    .bind(context.schema_id)
    .execute(&mut **tx)
    .await?;
    snapshot_on(tx, context, run, Some(version))
        .await?
        .ok_or_else(|| anyhow::anyhow!("Inserted snapshot not found"))
}

fn decode_snapshot(
    row: sqlx::postgres::PgRow,
    context: &ProfileContext,
) -> Result<DocumentDataSnapshotRow> {
    let finalized_at = row
        .try_get::<Option<jiff_sqlx::Timestamp>, _>("finalized_at")?
        .map(|at| at.to_jiff());
    let created = row
        .try_get::<jiff_sqlx::Timestamp, _>("created_at")?
        .to_jiff();
    Ok(DocumentDataSnapshotRow {
        id: row.try_get("id")?,
        document_run_id: row.try_get("document_run_id")?,
        schema_id: context.schema_id,
        profile_name: context.profile_name.clone(),
        source_records: serde_json::from_value(row.try_get("source_records")?)?,
        template_version_id: row.try_get("template_version_id")?,
        data: row.try_get("data")?,
        data_sha256: row.try_get("data_sha256")?,
        change_kind: row.try_get("change_kind")?,
        version_number: row.try_get("version_number")?,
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
        let owner: Option<(String, String)> = sqlx::query_as(
            r#"SELECT profile.name, definition.table_name FROM table_definitions definition
               JOIN schemas profile ON profile.id = definition.schema_id
               WHERE definition.id = $1 AND definition.canonical_table_name = lower(btrim($2))
                 AND profile.name = $3 AND (definition.schema_id = $4 OR definition.is_global = TRUE)
                 AND definition.deleted = FALSE FOR SHARE OF definition"#,
        ).bind(source.table_def_id).bind(&source.table_name).bind(&source.profile_name).bind(context.schema_id)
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
        validate_field(data, &path)?;
    }
    if template.format == DocumentFormat::PlainText {
        crate::modules::documents_text::template::render(&template.source_code, data)?;
    }
    Ok(())
}

fn validate_field(data: &Value, path: &str) -> Result<()> {
    let (segment, remaining) = path
        .split_once('.')
        .map(|(head, tail)| (head, Some(tail)))
        .unwrap_or((path, None));
    let key = segment.strip_suffix("[]").unwrap_or(segment);
    let value = data.get(key).ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-ac771a1d80f8",
            &[("v0", format!("{}", path))],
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
        if let Some(remaining) = remaining {
            for value in values {
                validate_field(value, remaining)?;
            }
        }
    } else if let Some(remaining) = remaining {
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
    if let Some(source_column) = binding.source_column_id {
        crate::table_definition::operations::link_column_projection::validate_ledger_input(
            &mut **tx, source_column, true,
        ).await?;
    }
    crate::table_definition::operations::link_column_projection::require_copied_input(
        &mut **tx, binding.column_id, binding.source_table_id.is_some(), binding.field_path,
    ).await?;
    let existing = sqlx::query_as::<_, (i32, i64, i64, Option<i64>, Option<i64>, Option<crate::capabilities::contracts::ModuleColumnRole>)>(
        "SELECT ordinal, table_definition_id, column_definition_id, source_table_definition_id, source_column_definition_id, module_role FROM doc_bindings WHERE schema_id = $1 AND template_version_id = $2 AND field_path = $3 FOR UPDATE",
    ).bind(binding.schema_id).bind(binding.version_id).bind(binding.field_path)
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
        if existing != expected {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-3a439e4b6fbd",
                &[("v0", format!("{}", binding.field_path))],
            ));
        }
    } else {
        sqlx::query(
            r#"INSERT INTO doc_bindings
               (schema_id, template_version_id, field_path, ordinal, table_definition_id,
                column_definition_id, source_table_definition_id, source_column_definition_id, module_role)
               VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)"#,
        ).bind(binding.schema_id).bind(binding.version_id).bind(binding.field_path).bind(binding.ordinal)
            .bind(binding.table_id).bind(binding.column_id).bind(binding.source_table_id).bind(binding.source_column_id)
            .bind(binding.module_role).execute(&mut **tx).await.map_err(crate::error::internal)?;
    }
    sqlx::query("UPDATE table_definition_columns SET invoice_template_managed = TRUE WHERE id = $1 AND table_definition_id = $2")
        .bind(binding.column_id).bind(binding.table_id).execute(&mut **tx).await.map_err(crate::error::internal)?;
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
    let existing = sqlx::query_as::<_, (i64, i64, String, i64)>(
        "SELECT template_id, applied_template_version_id, input_table_name, root_table_definition_id FROM active_templates WHERE schema_id = $1 AND lower(btrim(template_name)) = lower(btrim($2)) FOR UPDATE",
    ).bind(schema_id).bind(template_name).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    if let Some(existing) = existing {
        if existing
            != (
                template_id,
                version_id,
                input_table_name.to_owned(),
                root_table_id,
            )
        {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-c5009bec0306",
                &[("v0", format!("{}", template_name))],
            ));
        }
        return Ok(());
    }
    sqlx::query(
        r#"INSERT INTO active_templates
           (template_id, applied_template_version_id, template_name, input_table_name, root_table_definition_id, schema_id)
           VALUES ($1, $2, $3, $4, $5, $6)"#,
    ).bind(template_id).bind(version_id).bind(template_name).bind(input_table_name).bind(root_table_id).bind(schema_id)
        .execute(&mut **tx).await.map_err(crate::error::internal)?;
    Ok(())
}
