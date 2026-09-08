use anyhow::Result;
use jiff::Timestamp;
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, Row, Transaction};
use tonic::Status;
use uuid::Uuid;

use common::proto::komp_ac::document_data::SourceRecord;
use super::{DocumentFormat, DocumentTemplateVersionRow, provisioning, templates};

#[derive(Clone, Copy, Debug, Eq, PartialEq, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case")]
pub enum DocumentDataChangeKind {
    Generated,
    UserAdjustment,
}

impl From<DocumentDataChangeKind> for common::proto::komp_ac::document_data::DocumentDataChangeKind {
    fn from(value: DocumentDataChangeKind) -> Self {
        match value {
            DocumentDataChangeKind::Generated => Self::Generated,
            DocumentDataChangeKind::UserAdjustment => Self::UserAdjustment,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DocumentState { Draft, Finalized }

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
    pub archive_id: Option<i64>,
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
    pub rendered_output: Vec<u8>,
    pub renderer_version: String,
    pub finalized_by: Option<Uuid>,
}

#[derive(Clone, Debug)]
pub struct ArchivedDocumentRow {
    pub id: i64,
    pub snapshot: DocumentDataSnapshotRow,
    pub template_version: DocumentTemplateVersionRow,
    pub format: DocumentFormat,
    pub output: Vec<u8>,
    pub output_sha256: String,
    pub finalized_at: Timestamp,
}

pub(crate) struct ProfileContext {
    pub schema_id: i64,
    pub profile_name: String,
    pub format: DocumentFormat,
}

pub(crate) async fn profile_context(tx: &mut Transaction<'_, Postgres>, name: &str) -> Result<ProfileContext> {
    let name = crate::table_definition::operations::post_table_definition::validate_user_profile(name)?;
    let selected = crate::capabilities::for_profile_on(&mut **tx, &name).await?;
    let format = selected.document_format()?.ok_or_else(|| Status::failed_precondition("No document module is enabled for this profile"))?;
    let id = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(&name).fetch_optional(&mut **tx).await?
        .ok_or_else(|| Status::not_found("Document profile was not found"))?;
    Ok(ProfileContext { schema_id: id, profile_name: name, format })
}

pub async fn generate_document(db: &PgPool, input: GeneratedDocumentInput) -> Result<GeneratedDocumentResult> {
    let mut tx = db.begin().await?;
    let context = profile_context(&mut tx, &input.profile_name).await?;
    if input.source_records.len() > 4096 || serde_json::to_vec(&input.source_records)?.len() > 4 * 1024 * 1024 {
        return Err(Status::invalid_argument("A document may reference at most 4096 source records using at most 4 MiB").into());
    }
    let primary = input.source_records.first().ok_or_else(|| Status::invalid_argument("At least one source record is required"))?;
    if input.expected_template_version_id <= 0 { return Err(Status::invalid_argument("An expected template version is required").into()); }
    let enabled = provisioning::qualified(&context.profile_name, "enabled_document_templates");
    let selected: Option<(i64, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT applied_template_version_id, root_table_definition_id FROM {enabled} WHERE lower(btrim(template_name)) = lower(btrim($1)) FOR SHARE",
    ))).bind(input.template_name.trim()).fetch_optional(&mut *tx).await?;
    let (version_id, root_id) = selected.ok_or_else(|| Status::failed_precondition("Template is not enabled for this profile"))?;
    if version_id != input.expected_template_version_id {
        return Err(Status::failed_precondition("The applied template version changed; reload it before saving").into());
    }
    let belongs: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM table_definitions WHERE id = $1 AND schema_id = $2 AND (id = $3 OR root_table_definition_id = $3) AND deleted = FALSE)",
    ).bind(primary.table_def_id).bind(context.schema_id).bind(root_id).fetch_one(&mut *tx).await?;
    if !belongs { return Err(Status::invalid_argument("Primary source must belong to the profile's applied template table family").into()); }
    validate_sources(&mut tx, &context, &input.source_records).await?;
    let template = templates::get_on(&mut tx, version_id).await?.ok_or_else(|| Status::not_found("Template version not found"))?;
    ensure_format(&context, &template)?;
    validate_data(&template, &input.data)?;
    let runs = provisioning::qualified(&context.profile_name, "document_runs");
    let run_id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!("INSERT INTO {runs} (created_by) VALUES ($1) RETURNING id")))
        .bind(input.created_by).fetch_one(&mut *tx).await?;
    let snapshot = insert_snapshot(&mut tx, &context, run_id, 1, version_id, &input.source_records, &input.data, DocumentDataChangeKind::Generated, input.created_by).await?;
    tx.commit().await?;
    Ok(GeneratedDocumentResult { template_version: template, snapshot })
}

pub async fn save_snapshot_version(db: &PgPool, input: DocumentDataSnapshotInput) -> Result<DocumentDataSnapshotRow> {
    let mut tx = db.begin().await?;
    let context = profile_context(&mut tx, &input.profile_name).await?;
    lock_draft(&mut tx, &context, input.document_run_id).await?;
    let previous = snapshot_on(&mut tx, &context, input.document_run_id, None).await?.ok_or_else(|| Status::not_found("Document not found"))?;
    require_version(&previous, input.expected_version_number)?;
    let template = templates::get_on(&mut tx, previous.template_version_id).await?.ok_or_else(|| Status::not_found("Template version not found"))?;
    ensure_format(&context, &template)?;
    validate_data(&template, &input.data)?;
    let next = previous.version_number.checked_add(1).ok_or_else(|| Status::out_of_range("Too many document versions"))?;
    let snapshot = insert_snapshot(&mut tx, &context, input.document_run_id, next, template.id, &previous.source_records, &input.data, DocumentDataChangeKind::UserAdjustment, input.changed_by).await?;
    tx.commit().await?;
    Ok(snapshot)
}

async fn lock_draft(tx: &mut Transaction<'_, Postgres>, context: &ProfileContext, run: i64) -> Result<()> {
    let runs = provisioning::qualified(&context.profile_name, "document_runs");
    let row: Option<(Option<i64>,)> = sqlx::query_as(sqlx::AssertSqlSafe(format!("SELECT archive_id FROM {runs} WHERE id = $1 FOR UPDATE")))
        .bind(run).fetch_optional(&mut **tx).await?;
    match row {
        None => Err(Status::not_found("Document not found").into()),
        Some((Some(_),)) => Err(Status::failed_precondition("Finalized documents cannot be changed or finalized again").into()),
        Some((None,)) => Ok(()),
    }
}

fn require_version(snapshot: &DocumentDataSnapshotRow, expected: i32) -> Result<()> {
    if expected <= 0 || snapshot.version_number != expected {
        return Err(Status::failed_precondition("The document changed; reload the latest version before continuing").into());
    }
    Ok(())
}

fn ensure_format(context: &ProfileContext, template: &DocumentTemplateVersionRow) -> Result<()> {
    if context.format != template.format { return Err(Status::failed_precondition("Template format does not match the profile's document module").into()); }
    Ok(())
}

pub async fn render_text_document(db: &PgPool, profile: &str, run: i64, expected: i32) -> Result<(String, String)> {
    let mut tx = db.begin().await?;
    let context = profile_context(&mut tx, profile).await?;
    if context.format != DocumentFormat::PlainText { return Err(Status::failed_precondition("This profile does not use plain-text documents").into()); }
    let snapshot = snapshot_on(&mut tx, &context, run, None).await?.ok_or_else(|| Status::not_found("Document not found"))?;
    require_version(&snapshot, expected)?;
    let template = templates::get_on(&mut tx, snapshot.template_version_id).await?.ok_or_else(|| Status::not_found("Template not found"))?;
    ensure_format(&context, &template)?;
    let output = crate::modules::documents_text::template::render(&template.source_code, &snapshot.data)?;
    tx.commit().await?;
    Ok((output, snapshot.data_sha256))
}

pub async fn finalize_document(db: &PgPool, input: FinalizeDocumentInput) -> Result<(i64, String)> {
    let mut tx = db.begin().await?;
    let context = profile_context(&mut tx, &input.profile_name).await?;
    lock_draft(&mut tx, &context, input.document_run_id).await?;
    let snapshot = snapshot_on(&mut tx, &context, input.document_run_id, None).await?.ok_or_else(|| Status::not_found("Document not found"))?;
    require_version(&snapshot, input.expected_version_number)?;
    let template = templates::get_on(&mut tx, snapshot.template_version_id).await?.ok_or_else(|| Status::not_found("Template version not found"))?;
    ensure_format(&context, &template)?;
    let output = match context.format {
        DocumentFormat::PlainText => {
            if !input.rendered_output.is_empty() || !input.renderer_version.is_empty() {
                return Err(Status::invalid_argument("Plain-text documents are rendered by the server; do not supply rendered output").into());
            }
            crate::modules::documents_text::template::render(&template.source_code, &snapshot.data)?.into_bytes()
        }
        DocumentFormat::Typst => {
            if input.renderer_version != template.renderer_version {
                return Err(Status::failed_precondition("Use the pinned Typst compiler version to finalize this document").into());
            }
            if !input.rendered_output.starts_with(b"%PDF-") || input.rendered_output.len() > 32 * 1024 * 1024 {
                return Err(Status::invalid_argument("Typst finalization requires PDF output of at most 32 MiB").into());
            }
            input.rendered_output
        }
    };
    let output_hash = sha256_bytes(&output);
    let archive_id: i64 = sqlx::query_scalar(
        r#"INSERT INTO document_archive
              (schema_id, document_run_id, snapshot_id, version_number, template_version_id, format,
               source_records, data, data_sha256, change_kind, snapshot_created_at,
               template_source, template_source_sha256, renderer_version, output, output_sha256, finalized_by)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
           RETURNING id"#,
    ).bind(context.schema_id).bind(snapshot.document_run_id).bind(snapshot.id).bind(snapshot.version_number)
        .bind(template.id).bind(context.format).bind(serde_json::to_value(&snapshot.source_records)?)
        .bind(&snapshot.data).bind(&snapshot.data_sha256).bind(snapshot.change_kind).bind(jiff_sqlx::Timestamp::from(snapshot.created_at))
        .bind(&template.source_code).bind(&template.source_sha256).bind(&template.renderer_version)
        .bind(output).bind(&output_hash).bind(input.finalized_by).fetch_one(&mut *tx).await?;
    let runs = provisioning::qualified(&context.profile_name, "document_runs");
    sqlx::query(sqlx::AssertSqlSafe(format!("UPDATE {runs} SET archive_id = $1, updated_at = CURRENT_TIMESTAMP WHERE id = $2")))
        .bind(archive_id).bind(snapshot.document_run_id).execute(&mut *tx).await?;
    crate::tables_data::changes::record(&mut tx, &context.profile_name, "document_runs", snapshot.document_run_id, crate::tables_data::changes::RowChange::Upsert).await?;
    crate::tables_data::changes::record(&mut tx, &context.profile_name, "document_archive", archive_id, crate::tables_data::changes::RowChange::Upsert).await?;
    tx.commit().await?;
    Ok((archive_id, output_hash))
}

pub async fn get_archived_document(db: &PgPool, profile: &str, id: i64) -> Result<Option<ArchivedDocumentRow>> {
    let mut tx = db.begin().await?;
    let context = profile_context(&mut tx, profile).await?;
    let row = sqlx::query("SELECT * FROM document_archive WHERE id = $1 AND schema_id = $2")
        .bind(id).bind(context.schema_id).fetch_optional(&mut *tx).await?;
    let Some(row) = row else { return Ok(None); };
    let template_id: i64 = row.try_get("template_version_id")?;
    let mut template = templates::get_on(&mut tx, template_id).await?.ok_or_else(|| Status::data_loss("Archived template version is missing"))?;
    ensure_format(&context, &template)?;
    template.source_code = row.try_get("template_source")?;
    template.source_sha256 = row.try_get("template_source_sha256")?;
    template.renderer_version = row.try_get("renderer_version")?;
    let created = row.try_get::<jiff_sqlx::Timestamp, _>("snapshot_created_at")?.to_jiff();
    let archive = ArchivedDocumentRow {
        id, format: row.try_get("format")?, output: row.try_get("output")?, output_sha256: row.try_get("output_sha256")?,
        finalized_at: row.try_get::<jiff_sqlx::Timestamp, _>("finalized_at")?.to_jiff(), template_version: template,
        snapshot: DocumentDataSnapshotRow {
            id: row.try_get("snapshot_id")?, document_run_id: row.try_get("document_run_id")?, schema_id: context.schema_id,
            profile_name: context.profile_name, source_records: serde_json::from_value(row.try_get("source_records")?)?,
            template_version_id: template_id, data: row.try_get("data")?, data_sha256: row.try_get("data_sha256")?,
            change_kind: row.try_get("change_kind")?, version_number: row.try_get("version_number")?,
            created_at: created, updated_at: created, state: DocumentState::Finalized, archive_id: Some(id),
        },
    };
    tx.commit().await?;
    Ok(Some(archive))
}

pub async fn get_latest_snapshot_for_run(db: &PgPool, profile: &str, run: i64) -> Result<Option<DocumentDataSnapshotRow>> {
    get_snapshot_version_for_run(db, profile, run, None).await
}

pub async fn get_snapshot_version_for_run(db: &PgPool, profile: &str, run: i64, version: Option<i32>) -> Result<Option<DocumentDataSnapshotRow>> {
    if run <= 0 || version.is_some_and(|version| version <= 0) { return Err(Status::invalid_argument("Document and version IDs must be positive").into()); }
    let mut tx = db.begin().await?;
    let context = profile_context(&mut tx, profile).await?;
    let snapshot = snapshot_on(&mut tx, &context, run, version).await?;
    tx.commit().await?;
    Ok(snapshot)
}

pub async fn list_documents(db: &PgPool, profile: &str, template_name: Option<&str>, source_profile: Option<&str>, source_table: Option<&str>, limit: i64) -> Result<Vec<DocumentDataSnapshotRow>> {
    let mut tx = db.begin().await?;
    let context = profile_context(&mut tx, profile).await?;
    let snapshots = provisioning::qualified(&context.profile_name, "document_snapshots");
    let runs = provisioning::qualified(&context.profile_name, "document_runs");
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT snapshot.*, run.archive_id FROM {runs} run
           JOIN LATERAL (SELECT * FROM {snapshots} candidate WHERE candidate.document_run_id = run.id ORDER BY version_number DESC LIMIT 1) snapshot ON TRUE
           JOIN document_template_versions version ON version.id = snapshot.template_version_id
           JOIN document_templates template ON template.id = version.template_id
           WHERE ($1::text IS NULL OR template.template_name = $1)
             AND ($2::text IS NULL AND $3::text IS NULL OR EXISTS (
                 SELECT 1 FROM jsonb_array_elements(snapshot.source_records) source
                 WHERE ($2::text IS NULL OR source->>'profile_name' = $2)
                   AND ($3::text IS NULL OR source->>'table_name' = $3)))
           ORDER BY run.updated_at DESC, run.id DESC LIMIT $4"#,
    ))).bind(template_name).bind(source_profile).bind(source_table).bind(limit.clamp(1, 1000)).fetch_all(&mut *tx).await?;
    let result = rows.into_iter().map(|row| decode_snapshot(row, &context)).collect::<Result<_>>()?;
    tx.commit().await?;
    Ok(result)
}

async fn snapshot_on(tx: &mut Transaction<'_, Postgres>, context: &ProfileContext, run: i64, version: Option<i32>) -> Result<Option<DocumentDataSnapshotRow>> {
    let snapshots = provisioning::qualified(&context.profile_name, "document_snapshots");
    let runs = provisioning::qualified(&context.profile_name, "document_runs");
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT snapshot.*, run.archive_id FROM {snapshots} snapshot JOIN {runs} run ON run.id = snapshot.document_run_id WHERE run.id = $1 AND ($2::integer IS NULL OR snapshot.version_number = $2) ORDER BY snapshot.version_number DESC LIMIT 1",
    ))).bind(run).bind(version).fetch_optional(&mut **tx).await?;
    row.map(|row| decode_snapshot(row, context)).transpose()
}

async fn insert_snapshot(tx: &mut Transaction<'_, Postgres>, context: &ProfileContext, run: i64, version: i32, template: i64, sources: &[SourceRecord], data: &Value, change: DocumentDataChangeKind, actor: Option<Uuid>) -> Result<DocumentDataSnapshotRow> {
    let snapshots = provisioning::qualified(&context.profile_name, "document_snapshots");
    let hash = sha256_bytes(&serde_json::to_vec(data)?);
    let snapshot_id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {snapshots} (document_run_id, template_version_id, source_records, data, data_sha256, change_kind, version_number, created_by) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING id",
    ))).bind(run).bind(template).bind(serde_json::to_value(sources)?).bind(data).bind(hash).bind(change).bind(version).bind(actor)
        .fetch_one(&mut **tx).await?;
    let runs = provisioning::qualified(&context.profile_name, "document_runs");
    sqlx::query(sqlx::AssertSqlSafe(format!("UPDATE {runs} SET updated_at = CURRENT_TIMESTAMP WHERE id = $1")))
        .bind(run).execute(&mut **tx).await?;
    crate::tables_data::changes::record(tx, &context.profile_name, "document_runs", run, crate::tables_data::changes::RowChange::Upsert).await?;
    crate::tables_data::changes::record(tx, &context.profile_name, "document_snapshots", snapshot_id, crate::tables_data::changes::RowChange::Upsert).await?;
    snapshot_on(tx, context, run, Some(version)).await?.ok_or_else(|| anyhow::anyhow!("Inserted snapshot not found"))
}

fn decode_snapshot(row: sqlx::postgres::PgRow, context: &ProfileContext) -> Result<DocumentDataSnapshotRow> {
    let archive_id: Option<i64> = row.try_get("archive_id")?;
    let created = row.try_get::<jiff_sqlx::Timestamp, _>("created_at")?.to_jiff();
    Ok(DocumentDataSnapshotRow {
        id: row.try_get("id")?, document_run_id: row.try_get("document_run_id")?, schema_id: context.schema_id,
        profile_name: context.profile_name.clone(), source_records: serde_json::from_value(row.try_get("source_records")?)?,
        template_version_id: row.try_get("template_version_id")?, data: row.try_get("data")?, data_sha256: row.try_get("data_sha256")?,
        change_kind: row.try_get("change_kind")?, version_number: row.try_get("version_number")?,
        created_at: created, updated_at: created, state: if archive_id.is_some() { DocumentState::Finalized } else { DocumentState::Draft }, archive_id,
    })
}

async fn validate_sources(tx: &mut Transaction<'_, Postgres>, context: &ProfileContext, sources: &[SourceRecord]) -> Result<()> {
    let mut sources = sources.iter().collect::<Vec<_>>();
    sources.sort_by_key(|source| (source.table_def_id, source.record_id));
    let mut seen = std::collections::HashSet::new();
    for source in sources {
        if source.table_def_id <= 0 || source.record_id <= 0 || !seen.insert((source.table_def_id, source.record_id)) {
            return Err(Status::invalid_argument("Source records must have positive IDs and must not contain duplicates").into());
        }
        let owner: Option<(String, String)> = sqlx::query_as(
            r#"SELECT profile.name, definition.table_name FROM table_definitions definition
               JOIN schemas profile ON profile.id = definition.schema_id
               WHERE definition.id = $1 AND definition.canonical_table_name = lower(btrim($2))
                 AND profile.name = $3 AND (definition.schema_id = $4 OR definition.is_global = TRUE)
                 AND definition.deleted = FALSE FOR SHARE OF definition"#,
        ).bind(source.table_def_id).bind(&source.table_name).bind(&source.profile_name).bind(context.schema_id)
            .fetch_optional(&mut **tx).await?;
        owner.ok_or_else(|| Status::invalid_argument("Document sources must belong to the document profile or a shared table"))?;
        let qualified = crate::catalog::table_source::load(&mut **tx, source.table_def_id).await?.read_sql();
        let exists = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!("SELECT id FROM {qualified} source_row WHERE id = $1 AND deleted = FALSE FOR SHARE")))
            .bind(source.record_id).fetch_optional(&mut **tx).await?.is_some();
        if !exists { return Err(Status::invalid_argument("A document source record does not exist").into()); }
    }
    Ok(())
}

fn validate_data(template: &DocumentTemplateVersionRow, data: &Value) -> Result<()> {
    if !data.is_object() || serde_json::to_vec(data)?.len() > 16 * 1024 * 1024 {
        return Err(Status::invalid_argument("Document data must be an object of at most 16 MiB").into());
    }
    for path in template.format.fields(&template.source_code)? { validate_field(data, &path)?; }
    if template.format == DocumentFormat::PlainText {
        crate::modules::documents_text::template::render(&template.source_code, data)?;
    }
    Ok(())
}

fn validate_field(data: &Value, path: &str) -> Result<()> {
    let (segment, remaining) = path.split_once('.').map(|(head, tail)| (head, Some(tail))).unwrap_or((path, None));
    let key = segment.strip_suffix("[]").unwrap_or(segment);
    let value = data.get(key).ok_or_else(|| Status::invalid_argument(format!("Document data is missing template field '{path}'")))?;
    if segment.ends_with("[]") {
        let values = value.as_array().ok_or_else(|| Status::invalid_argument(format!("Template collection '{key}' requires an array")))?;
        if let Some(remaining) = remaining { for value in values { validate_field(value, remaining)?; } }
    } else if let Some(remaining) = remaining { validate_field(value, remaining)?; }
    Ok(())
}

pub(crate) fn sha256_bytes(bytes: &[u8]) -> String { format!("{:x}", Sha256::digest(bytes)) }

pub(crate) fn status(error: anyhow::Error) -> Status {
    error.downcast_ref::<Status>().cloned().unwrap_or_else(|| crate::error::internal(error.to_string()))
}
