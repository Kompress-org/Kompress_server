use anyhow::{Result, bail};
use jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Row};
use uuid::Uuid;

pub const DEFAULT_VERSION_WINDOW_MINUTES: i64 = 10;

macro_rules! snapshot_select_sql {
    ($prefix:literal) => {
        concat!(
            $prefix,
            " id,
              document_run_id,
              schema_id,
              source_records,
              template_version_id,
              data,
              data_sha256,
              change_kind,
              created_by,
              updated_by,
              version_number,
              created_at,
              updated_at,
              sealed_at"
        )
    };
    ($prefix:literal $suffix:literal) => {
        concat!(
            $prefix,
            " id,
              document_run_id,
              schema_id,
              source_records,
              template_version_id,
              data,
              data_sha256,
              change_kind,
              created_by,
              updated_by,
              version_number,
              created_at,
              updated_at,
              sealed_at",
            $suffix
        )
    };
}

#[derive(Debug, Clone)]
pub struct DocumentDataRunInput {
    pub schema_id: i64,
    pub created_by: Option<Uuid>,
}

#[derive(Debug, Clone)]
pub struct DocumentDataRunRow {
    pub id: i64,
    pub schema_id: i64,
    pub created_by: Option<Uuid>,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

#[derive(Debug, Clone)]
pub struct DocumentDataSnapshotInput {
    pub document_run_id: i64,
    pub schema_id: i64,
    pub source_records: Value,
    pub template_version_id: i64,
    pub data: Value,
    pub change_kind: DocumentDataChangeKind,
    pub changed_by: Option<Uuid>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DocumentDataChangeKind {
    Generated,
    UserAdjustment,
}

impl DocumentDataChangeKind {
    fn as_str(self) -> &'static str {
        match self {
            DocumentDataChangeKind::Generated => "generated",
            DocumentDataChangeKind::UserAdjustment => "user_adjustment",
        }
    }
}

#[derive(Debug, Clone)]
pub struct DocumentDataSnapshotRow {
    pub id: i64,
    pub document_run_id: i64,
    pub schema_id: i64,
    pub source_records: Value,
    pub template_version_id: i64,
    pub data: Value,
    pub data_sha256: String,
    pub change_kind: String,
    pub created_by: Option<Uuid>,
    pub updated_by: Option<Uuid>,
    pub version_number: i32,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
    pub sealed_at: Option<Timestamp>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotSaveAction {
    Created,
    Updated,
}

#[derive(Debug, Clone)]
pub struct SnapshotSaveResult {
    pub action: SnapshotSaveAction,
    pub snapshot: DocumentDataSnapshotRow,
}

#[derive(Debug, Clone)]
pub struct TypstTemplateVersionInput {
    pub schema_id: i64,
    pub template_name: String,
    pub source_code: String,
    pub typst_compiler_version: String,
    pub created_by: Option<Uuid>,
}

#[derive(Debug, Clone)]
pub struct TypstTemplateVersionRow {
    pub id: i64,
    pub schema_id: i64,
    pub template_name: String,
    pub version: i32,
    pub source_code: String,
    pub source_sha256: String,
    pub typst_compiler_version: String,
    pub created_by: Option<Uuid>,
    pub created_at: Timestamp,
}

pub async fn register_typst_template_version(
    db: &PgPool,
    input: TypstTemplateVersionInput,
) -> Result<TypstTemplateVersionRow> {
    let template_name = input.template_name.trim();
    if template_name.is_empty() {
        bail!("template_name is required");
    }
    if input.source_code.is_empty() {
        bail!("Typst source is required");
    }
    let typst_compiler_version = input.typst_compiler_version.trim();
    if typst_compiler_version.is_empty() {
        bail!("Typst compiler version is required");
    }
    let source_sha256 = sha256_bytes(input.source_code.as_bytes());

    let mut tx = db.begin().await?;
    sqlx::query(
        r#"SELECT pg_advisory_xact_lock(
               hashtextextended($1::TEXT || ':' || lower(btrim($2)), 0)
           )"#,
    )
    .bind(input.schema_id)
    .bind(template_name)
    .execute(&mut *tx)
    .await?;

    let latest = sqlx::query(
        r#"
        SELECT id, schema_id, template_name, version, source_code, source_sha256,
               typst_compiler_version, created_by, created_at
        FROM typst_template_versions
        WHERE schema_id = $1
          AND canonical_template_name = lower(btrim($2))
        ORDER BY version DESC
        LIMIT 1
        "#,
    )
    .bind(input.schema_id)
    .bind(template_name)
    .fetch_optional(&mut *tx)
    .await?;

    if let Some(row) = latest.as_ref()
        && row.get::<String, _>("source_sha256") == source_sha256
        && row.get::<String, _>("source_code") == input.source_code
        && row.get::<String, _>("typst_compiler_version") == typst_compiler_version
    {
        let result = row_to_template_version(latest.expect("latest row exists"));
        tx.commit().await?;
        return Ok(result);
    }

    let next_version = latest
        .as_ref()
        .map(|row| row.get::<i32, _>("version") + 1)
        .unwrap_or(1);
    let row = sqlx::query(
        r#"
        INSERT INTO typst_template_versions (
            schema_id, template_name, version, source_code, source_sha256,
            typst_compiler_version, created_by
        )
        VALUES ($1, btrim($2), $3, $4, $5, btrim($6), $7)
        RETURNING id, schema_id, template_name, version, source_code, source_sha256,
                  typst_compiler_version, created_by, created_at
        "#,
    )
    .bind(input.schema_id)
    .bind(template_name)
    .bind(next_version)
    .bind(input.source_code)
    .bind(source_sha256)
    .bind(typst_compiler_version)
    .bind(input.created_by)
    .fetch_one(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(row_to_template_version(row))
}

pub async fn get_typst_template_version(
    db: &PgPool,
    id: i64,
) -> Result<Option<TypstTemplateVersionRow>> {
    let row = sqlx::query(
        r#"
        SELECT id, schema_id, template_name, version, source_code, source_sha256,
               typst_compiler_version, created_by, created_at
        FROM typst_template_versions
        WHERE id = $1
        "#,
    )
    .bind(id)
    .fetch_optional(db)
    .await?;
    Ok(row.map(row_to_template_version))
}

pub async fn create_run(db: &PgPool, input: DocumentDataRunInput) -> Result<DocumentDataRunRow> {
    let row = sqlx::query(
        r#"
        INSERT INTO document_data_runs (schema_id, created_by)
        VALUES ($1, $2)
        RETURNING id, schema_id, created_by, created_at, updated_at
        "#,
    )
    .bind(input.schema_id)
    .bind(input.created_by)
    .fetch_one(db)
    .await?;

    Ok(row_to_run(row))
}

pub async fn save_snapshot_version(
    db: &PgPool,
    input: DocumentDataSnapshotInput,
) -> Result<SnapshotSaveResult> {
    save_snapshot_version_with_window(db, input, DEFAULT_VERSION_WINDOW_MINUTES).await
}

pub async fn save_snapshot_version_with_window(
    db: &PgPool,
    input: DocumentDataSnapshotInput,
    window_minutes: i64,
) -> Result<SnapshotSaveResult> {
    if !matches!(&input.source_records, Value::Array(records) if !records.is_empty()) {
        bail!("At least one source record is required");
    }
    let data_sha256 = sha256_json(&input.data)?;
    let mut tx = db.begin().await?;

    let latest = sqlx::query(
        r#"
        SELECT
            id,
            document_run_id,
            schema_id,
            source_records,
            template_version_id,
            data,
            data_sha256,
            change_kind,
            created_by,
            updated_by,
            version_number,
            created_at,
            updated_at,
            sealed_at
        FROM document_data_snapshots
        WHERE document_run_id = $1
        ORDER BY version_number DESC
        LIMIT 1
        FOR UPDATE
        "#,
    )
    .bind(input.document_run_id)
    .fetch_optional(&mut *tx)
    .await?;

    if input.change_kind == DocumentDataChangeKind::Generated && latest.is_some() {
        bail!("A generated document run cannot be generated again");
    }

    let can_update_latest = latest
        .as_ref()
        .map(|row| {
            let sealed_at: Option<jiff_sqlx::Timestamp> = row.get("sealed_at");
            let change_kind: String = row.get("change_kind");
            let updated_at: jiff_sqlx::Timestamp = row.get("updated_at");
            sealed_at.is_none()
                && change_kind == DocumentDataChangeKind::UserAdjustment.as_str()
                && input.change_kind == DocumentDataChangeKind::UserAdjustment
                && Timestamp::now().duration_since(updated_at.to_jiff())
                    <= SignedDuration::from_mins(window_minutes)
        })
        .unwrap_or(false);

    let (action, snapshot) = if can_update_latest {
        let latest_id: i64 = latest.as_ref().map(|row| row.get("id")).unwrap_or_default();
        let row = sqlx::query(snapshot_select_sql!(
            r#"
            UPDATE document_data_snapshots
            SET
                schema_id = $2,
                source_records = $3,
                data = $4,
                data_sha256 = $5,
                change_kind = $6,
                updated_by = $7,
                updated_at = CURRENT_TIMESTAMP
            WHERE id = $1
            RETURNING
            "#
        ))
        .bind(latest_id)
        .bind(input.schema_id)
        .bind(input.source_records)
        .bind(input.data)
        .bind(data_sha256)
        .bind(input.change_kind.as_str())
        .bind(input.changed_by)
        .fetch_one(&mut *tx)
        .await?;
        (SnapshotSaveAction::Updated, row_to_snapshot(row))
    } else {
        let next_version = latest
            .as_ref()
            .map(|row| row.get::<i32, _>("version_number") + 1)
            .unwrap_or(1);
        let row = sqlx::query(snapshot_select_sql!(
            r#"
            INSERT INTO document_data_snapshots (
                document_run_id,
                schema_id,
                source_records,
                template_version_id,
                data,
                data_sha256,
                change_kind,
                created_by,
                updated_by,
                version_number
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $8, $9)
            RETURNING
            "#
        ))
        .bind(input.document_run_id)
        .bind(input.schema_id)
        .bind(input.source_records)
        .bind(input.template_version_id)
        .bind(input.data)
        .bind(data_sha256)
        .bind(input.change_kind.as_str())
        .bind(input.changed_by)
        .bind(next_version)
        .fetch_one(&mut *tx)
        .await?;
        (SnapshotSaveAction::Created, row_to_snapshot(row))
    };

    sqlx::query(
        r#"
        UPDATE document_data_runs
        SET schema_id = $2, updated_at = CURRENT_TIMESTAMP
        WHERE id = $1
        "#,
    )
    .bind(input.document_run_id)
    .bind(input.schema_id)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;

    Ok(SnapshotSaveResult { action, snapshot })
}

pub async fn seal_snapshot(
    db: &PgPool,
    snapshot_id: i64,
    changed_by: Option<Uuid>,
) -> Result<DocumentDataSnapshotRow> {
    let row = sqlx::query(snapshot_select_sql!(
        r#"
        UPDATE document_data_snapshots
        SET
            sealed_at = COALESCE(sealed_at, CURRENT_TIMESTAMP),
            updated_by = $2,
            updated_at = CURRENT_TIMESTAMP
        WHERE id = $1
        RETURNING
        "#
    ))
    .bind(snapshot_id)
    .bind(changed_by)
    .fetch_one(db)
    .await?;

    Ok(row_to_snapshot(row))
}

pub async fn get_snapshot(db: &PgPool, id: i64) -> Result<Option<DocumentDataSnapshotRow>> {
    let row = sqlx::query(snapshot_select_sql!(
        r#"
        SELECT
        "#
        " FROM document_data_snapshots WHERE id = $1"
    ))
    .bind(id)
    .fetch_optional(db)
    .await?;

    Ok(row.map(row_to_snapshot))
}

pub async fn list_snapshots_for_run(
    db: &PgPool,
    document_run_id: i64,
) -> Result<Vec<DocumentDataSnapshotRow>> {
    let rows = sqlx::query(snapshot_select_sql!(
        r#"
        SELECT
        "#
        " FROM document_data_snapshots WHERE document_run_id = $1 ORDER BY version_number DESC"
    ))
    .bind(document_run_id)
    .fetch_all(db)
    .await?;

    Ok(rows.into_iter().map(row_to_snapshot).collect())
}

pub async fn get_latest_snapshot_for_run(
    db: &PgPool,
    document_run_id: i64,
) -> Result<Option<DocumentDataSnapshotRow>> {
    let row = sqlx::query(snapshot_select_sql!(
        r#"
        SELECT
        "#
        " FROM document_data_snapshots WHERE document_run_id = $1 ORDER BY version_number DESC, updated_at DESC, id DESC LIMIT 1"
    ))
    .bind(document_run_id)
    .fetch_optional(db)
    .await?;

    Ok(row.map(row_to_snapshot))
}

pub async fn get_snapshot_version_for_run(
    db: &PgPool,
    document_run_id: i64,
    version_number: i32,
) -> Result<Option<DocumentDataSnapshotRow>> {
    let row = sqlx::query(snapshot_select_sql!(
        r#"
        SELECT
        "#
        " FROM document_data_snapshots WHERE document_run_id = $1 AND version_number = $2"
    ))
    .bind(document_run_id)
    .bind(version_number)
    .fetch_optional(db)
    .await?;

    Ok(row.map(row_to_snapshot))
}

pub async fn list_snapshots_for_record(
    db: &PgPool,
    table_def_id: i64,
    record_id: i64,
    limit: i64,
) -> Result<Vec<DocumentDataSnapshotRow>> {
    let rows = sqlx::query(snapshot_select_sql!(
        r#"
        SELECT
        "#
        " FROM document_data_snapshots WHERE source_records @> $1 ORDER BY updated_at DESC, id DESC LIMIT $2"
    ))
    .bind(json!([{ "table_def_id": table_def_id, "record_id": record_id }]))
    .bind(limit)
    .fetch_all(db)
    .await?;

    Ok(rows.into_iter().map(row_to_snapshot).collect())
}

pub async fn list_latest_document_archive_snapshots(
    db: &PgPool,
    schema_id: Option<i64>,
    template_name: Option<String>,
    limit: i64,
) -> Result<Vec<DocumentDataSnapshotRow>> {
    let rows = sqlx::query(snapshot_select_sql!(
        r#"
        SELECT
        "#
        r#" FROM (
            SELECT
                *,
                ROW_NUMBER() OVER (
                    PARTITION BY document_run_id
                    ORDER BY version_number DESC, updated_at DESC, id DESC
                ) AS latest_rank
            FROM document_data_snapshots
            WHERE ($1::BIGINT IS NULL OR schema_id = $1)
              AND ($2::TEXT IS NULL OR EXISTS (
                  SELECT 1
                  FROM typst_template_versions template
                  WHERE template.id = document_data_snapshots.template_version_id
                    AND template.canonical_template_name = lower(btrim($2))
              ))
        ) latest
        WHERE latest_rank = 1
        ORDER BY updated_at DESC, id DESC
        LIMIT $3"#
    ))
    .bind(schema_id)
    .bind(template_name)
    .bind(limit.max(1))
    .fetch_all(db)
    .await?;

    Ok(rows.into_iter().map(row_to_snapshot).collect())
}

fn row_to_run(row: sqlx::postgres::PgRow) -> DocumentDataRunRow {
    DocumentDataRunRow {
        id: row.get("id"),
        schema_id: row.get("schema_id"),
        created_by: row.get("created_by"),
        created_at: row.get::<jiff_sqlx::Timestamp, _>("created_at").to_jiff(),
        updated_at: row.get::<jiff_sqlx::Timestamp, _>("updated_at").to_jiff(),
    }
}

fn row_to_snapshot(row: sqlx::postgres::PgRow) -> DocumentDataSnapshotRow {
    DocumentDataSnapshotRow {
        id: row.get("id"),
        document_run_id: row.get("document_run_id"),
        schema_id: row.get("schema_id"),
        source_records: row.get("source_records"),
        template_version_id: row.get("template_version_id"),
        data: row.get("data"),
        data_sha256: row.get("data_sha256"),
        change_kind: row.get("change_kind"),
        created_by: row.get("created_by"),
        updated_by: row.get("updated_by"),
        version_number: row.get("version_number"),
        created_at: row.get::<jiff_sqlx::Timestamp, _>("created_at").to_jiff(),
        updated_at: row.get::<jiff_sqlx::Timestamp, _>("updated_at").to_jiff(),
        sealed_at: row
            .get::<Option<jiff_sqlx::Timestamp>, _>("sealed_at")
            .map(|timestamp| timestamp.to_jiff()),
    }
}

fn row_to_template_version(row: sqlx::postgres::PgRow) -> TypstTemplateVersionRow {
    TypstTemplateVersionRow {
        id: row.get("id"),
        schema_id: row.get("schema_id"),
        template_name: row.get("template_name"),
        version: row.get("version"),
        source_code: row.get("source_code"),
        source_sha256: row.get("source_sha256"),
        typst_compiler_version: row.get("typst_compiler_version"),
        created_by: row.get("created_by"),
        created_at: row.get::<jiff_sqlx::Timestamp, _>("created_at").to_jiff(),
    }
}

fn sha256_bytes(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn sha256_json(data: &Value) -> Result<String> {
    Ok(sha256_bytes(&serde_json::to_vec(data)?))
}
