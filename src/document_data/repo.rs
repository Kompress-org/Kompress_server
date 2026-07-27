use anyhow::Result;
use jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};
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
              template_name,
              template_kind,
              template_path,
              data,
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
              template_name,
              template_kind,
              template_path,
              data,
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
    pub schema_id: Option<i64>,
    pub created_by: Option<Uuid>,
}

#[derive(Debug, Clone)]
pub struct DocumentDataRunRow {
    pub id: i64,
    pub schema_id: Option<i64>,
    pub created_by: Option<Uuid>,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

#[derive(Debug, Clone)]
pub struct DocumentDataSnapshotInput {
    pub document_run_id: i64,
    pub schema_id: Option<i64>,
    pub source_records: Value,
    pub template_name: Option<String>,
    pub template_kind: Option<String>,
    pub template_path: Option<String>,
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
    pub schema_id: Option<i64>,
    pub source_records: Value,
    pub template_name: Option<String>,
    pub template_kind: Option<String>,
    pub template_path: Option<String>,
    pub data: Value,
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
    let mut tx = db.begin().await?;

    let latest = sqlx::query(
        r#"
        SELECT
            id,
            document_run_id,
            schema_id,
            source_records,
            template_name,
            template_kind,
            template_path,
            data,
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
                template_name = $4,
                template_kind = $5,
                template_path = $6,
                data = $7,
                change_kind = $8,
                updated_by = $9,
                updated_at = CURRENT_TIMESTAMP
            WHERE id = $1
            RETURNING
            "#
        ))
        .bind(latest_id)
        .bind(input.schema_id)
        .bind(input.source_records)
        .bind(input.template_name)
        .bind(input.template_kind)
        .bind(input.template_path)
        .bind(input.data)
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
                template_name,
                template_kind,
                template_path,
                data,
                change_kind,
                created_by,
                updated_by,
                version_number
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $9, $10)
            RETURNING
            "#
        ))
        .bind(input.document_run_id)
        .bind(input.schema_id)
        .bind(input.source_records)
        .bind(input.template_name)
        .bind(input.template_kind)
        .bind(input.template_path)
        .bind(input.data)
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
              AND ($2::TEXT IS NULL OR template_name = $2)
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
        template_name: row.get("template_name"),
        template_kind: row.get("template_kind"),
        template_path: row.get("template_path"),
        data: row.get("data"),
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
