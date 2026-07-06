use anyhow::Result;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::{PgPool, Row};
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct DocumentDataSnapshotInput {
    pub schema_id: Option<i64>,
    pub source_records: Value,
    pub template_name: Option<String>,
    pub template_kind: Option<String>,
    pub template_path: Option<String>,
    pub data: Value,
    pub created_by: Option<Uuid>,
}

#[derive(Debug, Clone)]
pub struct DocumentDataSnapshotRow {
    pub id: i64,
    pub schema_id: Option<i64>,
    pub source_records: Value,
    pub template_name: Option<String>,
    pub template_kind: Option<String>,
    pub template_path: Option<String>,
    pub data: Value,
    pub created_by: Option<Uuid>,
    pub created_at: DateTime<Utc>,
}

pub async fn create_snapshot(
    db: &PgPool,
    input: DocumentDataSnapshotInput,
) -> Result<DocumentDataSnapshotRow> {
    let row = sqlx::query(
        r#"
        INSERT INTO document_data_snapshots (
            schema_id,
            source_records,
            template_name,
            template_kind,
            template_path,
            data,
            created_by
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7)
        RETURNING
            id,
            schema_id,
            source_records,
            template_name,
            template_kind,
            template_path,
            data,
            created_by,
            created_at
        "#,
    )
    .bind(input.schema_id)
    .bind(input.source_records)
    .bind(input.template_name)
    .bind(input.template_kind)
    .bind(input.template_path)
    .bind(input.data)
    .bind(input.created_by)
    .fetch_one(db)
    .await?;

    Ok(row_to_snapshot(row))
}

pub async fn get_snapshot(db: &PgPool, id: i64) -> Result<Option<DocumentDataSnapshotRow>> {
    let row = sqlx::query(
        r#"
        SELECT
            id,
            schema_id,
            source_records,
            template_name,
            template_kind,
            template_path,
            data,
            created_by,
            created_at
        FROM document_data_snapshots
        WHERE id = $1
        "#,
    )
    .bind(id)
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
    let rows = sqlx::query(
        r#"
        SELECT
            id,
            schema_id,
            source_records,
            template_name,
            template_kind,
            template_path,
            data,
            created_by,
            created_at
        FROM document_data_snapshots
        WHERE source_records @> $1
        ORDER BY created_at DESC, id DESC
        LIMIT $2
        "#,
    )
    .bind(json!([{ "table_def_id": table_def_id, "record_id": record_id }]))
    .bind(limit)
    .fetch_all(db)
    .await?;

    Ok(rows.into_iter().map(row_to_snapshot).collect())
}

fn row_to_snapshot(row: sqlx::postgres::PgRow) -> DocumentDataSnapshotRow {
    DocumentDataSnapshotRow {
        id: row.get("id"),
        schema_id: row.get("schema_id"),
        source_records: row.get("source_records"),
        template_name: row.get("template_name"),
        template_kind: row.get("template_kind"),
        template_path: row.get("template_path"),
        data: row.get("data"),
        created_by: row.get("created_by"),
        created_at: row.get("created_at"),
    }
}
