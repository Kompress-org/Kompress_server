use common::proto::komp_ac::legal_archive as api;
use serde_json::Value;
use sqlx::{PgConnection, Row};
use tonic::Status;
use uuid::Uuid;

use super::{EntryKind, invalid_entry};

/// Largest record kept, so one entry stays one gRPC message.
const MAX_CONTENT: usize = 100 * 1024 * 1024;

pub(crate) struct NewEntry {
    pub schema_id: i64,
    pub kind: EntryKind,
    pub title: String,
    pub media_type: String,
    pub content: Vec<u8>,
    pub search_text: String,
    /// (table definition id, record id)
    pub source: Option<(i64, i64)>,
    pub metadata: Value,
    pub archived_by: Option<Uuid>,
}

pub(crate) async fn insert(connection: &mut PgConnection, entry: NewEntry) -> Result<i64, Status> {
    let title = entry.title.trim();
    if title.is_empty() {
        return Err(invalid_entry("the record needs a title"));
    }
    let media_type = entry.media_type.trim().to_ascii_lowercase();
    if media_type
        .split_once('/')
        .is_none_or(|(kind, sub)| kind.is_empty() || sub.is_empty())
    {
        return Err(invalid_entry(format!("'{media_type}' is not a media type")));
    }
    if entry.content.is_empty() {
        return Err(invalid_entry("the record has no content"));
    }
    if entry.content.len() > MAX_CONTENT {
        return Err(invalid_entry("the record is larger than 100 MiB"));
    }
    if !entry.metadata.is_object() {
        return Err(invalid_entry("metadata must be a JSON object"));
    }
    let (source_table, source_record) = entry.source.unzip();
    sqlx::query_scalar(
        "INSERT INTO legal_archive
             (schema_id, kind, title, media_type, content, content_sha256, byte_size, search_text,
              source_table_id, source_record_id, metadata, archived_by)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
         RETURNING id",
    )
    .bind(entry.schema_id)
    .bind(entry.kind.as_str())
    .bind(title)
    .bind(&media_type)
    .bind(&entry.content)
    .bind(crate::digest::sha256_hex(&entry.content))
    .bind(i64::try_from(entry.content.len()).map_err(crate::error::internal)?)
    .bind(&entry.search_text)
    .bind(source_table)
    .bind(source_record)
    .bind(&entry.metadata)
    .bind(entry.archived_by)
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)
}

const COLUMNS: &str = "entry.id, entry.kind, entry.title, entry.media_type, entry.content_sha256,
    entry.byte_size, entry.search_text, entry.source_record_id, entry.metadata, entry.archived_by,
    entry.archived_at, source.table_name AS source_table";

fn decode(
    row: &sqlx::postgres::PgRow,
    profile: &str,
    content: Vec<u8>,
) -> Result<api::Entry, Status> {
    let get = |error: sqlx::Error| crate::error::internal(error);
    let kind: String = row.try_get("kind").map_err(get)?;
    let source_table: Option<String> = row.try_get("source_table").map_err(get)?;
    let source_record: Option<i64> = row.try_get("source_record_id").map_err(get)?;
    let archived_by: Option<Uuid> = row.try_get("archived_by").map_err(get)?;
    let archived_at: jiff_sqlx::Timestamp = row.try_get("archived_at").map_err(get)?;
    let metadata: Value = row.try_get("metadata").map_err(get)?;
    Ok(api::Entry {
        id: row.try_get("id").map_err(get)?,
        profile_name: profile.to_string(),
        kind: EntryKind::parse(&kind)?.to_proto() as i32,
        title: row.try_get("title").map_err(get)?,
        media_type: row.try_get("media_type").map_err(get)?,
        content,
        content_sha256: row.try_get("content_sha256").map_err(get)?,
        byte_size: row.try_get("byte_size").map_err(get)?,
        search_text: row.try_get("search_text").map_err(get)?,
        source: source_record.map(|record_id| api::SourceRecord {
            // A deleted table leaves the record without a name.
            table_name: source_table.unwrap_or_default(),
            record_id,
        }),
        metadata_json: metadata.to_string(),
        archived_by: archived_by.map(|id| id.to_string()).unwrap_or_default(),
        archived_at: archived_at.to_jiff().to_string(),
    })
}

pub(crate) async fn get(
    connection: &mut PgConnection,
    schema_id: i64,
    profile: &str,
    id: i64,
) -> Result<Option<api::Entry>, Status> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {COLUMNS}, entry.content FROM legal_archive entry
         LEFT JOIN table_definitions source ON source.id = entry.source_table_id
         WHERE entry.schema_id = $1 AND entry.id = $2"
    )))
    .bind(schema_id)
    .bind(id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    row.map(|row| {
        let content = row.try_get("content").map_err(crate::error::internal)?;
        decode(&row, profile, content)
    })
    .transpose()
}

pub(crate) struct Filter {
    pub source: Option<(i64, i64)>,
    pub kind: Option<EntryKind>,
    pub limit: i64,
    pub before_id: Option<i64>,
}

pub(crate) async fn list(
    connection: &mut PgConnection,
    schema_id: i64,
    profile: &str,
    filter: Filter,
) -> Result<Vec<api::Entry>, Status> {
    let (source_table, source_record) = filter.source.unzip();
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {COLUMNS} FROM legal_archive entry
         LEFT JOIN table_definitions source ON source.id = entry.source_table_id
         WHERE entry.schema_id = $1
           AND ($2::BIGINT IS NULL OR (entry.source_table_id = $2 AND entry.source_record_id = $3))
           AND ($4::TEXT IS NULL OR entry.kind = $4)
           AND ($5::BIGINT IS NULL OR entry.id < $5)
         ORDER BY entry.id DESC LIMIT $6"
    )))
    .bind(schema_id)
    .bind(source_table)
    .bind(source_record)
    .bind(filter.kind.map(EntryKind::as_str))
    .bind(filter.before_id)
    .bind(filter.limit)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    rows.iter()
        .map(|row| decode(row, profile, Vec::new()))
        .collect()
}

pub(crate) async fn any(connection: &mut PgConnection, schema_id: i64) -> Result<bool, Status> {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM legal_archive WHERE schema_id = $1)")
        .bind(schema_id)
        .fetch_one(&mut *connection)
        .await
        .map_err(crate::error::internal)
}
