use common::proto::komp_ac::legal_archive as api;
use serde_json::Value;
use sqlx::PgConnection;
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
    sqlx::query_scalar!(
        "INSERT INTO legal_archive
             (schema_id, kind, title, media_type, content, content_sha256, byte_size, search_text,
              source_table_id, source_record_id, metadata, archived_by)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
         RETURNING id",
        entry.schema_id,
        entry.kind.as_str(),
        title,
        &media_type,
        &entry.content,
        crate::digest::sha256_hex(&entry.content),
        i64::try_from(entry.content.len()).map_err(crate::error::internal)?,
        &entry.search_text,
        source_table,
        source_record,
        &entry.metadata,
        entry.archived_by,
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)
}

macro_rules! decode {
    ($row:ident, $profile:ident, $content:expr) => {
        Ok(api::Entry {
            id: $row.id,
            profile_name: $profile.to_string(),
            kind: EntryKind::parse(&$row.kind)?.to_proto() as i32,
            title: $row.title,
            media_type: $row.media_type,
            content: $content,
            content_sha256: $row.content_sha256,
            byte_size: $row.byte_size,
            search_text: $row.search_text,
            source: $row.source_record_id.map(|record_id| api::SourceRecord {
                // A deleted table leaves the record without a name.
                table_name: $row.source_table_name.unwrap_or_default(),
                record_id,
            }),
            metadata_json: $row.metadata.to_string(),
            archived_by: $row.archived_by.map(|id| id.to_string()).unwrap_or_default(),
            archived_at: $row.archived_at.to_jiff().to_string(),
        })
    };
}

pub(crate) async fn get(
    connection: &mut PgConnection,
    schema_id: i64,
    profile: &str,
    id: i64,
) -> Result<Option<api::Entry>, Status> {
    let row = sqlx::query!(
        r#"SELECT entry.id, entry.kind, entry.title, entry.media_type, entry.content_sha256,
                entry.byte_size, entry.search_text, entry.source_record_id, entry.metadata,
                entry.archived_by, entry.archived_at AS "archived_at: jiff_sqlx::Timestamp",
                source.table_name AS "source_table_name?", entry.content
         FROM legal_archive entry
         LEFT JOIN table_definitions source ON source.id = entry.source_table_id
         WHERE entry.schema_id = $1 AND entry.id = $2"#,
        schema_id,
        id,
    )
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    row.map(|row| decode!(row, profile, row.content)).transpose()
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
    let rows = sqlx::query!(
        r#"SELECT entry.id, entry.kind, entry.title, entry.media_type, entry.content_sha256,
                entry.byte_size, entry.search_text, entry.source_record_id, entry.metadata,
                entry.archived_by, entry.archived_at AS "archived_at: jiff_sqlx::Timestamp",
                source.table_name AS "source_table_name?"
         FROM legal_archive entry
         LEFT JOIN table_definitions source ON source.id = entry.source_table_id
         WHERE entry.schema_id = $1
           AND ($2::BIGINT IS NULL OR (entry.source_table_id = $2 AND entry.source_record_id = $3))
           AND ($4::TEXT IS NULL OR entry.kind = $4)
           AND ($5::BIGINT IS NULL OR entry.id < $5)
         ORDER BY entry.id DESC LIMIT $6"#,
        schema_id,
        source_table,
        source_record,
        filter.kind.map(EntryKind::as_str),
        filter.before_id,
        filter.limit,
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    rows.into_iter()
        .map(|row| decode!(row, profile, Vec::new()))
        .collect()
}

pub(crate) async fn any(connection: &mut PgConnection, schema_id: i64) -> Result<bool, Status> {
    sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM legal_archive WHERE schema_id = $1) AS "exists!""#,
        schema_id,
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)
}
