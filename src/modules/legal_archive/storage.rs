use common::proto::komp_ac::legal_archive as api;
use jiff_sqlx::ToSqlx;
use serde_json::Value;
use sqlx::{FromRow, PgConnection, Row};
use tonic::Status;
use uuid::Uuid;

use super::{EntryKind, invalid_entry, retention};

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
    /// Ten years from today when `None`.
    pub retain_until: Option<jiff::civil::Date>,
}

/// The database's `CURRENT_DATE`, fixed for the whole transaction.
pub(crate) async fn current_date(connection: &mut PgConnection) -> Result<jiff::civil::Date, Status> {
    sqlx::query_scalar::<_, jiff_sqlx::Date>("SELECT CURRENT_DATE")
        .fetch_one(&mut *connection)
        .await
        .map(jiff_sqlx::Date::to_jiff)
        .map_err(crate::error::internal)
}

pub(crate) async fn store_on(connection: &mut PgConnection, entry: NewEntry) -> Result<i64, Status> {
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
    let today = current_date(&mut *connection).await?;
    let retain_until = retention::resolve(entry.retain_until, today)?;
    let (source_table, source_record) = entry.source.unzip();
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('legal_archive_chain', $1))")
        .bind(entry.schema_id)
        .execute(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
    let previous: Option<String> = sqlx::query_scalar(
        "SELECT chain_sha256 FROM legal_archive WHERE schema_id = $1 ORDER BY id DESC LIMIT 1",
    )
    .bind(entry.schema_id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    let content_sha256 = crate::digest::sha256_hex(&entry.content);
    let kind = entry.kind.as_str();
    let chain_sha256 = chain_digest(previous.as_deref(), &content_sha256, kind, title);
    sqlx::query_scalar(
        "INSERT INTO legal_archive
             (schema_id, kind, title, media_type, content, content_sha256, byte_size, search_text,
              source_table_id, source_record_id, metadata, archived_by,
              prev_entry_sha256, chain_sha256, retain_until)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
         RETURNING id",
    )
    .bind(entry.schema_id)
    .bind(kind)
    .bind(title)
    .bind(&media_type)
    .bind(&entry.content)
    .bind(content_sha256)
    .bind(i64::try_from(entry.content.len()).map_err(crate::error::internal)?)
    .bind(&entry.search_text)
    .bind(source_table)
    .bind(source_record)
    .bind(&entry.metadata)
    .bind(entry.archived_by)
    .bind(previous)
    .bind(chain_sha256)
    .bind(retain_until.to_sqlx())
    .fetch_one(&mut *connection)
    .await
    .map_err(|error| {
        if error.as_database_error().and_then(|db| db.constraint())
            == Some("legal_archive_chain_successor")
        {
            return Status::aborted("Legal archive chain changed during the transaction");
        }
        if error.as_database_error().and_then(|db| db.constraint())
            == Some("legal_archive_document_snapshot")
        {
            return Status::already_exists("This document revision is already archived");
        }
        crate::error::internal(error)
    })
}

/// The entry already archived for a document revision, as (id, content digest).
pub(crate) async fn find_document_entry(
    connection: &mut PgConnection,
    schema_id: i64,
    document_id: i64,
    snapshot_id: i64,
) -> Result<Option<(i64, String)>, Status> {
    sqlx::query_as(
        "SELECT id, content_sha256 FROM legal_archive
         WHERE schema_id = $1
           AND kind = 'document'
           AND metadata->>'document_id' = $2
           AND metadata->>'snapshot_id' = $3
         ORDER BY id ASC
         LIMIT 1",
    )
    .bind(schema_id)
    .bind(document_id.to_string())
    .bind(snapshot_id.to_string())
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)
}

fn chain_digest(previous: Option<&str>, content_sha256: &str, kind: &str, title: &str) -> String {
    let previous = previous.unwrap_or("GENESIS");
    crate::digest::sha256_hex(format!("{previous}|{content_sha256}|{kind}|{title}").as_bytes())
}

#[derive(sqlx::FromRow)]
struct ChainEntry {
    id: i64,
    kind: String,
    title: String,
    content: Vec<u8>,
    content_sha256: String,
    prev_entry_sha256: Option<String>,
    chain_sha256: String,
}

pub async fn verify_chain_on(conn: &mut PgConnection, schema_id: i64) -> Result<usize, Status> {
    use futures::TryStreamExt;

    let mut entries = sqlx::query_as::<_, ChainEntry>(
        "SELECT id, kind, title, content, content_sha256, prev_entry_sha256, chain_sha256
         FROM legal_archive WHERE schema_id = $1 ORDER BY id ASC",
    )
    .bind(schema_id)
    .fetch(conn);
    let mut previous: Option<String> = None;
    let mut count = 0;
    while let Some(entry) = entries.try_next().await.map_err(crate::error::internal)? {
        let digest = crate::digest::sha256_hex(&entry.content);
        if digest != entry.content_sha256
            || previous != entry.prev_entry_sha256
            || chain_digest(previous.as_deref(), &digest, &entry.kind, &entry.title)
                != entry.chain_sha256
        {
            return Err(Status::data_loss(format!("Invalid legal archive chain at entry {}", entry.id)));
        }
        previous = Some(entry.chain_sha256);
        count += 1;
    }
    Ok(count)
}

#[derive(FromRow)]
struct EntryRow {
    id: i64,
    kind: String,
    title: String,
    media_type: String,
    content_sha256: String,
    byte_size: i64,
    search_text: String,
    source_record_id: Option<i64>,
    metadata: Value,
    archived_by: Option<Uuid>,
    archived_at: jiff_sqlx::Timestamp,
    retain_until: Option<jiff_sqlx::Date>,
    source_table_name: Option<String>,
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
            retain_until: $row
                .retain_until
                .map(|date| date.to_jiff().to_string())
                .unwrap_or_default(),
        })
    };
}

pub(crate) async fn get(
    connection: &mut PgConnection,
    schema_id: i64,
    profile: &str,
    id: i64,
) -> Result<Option<api::Entry>, Status> {
    let Some(found) = sqlx::query(
        "SELECT entry.id, entry.kind, entry.title, entry.media_type, entry.content_sha256,
                entry.byte_size, entry.search_text, entry.source_record_id, entry.metadata,
                entry.archived_by, entry.archived_at, entry.retain_until,
                source.table_name AS source_table_name, entry.content
         FROM legal_archive entry
         LEFT JOIN table_definitions source ON source.id = entry.source_table_id
         WHERE entry.schema_id = $1 AND entry.id = $2",
    )
    .bind(schema_id)
    .bind(id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    else {
        return Ok(None);
    };
    let content: Vec<u8> = found.try_get("content").map_err(crate::error::internal)?;
    let row = EntryRow::from_row(&found).map_err(crate::error::internal)?;
    decode!(row, profile, content).map(Some)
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
    let rows = sqlx::query_as::<_, EntryRow>(
        "SELECT entry.id, entry.kind, entry.title, entry.media_type, entry.content_sha256,
                entry.byte_size, entry.search_text, entry.source_record_id, entry.metadata,
                entry.archived_by, entry.archived_at, entry.retain_until,
                source.table_name AS source_table_name
         FROM legal_archive entry
         LEFT JOIN table_definitions source ON source.id = entry.source_table_id
         WHERE entry.schema_id = $1
           AND ($2::BIGINT IS NULL OR (entry.source_table_id = $2 AND entry.source_record_id = $3))
           AND ($4::TEXT IS NULL OR entry.kind = $4)
           AND ($5::BIGINT IS NULL OR entry.id < $5)
         ORDER BY entry.id DESC LIMIT $6",
    )
    .bind(schema_id)
    .bind(source_table)
    .bind(source_record)
    .bind(filter.kind.map(EntryKind::as_str))
    .bind(filter.before_id)
    .bind(filter.limit)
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
