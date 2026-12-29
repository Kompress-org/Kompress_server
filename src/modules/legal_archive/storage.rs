use common::proto::kompress::legal_archive as api;
use jiff_sqlx::ToSqlx;
use serde_json::Value;
use sqlx::{FromRow, PgConnection, PgPool};
use tonic::Status;
use uuid::Uuid;

use super::{EntryKind, chain, invalid_entry};

pub use super::chain::verify_chain_on;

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
    pub retain_until: jiff::civil::Date,
    /// Whole microseconds, from [`clock`].
    pub archived_at: jiff::Timestamp,
}

/// The database's current date and microsecond-precision timestamp, fixed for
/// the whole transaction.
pub(crate) async fn clock(
    connection: &mut PgConnection,
) -> Result<(jiff::civil::Date, jiff::Timestamp), Status> {
    let (today, now): (jiff_sqlx::Date, jiff_sqlx::Timestamp) =
        sqlx::query_as("SELECT CURRENT_DATE, date_trunc('microsecond', CURRENT_TIMESTAMP)")
            .fetch_one(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
    Ok((today.to_jiff(), now.to_jiff()))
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
    // Hash the metadata as JSONB will hand it back, so verification reads the
    // same value that was hashed.
    let metadata: Value = sqlx::query_scalar("SELECT $1::JSONB")
        .bind(&entry.metadata)
        .fetch_one(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
    let content_sha256 = crate::digest::sha256_hex(&entry.content);
    let kind = entry.kind.as_str();
    let byte_size = i64::try_from(entry.content.len()).map_err(crate::error::internal)?;
    let chain_sha256 = chain::digest(
        chain::CURRENT,
        &chain::Envelope {
            previous: previous.as_deref(),
            content_sha256: &content_sha256,
            kind,
            title,
            media_type: &media_type,
            byte_size,
            source_table_id: source_table,
            source_record_id: source_record,
            metadata: &metadata,
            archived_by: entry.archived_by,
            archived_at: entry.archived_at,
            retain_until: Some(entry.retain_until),
        },
    );
    sqlx::query_scalar(
        "WITH indexed AS (
             INSERT INTO legal_archive
                 (schema_id, kind, title, media_type, content_sha256, byte_size, search_text,
                  source_table_id, source_record_id, metadata, archived_by,
                  prev_entry_sha256, chain_sha256, retain_until, chain_version, archived_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
             RETURNING id
         )
         INSERT INTO legal_archive_pending (id, content) SELECT id, $17 FROM indexed
         RETURNING id",
    )
    .bind(entry.schema_id)
    .bind(kind)
    .bind(title)
    .bind(&media_type)
    .bind(content_sha256)
    .bind(byte_size)
    .bind(&entry.search_text)
    .bind(source_table)
    .bind(source_record)
    .bind(&metadata)
    .bind(entry.archived_by)
    .bind(previous)
    .bind(chain_sha256)
    .bind(entry.retain_until.to_sqlx())
    .bind(chain::CURRENT.as_i16())
    .bind(entry.archived_at.to_sqlx())
    .bind(&entry.content)
    .fetch_one(&mut *connection)
    .await
    .map_err(|error| {
        if error.as_database_error().and_then(|db| db.constraint())
            == Some("legal_archive_chain_successor")
        {
            return crate::i18n::status(tonic::Code::Aborted, "server-e0e32f0bfb1e");
        }
        if error.as_database_error().and_then(|db| db.constraint())
            == Some("legal_archive_document_snapshot")
        {
            return crate::i18n::status(tonic::Code::AlreadyExists, "server-9fb8da17ba78");
        }
        crate::error::internal(error)
    })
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

#[derive(FromRow)]
pub(super) struct IndexedEntry {
    #[sqlx(flatten)]
    row: EntryRow,
    schema_id: i64,
    chain_sha256: String,
    pending: Option<Vec<u8>>,
}

pub(super) async fn get(
    connection: &mut PgConnection,
    schema_id: i64,
    id: i64,
) -> Result<Option<IndexedEntry>, Status> {
    sqlx::query_as(
        "SELECT entry.id, entry.schema_id, entry.kind, entry.title, entry.media_type, entry.content_sha256,
                entry.byte_size, entry.search_text, entry.source_record_id, entry.metadata,
                entry.archived_by, entry.archived_at, entry.retain_until,
                source.table_name AS source_table_name, pending.content AS pending, entry.chain_sha256
         FROM legal_archive entry
         LEFT JOIN legal_archive_pending pending ON pending.id = entry.id
         LEFT JOIN table_definitions source ON source.id = entry.source_table_id
         WHERE entry.schema_id = $1 AND entry.id = $2",
    )
    .bind(schema_id)
    .bind(id)
    .fetch_optional(connection)
    .await
    .map_err(crate::error::internal)
}

impl IndexedEntry {
    /// The worker removes the pending bytes only after the archive commit.
    /// Readers can release the working connection before fetching the copy.
    pub(super) async fn with_content(
        self,
        profile: &str,
        archive: Option<&PgPool>,
    ) -> Result<api::Entry, Status> {
        let row = self.row;
        let content = match self.pending {
            Some(content) => content,
            None => {
                let pool = archive.ok_or_else(|| crate::error::unavailable("Archive database unavailable"))?;
                sqlx::query_scalar::<_, Vec<u8>>(
                    "SELECT content FROM legal_archive
                     WHERE schema_id = $1 AND id = $2 AND chain_sha256 = $3 AND content_sha256 = $4",
                )
                .bind(self.schema_id)
                .bind(row.id)
                .bind(self.chain_sha256)
                .bind(&row.content_sha256)
                .fetch_optional(pool)
                .await
                .map_err(super::archive_read_error)?
                .ok_or_else(|| crate::error::data_loss("Archived record missing or inconsistent with the index"))?
            }
        };
        if usize::try_from(row.byte_size).ok() != Some(content.len())
            || crate::digest::sha256_hex(&content) != row.content_sha256
        {
            return Err(crate::error::data_loss("Archived content does not match its index"));
        }
        decode!(row, profile, content)
    }
}

pub(crate) struct Filter {
    pub source: Option<(i64, i64)>,
    pub kind: Option<EntryKind>,
    pub limit: i64,
    pub before_id: Option<i64>,
    pub query: Option<String>,
}

pub(crate) struct ListPage {
    pub entries: Vec<api::Entry>,
    pub has_more: bool,
    pub next_before_id: i64,
}

/// Makes `%`, `_` and `\` match themselves in an `ILIKE ... ESCAPE '\'` pattern.
fn escape_like(q: &str) -> String {
    let mut escaped = String::with_capacity(q.len());
    for c in q.chars() {
        if matches!(c, '\\' | '%' | '_') {
            escaped.push('\\');
        }
        escaped.push(c);
    }
    escaped
}

pub(crate) async fn list(
    connection: &mut PgConnection,
    schema_id: i64,
    profile: &str,
    filter: Filter,
) -> Result<ListPage, Status> {
    let (source_table, source_record) = filter.source.unzip();
    let pattern = filter
        .query
        .as_deref()
        .map(|q| format!("%{}%", escape_like(q)));
    let mut rows = sqlx::query_as::<_, EntryRow>(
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
           AND ($6::TEXT IS NULL OR entry.title ILIKE $6 ESCAPE '\\' OR entry.search_text ILIKE $6 ESCAPE '\\')
         ORDER BY entry.id DESC LIMIT $7",
    )
    .bind(schema_id)
    .bind(source_table)
    .bind(source_record)
    .bind(filter.kind.map(EntryKind::as_str))
    .bind(filter.before_id)
    .bind(pattern)
    // One extra row tells whether another page follows.
    .bind(filter.limit + 1)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    let has_more = rows.len() as i64 > filter.limit;
    if has_more {
        rows.truncate(filter.limit as usize);
    }
    let entries = rows
        .into_iter()
        .map(|row| decode!(row, profile, Vec::new()))
        .collect::<Result<Vec<_>, Status>>()?;
    let next_before_id = if has_more {
        entries.last().map_or(0, |entry| entry.id)
    } else {
        0
    };
    Ok(ListPage {
        entries,
        has_more,
        next_before_id,
    })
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
