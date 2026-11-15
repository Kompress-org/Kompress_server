mod writer_thread;

use writer_thread::{WriterHandle, WriterThread};

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Instant;

use crate::catalog::shared::column_mapping::{
    load_internal_column_names, load_table_column_mappings,
};
use crate::catalog::shared::row_data::PhysicalRow;
use crate::catalog::shared::schema_qualifier::qualify_table_name_for_data;
use crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME;
use crate::column_types::temporal::{InstantText, TemporalType, read_temporal_text};
pub use crate::search::commands::{
    BulkIndexCommandData, IndexCommand, IndexCommandData, RebuildResult,
};
use crate::search::fulltext::schema::{self as search_schema, SchemaFields};
use crate::search::outbox::SearchIndexOperation;
#[cfg(test)]
use common::search::JOURNAL_TABLE_NAME;
use common::field_type::{FieldPrecision, FieldType};
use common::search::archived_search_row_key;
use common::search::normalize_column_name;
use serde_json::Value;
use sqlx::postgres::PgRow;
use sqlx::{PgConnection, PgPool, Postgres, Row, Transaction};
use tantivy::indexer::{IndexWriterOptions, LogMergePolicy};
use tantivy::query::RegexQuery;
use tantivy::schema::{OwnedValue, Term};
use tantivy::{IndexWriter, TantivyDocument};
use tokio::sync::mpsc::Receiver;
use tokio::time::{Duration, MissedTickBehavior};
use tracing::{debug, error, info, warn};

const MAX_OUTBOX_BATCH_ROWS: i64 = 256;
const INTERACTIVE_BATCHES_BEFORE_BACKGROUND: usize = 8;
const INDEX_WRITER_MEMORY_BYTES: usize = 50_000_000;
const INDEX_WRITER_THREADS: usize = 1;
const INDEX_MERGE_THREADS: usize = 1;
const MAX_ACTIVE_INDEX_WRITERS: usize = 8;
const DELETED_DOCS_RATIO_BEFORE_MERGE: f32 = 0.25;
const OUTBOX_POLL_INTERVAL: Duration = Duration::from_secs(1);
const OUTBOX_HEALTH_INTERVAL: Duration = Duration::from_secs(60);
const OUTBOX_WORKER_LOCK_ID: i64 = 20_260_720_183_409;

/// Creates a new index format from PostgreSQL exactly once. Afterwards the
/// durable outbox keeps it synchronized. The versioned directory means a
/// projection/schema change cannot silently reuse incompatible documents.
pub async fn initialize_search_indexes(pool: &PgPool) -> anyhow::Result<()> {
    let mut writers = WriterThread::start()?;
    let result = initialize_search_indexes_with_writer(pool, &mut writers).await;
    let finish_result = writers.finish().await;
    result?;
    finish_result
}

async fn initialize_search_indexes_with_writer(
    pool: &PgPool,
    writers: &mut WriterThread,
) -> anyhow::Result<()> {
    let database_oid: i64 = sqlx::query_scalar(
        "SELECT oid::BIGINT FROM pg_database WHERE datname = current_database()",
    )
    .fetch_one(pool)
    .await?;
    let profiles = sqlx::query_as::<_, (i64, String)>(
        "SELECT id, name FROM schemas WHERE name <> $1 ORDER BY name",
    )
    .bind(GLOBAL_SCHEMA_NAME)
    .fetch_all(pool)
    .await?;

    for (profile_id, profile_name) in profiles {
        let index_path =
            common::search::search_index_path(&common::search::search_index_root(), &profile_name);
        let ready_marker = index_path.join("postgresql_snapshot_complete");
        let expected_marker = format!(
            "{}:account-full-path-v1:{database_oid}:{profile_id}\n",
            common::search::SEARCH_INDEX_FORMAT_DIRECTORY,
        );
        let marker_path = ready_marker.clone();
        let marker_value = expected_marker.clone();
        if writers
            .execute(move |_| {
                Ok(
                    std::fs::read_to_string(&marker_path)
                        .is_ok_and(|marker| marker == marker_value),
                )
            })
            .await?
        {
            continue;
        }
        writers
            .execute(move |_| {
                if index_path.exists() {
                    std::fs::remove_dir_all(&index_path)?;
                }
                Ok(())
            })
            .await?;
        let mut profile_writer = writers.get_or_open(&profile_name).await?;
        let table_names = sqlx::query_scalar::<_, String>(
            r#"SELECT DISTINCT definition.table_name
               FROM table_definitions definition
               JOIN schemas owner ON owner.id = definition.schema_id
               WHERE definition.deleted = FALSE
                 AND (owner.name = $1 OR definition.is_global = TRUE)
               ORDER BY definition.table_name"#,
        )
        .bind(&profile_name)
        .fetch_all(pool)
        .await?;

        let mut connection = pool.acquire().await?;
        for table_name in table_names {
            let qualified =
                qualify_table_name_for_data(&mut *connection, &profile_name, &table_name).await?;
            let mut row_ids = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
                "SELECT id FROM {qualified} indexed_rows ORDER BY id"
            )))
            .fetch_all(&mut *connection)
            .await?;
            let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
                &mut *connection,
                &profile_name,
                &table_name,
            )
            .await?;
            row_ids.extend(
                sqlx::query_scalar::<_, i64>(
                    r#"SELECT DISTINCT source_row_id
                       FROM table_row_archives
                       WHERE table_definition_id = $1"#,
                )
                .bind(resolved.table_definition_id)
                .fetch_all(&mut *connection)
                .await?,
            );
            row_ids.sort_unstable();
            row_ids.dedup();
            for row_id_chunk in row_ids.chunks(MAX_OUTBOX_BATCH_ROWS as usize) {
                handle_bulk_add_or_update(
                    &mut *connection,
                    &mut profile_writer,
                    BulkIndexCommandData {
                        profile_name: profile_name.clone(),
                        table_name: table_name.clone(),
                        row_ids: row_id_chunk.to_vec(),
                    },
                )
                .await?;
                profile_writer.commit().await?;
            }
        }
        profile_writer.finish().await?;
        writers
            .execute(move |_| {
                std::fs::write(ready_marker, expected_marker)?;
                Ok(())
            })
            .await?;
        info!(%profile_name, "Initialized search index from PostgreSQL");
    }
    Ok(())
}

struct ProfileIndexWriter {
    writer: IndexWriter,
    fields: SchemaFields,
}

impl ProfileIndexWriter {
    fn open(profile_name: &str) -> anyhow::Result<Self> {
        let index = search_schema::get_or_create_index(profile_name)?;
        Self::from_index(index)
    }

    fn create_at(path: &Path) -> anyhow::Result<Self> {
        std::fs::create_dir_all(path)?;
        let index = tantivy::Index::create_in_dir(path, common::search::create_search_schema())?;
        common::search::register_tokenizers(&index)?;
        Self::from_index(index)
    }

    fn from_index(index: tantivy::Index) -> anyhow::Result<Self> {
        let schema = index.schema();
        let fields = SchemaFields::from(&schema).map_err(|e| {
            anyhow::anyhow!("Search index schema mismatch. Reindex required: {}", e)
        })?;
        let options = IndexWriterOptions::builder()
            .memory_budget_per_thread(INDEX_WRITER_MEMORY_BYTES)
            .num_worker_threads(INDEX_WRITER_THREADS)
            .num_merge_threads(INDEX_MERGE_THREADS)
            .build();
        let writer = index.writer_with_options(options)?;
        Self::configure_merge_policy(&writer);
        Ok(Self { writer, fields })
    }

    fn configure_merge_policy(writer: &IndexWriter) {
        let mut merge_policy = LogMergePolicy::default();
        merge_policy.set_del_docs_ratio_before_merge(DELETED_DOCS_RATIO_BEFORE_MERGE);
        writer.set_merge_policy(Box::new(merge_policy));
    }

    fn commit(&mut self) -> anyhow::Result<()> {
        self.writer.commit()?;
        Ok(())
    }

    fn rollback(&mut self) -> anyhow::Result<()> {
        self.writer.rollback()?;
        Self::configure_merge_policy(&self.writer);
        Ok(())
    }

    fn finish(self) -> anyhow::Result<()> {
        self.writer.wait_merging_threads()?;
        Ok(())
    }
}

#[derive(Default)]
struct IndexWriterRegistry {
    writers: HashMap<String, (ProfileIndexWriter, u64)>,
    usage_clock: u64,
}

impl IndexWriterRegistry {
    fn get_or_open(&mut self, profile_name: &str) -> anyhow::Result<&mut ProfileIndexWriter> {
        self.usage_clock = self.usage_clock.wrapping_add(1);
        if !self.writers.contains_key(profile_name) {
            if self.writers.len() >= MAX_ACTIVE_INDEX_WRITERS {
                let least_recently_used = self
                    .writers
                    .iter()
                    .min_by_key(|(_, (_, last_used))| *last_used)
                    .map(|(name, _)| name.clone())
                    .expect("a full writer registry cannot be empty");
                if let Some((writer, _)) = self.writers.remove(&least_recently_used) {
                    writer.finish()?;
                }
            }
            self.writers.insert(
                profile_name.to_string(),
                (ProfileIndexWriter::open(profile_name)?, self.usage_clock),
            );
        }
        let (writer, last_used) = self
            .writers
            .get_mut(profile_name)
            .expect("writer was just inserted");
        *last_used = self.usage_clock;
        Ok(writer)
    }

    fn finish(self) -> anyhow::Result<()> {
        let mut first_error = None;
        for (_, (writer, _)) in self.writers {
            if let Err(error) = writer.finish()
                && first_error.is_none()
            {
                first_error = Some(error);
            }
        }
        if let Some(error) = first_error {
            return Err(error);
        }
        Ok(())
    }

    fn close(&mut self, profile_name: &str) -> anyhow::Result<()> {
        if let Some((writer, _)) = self.writers.remove(profile_name) {
            writer.finish()?;
        }
        Ok(())
    }

    fn rollback(&mut self, profile_name: &str) -> anyhow::Result<()> {
        let Some((writer, _)) = self.writers.get_mut(profile_name) else {
            return Ok(());
        };
        if let Err(error) = writer.rollback() {
            if let Err(close_error) = self.close(profile_name) {
                return Err(anyhow::anyhow!(
                    "{error}; failed to close discarded search-index writer: {close_error}"
                ));
            }
            return Err(error);
        }
        Ok(())
    }
}

#[derive(Default)]
struct IndexScheduler {
    consecutive_interactive_batches: usize,
}

impl IndexScheduler {
    fn prefer_background(&self) -> bool {
        self.consecutive_interactive_batches >= INTERACTIVE_BATCHES_BEFORE_BACKGROUND
    }

    fn record_batch(&mut self, priority: i16) {
        if priority == crate::search::SearchIndexPriority::Interactive.value() {
            self.consecutive_interactive_batches =
                self.consecutive_interactive_batches.saturating_add(1);
        } else {
            self.consecutive_interactive_batches = 0;
        }
    }
}

/// How the indexer reads one catalog column, decided by its stored type.
#[derive(Clone, Copy, Debug)]
enum IndexedColumnKind {
    Temporal(TemporalType),
    Decimal,
    Text,
}

#[derive(Debug)]
struct IndexedColumn {
    physical_name: String,
    kind: IndexedColumnKind,
}

/// One row as the index stores it. Each value is already the search spelling
/// of its column, so nothing downstream has to guess a type from text.
#[derive(Debug)]
struct IndexedRow {
    row_revision: u64,
    deleted: bool,
    values: PhysicalRow<String>,
}

/// The catalog is the authority for what is searchable. This includes public
/// managed columns such as account_id, while excluding row and link version
/// companions without guessing from their names.
async fn load_indexed_columns(
    connection: &mut PgConnection,
    table_definition_id: i64,
) -> anyhow::Result<Vec<IndexedColumn>> {
    let internal_columns =
        load_internal_column_names(&mut *connection, table_definition_id).await?;
    let virtual_columns = sqlx::query_scalar::<_, String>(
        "SELECT output.physical_name FROM table_definition_link_projections projection
         JOIN table_definition_columns output ON output.id = projection.output_column_id
         WHERE output.table_definition_id = $1",
    ).bind(table_definition_id).fetch_all(&mut *connection).await?;
    load_table_column_mappings(&mut *connection, table_definition_id, &[])
        .await?
        .into_iter()
        .filter(|column| !internal_columns.contains(&column.physical_name)
            && !virtual_columns.contains(&column.physical_name))
        .map(|column| -> anyhow::Result<IndexedColumn> {
            let kind = if let Ok(temporal_type) = TemporalType::try_from(&column.field_type) {
                IndexedColumnKind::Temporal(temporal_type)
            } else if column.field_type.is_decimal() {
                IndexedColumnKind::Decimal
            } else {
                IndexedColumnKind::Text
            };
            Ok(IndexedColumn {
                physical_name: column.physical_name,
                kind,
            })
        })
        .collect()
}

/// Temporal and numeric columns are read typed; every other column is spelled
/// by PostgreSQL's own text output.
fn indexed_row_select(columns: &[IndexedColumn]) -> String {
    let mut fields = vec![
        "t.id".to_string(),
        "t.deleted".to_string(),
        "t.row_revision".to_string(),
        "t.created_at".to_string(),
    ];
    for (index, column) in columns.iter().enumerate() {
        let name = crate::catalog::shared::table_source::quote(&column.physical_name);
        fields.push(match column.kind {
            IndexedColumnKind::Text => format!("t.{name}::TEXT AS \"__column_{index}\""),
            IndexedColumnKind::Temporal(_) | IndexedColumnKind::Decimal => {
                format!("t.{name} AS \"__column_{index}\"")
            }
        });
    }
    fields.join(", ")
}

fn decode_current_row(
    row: &PgRow,
    columns: &[IndexedColumn],
) -> anyhow::Result<(i64, IndexedRow)> {
    let row_id: i64 = row.try_get("id")?;
    let row_revision: i64 = row.try_get("row_revision")?;
    let created_at: Option<jiff_sqlx::Timestamp> = row.try_get("created_at")?;
    let mut values = HashMap::from([
        ("id".to_string(), row_id.to_string()),
        ("row_revision".to_string(), row_revision.to_string()),
    ]);
    if let Some(created_at) = created_at {
        values.insert("created_at".to_string(), created_at.to_jiff().to_string());
    }
    for (index, column) in columns.iter().enumerate() {
        let alias = format!("__column_{index}");
        let value = match column.kind {
            IndexedColumnKind::Temporal(temporal_type) => Some(read_temporal_text(
                row,
                &alias,
                temporal_type,
                InstantText::Canonical,
            )?)
            .filter(|text| !text.is_empty()),
            IndexedColumnKind::Decimal => {
                crate::column_types::stored_decimal::read_optional(row, &alias)?
                    .map(|value| common::search::canonical_search_decimal(&value))
            }
            IndexedColumnKind::Text => row.try_get::<Option<String>, _>(alias.as_str())?,
        };
        if let Some(value) = value {
            values.insert(column.physical_name.clone(), value);
        }
    }
    Ok((
        row_id,
        IndexedRow {
            row_revision: u64::try_from(row_revision)?,
            deleted: row.try_get("deleted")?,
            values: PhysicalRow::from_storage(values),
        },
    ))
}

/// Row archiving writes numeric and temporal columns as their canonical text
/// and every other column as PostgreSQL's JSON, so each value is read by the
/// kind of its catalog column. An archive is only taken of a live row.
fn decode_archived_row(
    snapshot: &Value,
    row_id: i64,
    row_revision: i64,
    columns: &[IndexedColumn],
) -> anyhow::Result<IndexedRow> {
    let object = snapshot
        .as_object()
        .ok_or_else(|| anyhow::anyhow!("Archived row {row_id} is not an object"))?;
    let mut values = HashMap::from([
        ("id".to_string(), row_id.to_string()),
        ("row_revision".to_string(), row_revision.to_string()),
    ]);
    let created_at = IndexedColumn {
        physical_name: "created_at".to_string(),
        kind: IndexedColumnKind::Temporal(TemporalType::try_from(&FieldType::Instant(FieldPrecision::ZERO))?),
    };
    for column in columns.iter().chain([&created_at]) {
        let value = match (object.get(&column.physical_name), column.kind) {
            (None | Some(Value::Null), _) => None,
            (Some(Value::String(text)), IndexedColumnKind::Decimal) => Some(
                common::decimal::parse_decimal_exact(text)
                    .map(|value| common::search::canonical_search_decimal(&value))
                    .map_err(|error| anyhow::anyhow!("Archived row {row_id}: {error}"))?,
            ),
            (Some(Value::String(text)), _) => Some(text.clone()).filter(|text| !text.is_empty()),
            (Some(Value::Number(number)), IndexedColumnKind::Text)
                if number.is_i64() || number.is_u64() =>
            {
                Some(number.to_string())
            }
            (Some(Value::Bool(flag)), IndexedColumnKind::Text) => Some(flag.to_string()),
            (Some(value), _) => {
                return Err(anyhow::anyhow!(
                    "Archived row {row_id} has an unexpected value in '{}': {value}",
                    column.physical_name
                ));
            }
        };
        if let Some(value) = value {
            values.insert(column.physical_name.clone(), value);
        }
    }
    Ok(IndexedRow {
        row_revision: u64::try_from(row_revision)?,
        deleted: false,
        values: PhysicalRow::from_storage(values),
    })
}

pub fn notify_indexer(sender: &tokio::sync::mpsc::Sender<IndexCommand>, command: IndexCommand) {
    match sender.try_send(command) {
        Ok(()) | Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {}
        Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
            error!("Search indexer wake-up channel is closed; durable jobs will resume on restart");
        }
    }
}

#[derive(sqlx::FromRow)]
struct SearchIndexOutboxJob {
    id: i64,
    profile_name: String,
    table_name: String,
    row_id: i64,
    #[sqlx(try_from = "String")]
    operation: SearchIndexOperation,
    priority: i16,
    generation: i64,
}

/// The main loop for the background indexer task.
pub async fn indexer_task(
    pool: PgPool,
    mut receiver: Receiver<IndexCommand>,
    search_ready: Arc<AtomicBool>,
    searcher: Arc<search::SearcherService>,
) {
    info!("Background indexer task started.");
    let mut writers = match WriterThread::start() {
        Ok(writers) => writers,
        Err(error) => {
            search_ready.store(false, Ordering::Release);
            error!(%error, "Failed to start Tantivy writer thread");
            return;
        }
    };
    let mut scheduler = IndexScheduler::default();
    let mut poll = tokio::time::interval(OUTBOX_POLL_INTERVAL);
    poll.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut health = tokio::time::interval(OUTBOX_HEALTH_INTERVAL);
    health.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        if let Err(error) =
            drain_search_index_outbox(&pool, false, &mut writers, &mut scheduler, Some(&receiver))
                .await
        {
            error!(%error, "Failed to drain durable search-index outbox");
        }

        if writers.is_closed() {
            search_ready.store(false, Ordering::Release);
            break;
        }

        tokio::select! {
            command = receiver.recv() => {
                match command {
                    Some(IndexCommand::RebuildTable { profile_name, table_name, completion }) => {
                        let result = rebuild_table(&pool, &mut writers, &profile_name, &table_name)
                            .await
                            .map_err(|error| error.to_string());
                        let _ = completion.send(result);
                    }
                    Some(IndexCommand::RebuildProfile { profile_name, completion }) => {
                        let result = rebuild_profile(
                            &pool,
                            &mut writers,
                            &search_ready,
                            &searcher,
                            &profile_name,
                        )
                        .await
                        .map_err(|error| error.to_string());
                        let _ = completion.send(result);
                    }
                    Some(_) => debug!("Indexer wake-up received"),
                    None => break,
                }
            }
            _ = poll.tick() => {}
            _ = health.tick() => {
                if let Err(error) = log_search_index_outbox_health(&pool).await {
                    warn!(%error, "Failed to inspect search-index outbox health");
                }
            }
        }
    }
    search_ready.store(false, Ordering::Release);
    if let Err(error) = writers.finish().await {
        error!(%error, "Failed to shut down Tantivy writer thread");
    }
    warn!("Indexer channel closed. Task is shutting down.");
}

async fn lock_rebuild_catalog(tx: &mut Transaction<'_, Postgres>) -> anyhow::Result<()> {
    sqlx::query("LOCK TABLE schemas, table_definitions, table_row_archives IN SHARE MODE")
        .execute(&mut **tx)
        .await?;
    Ok(())
}

async fn lock_data_table(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_name: &str,
) -> anyhow::Result<(String, i64, String)> {
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        &mut **tx,
        profile_name,
        table_name,
    )
    .await
    .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    let source =
        crate::catalog::shared::table_source::load(&mut **tx, resolved.table_definition_id).await?;
    let qualified = source.physical_relation();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "LOCK TABLE {qualified} IN SHARE MODE"
    )))
    .execute(&mut **tx)
    .await?;
    Ok((
        source.read_sql(),
        resolved.table_definition_id,
        resolved.table_name,
    ))
}

async fn lock_profile_tables(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
) -> anyhow::Result<Vec<(String, i64, String)>> {
    let table_names = sqlx::query_scalar::<_, String>(
        r#"SELECT DISTINCT definition.table_name
           FROM table_definitions definition
           JOIN schemas owner ON owner.id = definition.schema_id
           WHERE definition.deleted = FALSE
             AND (owner.name = $1 OR definition.is_global = TRUE)
           ORDER BY definition.table_name"#,
    )
    .bind(profile_name)
    .fetch_all(&mut **tx)
    .await?;
    let mut tables = Vec::with_capacity(table_names.len());
    for table_name in table_names {
        tables.push(lock_data_table(tx, profile_name, &table_name).await?);
    }
    Ok(tables)
}

async fn next_rebuild_row_ids(
    connection: &mut PgConnection,
    qualified_table: &str,
    table_definition_id: i64,
    after_row_id: i64,
) -> anyhow::Result<Vec<i64>> {
    Ok(sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"SELECT source.row_id
           FROM (
               SELECT id AS row_id FROM {qualified_table} indexed_rows WHERE id > $1
               UNION
               SELECT source_row_id
               FROM table_row_archives
               WHERE table_definition_id = $2 AND source_row_id > $1
           ) source
           ORDER BY source.row_id
           LIMIT $3"#,
    )))
    .bind(after_row_id)
    .bind(table_definition_id)
    .bind(MAX_OUTBOX_BATCH_ROWS)
    .fetch_all(connection)
    .await?)
}

async fn add_complete_table_to_writer(
    connection: &mut PgConnection,
    writer: &mut WriterHandle,
    profile_name: &str,
    table_name: &str,
    qualified_table: &str,
    table_definition_id: i64,
) -> anyhow::Result<u64> {
    let mut after_row_id = 0_i64;
    let mut row_count = 0_u64;
    loop {
        let row_ids = next_rebuild_row_ids(
            connection,
            qualified_table,
            table_definition_id,
            after_row_id,
        )
        .await?;
        let Some(last_row_id) = row_ids.last().copied() else {
            break;
        };
        row_count = row_count.saturating_add(row_ids.len() as u64);
        handle_bulk_add_or_update(
            connection,
            writer,
            BulkIndexCommandData {
                profile_name: profile_name.to_string(),
                table_name: table_name.to_string(),
                row_ids,
            },
        )
        .await?;
        after_row_id = last_row_id;
    }
    Ok(row_count)
}

async fn rebuild_table(
    pool: &PgPool,
    writers: &mut WriterThread,
    profile_name: &str,
    table_name: &str,
) -> anyhow::Result<RebuildResult> {
    let mut tx = pool.begin().await?;
    lock_rebuild_catalog(&mut tx).await?;
    let resolved_table_name = crate::catalog::shared::table_resolution::resolve_visible_table(
        &mut *tx,
        profile_name,
        table_name,
    )
    .await
    .map_err(|error| anyhow::anyhow!(error.to_string()))?
    .table_name;
    let (qualified, table_definition_id, _) = lock_profile_tables(&mut tx, profile_name)
        .await?
        .into_iter()
        .find(|(_, _, candidate)| candidate == &resolved_table_name)
        .ok_or_else(|| anyhow::anyhow!("Resolved table disappeared during rebuild"))?;
    let mut writer = writers.get_or_open(profile_name).await?;
    let deleted_table_name = resolved_table_name.clone();
    writer
        .execute(move |writer| {
            writer.writer.delete_term(Term::from_field_text(
                writer.fields.table_name,
                &deleted_table_name,
            ));
            Ok(())
        })
        .await?;
    let result = add_complete_table_to_writer(
        &mut *tx,
        &mut writer,
        profile_name,
        &resolved_table_name,
        &qualified,
        table_definition_id,
    )
    .await;
    let row_count = match result {
        Ok(row_count) => row_count,
        Err(error) => {
            writers.rollback(profile_name).await?;
            return Err(error);
        }
    };
    if let Err(error) = writer.commit().await {
        writers.rollback(profile_name).await?;
        return Err(error);
    }
    sqlx::query("DELETE FROM search_index_outbox WHERE profile_name = $1 AND table_name = $2")
        .bind(profile_name)
        .bind(&resolved_table_name)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(RebuildResult {
        row_count,
        table_count: 1,
    })
}

fn rebuild_paths(profile_name: &str) -> (PathBuf, PathBuf, PathBuf) {
    let root = common::search::search_index_root();
    let nonce = jiff::Timestamp::now().as_nanosecond();
    (
        common::search::search_index_path(&root, profile_name),
        root.join(format!(
            ".{profile_name}.rebuild-{}-{nonce}",
            std::process::id()
        )),
        root.join(format!(
            ".{profile_name}.previous-{}-{nonce}",
            std::process::id()
        )),
    )
}

async fn rebuild_profile(
    pool: &PgPool,
    writers: &mut WriterThread,
    search_ready: &Arc<AtomicBool>,
    searcher: &Arc<search::SearcherService>,
    profile_name: &str,
) -> anyhow::Result<RebuildResult> {
    let mut tx = pool.begin().await?;
    lock_rebuild_catalog(&mut tx).await?;
    let profile_id =
        crate::catalog::shared::table_resolution::require_data_scope(&mut *tx, profile_name)
            .await
            .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    let tables = lock_profile_tables(&mut tx, profile_name).await?;

    writers.close(profile_name).await?;
    let (index_path, rebuild_path, previous_path) = rebuild_paths(profile_name);
    let mut writer = match writers.create_at(profile_name, rebuild_path.clone()).await {
        Ok(writer) => writer,
        Err(error) => {
            let _ = writers
                .execute(move |_| {
                    std::fs::remove_dir_all(rebuild_path)?;
                    Ok(())
                })
                .await;
            return Err(error);
        }
    };
    let mut row_count = 0_u64;
    let build_result: anyhow::Result<()> = async {
        for (qualified, definition_id, table_name) in &tables {
            row_count = row_count.saturating_add(
                add_complete_table_to_writer(
                    &mut *tx,
                    &mut writer,
                    profile_name,
                    table_name,
                    qualified,
                    *definition_id,
                )
                .await?,
            );
        }
        writer.commit().await?;
        Ok(())
    }
    .await;
    if let Err(error) = build_result {
        let _ = writer.rollback().await;
        let _ = writer.finish().await;
        let _ = writers
            .execute(move |_| {
                std::fs::remove_dir_all(rebuild_path)?;
                Ok(())
            })
            .await;
        return Err(error);
    }
    writer.finish().await?;

    let database_oid: i64 = sqlx::query_scalar(
        "SELECT oid::BIGINT FROM pg_database WHERE datname = current_database()",
    )
    .fetch_one(&mut *tx)
    .await?;
    let ready = search_ready.clone();
    let backend = searcher.clone();
    let swapped_profile = profile_name.to_string();
    let old_path = previous_path.clone();
    writers
        .execute(move |_| {
            std::fs::write(
                rebuild_path.join("postgresql_snapshot_complete"),
                format!(
                    "{}:account-full-path-v1:{database_oid}:{profile_id}\n",
                    common::search::SEARCH_INDEX_FORMAT_DIRECTORY,
                ),
            )?;
            ready.store(false, Ordering::Release);
            let result = backend.replace_profile_index(&swapped_profile, || {
                if index_path.exists() {
                    std::fs::rename(&index_path, &old_path)?;
                }
                if let Err(error) = std::fs::rename(&rebuild_path, &index_path) {
                    if old_path.exists() {
                        let _ = std::fs::rename(&old_path, &index_path);
                    }
                    return Err(error.into());
                }
                Ok(())
            });
            ready.store(true, Ordering::Release);
            result
        })
        .await?;

    sqlx::query("DELETE FROM search_index_outbox WHERE profile_name = $1")
        .bind(profile_name)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    if let Err(error) = writers
        .execute(move |_| {
            if previous_path.exists() {
                std::fs::remove_dir_all(previous_path)?;
            }
            Ok(())
        })
        .await
    {
        warn!(%error, %profile_name, "Failed to remove previous search-index generation");
    }
    Ok(RebuildResult {
        row_count,
        table_count: tables.len() as u64,
    })
}

async fn log_search_index_outbox_health(pool: &PgPool) -> anyhow::Result<()> {
    let (depth, retrying, max_attempts, now, oldest) = sqlx::query_as::<
        _,
        (i64, i64, i32, jiff_sqlx::Timestamp, Option<jiff_sqlx::Timestamp>),
    >(
        r#"SELECT COUNT(*)::BIGINT,
                  COUNT(*) FILTER (WHERE attempts > 0)::BIGINT,
                  COALESCE(MAX(attempts), 0)::INTEGER,
                  CURRENT_TIMESTAMP,
                  MIN(created_at)
           FROM search_index_outbox"#,
    )
    .fetch_one(pool)
    .await?;
    let oldest_age = oldest
        .map(|oldest| now.to_jiff().duration_since(oldest.to_jiff()))
        .unwrap_or_default();
    if retrying > 0 {
        warn!(
            depth,
            retrying,
            max_attempts,
            %oldest_age,
            "Search-index outbox contains retrying jobs; search results may omit recent rows"
        );
    } else if depth > 0 {
        info!(
            depth,
            %oldest_age, "Search-index outbox has pending work"
        );
    }
    Ok(())
}

async fn drain_search_index_outbox(
    pool: &PgPool,
    wait_for_worker_lock: bool,
    writers: &mut WriterThread,
    scheduler: &mut IndexScheduler,
    shutdown_receiver: Option<&Receiver<IndexCommand>>,
) -> anyhow::Result<()> {
    loop {
        if shutdown_receiver.is_some_and(|receiver| receiver.is_closed() || !receiver.is_empty()) {
            return Ok(());
        }
        let mut tx = pool.begin().await?;
        let owns_worker_lock = if wait_for_worker_lock {
            sqlx::query("SELECT pg_advisory_xact_lock($1)")
                .bind(OUTBOX_WORKER_LOCK_ID)
                .execute(&mut *tx)
                .await?;
            true
        } else {
            sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
                .bind(OUTBOX_WORKER_LOCK_ID)
                .fetch_one(&mut *tx)
                .await?
        };
        if !owns_worker_lock {
            return Ok(());
        }

        let jobs = sqlx::query_as::<_, SearchIndexOutboxJob>(
            r#"WITH next_bucket AS MATERIALIZED (
                   SELECT profile_name, table_name, operation, priority
                   FROM search_index_outbox
                   WHERE available_at <= CURRENT_TIMESTAMP
                   ORDER BY
                       CASE
                           WHEN $2 AND priority > 0 THEN 0
                           WHEN $2 THEN 1
                           ELSE 0
                       END,
                       priority,
                       id
                   LIMIT 1
               )
               SELECT job.id, job.profile_name, job.table_name, job.row_id,
                      job.operation, job.priority, job.generation
               FROM search_index_outbox job
               JOIN next_bucket bucket
                 ON bucket.profile_name = job.profile_name
                AND bucket.table_name = job.table_name
                AND bucket.operation = job.operation
                AND bucket.priority = job.priority
               WHERE job.available_at <= CURRENT_TIMESTAMP
               ORDER BY job.id
               LIMIT $1"#,
        )
        .bind(MAX_OUTBOX_BATCH_ROWS)
        .bind(scheduler.prefer_background())
        .fetch_all(&mut *tx)
        .await?;
        if jobs.is_empty() {
            tx.commit().await?;
            return Ok(());
        }
        let first = &jobs[0];
        let first_priority = first.priority;
        sqlx::query("SAVEPOINT search_index_batch")
            .execute(&mut *tx)
            .await?;
        // Tantivy commits before this PostgreSQL transaction commits. A crash can replay
        // successful jobs, so every index operation must remain idempotent.
        let result = process_outbox_jobs(&mut tx, &jobs, writers).await;

        match result {
            Ok(()) => {
                sqlx::query("RELEASE SAVEPOINT search_index_batch")
                    .execute(&mut *tx)
                    .await?;
                delete_outbox_jobs(&mut tx, &jobs).await?;
                tx.commit().await?;
                scheduler.record_batch(first_priority);
            }
            Err(batch_error) => {
                if writers.is_closed() {
                    return Err(batch_error);
                }
                sqlx::query("ROLLBACK TO SAVEPOINT search_index_batch")
                    .execute(&mut *tx)
                    .await?;
                sqlx::query("RELEASE SAVEPOINT search_index_batch")
                    .execute(&mut *tx)
                    .await?;

                if jobs.len() == 1 {
                    defer_outbox_jobs(&mut tx, &jobs, &batch_error.to_string()).await?;
                    error!(
                        job_id = first.id,
                        profile_name = %first.profile_name,
                        table_name = %first.table_name,
                        row_id = first.row_id,
                        error = %batch_error,
                        "Search indexing job failed and remains queued"
                    );
                    tx.commit().await?;
                    continue;
                }

                warn!(
                    profile_name = %first.profile_name,
                    table_name = %first.table_name,
                    job_count = jobs.len(),
                    error = %batch_error,
                    "Bulk search indexing failed; isolating jobs"
                );
                for job in jobs {
                    sqlx::query("SAVEPOINT search_index_job")
                        .execute(&mut *tx)
                        .await?;
                    match process_outbox_jobs(&mut tx, std::slice::from_ref(&job), writers).await {
                        Ok(()) => {
                            sqlx::query("RELEASE SAVEPOINT search_index_job")
                                .execute(&mut *tx)
                                .await?;
                            delete_outbox_jobs(&mut tx, std::slice::from_ref(&job)).await?;
                        }
                        Err(job_error) => {
                            if writers.is_closed() {
                                return Err(job_error);
                            }
                            sqlx::query("ROLLBACK TO SAVEPOINT search_index_job")
                                .execute(&mut *tx)
                                .await?;
                            sqlx::query("RELEASE SAVEPOINT search_index_job")
                                .execute(&mut *tx)
                                .await?;
                            defer_outbox_jobs(
                                &mut tx,
                                std::slice::from_ref(&job),
                                &job_error.to_string(),
                            )
                            .await?;
                            error!(
                                job_id = job.id,
                                profile_name = %job.profile_name,
                                table_name = %job.table_name,
                                row_id = job.row_id,
                                error = %job_error,
                                "Search indexing job failed and remains queued"
                            );
                        }
                    }
                }
                tx.commit().await?;
                scheduler.record_batch(first_priority);
            }
        }
    }
}

/// Drains all currently available durable jobs. Primarily useful for
/// deterministic tests and administrative synchronization.
pub async fn synchronize_search_index(pool: &PgPool) -> anyhow::Result<()> {
    let mut writers = WriterThread::start()?;
    let mut scheduler = IndexScheduler::default();
    let result = drain_search_index_outbox(pool, true, &mut writers, &mut scheduler, None).await;
    let finish_result = writers.finish().await;
    result?;
    finish_result
}

async fn process_outbox_jobs(
    connection: &mut PgConnection,
    jobs: &[SearchIndexOutboxJob],
    writers: &mut WriterThread,
) -> anyhow::Result<()> {
    let first = jobs
        .first()
        .ok_or_else(|| anyhow::anyhow!("Cannot process an empty search-index batch"))?;
    let row_ids = jobs.iter().map(|job| job.row_id).collect::<Vec<_>>();
    let result = async {
        match first.operation {
            SearchIndexOperation::Upsert => {
                let batch = prepare_index_batch(
                    connection,
                    BulkIndexCommandData {
                        profile_name: first.profile_name.clone(),
                        table_name: first.table_name.clone(),
                        row_ids,
                    },
                )
                .await?;
                writers
                    .apply_and_commit(&first.profile_name, move |writer| batch.apply(writer))
                    .await
            }
            SearchIndexOperation::Delete => {
                let table_name = first.table_name.clone();
                writers
                    .apply_and_commit(&first.profile_name, move |writer| {
                        handle_bulk_delete(writer, &table_name, &row_ids)
                    })
                    .await
            }
        }
    }
    .await;
    result.map_err(|error| {
        anyhow::anyhow!(
            "Search-index job for profile '{}' and table '{}' failed: {error}",
            first.profile_name,
            first.table_name,
        )
    })
}

async fn delete_outbox_jobs(
    tx: &mut Transaction<'_, Postgres>,
    jobs: &[SearchIndexOutboxJob],
) -> Result<(), sqlx::Error> {
    let job_ids = jobs.iter().map(|job| job.id).collect::<Vec<_>>();
    let generations = jobs.iter().map(|job| job.generation).collect::<Vec<_>>();
    sqlx::query(
        r#"DELETE FROM search_index_outbox pending
           USING UNNEST($1::BIGINT[], $2::BIGINT[]) AS processed(id, generation)
           WHERE pending.id = processed.id
             AND pending.generation = processed.generation"#,
    )
    .bind(job_ids)
    .bind(generations)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn defer_outbox_jobs(
    tx: &mut Transaction<'_, Postgres>,
    jobs: &[SearchIndexOutboxJob],
    last_error: &str,
) -> Result<(), sqlx::Error> {
    let job_ids = jobs.iter().map(|job| job.id).collect::<Vec<_>>();
    let generations = jobs.iter().map(|job| job.generation).collect::<Vec<_>>();
    sqlx::query(
        r#"UPDATE search_index_outbox pending
           SET attempts = attempts + 1,
               last_error = $3,
               available_at = CURRENT_TIMESTAMP
                   + POWER(2, LEAST(attempts + 1, 6)) * INTERVAL '1 second'
           FROM UNNEST($1::BIGINT[], $2::BIGINT[]) AS processed(id, generation)
           WHERE pending.id = processed.id
             AND pending.generation = processed.generation"#,
    )
    .bind(job_ids)
    .bind(generations)
    .bind(last_error)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn handle_bulk_add_or_update(
    connection: &mut PgConnection,
    index_writer: &mut WriterHandle,
    data: BulkIndexCommandData,
) -> anyhow::Result<()> {
    if data.row_ids.is_empty() {
        return Ok(());
    }
    let batch = prepare_index_batch(connection, data).await?;
    index_writer
        .execute(move |writer| batch.apply(writer))
        .await
}

async fn prepare_index_batch(
    connection: &mut PgConnection,
    data: BulkIndexCommandData,
) -> anyhow::Result<PreparedIndexBatch> {
    let started = Instant::now();
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        &mut *connection,
        &data.profile_name,
        &data.table_name,
    )
    .await?;
    let source =
        crate::catalog::shared::table_source::load(&mut *connection, resolved.table_definition_id)
            .await?;
    let qualified_table = source.read_sql();
    let columns = load_indexed_columns(&mut *connection, resolved.table_definition_id).await?;
    let projections = crate::capabilities::registry()
        .index_projections(
            &mut *connection,
            &data.profile_name,
            resolved.table_definition_id,
        )
        .await?;
    let query_str = format!(
        "SELECT {} FROM {} t WHERE id = ANY($1)",
        indexed_row_select(&columns),
        qualified_table,
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(query_str))
        .bind(&data.row_ids)
        .fetch_all(&mut *connection)
        .await?;

    let mut prepared_rows = Vec::with_capacity(rows.len());
    for row in rows {
        let (row_id, mut indexed) = decode_current_row(&row, &columns)?;
        projections.apply(row_id, &mut indexed.values)?;
        prepared_rows.push((row_id, indexed));
    }
    let archive_row_ids = if source.storage.is_some() {
        prepared_rows.iter().map(|(id, _)| *id).collect::<Vec<_>>()
    } else {
        data.row_ids.clone()
    };
    let archives = if source.history()
        == crate::catalog::module_tables::table_spec::HistoryPolicy::ManagedVersions
    {
        load_archived_rows(
            &mut *connection,
            resolved.table_definition_id,
            &source,
            &archive_row_ids,
            &columns,
            &projections,
        )
        .await?
    } else {
        Vec::new()
    };
    Ok(PreparedIndexBatch {
        profile_name: data.profile_name,
        table_name: data.table_name,
        table_definition_id: resolved.table_definition_id,
        row_ids: data.row_ids,
        rows: prepared_rows,
        archives,
        started,
    })
}

struct PreparedIndexBatch {
    profile_name: String,
    table_name: String,
    table_definition_id: i64,
    row_ids: Vec<i64>,
    rows: Vec<(i64, IndexedRow)>,
    archives: Vec<(i64, i64, IndexedRow)>,
    started: Instant,
}

impl PreparedIndexBatch {
    fn apply(self, index_writer: &mut ProfileIndexWriter) -> anyhow::Result<()> {
        let requested_rows = self.row_ids.len();
        let fetched_rows = self.rows.len();
        let mut indexed_rows = 0;
        let writer = &mut index_writer.writer;
        let fields = &index_writer.fields;
        for row_id in &self.row_ids {
            delete_row_from_writer(writer, fields, &self.table_name, *row_id);
            writer.delete_query(Box::new(RegexQuery::from_pattern(
                &format!("__archive__:{}:{row_id}:.*", self.table_definition_id),
                fields.row_key,
            )?))?;
        }
        for (row_id, row) in self.rows {
            if add_row_to_writer(writer, fields, &self.table_name, row_id, &row)? {
                indexed_rows += 1;
            }
        }
        for (row_id, version, archived) in self.archives {
            let row_key = archived_search_row_key(self.table_definition_id, row_id, version);
            writer.delete_term(Term::from_field_text(fields.row_key, &row_key));
            add_document_to_writer(
                writer,
                fields,
                &self.table_name,
                row_id,
                &row_key,
                &archived,
            )?;
        }
        info!(
            profile_name = %self.profile_name,
            table_name = %self.table_name,
            requested_rows,
            fetched_rows,
            indexed_rows,
            removed_rows = requested_rows - indexed_rows,
            elapsed_ms = self.started.elapsed().as_millis(),
            "Bulk search index update completed"
        );
        Ok(())
    }
}

fn handle_bulk_delete(
    index_writer: &mut ProfileIndexWriter,
    table_name: &str,
    row_ids: &[i64],
) -> anyhow::Result<()> {
    if row_ids.is_empty() {
        return Ok(());
    }
    for row_id in row_ids {
        let row_key = search_schema::search_row_key(table_name, *row_id);
        index_writer
            .writer
            .delete_term(Term::from_field_text(index_writer.fields.row_key, &row_key));
    }
    Ok(())
}

fn add_row_to_writer(
    writer: &mut IndexWriter,
    fields: &SchemaFields,
    table_name: &str,
    row_id: i64,
    row: &IndexedRow,
) -> anyhow::Result<bool> {
    delete_row_from_writer(writer, fields, table_name, row_id);
    let row_key = search_schema::search_row_key(table_name, row_id);

    add_document_to_writer(writer, fields, table_name, row_id, &row_key, row)
}

fn add_document_to_writer(
    writer: &mut IndexWriter,
    fields: &SchemaFields,
    table_name: &str,
    row_id: i64,
    row_key: &str,
    row: &IndexedRow,
) -> anyhow::Result<bool> {
    if row.deleted {
        return Ok(false);
    }

    let object = indexed_object(&row.values);
    if object.is_empty() {
        return Ok(false);
    }

    let mut document = TantivyDocument::default();
    document.add_u64(fields.pg_id, row_id as u64);
    document.add_u64(fields.row_revision, row.row_revision);
    let archive = common::search::parse_archived_search_row_key(row_key);
    document.add_u64(fields.is_archived, u64::from(archive.is_some()));
    document.add_u64(
        fields.table_definition_id,
        archive.map(|item| item.0 as u64).unwrap_or_default(),
    );
    document.add_u64(
        fields.version_number,
        archive.map(|item| item.2 as u64).unwrap_or_default(),
    );
    document.add_text(fields.table_name, table_name);
    document.add_text(fields.row_key, &row_key);
    document.add_text(fields.all_text, aggregate_text(&object));
    document.add_object(fields.data_word, object.clone());
    document.add_object(fields.data_ngram, object.clone());
    document.add_object(fields.data_exact, object);

    writer.add_document(document)?;
    Ok(true)
}

async fn load_archived_rows(
    connection: &mut PgConnection,
    table_definition_id: i64,
    source: &crate::catalog::shared::table_source::TableSource,
    row_ids: &[i64],
    columns: &[IndexedColumn],
    projections: &crate::capabilities::IndexProjections<impl crate::capabilities::IndexProjection>,
) -> anyhow::Result<Vec<(i64, i64, IndexedRow)>> {
    if source.link_paths.is_some() {
        let query = format!(
            "SELECT archive.source_row_id AS archive_row_id, archive.version_number AS archive_version, {}
             FROM table_row_archives archive CROSS JOIN LATERAL {} t
             WHERE archive.table_definition_id = $1 AND archive.source_row_id = ANY($2)
             ORDER BY archive.source_row_id, archive.version_number",
            indexed_row_select(columns), source.snapshot_sql("archive.snapshot"),
        );
        return sqlx::query(sqlx::AssertSqlSafe(query)).bind(table_definition_id).bind(row_ids)
            .fetch_all(&mut *connection).await?.into_iter().map(|row| {
                let id = row.try_get("archive_row_id")?;
                let version = row.try_get("archive_version")?;
                let (_, mut indexed) = decode_current_row(&row, columns)?;
                projections.apply(id, &mut indexed.values)?;
                Ok((id, version, indexed))
            }).collect();
    }
    let archives = sqlx::query(
        "SELECT source_row_id, version_number, source_row_revision, snapshot
         FROM table_row_archives
         WHERE table_definition_id = $1 AND source_row_id = ANY($2)
         ORDER BY source_row_id, version_number",
    )
    .bind(table_definition_id)
    .bind(row_ids)
    .fetch_all(&mut *connection)
    .await?;

    archives
        .into_iter()
        .map(|archive| {
            let source_row_id: i64 = archive.try_get("source_row_id")?;
            let version_number: i64 = archive.try_get("version_number")?;
            let row_revision: i64 = archive.try_get("source_row_revision")?;
            let snapshot: Value = archive.try_get("snapshot")?;
            let mut archived =
                decode_archived_row(&snapshot, source_row_id, row_revision, columns)?;
            projections.apply(source_row_id, &mut archived.values)?;
            Ok((source_row_id, version_number, archived))
        })
        .collect()
}

fn delete_row_from_writer(
    writer: &mut IndexWriter,
    fields: &SchemaFields,
    table_name: &str,
    row_id: i64,
) {
    let row_key = search_schema::search_row_key(table_name, row_id);
    writer.delete_term(Term::from_field_text(fields.row_key, &row_key));
}

/// Builds the indexable JSON view of a row.
fn indexed_object(values: &PhysicalRow<String>) -> BTreeMap<String, OwnedValue> {
    values
        .iter()
        .filter_map(|(key, value)| {
            let trimmed = value.trim();
            (!trimmed.is_empty())
                .then(|| (normalize_column_name(key), OwnedValue::from(trimmed.to_string())))
        })
        .collect()
}

fn aggregate_text(object: &BTreeMap<String, OwnedValue>) -> String {
    object
        .values()
        .filter_map(|value| match value {
            OwnedValue::Str(text) => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::modules::accounting::index_projection::project_account_number;
    use common::search::{create_search_schema, json_path_term, register_tokenizers};
    use serde_json::json;
    use tantivy::Term;

    #[test]
    fn scheduler_prioritizes_one_background_batch_after_interactive_burst() {
        let mut scheduler = IndexScheduler::default();
        for _ in 0..INTERACTIVE_BATCHES_BEFORE_BACKGROUND {
            assert!(!scheduler.prefer_background());
            scheduler.record_batch(crate::search::SearchIndexPriority::Interactive.value());
        }
        assert!(scheduler.prefer_background());
        scheduler.record_batch(crate::search::SearchIndexPriority::Import.value());
        assert!(!scheduler.prefer_background());
    }

    fn build_test_index() -> (tantivy::Index, SchemaFields) {
        let schema = create_search_schema();
        let index = tantivy::Index::create_in_ram(schema.clone());
        register_tokenizers(&index).expect("test index tokenizers should register");
        let fields = SchemaFields::from(&schema).expect("test schema should match search fields");
        (index, fields)
    }

    fn indexed_row(values: &[(&str, &str)]) -> IndexedRow {
        IndexedRow {
            row_revision: 1,
            deleted: false,
            values: PhysicalRow::from_storage(
                values
                    .iter()
                    .map(|(name, value)| (name.to_string(), value.to_string()))
                    .collect(),
            ),
        }
    }

    fn indexed_column(physical_name: &str, kind: IndexedColumnKind) -> IndexedColumn {
        IndexedColumn {
            physical_name: physical_name.to_string(),
            kind,
        }
    }

    fn index_rows_with_single_row_commits(
        rows: &[(i64, IndexedRow)],
    ) -> (tantivy::Index, SchemaFields) {
        let (index, fields) = build_test_index();
        for (row_id, row) in rows {
            let mut writer = index.writer(50_000_000).expect("test writer should open");
            add_row_to_writer(&mut writer, &fields, "table1", *row_id, row)
                .expect("single row indexing should succeed");
            writer.commit().expect("single row commit should succeed");
        }
        (index, fields)
    }

    fn index_rows_with_one_bulk_commit(rows: &[(i64, IndexedRow)]) -> (tantivy::Index, SchemaFields) {
        let (index, fields) = build_test_index();
        let mut writer = index.writer(50_000_000).expect("test writer should open");
        for (row_id, row) in rows {
            add_row_to_writer(&mut writer, &fields, "table1", *row_id, row)
                .expect("bulk row indexing should succeed");
        }
        writer.commit().expect("bulk commit should succeed");
        (index, fields)
    }

    fn doc_freq(index: &tantivy::Index, term: &Term) -> u64 {
        let reader = index.reader().expect("test reader should open");
        reader
            .searcher()
            .doc_freq(term)
            .expect("doc frequency lookup should succeed")
    }

    #[test]
    fn bulk_indexing_has_same_terms_as_single_row_indexing() {
        let rows = vec![
            (
                1,
                indexed_row(&[
                    ("id", "1"),
                    ("Name", "Alpha Beta"),
                    ("Amount", "42"),
                    ("Whitespace", "   "),
                    ("Flag", "true"),
                ]),
            ),
            (
                2,
                indexed_row(&[
                    ("id", "2"),
                    ("Name", "Cafe Delta"),
                    ("Amount", "17"),
                    ("Note", "Alpha again"),
                ]),
            ),
        ];

        let (single_index, single_fields) = index_rows_with_single_row_commits(&rows);
        let (bulk_index, bulk_fields) = index_rows_with_one_bulk_commit(&rows);

        let term_pairs = vec![
            (
                Term::from_field_text(single_fields.row_key, "table1:1"),
                Term::from_field_text(bulk_fields.row_key, "table1:1"),
            ),
            (
                Term::from_field_text(single_fields.row_key, "table1:2"),
                Term::from_field_text(bulk_fields.row_key, "table1:2"),
            ),
            (
                Term::from_field_text(single_fields.all_text, "alpha"),
                Term::from_field_text(bulk_fields.all_text, "alpha"),
            ),
            (
                Term::from_field_text(single_fields.all_text, "beta"),
                Term::from_field_text(bulk_fields.all_text, "beta"),
            ),
            (
                Term::from_field_text(single_fields.all_text, "42"),
                Term::from_field_text(bulk_fields.all_text, "42"),
            ),
            (
                json_path_term(single_fields.data_word, "name", "alpha"),
                json_path_term(bulk_fields.data_word, "name", "alpha"),
            ),
            (
                json_path_term(single_fields.data_word, "amount", "42"),
                json_path_term(bulk_fields.data_word, "amount", "42"),
            ),
            (
                json_path_term(single_fields.data_ngram, "name", "alp"),
                json_path_term(bulk_fields.data_ngram, "name", "alp"),
            ),
            (
                json_path_term(single_fields.data_exact, "name", "alpha beta"),
                json_path_term(bulk_fields.data_exact, "name", "alpha beta"),
            ),
        ];

        for (single_term, bulk_term) in term_pairs {
            assert_eq!(
                doc_freq(&single_index, &single_term),
                doc_freq(&bulk_index, &bulk_term)
            );
        }
    }

    #[test]
    fn deleted_row_removes_existing_document() {
        let (index, fields) = build_test_index();
        let mut writer = index.writer(50_000_000).expect("test writer should open");
        add_row_to_writer(
            &mut writer,
            &fields,
            "table1",
            1,
            &indexed_row(&[("Name", "Indexed")]),
        )
        .expect("active row should index");
        writer.commit().expect("initial commit should succeed");
        drop(writer);

        let row_key = Term::from_field_text(fields.row_key, "table1:1");
        assert_eq!(doc_freq(&index, &row_key), 1);

        let mut writer = index.writer(50_000_000).expect("test writer should reopen");
        let indexed = add_row_to_writer(
            &mut writer,
            &fields,
            "table1",
            1,
            &IndexedRow {
                deleted: true,
                ..indexed_row(&[("Name", "Indexed")])
            },
        )
        .expect("deleted row should synchronize");
        writer.commit().expect("delete commit should succeed");

        assert!(!indexed);
        assert_eq!(doc_freq(&index, &row_key), 0);
    }

    #[test]
    fn missing_bulk_row_removes_existing_document() {
        let (index, fields) = build_test_index();
        let mut writer = index.writer(50_000_000).expect("test writer should open");
        add_row_to_writer(
            &mut writer,
            &fields,
            "table1",
            1,
            &indexed_row(&[("Name", "Stale")]),
        )
        .expect("initial row should index");
        writer.commit().expect("initial commit should succeed");
        drop(writer);

        let row_key = Term::from_field_text(fields.row_key, "table1:1");
        assert_eq!(doc_freq(&index, &row_key), 1);

        let mut writer = index.writer(50_000_000).expect("test writer should reopen");
        delete_row_from_writer(&mut writer, &fields, "table1", 1);
        writer.commit().expect("missing-row cleanup should commit");

        assert_eq!(doc_freq(&index, &row_key), 0);
    }

    #[test]
    fn journal_name_is_indexed_under_the_virtual_journal_table() {
        let (index, fields) = build_test_index();
        let mut writer = index.writer(50_000_000).expect("test writer should open");
        add_row_to_writer(
            &mut writer,
            &fields,
            JOURNAL_TABLE_NAME,
            42,
            &indexed_row(&[("journal_name", "Sales 2026"), ("currency", "EUR")]),
        )
        .expect("journal should index");
        writer
            .commit()
            .expect("journal index commit should succeed");

        assert_eq!(
            doc_freq(
                &index,
                &Term::from_field_text(fields.row_key, "journal_books:42")
            ),
            1
        );
        assert_eq!(
            doc_freq(
                &index,
                &json_path_term(fields.data_word, "journal_name", "sales")
            ),
            1
        );
    }

    #[test]
    fn archived_rows_index_catalog_columns_by_kind_but_not_version_companions() {
        let instant = TemporalType::try_from(&FieldType::Instant(FieldPrecision::ZERO)).unwrap();
        let columns = [
            indexed_column("1", IndexedColumnKind::Text),
            indexed_column("account_id", IndexedColumnKind::Text),
            indexed_column("2", IndexedColumnKind::Text),
            indexed_column("3", IndexedColumnKind::Decimal),
            indexed_column("4", IndexedColumnKind::Temporal(instant)),
            indexed_column("5", IndexedColumnKind::Text),
            indexed_column("6", IndexedColumnKind::Text),
        ];
        let archived = decode_archived_row(
            &json!({
                "id": 2,
                "deleted": false,
                "version": 8,
                "row_revision": 5,
                "1": 12,
                "1_version": 3,
                "account_id": 501100,
                "account_id_version": 4,
                "2": "Invoice Alpha",
                "3": "10.50",
                "4": "2026-10-12T10:00:00Z",
                "5": true,
                "6": null,
                "created_at": "2026-10-01T08:00:00Z"
            }),
            2,
            5,
            &columns,
        )
        .unwrap();

        assert_eq!(archived.row_revision, 5);
        assert!(!archived.deleted);
        let mut values = archived.values.into_inner().into_iter().collect::<Vec<_>>();
        values.sort();
        let expected = [
            ("1", "12"),
            ("2", "Invoice Alpha"),
            ("3", "10.5"),
            ("4", "2026-10-12T10:00:00Z"),
            ("5", "true"),
            ("account_id", "501100"),
            ("created_at", "2026-10-01T08:00:00Z"),
            ("id", "2"),
            ("row_revision", "5"),
        ]
        .map(|(name, value)| (name.to_string(), value.to_string()));
        assert_eq!(values, expected);
    }

    #[test]
    fn archived_rows_refuse_values_their_column_kind_cannot_hold() {
        for (kind, value) in [
            (IndexedColumnKind::Decimal, json!(10.5)),
            (IndexedColumnKind::Decimal, json!("1e2")),
            (IndexedColumnKind::Text, json!(10.5)),
            (IndexedColumnKind::Text, json!({"nested": 1})),
            (
                IndexedColumnKind::Temporal(TemporalType::try_from(&FieldType::Date).unwrap()),
                json!(20261012),
            ),
        ] {
            let columns = [indexed_column("1", kind)];
            assert!(decode_archived_row(&json!({ "1": value }), 1, 1, &columns).is_err());
        }
        let columns = [indexed_column("1", IndexedColumnKind::Text)];
        assert!(decode_archived_row(&json!(["1"]), 1, 1, &columns).is_err());
    }

    #[test]
    fn account_number_is_searchable_in_dynamic_and_journal_columns() {
        for column in ["7", "account_id"] {
            let paths = HashMap::from([
                (42, "221201".to_string()),
                (43, "501201".to_string()),
            ]);
            let rows = [(1, 42), (2, 43)].map(|(row_id, account_id)| {
                let values = HashMap::from([(column.to_string(), account_id.to_string())]);
                (
                    row_id,
                    IndexedRow {
                        row_revision: 1,
                        deleted: false,
                        values: project_account_number(values, Some(column), &paths).unwrap(),
                    },
                )
            });
            let (index, fields) = index_rows_with_one_bulk_commit(&rows);
            let searcher = index.reader().unwrap().searcher();
            for (field, text, expected) in [
                (fields.data_exact, "221201", 1),
                (fields.data_word, "221201", 1),
                (fields.data_ngram, "201", 2),
                (fields.data_ngram, "221", 1),
                (fields.data_exact, "42", 0),
            ] {
                let query = tantivy::query::TermQuery::new(
                    json_path_term(field, column, text),
                    tantivy::schema::IndexRecordOption::Basic,
                );
                assert_eq!(
                    searcher.search(&query, &tantivy::collector::Count).unwrap(),
                    expected
                );
            }
            let query = tantivy::query::TermQuery::new(
                Term::from_field_text(fields.all_text, "assets"),
                tantivy::schema::IndexRecordOption::Basic,
            );
            assert_eq!(
                searcher.search(&query, &tantivy::collector::Count).unwrap(),
                1
            );
        }
    }

    #[test]
    fn updating_current_document_preserves_an_archived_version() {
        let (index, fields) = build_test_index();
        let archive_key = archived_search_row_key(40, 7, 1);
        let mut writer = index.writer(50_000_000).expect("test writer should open");
        add_document_to_writer(
            &mut writer,
            &fields,
            "customers",
            7,
            &archive_key,
            &indexed_row(&[("1", "Old name")]),
        )
        .expect("archive should index");
        add_row_to_writer(
            &mut writer,
            &fields,
            "customers",
            7,
            &indexed_row(&[("1", "Old name")]),
        )
        .expect("current row should index");
        writer.commit().expect("initial documents should commit");
        drop(writer);

        let mut writer = index.writer(50_000_000).expect("test writer should reopen");
        add_row_to_writer(
            &mut writer,
            &fields,
            "customers",
            7,
            &indexed_row(&[("1", "New name")]),
        )
        .expect("current row should update");
        writer
            .commit()
            .expect("updated current document should commit");

        assert_eq!(
            doc_freq(&index, &Term::from_field_text(fields.row_key, &archive_key)),
            1
        );
        assert_eq!(
            doc_freq(
                &index,
                &Term::from_field_text(fields.row_key, "customers:7")
            ),
            1
        );
        assert_eq!(
            doc_freq(&index, &json_path_term(fields.data_exact, "1", "old name")),
            1
        );
        assert_eq!(
            doc_freq(&index, &json_path_term(fields.data_exact, "1", "new name")),
            1
        );
    }
}
