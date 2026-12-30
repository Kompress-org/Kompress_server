use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Instant;

use crate::catalog::repo::profiles::{self, ProfileRef};
use crate::catalog::shared::column_mapping::{
    load_internal_column_names, load_table_column_mappings,
};
use crate::catalog::shared::row_data::PhysicalRow;
use crate::catalog::shared::schema_qualifier::qualify_table_name_for_data;
use crate::column_types::temporal::{InstantText, TemporalType, read_temporal_text};
pub use crate::search::commands::{
    BulkIndexCommandData, IndexCommand, IndexCommandData, RebuildResult,
};
use crate::search::outbox::SearchIndexOperation;
use sqlx::postgres::PgRow;
use sqlx::{PgConnection, PgPool, Postgres, Row, Transaction};
use search::{ProfileIndexWriter, RowDocument, WriterHandle, WriterThread};
use tokio::sync::mpsc::Receiver;
use tokio::time::{Duration, MissedTickBehavior};
use tracing::{debug, error, info, warn};

const MAX_OUTBOX_BATCH_ROWS: i64 = 256;
const INTERACTIVE_BATCHES_BEFORE_BACKGROUND: usize = 8;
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
    let profiles = profiles::data_profiles(pool).await?;

    for ProfileRef { id: profile_id, name: profile_name } in profiles {
        let index_path =
            search::search_index_path(&search::search_index_root(), &profile_name);
        let ready_marker = index_path.join("postgresql_snapshot_complete");
        let expected_marker = format!(
            "{}:resolved-links-v1:{database_oid}:{profile_id}\n",
            search::SEARCH_INDEX_FORMAT_DIRECTORY,
        );
        let marker_path = ready_marker.clone();
        let marker_value = expected_marker.clone();
        if writers
            .run_blocking(move || {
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
            .run_blocking(move || {
                if index_path.exists() {
                    std::fs::remove_dir_all(&index_path)?;
                }
                Ok(())
            })
            .await?;
        let mut profile_writer = writers.get_or_open(&profile_name).await?;
        let table_names = sqlx::query_scalar!(
            r#"SELECT DISTINCT definition.table_name
               FROM table_definitions definition
               JOIN schemas owner ON owner.id = definition.schema_id
               WHERE (owner.name = $1 OR definition.is_global = TRUE) AND definition.deleted = FALSE
               ORDER BY definition.table_name"#,
            &profile_name,
        )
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
                sqlx::query_scalar!(
                    r#"SELECT DISTINCT source_row_id
                       FROM table_row_versions
                       WHERE table_definition_id = $1"#,
                    resolved.table_definition_id,
                )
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
            .run_blocking(move || {
                std::fs::write(ready_marker, expected_marker)?;
                Ok(())
            })
            .await?;
        info!(%profile_name, "Initialized search index from PostgreSQL");
    }
    Ok(())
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
    link: Option<IndexedLink>,
}

#[derive(Debug)]
struct IndexedLink {
    target: i64,
    version: String,
    mode: common::proto::kompress::table_definition::LinkMode,
}

/// One row as the index stores it. Each value is already the search spelling
/// of its column, so nothing downstream has to guess a type from text.
#[derive(Debug)]
struct IndexedRow {
    row_revision: u64,
    deleted: bool,
    values: PhysicalRow<String>,
    /// Link ids by physical column: exact matches find rows by the id while
    /// text searches see the label.
    link_ids: HashMap<String, String>,
}

impl IndexedRow {
    /// The document this row is indexed as, or `None` for a deleted row.
    fn document(&self) -> Option<RowDocument<'_>> {
        (!self.deleted).then(|| RowDocument {
            row_revision: self.row_revision,
            values: &self.values,
            link_ids: &self.link_ids,
        })
    }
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
    let links = sqlx::query!(
        "SELECT column_id, linked_table_id, version_column_name, mode
         FROM table_definition_links WHERE source_table_id = $1",
        table_definition_id,
    ).fetch_all(&mut *connection).await?;
    load_table_column_mappings(&mut *connection, table_definition_id, &[])
        .await?
        .into_iter()
        .filter(|column| !internal_columns.contains(&column.physical_name))
        .map(|column| -> anyhow::Result<IndexedColumn> {
            let kind = if let Ok(temporal_type) = TemporalType::try_from(&column.field_type) {
                IndexedColumnKind::Temporal(temporal_type)
            } else if column.field_type.is_decimal() {
                IndexedColumnKind::Decimal
            } else {
                IndexedColumnKind::Text
            };
            let link = links.iter().find(|row| matches!(column.field_type, common::field_type::FieldType::Link(_))
                && row.column_id == column.id)
                .map(|row| -> anyhow::Result<IndexedLink> {
                    Ok(IndexedLink {
                        target: row.linked_table_id,
                        version: row.version_column_name.clone(),
                        mode: crate::table_definition::models::parse_link_mode(row.mode)?,
                    })
                }).transpose()?;
            Ok(IndexedColumn { physical_name: column.physical_name, kind, link })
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
        if let Some(link) = &column.link {
            fields.push(format!("t.{} AS \"__link_version_{index}\"",
                crate::catalog::shared::table_source::quote(&link.version)));
        }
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
            link_ids: HashMap::new(),
        },
    ))
}

pub fn notify_indexer(sender: &tokio::sync::mpsc::Sender<IndexCommand>, command: IndexCommand) {
    match sender.try_send(command) {
        Ok(()) | Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {}
        Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
            error!("Search indexer wake-up channel is closed; durable jobs will resume on restart");
        }
    }
}

struct SearchIndexOutboxJob {
    id: i64,
    profile_name: String,
    table_name: String,
    row_id: i64,
    operation: SearchIndexOperation,
    priority: i16,
    generation: i64,
    fanout_depth: i16,
}

/// The main loop for the background indexer task.
pub async fn indexer_task(
    pool: PgPool,
    mut receiver: Receiver<IndexCommand>,
    search_ready: Arc<AtomicBool>,
    searcher: Arc<super::SearcherService>,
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
    sqlx::query("LOCK TABLE schemas, table_definitions, table_row_versions IN SHARE MODE")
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
    let table_names = sqlx::query_scalar!(
        r#"SELECT DISTINCT definition.table_name
           FROM table_definitions definition
           JOIN schemas owner ON owner.id = definition.schema_id
           WHERE (owner.name = $1 OR definition.is_global = TRUE) AND definition.deleted = FALSE
           ORDER BY definition.table_name"#,
        profile_name,
    )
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
               FROM table_row_versions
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
            writer.delete_table(&deleted_table_name);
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
    sqlx::query!("DELETE FROM search_index_outbox WHERE profile_name = $1 AND table_name = $2", profile_name, &resolved_table_name)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(RebuildResult {
        row_count,
        table_count: 1,
    })
}

fn rebuild_paths(profile_name: &str) -> (PathBuf, PathBuf, PathBuf) {
    let root = search::search_index_root();
    let nonce = jiff::Timestamp::now().as_nanosecond();
    (
        search::search_index_path(&root, profile_name),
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
    searcher: &Arc<super::SearcherService>,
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
                .run_blocking(move || {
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
            .run_blocking(move || {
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
        .run_blocking(move || {
            std::fs::write(
                rebuild_path.join("postgresql_snapshot_complete"),
                format!(
                    "{}:resolved-links-v1:{database_oid}:{profile_id}\n",
                    search::SEARCH_INDEX_FORMAT_DIRECTORY,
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

    sqlx::query!("DELETE FROM search_index_outbox WHERE profile_name = $1", profile_name)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    if let Err(error) = writers
        .run_blocking(move || {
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
    let health = sqlx::query!(
        r#"SELECT COUNT(*)::BIGINT AS "depth!",
                  COUNT(*) FILTER (WHERE attempts > 0)::BIGINT AS "retrying!",
                  COALESCE(MAX(attempts), 0)::INTEGER AS "max_attempts!",
                  CURRENT_TIMESTAMP AS "now!: jiff_sqlx::Timestamp",
                  MIN(created_at) AS "oldest?: jiff_sqlx::Timestamp"
           FROM search_index_outbox"#,
    )
    .fetch_one(pool)
    .await?;
    let oldest_age = health.oldest
        .map(|oldest| health.now.to_jiff().duration_since(oldest.to_jiff()))
        .unwrap_or_default();
    if health.retrying > 0 {
        warn!(
            depth = health.depth,
            retrying = health.retrying,
            max_attempts = health.max_attempts,
            %oldest_age,
            "Search-index outbox contains retrying jobs; search results may omit recent rows"
        );
    } else if health.depth > 0 {
        info!(
            depth = health.depth,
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
    let mut skipped = Vec::new();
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

        let jobs = sqlx::query_as!(
            SearchIndexOutboxJob,
            r#"WITH next_bucket AS MATERIALIZED (
                   SELECT profile_name, table_name, operation, priority, fanout_depth > 0 AS propagated
                   FROM search_index_outbox
                   WHERE available_at <= CURRENT_TIMESTAMP AND id <> ALL($3::BIGINT[])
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
                      job.operation AS "operation: SearchIndexOperation",
                      job.priority, job.generation, job.fanout_depth
               FROM search_index_outbox job
               JOIN next_bucket bucket
                 ON bucket.profile_name = job.profile_name
                AND bucket.table_name = job.table_name
                AND bucket.operation = job.operation
                AND bucket.priority = job.priority
                AND bucket.propagated = (job.fanout_depth > 0)
               WHERE job.available_at <= CURRENT_TIMESTAMP AND job.id <> ALL($3::BIGINT[])
               ORDER BY job.id
               LIMIT $1"#,
            MAX_OUTBOX_BATCH_ROWS,
            scheduler.prefer_background(),
            skipped.as_slice(),
        )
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
                delete_outbox_jobs(&mut tx, &jobs, &mut skipped).await?;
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
                    defer_outbox_jobs(&mut tx, &jobs, &batch_error.to_string(), &mut skipped).await?;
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
                            delete_outbox_jobs(&mut tx, std::slice::from_ref(&job), &mut skipped).await?;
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
                                &mut skipped,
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
    let depths = jobs.iter().map(|job| (job.row_id, job.fanout_depth)).collect::<HashMap<_, _>>();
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
                batch.record_values(connection, &depths, true, first.priority).await?;
                writers
                    .apply_and_commit(&first.profile_name, move |writer| batch.apply(writer))
                    .await
            }
            SearchIndexOperation::Delete => {
                let table_id = sqlx::query_scalar!(
                    "SELECT definition.id FROM table_definitions definition
                     JOIN schemas owner ON owner.id = definition.schema_id
                     WHERE definition.table_name = $2 AND (owner.name = $1 OR definition.is_global)
                     ORDER BY definition.is_global LIMIT 1",
                    &first.profile_name,
                    &first.table_name,
                ).fetch_optional(&mut *connection).await?;
                if let Some(table_id) = table_id {
                    let values = jobs.iter().map(|job| (job.row_id, HashMap::new(), job.fanout_depth)).collect::<Vec<_>>();
                    crate::search::outbox::record_indexed_values(connection, &first.profile_name, table_id, &values, true, first.priority).await?;
                }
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

// Lock only at cleanup, after the index commit. A save may still be updating
// several jobs in any order. Leave its jobs for the next drain, even if it
// rolls back, and never acknowledge a generation we did not process.
async fn lock_processed_jobs(
    tx: &mut Transaction<'_, Postgres>,
    jobs: &[SearchIndexOutboxJob],
    skipped: &mut Vec<i64>,
) -> Result<(Vec<i64>, Vec<i64>), sqlx::Error> {
    let ids = jobs.iter().map(|job| job.id).collect::<Vec<_>>();
    let locked = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM search_index_outbox WHERE id = ANY($1) ORDER BY id FOR UPDATE SKIP LOCKED",
    )
    .bind(&ids)
    .fetch_all(&mut **tx)
    .await?;
    Ok(jobs.iter().filter_map(|job| {
        if locked.binary_search(&job.id).is_ok() {
            Some((job.id, job.generation))
        } else {
            skipped.push(job.id);
            None
        }
    }).unzip())
}

async fn delete_outbox_jobs(
    tx: &mut Transaction<'_, Postgres>,
    jobs: &[SearchIndexOutboxJob],
    skipped: &mut Vec<i64>,
) -> Result<(), sqlx::Error> {
    let (job_ids, generations) = lock_processed_jobs(tx, jobs, skipped).await?;
    sqlx::query!(
        r#"DELETE FROM search_index_outbox pending
           USING UNNEST($1::BIGINT[], $2::BIGINT[]) AS processed(id, generation)
           WHERE pending.id = processed.id
             AND pending.generation = processed.generation"#,
        job_ids.as_slice(),
        generations.as_slice(),
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn defer_outbox_jobs(
    tx: &mut Transaction<'_, Postgres>,
    jobs: &[SearchIndexOutboxJob],
    last_error: &str,
    skipped: &mut Vec<i64>,
) -> Result<(), sqlx::Error> {
    let (job_ids, generations) = lock_processed_jobs(tx, jobs, skipped).await?;
    sqlx::query!(
        r#"UPDATE search_index_outbox pending
           SET attempts = attempts + 1,
               last_error = $3,
               available_at = CURRENT_TIMESTAMP
                   + POWER(2, LEAST(attempts + 1, 6)) * INTERVAL '1 second'
           FROM UNNEST($1::BIGINT[], $2::BIGINT[]) AS processed(id, generation)
           WHERE pending.id = processed.id
             AND pending.generation = processed.generation"#,
        job_ids.as_slice(),
        generations.as_slice(),
        last_error,
    )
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
    batch.record_values(connection, &HashMap::new(), false, crate::search::SearchIndexPriority::Rebuild.value()).await?;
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
    let held = crate::catalog::shared::link_paths::suspension_sql(source.schema_id, resolved.table_definition_id, "t.id");
    let positions = crate::catalog::shared::link_paths::copied_positions_sql(resolved.table_definition_id, "t.id");
    let labels = crate::catalog::shared::link_paths::position_labels_sql(&positions);
    let query_str = format!(
        "SELECT {}, {held} -> '$labels' AS __held_labels, {labels} AS __stored_labels FROM {} t WHERE id = ANY($1)",
        indexed_row_select(&columns),
        qualified_table,
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(query_str))
        .bind(&data.row_ids)
        .fetch_all(&mut *connection)
        .await?;

    let mut prepared_rows = decode_labelled_rows(connection, &rows, &columns, false, &projections).await?;
    for (row_id, indexed) in &mut prepared_rows {
        projections.apply(*row_id, &mut indexed.values)?;
    }
    let retired_ids: HashSet<i64> = if source.has_retirement_columns() {
        let view = crate::tables_data::RetirementView::load(connection, resolved.table_definition_id, &source).await?;
        sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
            "SELECT id FROM {} retired WHERE id = ANY($1) AND retired_at IS NOT NULL",
            view.relation,
        )))
        .bind(&data.row_ids)
        .fetch_all(&mut *connection)
        .await?
        .into_iter()
        .collect()
    } else {
        HashSet::new()
    };
    let saved_row_ids = if source.storage.is_some() {
        prepared_rows.iter().map(|(id, _)| *id).collect::<Vec<_>>()
    } else {
        data.row_ids.clone()
    };
    let saved_versions = if source.history()
        == crate::catalog::module_tables::table_spec::HistoryPolicy::ManagedVersions
    {
        load_saved_version_rows(
            &mut *connection,
            resolved.table_definition_id,
            &source,
            &saved_row_ids,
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
        retired_ids,
        saved_versions,
        started,
    })
}

struct PreparedIndexBatch {
    profile_name: String,
    table_name: String,
    table_definition_id: i64,
    row_ids: Vec<i64>,
    rows: Vec<(i64, IndexedRow)>,
    retired_ids: HashSet<i64>,
    saved_versions: Vec<(i64, i64, IndexedRow)>,
    started: Instant,
}

impl PreparedIndexBatch {
    async fn record_values(
        &self,
        connection: &mut PgConnection,
        depths: &HashMap<i64, i16>,
        fanout: bool,
        priority: i16,
    ) -> anyhow::Result<()> {
        let live = self.rows.iter().filter(|(_, row)| !row.deleted)
            .map(|(id, row)| (*id, row)).collect::<HashMap<_, _>>();
        let rows = self.row_ids.iter().map(|id| {
            (*id, live.get(id).map(|row| compared_values(row)).unwrap_or_default(),
                depths.get(id).copied().unwrap_or_default())
        }).collect::<Vec<_>>();
        crate::search::outbox::record_indexed_values(connection, &self.profile_name,
            self.table_definition_id, &rows, fanout, priority).await
    }

    fn apply(self, index_writer: &mut ProfileIndexWriter) -> anyhow::Result<()> {
        let requested_rows = self.row_ids.len();
        let fetched_rows = self.rows.len();
        let mut indexed_rows = 0;
        for row_id in &self.row_ids {
            index_writer.delete_current(&self.table_name, *row_id);
            index_writer.delete_saved_versions(self.table_definition_id, *row_id)?;
        }
        for (row_id, row) in self.rows {
            if self.retired_ids.contains(&row_id) {
                continue;
            }
            if index_writer.replace_current(&self.table_name, row_id, row.document().as_ref())? {
                indexed_rows += 1;
            }
        }
        for (row_id, version, saved_version) in self.saved_versions {
            index_writer.replace_saved_version(
                &self.table_name,
                self.table_definition_id,
                row_id,
                version,
                saved_version.document().as_ref(),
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
        index_writer.delete_current(table_name, *row_id);
    }
    Ok(())
}

async fn load_saved_version_rows(
    connection: &mut PgConnection,
    table_definition_id: i64,
    source: &crate::catalog::shared::table_source::TableSource,
    row_ids: &[i64],
    columns: &[IndexedColumn],
    projections: &crate::capabilities::IndexProjections<impl crate::capabilities::IndexProjection>,
) -> anyhow::Result<Vec<(i64, i64, IndexedRow)>> {
    let labels = crate::catalog::shared::link_paths::position_labels_sql("snapshot.snapshot -> '$link_positions'");
    let query = format!(
        "SELECT snapshot.source_row_id AS saved_row_id, snapshot.version_number AS saved_version, {},
                snapshot.snapshot -> '$suspended_lookups' -> '$labels' AS __held_labels, {labels} AS __stored_labels
         FROM table_row_versions snapshot CROSS JOIN LATERAL {} t
         WHERE snapshot.table_definition_id = $1 AND snapshot.source_row_id = ANY($2) AND snapshot.explicit_save
         ORDER BY snapshot.source_row_id, snapshot.version_number",
        indexed_row_select(columns), source.snapshot_sql("snapshot.snapshot"),
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(query)).bind(table_definition_id).bind(row_ids)
        .fetch_all(&mut *connection).await?;
    let decoded = decode_labelled_rows(connection, &rows, columns, true, projections).await?;
    rows.iter().zip(decoded).map(|(row, (id, mut indexed))| {
        projections.apply(id, &mut indexed.values)?;
        Ok((id, row.try_get("saved_version")?, indexed))
    }).collect()
}

/// Resolve labels in batches using the same saved versions and recursion as record reads.
async fn decode_labelled_rows(
    connection: &mut PgConnection,
    rows: &[PgRow],
    columns: &[IndexedColumn],
    frozen: bool,
    projections: &crate::capabilities::IndexProjections<impl crate::capabilities::IndexProjection>,
) -> anyhow::Result<Vec<(i64, IndexedRow)>> {
    use crate::catalog::shared::link_paths::{self, frozen_link};
    let mut decoded = rows.iter().map(|row| decode_current_row(row, columns))
        .collect::<anyhow::Result<Vec<_>>>()?;
    let held = rows.iter().map(|row| row.try_get::<Option<serde_json::Value>, _>("__held_labels"))
        .collect::<Result<Vec<_>, _>>()?;
    let stored = rows.iter().map(|row| row.try_get::<Option<serde_json::Value>, _>("__stored_labels"))
        .collect::<Result<Vec<_>, _>>()?;
    for (index, column) in columns.iter().enumerate() {
        let Some(link) = column.link.as_ref().filter(|_| !projections.owns(&column.physical_name)) else { continue; };
        let captured = held.iter().zip(&stored).map(|(held, stored)| {
            held.as_ref().and_then(|values| values.get(&link.version))
                .or_else(|| if frozen_link(link.mode, frozen) {
                    stored.as_ref()?.get(&link.version)
                } else { None })
                .map(|parts| serde_json::from_value::<Vec<String>>(parts.clone())).transpose()
        }).collect::<Result<Vec<_>, _>>()?;
        let keys = rows.iter().zip(&decoded).zip(&captured).map(|((row, (_, indexed)), label)| -> anyhow::Result<_> {
            if label.is_some() { return Ok(None) }
            let id = indexed.values.get(&column.physical_name).and_then(|id| id.parse::<i64>().ok());
            let version = if frozen_link(link.mode, frozen) {
                row.try_get::<Option<i64>, _>(format!("__link_version_{index}").as_str())?
            } else { Some(0) };
            Ok(id.zip(version))
        }).collect::<anyhow::Result<Vec<_>>>()?;
        let requested = keys.iter().flatten().copied().collect::<std::collections::BTreeSet<_>>()
            .into_iter().collect::<Vec<_>>();
        let names = link_paths::label_rows(connection, link.target, &requested, None,
            link_paths::MAX_DEPTH - 1, InstantText::Canonical).await?;
        for (((_, indexed), key), captured) in decoded.iter_mut().zip(keys).zip(&captured) {
            if let Some(id) = indexed.values.remove(&column.physical_name) {
                indexed.link_ids.insert(column.physical_name.clone(), id);
            }
            if let Some(parts) = captured.as_ref().or_else(|| key.and_then(|key| names.get(&key))) {
                let label = link_paths::joined(parts);
                if !label.is_empty() { indexed.values.insert(column.physical_name.clone(), label); }
            }
        }
    }
    Ok(decoded)
}

/// What dependents compare: the shown values plus link ids, so switching to
/// another row with the same label still counts as a change.
fn compared_values(row: &IndexedRow) -> HashMap<String, String> {
    let mut values = row.values.iter().map(|(key, value)| (key.clone(), value.clone())).collect::<HashMap<_, _>>();
    for (column, id) in &row.link_ids {
        let label = values.remove(column).unwrap_or_default();
        values.insert(column.clone(), format!("{id}\u{1f}{label}"));
    }
    values
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::modules::accounting::index_projection::project_account_number;
    use search::{IndexedTerm, ProfileIndex};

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

    fn row(value: &str) -> IndexedRow {
        IndexedRow {
            row_revision: 1,
            deleted: false,
            values: PhysicalRow::from_storage(HashMap::from([(
                "name".to_string(),
                value.to_string(),
            )])),
            link_ids: HashMap::new(),
        }
    }

    fn batch(value: &str) -> PreparedIndexBatch {
        PreparedIndexBatch {
            profile_name: "profile".to_string(),
            table_name: "customers".to_string(),
            table_definition_id: 40,
            row_ids: vec![7],
            rows: vec![(7, row(value))],
            retired_ids: HashSet::new(),
            saved_versions: vec![(7, 1, row("original"))],
            started: Instant::now(),
        }
    }

    fn apply(profile: &ProfileIndex, writer: &mut ProfileIndexWriter, batch: PreparedIndexBatch) {
        batch.apply(writer).expect("batch should apply");
        writer.commit().expect("batch should commit");
        profile.reload().expect("reader should reload");
    }

    fn frequency(profile: &ProfileIndex, term: IndexedTerm<'_>) -> u64 {
        profile
            .document_frequency(term)
            .expect("term lookup should succeed")
    }

    const CURRENT: IndexedTerm<'static> = IndexedTerm::CurrentRow {
        table_name: "customers",
        row_id: 7,
    };
    const SAVED: IndexedTerm<'static> = IndexedTerm::SavedVersion {
        table_definition_id: 40,
        row_id: 7,
        version: 1,
    };

    #[test]
    fn replayed_batches_keep_one_document_per_row_and_missing_rows_are_removed() {
        let profile = ProfileIndex::in_memory().expect("in-memory index should open");
        let mut writer = profile.writer().expect("writer should open");
        for _ in 0..2 {
            apply(&profile, &mut writer, batch("current"));
            assert_eq!(profile.num_docs(), 2);
            assert_eq!(frequency(&profile, CURRENT), 1);
            assert_eq!(frequency(&profile, SAVED), 1);
        }

        let mut missing = batch("unused");
        missing.rows.clear();
        missing.saved_versions.clear();
        apply(&profile, &mut writer, missing);

        assert_eq!(profile.num_docs(), 0);
    }

    #[test]
    fn retiring_a_row_removes_live_document_while_keeping_saved_versions() {
        let profile = ProfileIndex::in_memory().expect("in-memory index should open");
        let mut writer = profile.writer().expect("writer should open");
        apply(&profile, &mut writer, batch("current"));

        let mut retired = batch("current");
        retired.retired_ids.insert(7);
        apply(&profile, &mut writer, retired);

        assert_eq!(profile.num_docs(), 1);
        assert_eq!(frequency(&profile, CURRENT), 0);
        assert_eq!(frequency(&profile, SAVED), 1);
    }

    #[test]
    fn deleted_rows_are_left_out() {
        let profile = ProfileIndex::in_memory().expect("in-memory index should open");
        let mut writer = profile.writer().expect("writer should open");
        apply(&profile, &mut writer, batch("current"));

        let mut deleted = batch("current");
        deleted.rows[0].1.deleted = true;
        deleted.saved_versions.clear();
        apply(&profile, &mut writer, deleted);

        assert_eq!(profile.num_docs(), 0);
    }

    #[test]
    fn account_number_is_searchable_in_dynamic_and_journal_columns() {
        for column in ["7", "account_id"] {
            let paths = HashMap::from([
                (42, "221201".to_string()),
                (43, "501201".to_string()),
            ]);
            let profile = ProfileIndex::in_memory().expect("in-memory index should open");
            let mut writer = profile.writer().expect("writer should open");
            for (row_id, account_id) in [(1, 42), (2, 43)] {
                let values = HashMap::from([(column.to_string(), account_id.to_string())]);
                let row = IndexedRow {
                    row_revision: 1,
                    deleted: false,
                    values: project_account_number(values, Some(column), &paths).unwrap(),
                    link_ids: HashMap::new(),
                };
                writer
                    .replace_current("table1", row_id, row.document().as_ref())
                    .expect("row should index");
            }
            writer.commit().expect("rows should commit");
            profile.reload().expect("reader should reload");

            for (term, expected) in [
                (IndexedTerm::Exact { column, value: "221201" }, 1),
                (IndexedTerm::Word { column, token: "221201" }, 1),
                (IndexedTerm::Ngram { column, token: "201" }, 2),
                (IndexedTerm::Ngram { column, token: "221" }, 1),
                (IndexedTerm::Exact { column, value: "42" }, 0),
                (IndexedTerm::AllText("221201"), 1),
            ] {
                assert_eq!(frequency(&profile, term), expected, "{term:?}");
            }
        }
    }
}
