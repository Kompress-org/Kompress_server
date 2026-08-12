use std::collections::BTreeMap;
use std::time::Instant;

use crate::search::fulltext::schema::{self as search_schema, SchemaFields};
use crate::catalog::column_mapping::load_internal_column_names;
use crate::catalog::schema_qualifier::qualify_table_name_for_data;
use crate::catalog::table_resolution::GLOBAL_SCHEMA_NAME;
use crate::column_types::temporal::{TemporalType, read_temporal_text};
#[cfg(test)]
use common::search::JOURNAL_TABLE_NAME;
use common::search::normalize_column_name;
use common::system_column::is_system_column;
use serde_json::{Map, Value};
use sqlx::postgres::PgRow;
use sqlx::{PgConnection, PgPool, Postgres, Row, Transaction};
use tantivy::schema::{OwnedValue, Schema, Term};
use tantivy::{IndexWriter, TantivyDocument};
use tokio::sync::mpsc::Receiver;
use tokio::time::{Duration, MissedTickBehavior};
use tracing::{debug, error, info, warn};

const MAX_OUTBOX_BATCH_ROWS: i64 = 256;
const OUTBOX_POLL_INTERVAL: Duration = Duration::from_secs(1);
const OUTBOX_WORKER_LOCK_ID: i64 = 20_260_720_183_409;

/// Defines the commands that can be sent to the indexer task.
#[derive(Debug)]
pub enum IndexCommand {
    /// Add a new document or update an existing one.
    AddOrUpdate(IndexCommandData),
    /// Add or update many documents with one index writer commit.
    BulkAddOrUpdate(BulkIndexCommandData),
    /// Remove a document from the index.
    Delete(IndexCommandData),
}

#[derive(Debug)]
pub struct IndexCommandData {
    pub profile_name: String,
    pub table_name: String,
    pub row_id: i64,
}

#[derive(Debug)]
pub struct BulkIndexCommandData {
    pub profile_name: String,
    pub table_name: String,
    pub row_ids: Vec<i64>,
}

#[derive(Debug)]
struct IndexedTemporalColumn {
    physical_name: String,
    temporal_type: TemporalType,
    result_alias: String,
}

async fn load_indexed_temporal_columns(
    connection: &mut PgConnection,
    profile_name: &str,
    table_name: &str,
) -> anyhow::Result<Vec<IndexedTemporalColumn>> {
    let rows = sqlx::query(
        r#"
        SELECT column_definition.physical_name, column_definition.field_type
        FROM table_definition_columns column_definition
        JOIN table_definitions table_definition
          ON table_definition.id = column_definition.table_definition_id
        JOIN schemas profile
          ON profile.id = table_definition.schema_id
        WHERE (profile.name = $1 OR table_definition.is_global = TRUE)
          AND table_definition.table_name = $2
        ORDER BY table_definition.is_global ASC, column_definition.ordinal
        "#,
    )
    .bind(profile_name)
    .bind(table_name)
    .fetch_all(&mut *connection)
    .await?;

    let mut temporal_columns = Vec::new();
    for row in rows {
        let physical_name: String = row.try_get("physical_name")?;
        let field_type: String = row.try_get("field_type")?;
        let Ok(temporal_type) = TemporalType::parse(&field_type) else {
            continue;
        };
        temporal_columns.push(IndexedTemporalColumn {
            physical_name,
            temporal_type,
            result_alias: format!("__temporal_{}", temporal_columns.len()),
        });
    }
    Ok(temporal_columns)
}

fn index_result_columns(temporal_columns: &[IndexedTemporalColumn], include_id: bool) -> String {
    let mut result_columns = Vec::with_capacity(temporal_columns.len() + 3);
    if include_id {
        result_columns.push("id".to_string());
    }
    result_columns.push("to_jsonb(t) AS data".to_string());
    result_columns.push("t.created_at AS __system_created_at".to_string());
    for column in temporal_columns {
        result_columns.push(format!(
            "t.\"{}\" AS \"{}\"",
            column.physical_name, column.result_alias
        ));
    }
    result_columns.join(", ")
}

fn normalize_indexed_temporal_values(
    row: &PgRow,
    mut raw_json: Value,
    temporal_columns: &[IndexedTemporalColumn],
) -> anyhow::Result<Value> {
    let Some(object) = raw_json.as_object_mut() else {
        return Ok(raw_json);
    };

    let created_at: Option<jiff_sqlx::Timestamp> = row.try_get("__system_created_at")?;
    object.insert(
        "created_at".to_string(),
        created_at
            .map(|value| Value::String(value.to_jiff().to_string()))
            .unwrap_or(Value::Null),
    );

    for column in temporal_columns {
        if object
            .get(&column.physical_name)
            .is_some_and(|value| !value.is_null())
        {
            let value = read_temporal_text(row, &column.result_alias, column.temporal_type)
                .map_err(|error| anyhow::anyhow!(error.to_string()))?;
            object.insert(column.physical_name.clone(), Value::String(value));
        }
    }

    Ok(raw_json)
}

pub fn notify_indexer(sender: &tokio::sync::mpsc::Sender<IndexCommand>, command: IndexCommand) {
    match sender.try_send(command) {
        Ok(()) | Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {}
        Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
            error!("Search indexer wake-up channel is closed; durable jobs will resume on restart");
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SearchIndexOperation {
    Upsert,
    Delete,
}

impl SearchIndexOperation {
    fn as_str(self) -> &'static str {
        match self {
            Self::Upsert => "upsert",
            Self::Delete => "delete",
        }
    }
}

#[derive(sqlx::FromRow)]
struct SearchIndexOutboxJob {
    id: i64,
    profile_name: String,
    table_name: String,
    row_id: i64,
    operation: String,
}

pub async fn enqueue_search_index_job(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_name: &str,
    row_id: i64,
    operation: SearchIndexOperation,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        r#"INSERT INTO search_index_outbox
               (profile_name, table_name, row_id, operation)
           SELECT visible_profile.name, $2, $3, $4
           FROM schemas visible_profile
           WHERE visible_profile.name <> $5
             AND EXISTS (
                 SELECT 1
                 FROM table_definitions definition
                 JOIN schemas owner ON owner.id = definition.schema_id
                 WHERE definition.table_name = $2
                   AND definition.deleted = FALSE
                   AND definition.is_global = TRUE
             )
           UNION ALL
           SELECT $1, $2, $3, $4
           WHERE NOT EXISTS (
               SELECT 1
               FROM table_definitions definition
               JOIN schemas owner ON owner.id = definition.schema_id
               WHERE definition.table_name = $2
                 AND definition.deleted = FALSE
                 AND definition.is_global = TRUE
           )"#,
    )
    .bind(profile_name)
    .bind(table_name)
    .bind(row_id)
    .bind(operation.as_str())
    .bind(GLOBAL_SCHEMA_NAME)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// The main loop for the background indexer task.
pub async fn indexer_task(pool: PgPool, mut receiver: Receiver<IndexCommand>) {
    info!("Background indexer task started.");
    let mut poll = tokio::time::interval(OUTBOX_POLL_INTERVAL);
    poll.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        if let Err(error) = drain_search_index_outbox(&pool).await {
            error!(%error, "Failed to drain durable search-index outbox");
        }

        tokio::select! {
            command = receiver.recv() => {
                match command {
                    Some(_) => debug!("Indexer wake-up received"),
                    None => break,
                }
            }
            _ = poll.tick() => {}
        }
    }
    warn!("Indexer channel closed. Task is shutting down.");
}

async fn drain_search_index_outbox(pool: &PgPool) -> anyhow::Result<()> {
    loop {
        let mut tx = pool.begin().await?;
        let owns_worker_lock: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
            .bind(OUTBOX_WORKER_LOCK_ID)
            .fetch_one(&mut *tx)
            .await?;
        if !owns_worker_lock {
            return Ok(());
        }

        let jobs = sqlx::query_as::<_, SearchIndexOutboxJob>(
            r#"SELECT job.id, job.profile_name, job.table_name, job.row_id, job.operation
               FROM search_index_outbox job
               WHERE job.available_at <= CURRENT_TIMESTAMP
                 AND NOT EXISTS (
                     SELECT 1
                     FROM search_index_outbox earlier
                     WHERE earlier.profile_name = job.profile_name
                       AND earlier.table_name = job.table_name
                       AND earlier.row_id = job.row_id
                       AND earlier.id < job.id
                 )
               ORDER BY job.id
               LIMIT $1"#,
        )
        .bind(MAX_OUTBOX_BATCH_ROWS)
        .fetch_all(&mut *tx)
        .await?;
        let Some(first) = jobs.first() else {
            tx.commit().await?;
            return Ok(());
        };
        let prefix_len = jobs
            .iter()
            .take_while(|job| {
                job.profile_name == first.profile_name
                    && job.table_name == first.table_name
                    && job.operation == first.operation
            })
            .count();
        let jobs = &jobs[..prefix_len];
        let job_ids = jobs.iter().map(|job| job.id).collect::<Vec<_>>();
        sqlx::query("SAVEPOINT search_index_batch")
            .execute(&mut *tx)
            .await?;
        // Tantivy commits before this PostgreSQL transaction commits. A crash can replay
        // successful jobs, so every index operation must remain idempotent.
        let result = process_outbox_jobs(&mut tx, jobs).await;

        match result {
            Ok(()) => {
                sqlx::query("RELEASE SAVEPOINT search_index_batch")
                    .execute(&mut *tx)
                    .await?;
                delete_outbox_jobs(&mut tx, &job_ids).await?;
                tx.commit().await?;
            }
            Err(batch_error) => {
                sqlx::query("ROLLBACK TO SAVEPOINT search_index_batch")
                    .execute(&mut *tx)
                    .await?;
                sqlx::query("RELEASE SAVEPOINT search_index_batch")
                    .execute(&mut *tx)
                    .await?;

                if jobs.len() == 1 {
                    defer_outbox_jobs(&mut tx, &job_ids, &batch_error.to_string()).await?;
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
                    match process_outbox_jobs(&mut tx, std::slice::from_ref(job)).await {
                        Ok(()) => {
                            sqlx::query("RELEASE SAVEPOINT search_index_job")
                                .execute(&mut *tx)
                                .await?;
                            delete_outbox_jobs(&mut tx, &[job.id]).await?;
                        }
                        Err(job_error) => {
                            sqlx::query("ROLLBACK TO SAVEPOINT search_index_job")
                                .execute(&mut *tx)
                                .await?;
                            sqlx::query("RELEASE SAVEPOINT search_index_job")
                                .execute(&mut *tx)
                                .await?;
                            defer_outbox_jobs(&mut tx, &[job.id], &job_error.to_string()).await?;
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
            }
        }
    }
}

async fn process_outbox_jobs(
    connection: &mut PgConnection,
    jobs: &[SearchIndexOutboxJob],
) -> anyhow::Result<()> {
    let first = jobs
        .first()
        .ok_or_else(|| anyhow::anyhow!("Cannot process an empty search-index batch"))?;
    let row_ids = jobs.iter().map(|job| job.row_id).collect::<Vec<_>>();
    let result = match first.operation.as_str() {
        "upsert" if row_ids.len() == 1 => {
            handle_add_or_update(
                connection,
                IndexCommandData {
                    profile_name: first.profile_name.clone(),
                    table_name: first.table_name.clone(),
                    row_id: row_ids[0],
                },
            )
            .await
        }
        "upsert" => {
            handle_bulk_add_or_update(
                connection,
                BulkIndexCommandData {
                    profile_name: first.profile_name.clone(),
                    table_name: first.table_name.clone(),
                    row_ids,
                },
            )
            .await
        }
        "delete" => handle_bulk_delete(&first.profile_name, &first.table_name, &row_ids).await,
        operation => Err(anyhow::anyhow!(
            "Unknown search-index operation '{operation}'"
        )),
    };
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
    job_ids: &[i64],
) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM search_index_outbox WHERE id = ANY($1)")
        .bind(job_ids)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

async fn defer_outbox_jobs(
    tx: &mut Transaction<'_, Postgres>,
    job_ids: &[i64],
    last_error: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        r#"UPDATE search_index_outbox
           SET attempts = attempts + 1,
               last_error = $2,
               available_at = CURRENT_TIMESTAMP
                   + POWER(2, LEAST(attempts + 1, 6)) * INTERVAL '1 second'
           WHERE id = ANY($1)"#,
    )
    .bind(job_ids)
    .bind(last_error)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Handles adding or updating a document in a Tantivy index.
async fn handle_add_or_update(
    connection: &mut PgConnection,
    data: IndexCommandData,
) -> anyhow::Result<()> {
    let qualified_table =
        qualify_table_name_for_data(&mut *connection, &data.profile_name, &data.table_name).await?;
    let temporal_columns =
        load_indexed_temporal_columns(&mut *connection, &data.profile_name, &data.table_name)
            .await?;
    let resolved = crate::catalog::table_resolution::resolve_visible_table(
        &mut *connection,
        &data.profile_name,
        &data.table_name,
    )
    .await?;
    let internal_columns =
        load_internal_column_names(&mut *connection, resolved.table_definition_id).await?;
    let query_str = format!(
        "SELECT {} FROM {} t WHERE id = $1",
        index_result_columns(&temporal_columns, false),
        qualified_table,
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(query_str))
        .bind(data.row_id)
        .fetch_optional(&mut *connection)
        .await?;

    let (mut writer, _schema, fields) = get_index_writer(&data.profile_name)?;
    let indexed = if let Some(row) = row {
        let raw_json: Value = row.try_get("data")?;
        let raw_json = normalize_indexed_temporal_values(&row, raw_json, &temporal_columns)?;
        let raw_json = remove_internal_columns(raw_json, &internal_columns);
        add_row_to_writer(
            &mut writer,
            &fields,
            &data.table_name,
            data.row_id,
            &raw_json,
        )?
    } else {
        delete_row_from_writer(&mut writer, &fields, &data.table_name, data.row_id);
        false
    };
    writer.commit()?;
    if !indexed {
        info!(
            "Removed stale search document for {}:{} because the row is missing, deleted, or has no indexable cells.",
            data.table_name, data.row_id
        );
    }

    debug!(
        "Successfully indexed document id:{} for table:{}",
        data.row_id, data.table_name
    );
    Ok(())
}

async fn handle_bulk_add_or_update(
    connection: &mut PgConnection,
    data: BulkIndexCommandData,
) -> anyhow::Result<()> {
    if data.row_ids.is_empty() {
        return Ok(());
    }

    let start = Instant::now();
    let requested_rows = data.row_ids.len();
    let qualified_table =
        qualify_table_name_for_data(&mut *connection, &data.profile_name, &data.table_name).await?;
    let temporal_columns =
        load_indexed_temporal_columns(&mut *connection, &data.profile_name, &data.table_name)
            .await?;
    let resolved = crate::catalog::table_resolution::resolve_visible_table(
        &mut *connection,
        &data.profile_name,
        &data.table_name,
    )
    .await?;
    let internal_columns =
        load_internal_column_names(&mut *connection, resolved.table_definition_id).await?;
    let query_str = format!(
        "SELECT {} FROM {} t WHERE id = ANY($1)",
        index_result_columns(&temporal_columns, true),
        qualified_table,
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(query_str))
        .bind(&data.row_ids)
        .fetch_all(&mut *connection)
        .await?;

    let fetched_rows = rows.len();
    let (mut writer, _schema, fields) = get_index_writer(&data.profile_name)?;
    let mut indexed_rows = 0;
    let mut removed_rows = requested_rows - fetched_rows;

    for row_id in &data.row_ids {
        delete_row_from_writer(&mut writer, &fields, &data.table_name, *row_id);
    }

    for row in rows {
        let row_id: i64 = row.try_get("id")?;
        let raw_json: Value = row.try_get("data")?;
        let raw_json = normalize_indexed_temporal_values(&row, raw_json, &temporal_columns)?;
        let raw_json = remove_internal_columns(raw_json, &internal_columns);
        if add_row_to_writer(&mut writer, &fields, &data.table_name, row_id, &raw_json)? {
            indexed_rows += 1;
        } else {
            removed_rows += 1;
        }
    }

    writer.commit()?;

    info!(
        profile_name = %data.profile_name,
        table_name = %data.table_name,
        requested_rows,
        fetched_rows,
        indexed_rows,
        removed_rows,
        elapsed_ms = start.elapsed().as_millis(),
        "Bulk search index update completed"
    );

    Ok(())
}

async fn handle_bulk_delete(
    profile_name: &str,
    table_name: &str,
    row_ids: &[i64],
) -> anyhow::Result<()> {
    if row_ids.is_empty() {
        return Ok(());
    }
    let (mut writer, _schema, fields) = get_index_writer(profile_name)?;
    for row_id in row_ids {
        let row_key = search_schema::search_row_key(table_name, *row_id);
        writer.delete_term(Term::from_field_text(fields.row_key, &row_key));
    }
    writer.commit()?;
    Ok(())
}

/// Helper to get or create an index and return its writer and schema.
fn get_index_writer(profile_name: &str) -> anyhow::Result<(IndexWriter, Schema, SchemaFields)> {
    let index = search_schema::get_or_create_index(profile_name)?;
    let schema = index.schema();
    let fields = SchemaFields::from(&schema)
        .map_err(|e| anyhow::anyhow!("Search index schema mismatch. Reindex required: {}", e))?;
    let writer = index.writer(100_000_000)?; // 100MB heap
    Ok((writer, schema, fields))
}

fn add_row_to_writer(
    writer: &mut IndexWriter,
    fields: &SchemaFields,
    table_name: &str,
    row_id: i64,
    raw_json: &Value,
) -> anyhow::Result<bool> {
    delete_row_from_writer(writer, fields, table_name, row_id);
    let row_key = search_schema::search_row_key(table_name, row_id);

    if raw_json
        .get("deleted")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return Ok(false);
    }

    let projected = project_for_index(raw_json);
    let is_empty = projected
        .as_object()
        .map(|object| object.is_empty())
        .unwrap_or(true);
    if is_empty {
        return Ok(false);
    }

    let object = projected_to_object(&projected);

    let mut document = TantivyDocument::default();
    document.add_u64(fields.pg_id, row_id as u64);
    document.add_text(fields.table_name, table_name);
    document.add_text(fields.row_key, &row_key);
    document.add_text(fields.all_text, aggregate_text(&object));
    document.add_object(fields.data_word, object.clone());
    document.add_object(fields.data_ngram, object.clone());
    document.add_object(fields.data_exact, object);

    writer.add_document(document)?;
    Ok(true)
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
fn project_for_index(raw: &Value) -> Value {
    let Some(object) = raw.as_object() else {
        return Value::Object(Map::new());
    };

    let mut out = Map::new();
    for (key, value) in object {
        let normalized_key = normalize_column_name(key);
        // A system column is the server's bookkeeping, not the user's content,
        // so none of them are searchable text.
        if is_system_column(&normalized_key) {
            continue;
        }

        let normalized_value = match value {
            Value::String(text) => {
                let trimmed = text.trim();
                if trimmed.is_empty() {
                    continue;
                }
                trimmed.to_string()
            }
            Value::Number(number) => number.to_string(),
            _ => continue,
        };

        out.insert(normalized_key, Value::String(normalized_value));
    }

    Value::Object(out)
}

fn remove_internal_columns(
    mut raw: Value,
    internal_columns: &std::collections::HashSet<String>,
) -> Value {
    if let Some(object) = raw.as_object_mut() {
        for column in internal_columns {
            object.remove(column);
        }
    }
    raw
}

fn projected_to_object(projected: &Value) -> BTreeMap<String, OwnedValue> {
    let mut object = BTreeMap::new();

    if let Some(map) = projected.as_object() {
        for (key, value) in map {
            if let Some(text) = value.as_str() {
                object.insert(key.clone(), OwnedValue::from(text.to_string()));
            }
        }
    }

    object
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
    use common::search::{create_search_schema, json_path_term, register_tokenizers};
    use serde_json::json;
    use tantivy::Term;

    fn build_test_index() -> (tantivy::Index, SchemaFields) {
        let schema = create_search_schema();
        let index = tantivy::Index::create_in_ram(schema.clone());
        register_tokenizers(&index).expect("test index tokenizers should register");
        let fields = SchemaFields::from(&schema).expect("test schema should match search fields");
        (index, fields)
    }

    fn index_rows_with_single_row_commits(rows: &[(i64, Value)]) -> (tantivy::Index, SchemaFields) {
        let (index, fields) = build_test_index();
        for (row_id, raw_json) in rows {
            let mut writer = index.writer(50_000_000).expect("test writer should open");
            add_row_to_writer(&mut writer, &fields, "table1", *row_id, raw_json)
                .expect("single row indexing should succeed");
            writer.commit().expect("single row commit should succeed");
        }
        (index, fields)
    }

    fn index_rows_with_one_bulk_commit(rows: &[(i64, Value)]) -> (tantivy::Index, SchemaFields) {
        let (index, fields) = build_test_index();
        let mut writer = index.writer(50_000_000).expect("test writer should open");
        for (row_id, raw_json) in rows {
            add_row_to_writer(&mut writer, &fields, "table1", *row_id, raw_json)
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
                json!({
                    "id": 1,
                    "deleted": false,
                    "Name": "Alpha Beta",
                    "Amount": 42,
                    "Whitespace": "   ",
                    "Flag": true
                }),
            ),
            (
                2,
                json!({
                    "id": 2,
                    "deleted": false,
                    "Name": "Cafe Delta",
                    "Amount": 17,
                    "Note": "Alpha again"
                }),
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
            &json!({"id": 1, "deleted": false, "Name": "Indexed"}),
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
            &json!({"id": 1, "deleted": true, "Name": "Indexed"}),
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
            &json!({"id": 1, "deleted": false, "Name": "Stale"}),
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
            &json!({"journal_name": "Sales 2026", "currency": "EUR"}),
        )
        .expect("journal should index");
        writer
            .commit()
            .expect("journal index commit should succeed");

        assert_eq!(
            doc_freq(
                &index,
                &Term::from_field_text(fields.row_key, "general_ledger:42")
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
}
