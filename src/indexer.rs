use std::collections::BTreeMap;
use std::time::Instant;

use crate::search_schema::{self, SchemaFields};
use crate::shared::schema_qualifier::qualify_table_name_for_data;
use common::search::normalize_column_name;
use serde_json::{Map, Value};
use sqlx::{PgPool, Row};
use tantivy::schema::{OwnedValue, Schema, Term};
use tantivy::{IndexWriter, TantivyDocument};
use tokio::sync::mpsc::Receiver;
use tracing::{debug, error, info, warn};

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

/// The main loop for the background indexer task.
pub async fn indexer_task(pool: PgPool, mut receiver: Receiver<IndexCommand>) {
    info!("Background indexer task started.");
    while let Some(command) = receiver.recv().await {
        debug!("Indexer received command: {:?}", command);
        let result = match command {
            IndexCommand::AddOrUpdate(data) => handle_add_or_update(&pool, data).await,
            IndexCommand::BulkAddOrUpdate(data) => handle_bulk_add_or_update(&pool, data).await,
            IndexCommand::Delete(data) => handle_delete(&pool, data).await,
        };

        if let Err(e) = result {
            error!("Failed to process index command: {}", e);
        }
    }
    warn!("Indexer channel closed. Task is shutting down.");
}

/// Handles adding or updating a document in a Tantivy index.
async fn handle_add_or_update(pool: &PgPool, data: IndexCommandData) -> anyhow::Result<()> {
    let qualified_table =
        qualify_table_name_for_data(pool, &data.profile_name, &data.table_name).await?;
    let query_str = format!(
        "SELECT to_jsonb(t) AS data FROM {} t WHERE id = $1",
        qualified_table
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(query_str))
        .bind(data.row_id)
        .fetch_one(pool)
        .await?;
    let raw_json: Value = row.try_get("data")?;

    let (mut writer, _schema, fields) = get_index_writer(&data.profile_name)?;
    let indexed = add_row_to_writer(
        &mut writer,
        &fields,
        &data.table_name,
        data.row_id,
        &raw_json,
    )?;
    writer.commit()?;
    if !indexed {
        info!(
            "Removed stale search document for {}:{} because it has no indexable cells.",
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
    pool: &PgPool,
    data: BulkIndexCommandData,
) -> anyhow::Result<()> {
    if data.row_ids.is_empty() {
        return Ok(());
    }

    let start = Instant::now();
    let requested_rows = data.row_ids.len();
    let qualified_table =
        qualify_table_name_for_data(pool, &data.profile_name, &data.table_name).await?;
    let query_str = format!(
        "SELECT id, to_jsonb(t) AS data FROM {} t WHERE id = ANY($1)",
        qualified_table
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(query_str))
        .bind(&data.row_ids)
        .fetch_all(pool)
        .await?;

    let fetched_rows = rows.len();
    let (mut writer, _schema, fields) = get_index_writer(&data.profile_name)?;
    let mut indexed_rows = 0;
    let mut removed_rows = 0;

    for row in rows {
        let row_id: i64 = row.try_get("id")?;
        let raw_json: Value = row.try_get("data")?;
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

/// Handles deleting a document from a Tantivy index.
async fn handle_delete(_pool: &PgPool, data: IndexCommandData) -> anyhow::Result<()> {
    let (mut writer, _schema, fields) = get_index_writer(&data.profile_name)?;
    let row_key = search_schema::search_row_key(&data.table_name, data.row_id);
    writer.delete_term(Term::from_field_text(fields.row_key, &row_key));
    writer.commit()?;

    debug!(
        "Successfully deleted document id:{} from table:{}",
        data.row_id, data.table_name
    );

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
    let projected = project_for_index(raw_json);
    let row_key = search_schema::search_row_key(table_name, row_id);
    writer.delete_term(Term::from_field_text(fields.row_key, &row_key));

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

/// Builds the indexable JSON view of a row.
fn project_for_index(raw: &Value) -> Value {
    let Some(object) = raw.as_object() else {
        return Value::Object(Map::new());
    };

    let mut out = Map::new();
    for (key, value) in object {
        let normalized_key = normalize_column_name(key);
        if normalized_key == "id"
            || normalized_key == "deleted"
            || normalized_key == "created_at"
            || normalized_key == "row_revision"
        {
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
}
