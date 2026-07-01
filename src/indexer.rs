use std::collections::BTreeMap;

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
    /// Remove a document from the index.
    Delete(IndexCommandData),
}

#[derive(Debug)]
pub struct IndexCommandData {
    pub profile_name: String,
    pub table_name: String,
    pub row_id: i64,
}

/// The main loop for the background indexer task.
pub async fn indexer_task(pool: PgPool, mut receiver: Receiver<IndexCommand>) {
    info!("Background indexer task started.");
    while let Some(command) = receiver.recv().await {
        debug!("Indexer received command: {:?}", command);
        let result = match command {
            IndexCommand::AddOrUpdate(data) => handle_add_or_update(&pool, data).await,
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
    let projected = project_for_index(&raw_json);

    let (mut writer, _schema, fields) = get_index_writer(&data.profile_name)?;
    let row_key = search_schema::search_row_key(&data.table_name, data.row_id);
    writer.delete_term(Term::from_field_text(fields.row_key, &row_key));

    let is_empty = projected
        .as_object()
        .map(|object| object.is_empty())
        .unwrap_or(true);
    if is_empty {
        writer.commit()?;
        info!(
            "Removed stale search document for {}:{} because it has no indexable cells.",
            data.table_name, data.row_id
        );
        return Ok(());
    }

    let object = projected_to_object(&projected);

    let mut document = TantivyDocument::default();
    document.add_u64(fields.pg_id, data.row_id as u64);
    document.add_text(fields.table_name, &data.table_name);
    document.add_text(fields.row_key, &row_key);
    document.add_text(fields.all_text, aggregate_text(&object));
    document.add_object(fields.data_word, object.clone());
    document.add_object(fields.data_ngram, object.clone());
    document.add_object(fields.data_exact, object);

    writer.add_document(document)?;
    writer.commit()?;

    debug!(
        "Successfully indexed document id:{} for table:{}",
        data.row_id, data.table_name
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

/// Builds the indexable JSON view of a row.
fn project_for_index(raw: &Value) -> Value {
    let Some(object) = raw.as_object() else {
        return Value::Object(Map::new());
    };

    let mut out = Map::new();
    for (key, value) in object {
        let normalized_key = normalize_column_name(key);
        if normalized_key == "id" || normalized_key == "deleted" {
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
