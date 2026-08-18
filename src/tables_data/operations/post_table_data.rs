// src/tables_data/operations/post_table_data.rs

use crate::table_definition::models::{
    is_accounting_transfer_source_type, map_field_type,
};
use common::proto::komp_ac::table_definition::ColumnDefinition;
use common::proto::komp_ac::ecb::ExchangeRateSelection;
use common::proto::komp_ac::tables_data::{
    PostTableDataBulkRequest, PostTableDataBulkResponse, PostTableDataRequest,
    PostTableDataResponse,
};
use prost_types::value::Kind;
use prost::Message;
use rust_decimal::Decimal;
use sha2::{Digest, Sha256};
use sqlx::postgres::PgArguments;
use sqlx::{Arguments, PgPool};
use std::collections::HashMap;
use std::time::Instant;
use tonic::Status;
use uuid::Uuid;

use crate::steel::execution;
use crate::table_validation::runtime::{load_runtime_validations, validate_post_input};

use crate::accounting::CUSTOM_EXCHANGE_RATES_TABLE_NAME;
use crate::ecb::{duplicate_custom_rate_status, validate_custom_rate_post_input};
use crate::search::{
    BulkIndexCommandData, IndexCommand, IndexCommandData, SearchIndexOperation,
    enqueue_search_index_job, notify_indexer,
};
use crate::catalog::column_mapping::{
    CompanionColumns, dangling_link_status, display_to_physical_map, load_table_column_mappings,
};
use crate::column_types::credit_card::validate_credit_card_values;
use crate::column_types::email_address::validate_email_address_values;
use crate::column_types::gtin::validate_gtin_values;
use crate::column_types::iban::enrich_iban_values;
use crate::column_types::money::{money_from_decimal, parse_decimal_exact, round_money, stored_rounding};
use crate::column_types::phone_number::enrich_phone_values;
use crate::catalog::system_table::{
    reject_system_table_rows_by_name, validate_user_maintained_system_table_write,
};
use crate::column_types::temporal::{
    TemporalType, add_null_for_sqlx, is_temporal_sql_type, parse_for_sqlx,
};
use tokio::sync::mpsc;
use tracing::{info, warn};

use super::{
    TRANSACTION_MAX_ATTEMPTS, is_retryable_transaction_failure, load_account_binding,
    resolve_account_input,
    wait_before_transaction_retry,
};
use super::link_display::LinkDisplayCache;
use super::{computed_value_mismatch_status, row_id_conflict_status};
use super::computed_value::{ComparedValueSource, values_match};

const MAX_BULK_POST_TABLE_DATA_ROWS: usize = 10_000;
const BULK_POST_PROGRESS_LOG_ROWS: usize = 1_000;
const BULK_POST_SLOW_ROW_LOG_MS: u128 = 250;

#[derive(sqlx::FromRow)]
struct TableDefinitionDataRecord {
    id: i64,
    columns: serde_json::Value,
}

#[derive(sqlx::FromRow)]
struct ScriptValidationRecord {
    id: i64,
    target_column: String,
    script: String,
}

#[derive(Clone, Copy, Default)]
struct BulkPostPerformanceMetrics {
    schema_lookup_ms: u128,
    table_lookup_ms: u128,
    column_mapping_ms: u128,
    validation_load_ms: u128,
    validation_run_ms: u128,
    script_fetch_ms: u128,
    script_exec_ms: u128,
    insert_ms: u128,
    index_queue_ms: u128,
}

impl BulkPostPerformanceMetrics {
    fn diff(self, previous: Self) -> Self {
        Self {
            schema_lookup_ms: self
                .schema_lookup_ms
                .saturating_sub(previous.schema_lookup_ms),
            table_lookup_ms: self
                .table_lookup_ms
                .saturating_sub(previous.table_lookup_ms),
            column_mapping_ms: self
                .column_mapping_ms
                .saturating_sub(previous.column_mapping_ms),
            validation_load_ms: self
                .validation_load_ms
                .saturating_sub(previous.validation_load_ms),
            validation_run_ms: self
                .validation_run_ms
                .saturating_sub(previous.validation_run_ms),
            script_fetch_ms: self
                .script_fetch_ms
                .saturating_sub(previous.script_fetch_ms),
            script_exec_ms: self.script_exec_ms.saturating_sub(previous.script_exec_ms),
            insert_ms: self.insert_ms.saturating_sub(previous.insert_ms),
            index_queue_ms: self.index_queue_ms.saturating_sub(previous.index_queue_ms),
        }
    }
}

/// Inserts new record into a table with validation through associated scripts.
///
/// This function handles creating new records in dynamically defined tables while:
/// - Validating permissions and column existence
/// - Executing validation scripts for computed columns
/// - Performing type-safe database insertions
/// - Maintaining search index consistency
pub async fn post_table_data(
    db_pool: &PgPool,
    request: PostTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
) -> Result<PostTableDataResponse, Status> {
    post_table_data_for_timezone(db_pool, request, indexer_tx, "UTC", None).await
}

pub async fn post_table_data_for_timezone(
    db_pool: &PgPool,
    request: PostTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
) -> Result<PostTableDataResponse, Status> {
    post_table_data_with_script_engine(
        db_pool,
        request,
        indexer_tx,
        None,
        None,
        true,
        user_timezone,
        phone_country,
        None,
        None,
        None,
        None,
    )
    .await
}

pub async fn post_table_data_idempotent_for_timezone(
    db_pool: &PgPool,
    request: PostTableDataRequest,
    actor_id: Uuid,
    idempotency_key: Uuid,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
) -> Result<PostTableDataResponse, Status> {
    post_table_data_idempotent_with_selection_for_timezone(
        db_pool, request, None, actor_id, idempotency_key, indexer_tx, user_timezone,
        phone_country,
    )
    .await
}

pub async fn post_accounting_table_data_idempotent_for_timezone(
    db_pool: &PgPool,
    request: PostTableDataRequest,
    exchange_rate_selection: ExchangeRateSelection,
    actor_id: Uuid,
    idempotency_key: Uuid,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
) -> Result<PostTableDataResponse, Status> {
    post_table_data_idempotent_with_selection_for_timezone(
        db_pool, request, Some(exchange_rate_selection), actor_id, idempotency_key, indexer_tx,
        user_timezone, phone_country,
    )
    .await
}

async fn post_table_data_idempotent_with_selection_for_timezone(
    db_pool: &PgPool,
    request: PostTableDataRequest,
    exchange_rate_selection: Option<ExchangeRateSelection>,
    actor_id: Uuid,
    idempotency_key: Uuid,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
) -> Result<PostTableDataResponse, Status> {
    let request_hash = post_request_hash(&request, exchange_rate_selection.as_ref())?;
    post_table_data_with_script_engine(
        db_pool,
        request,
        indexer_tx,
        None,
        None,
        true,
        user_timezone,
        phone_country,
        exchange_rate_selection,
        Some(actor_id),
        Some(PostIdempotency {
            actor_id,
            key: idempotency_key,
            request_hash,
        }),
        None,
    )
    .await
}

#[derive(Clone)]
struct PostIdempotency {
    actor_id: Uuid,
    key: Uuid,
    request_hash: Vec<u8>,
}

fn post_request_hash(
    request: &PostTableDataRequest,
    exchange_rate_selection: Option<&ExchangeRateSelection>,
) -> Result<Vec<u8>, Status> {
    fn hash_bytes(hasher: &mut Sha256, value: &[u8]) {
        hasher.update((value.len() as u64).to_be_bytes());
        hasher.update(value);
    }

    let mut hasher = Sha256::new();
    hash_bytes(&mut hasher, request.profile_name.as_bytes());
    hash_bytes(&mut hasher, request.table_name.as_bytes());
    match exchange_rate_selection {
        Some(selection) => {
            hasher.update([1]);
            hash_bytes(&mut hasher, &selection.encode_to_vec());
        }
        None => hasher.update([0]),
    }

    let mut fields = request.data.iter().collect::<Vec<_>>();
    fields.sort_unstable_by(|left, right| left.0.cmp(right.0));
    for (name, value) in fields {
        hash_bytes(&mut hasher, name.as_bytes());
        match &value.kind {
            Some(Kind::StringValue(value)) => {
                hasher.update([0]);
                hash_bytes(&mut hasher, value.as_bytes());
            }
            Some(Kind::NumberValue(value)) => {
                hasher.update([1]);
                hasher.update(value.to_bits().to_be_bytes());
            }
            Some(Kind::BoolValue(value)) => {
                hasher.update([2, u8::from(*value)]);
            }
            Some(Kind::NullValue(_)) => hasher.update([3]),
            None => hasher.update([4]),
            Some(Kind::StructValue(_)) | Some(Kind::ListValue(_)) => {
                return Err(Status::invalid_argument(format!(
                    "Unsupported nested value in column '{}'",
                    name
                )));
            }
        }
    }

    Ok(hasher.finalize().to_vec())
}

async fn post_table_data_with_script_engine(
    db_pool: &PgPool,
    request: PostTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    mut script_engine_caches: Option<&mut execution::ScriptEngineCacheSet>,
    mut bulk_metrics: Option<&mut BulkPostPerformanceMetrics>,
    queue_index_update: bool,
    user_timezone: &str,
    phone_country: Option<&str>,
    exchange_rate_selection: Option<ExchangeRateSelection>,
    selected_by_user_id: Option<Uuid>,
    idempotency: Option<PostIdempotency>,
    mut link_display_cache: Option<&mut LinkDisplayCache>,
) -> Result<PostTableDataResponse, Status> {
    for attempt in 1..=TRANSACTION_MAX_ATTEMPTS {
        let result = post_table_data_attempt(
            db_pool,
            request.clone(),
            indexer_tx,
            script_engine_caches.as_deref_mut(),
            bulk_metrics.as_deref_mut(),
            queue_index_update,
            user_timezone,
            phone_country,
            exchange_rate_selection.clone(),
            selected_by_user_id,
            idempotency.clone(),
            link_display_cache.as_deref_mut(),
        )
        .await;
        match result {
            Err(status)
                if attempt < TRANSACTION_MAX_ATTEMPTS
                    && is_retryable_transaction_failure(&status) =>
            {
                warn!(attempt, "Retrying table-data insert transaction");
                wait_before_transaction_retry(attempt).await;
            }
            result => return result,
        }
    }
    Err(crate::error::internal("Insert transaction retry loop exhausted"))
}

async fn post_table_data_attempt(
    db_pool: &PgPool,
    mut request: PostTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    mut script_engine_caches: Option<&mut execution::ScriptEngineCacheSet>,
    mut bulk_metrics: Option<&mut BulkPostPerformanceMetrics>,
    queue_index_update: bool,
    user_timezone: &str,
    phone_country: Option<&str>,
    exchange_rate_selection: Option<ExchangeRateSelection>,
    selected_by_user_id: Option<Uuid>,
    idempotency: Option<PostIdempotency>,
    link_display_cache: Option<&mut LinkDisplayCache>,
) -> Result<PostTableDataResponse, Status> {
    let request_started = Instant::now();
    let profile_name = request.profile_name;
    let table_name = request.table_name;

    // Fetch schema and table metadata
    let phase_start = Instant::now();
    crate::catalog::table_resolution::require_data_scope(db_pool, &profile_name).await?;
    let resolved = crate::catalog::table_resolution::resolve_visible_table(
        db_pool,
        &profile_name,
        &table_name,
    )
    .await?;
    if let Some(metrics) = bulk_metrics.as_deref_mut() {
        metrics.schema_lookup_ms += phase_start.elapsed().as_millis();
    }

    let schema_id = resolved.schema_id;
    let storage_schema_name = resolved.schema_name.clone();

    reject_system_table_rows_by_name(db_pool, schema_id, &table_name).await?;
    validate_user_maintained_system_table_write(
        &table_name,
        request.data.keys().map(String::as_str),
        true,
    )?;

    let phase_start = Instant::now();
    let table_def = sqlx::query_as::<_, TableDefinitionDataRecord>(
        r#"SELECT id, columns FROM table_definitions WHERE id = $1"#,
    )
    .bind(resolved.table_definition_id)
    .fetch_optional(db_pool)
    .await
    .map_err(|e| crate::error::internal(format!("Table lookup error: {}", e)))?;
    if let Some(metrics) = bulk_metrics.as_deref_mut() {
        metrics.table_lookup_ms += phase_start.elapsed().as_millis();
    }

    let table_def = table_def.ok_or_else(|| Status::not_found("Table not found"))?;

    let stored_columns: Vec<ColumnDefinition> =
        serde_json::from_value(table_def.columns.clone())
            .map_err(|e| crate::error::internal(format!("Column parsing error: {}", e)))?;
    if let Some(column) = stored_columns
        .iter()
        .find(|column| column.quantity_ledger && request.data.contains_key(&column.name))
    {
        return Err(Status::invalid_argument(format!(
            "Quantity-ledger column '{}' is read-only",
            column.name
        )));
    }
    if let Some(column) = stored_columns.iter().find(|column| {
        is_accounting_transfer_source_type(&column.field_type)
            && request.data.contains_key(&column.name)
    }) {
        return Err(Status::invalid_argument(format!(
            "Accounting transfer source column '{}' is read-only",
            column.name
        )));
    }

    let phase_start = Instant::now();
    let column_mappings = load_table_column_mappings(db_pool, table_def.id, &stored_columns)
        .await
        .map_err(|e| crate::error::internal(format!("Column mapping lookup error: {}", e)))?;
    if let Some(metrics) = bulk_metrics.as_deref_mut() {
        metrics.column_mapping_ms += phase_start.elapsed().as_millis();
    }
    let display_to_physical = display_to_physical_map(&column_mappings);
    let money_mappings = column_mappings
        .iter()
        .map(|mapping| (mapping.display_name.as_str(), mapping))
        .collect::<HashMap<_, _>>();

    let mut columns = Vec::new();
    let mut logical_types = HashMap::new();
    for col_def in &stored_columns {
        let col_name = col_def.name.clone();
        let sql_type = map_field_type(&col_def.field_type).map_err(|e| {
            Status::invalid_argument(format!("Invalid type for column '{}': {}", col_name, e))
        })?;
        logical_types.insert(col_name.clone(), col_def.field_type.clone());
        columns.push((col_name, sql_type));
    }
    let column_types: HashMap<String, String> = columns.iter().cloned().collect();
    let validation_column_types = column_types
        .iter()
        .map(|(name, sql_type)| {
            let validation_type = if logical_types
                .get(name)
                .is_some_and(|field_type| field_type.eq_ignore_ascii_case("account"))
            {
                "TEXT".to_string()
            } else {
                sql_type.clone()
            };
            (name.clone(), validation_type)
        })
        .collect::<HashMap<_, _>>();
    let mut raw_temporal_values: Vec<(String, String, Option<String>)> = Vec::new();
    // Which column is a phone's country, or an IBAN's BBAN, is what the table
    // recorded when the columns were created -- so a renamed companion, or a
    // renamed parent, is still found.
    let companions = CompanionColumns::from_mappings(&column_mappings);
    enrich_phone_values(
        &mut request.data,
        &logical_types,
        &companions,
        phone_country,
        true,
    )?;
    enrich_iban_values(&mut request.data, &logical_types, &companions)?;
    validate_credit_card_values(&mut request.data, &logical_types)?;
    validate_email_address_values(&mut request.data, &logical_types)?;
    validate_gtin_values(&mut request.data, &logical_types)?;
    if table_name == CUSTOM_EXCHANGE_RATES_TABLE_NAME {
        validate_custom_rate_post_input(&request.data)?;
    }

    // A link is a user column, named by its alias like any other, so the only
    // system columns a request may name are these.
    let system_columns = ["deleted".to_string()];
    let account_binding = load_account_binding(db_pool, table_def.id).await?;
    resolve_account_input(
        db_pool,
        &profile_name,
        table_def.id,
        account_binding.as_ref(),
        true,
        &mut request.data,
    )
    .await?;

    // A link may arrive as the name its target displays rows under rather than
    // as that row's id. This runs after the account binding, which resolves its
    // own kind of name for the one link that has one, and before everything
    // else -- so the validations, the scripts, the version pin and the insert
    // all work in ids alone, unaware a name was ever given.
    super::link_display::resolve_link_display_values(
        db_pool,
        table_def.id,
        &stored_columns,
        &mut request.data,
        link_display_cache,
    )
    .await?;

    let system_columns_set: std::collections::HashSet<_> =
        system_columns.iter().map(|s| s.as_str()).collect();

    let user_columns: Vec<&String> = columns.iter().map(|(name, _)| name).collect();
    for key in request.data.keys() {
        if !system_columns_set.contains(key.as_str()) && !user_columns.contains(&&key.to_string()) {
            return Err(Status::invalid_argument(format!("Invalid column: {}", key)));
        }
    }

    let phase_start = Instant::now();
    let validations = load_runtime_validations(db_pool, table_def.id).await?;
    if let Some(metrics) = bulk_metrics.as_deref_mut() {
        metrics.validation_load_ms += phase_start.elapsed().as_millis();
    }
    let phase_start = Instant::now();
    validate_post_input(&validations, &validation_column_types, &request.data)?;
    if let Some(metrics) = bulk_metrics.as_deref_mut() {
        metrics.validation_run_ms += phase_start.elapsed().as_millis();
    }

    let mut string_data_for_scripts = HashMap::new();
    for (key, proto_value) in &request.data {
        let str_val = match &proto_value.kind {
            Some(Kind::StringValue(s)) => s.to_string(),
            Some(Kind::NumberValue(n)) => n.to_string(),
            Some(Kind::BoolValue(b)) => b.to_string(),
            Some(Kind::NullValue(_)) | None => String::new(),
            Some(Kind::StructValue(_)) | Some(Kind::ListValue(_)) => {
                return Err(Status::invalid_argument(format!(
                    "Unsupported type for script validation in column '{}'",
                    key
                )));
            }
        };
        string_data_for_scripts.insert(key.clone(), str_val);
    }

    let phase_start = Instant::now();
    let qualified_table = crate::catalog::schema_qualifier::qualify_table_name_for_data(
        db_pool,
        &profile_name,
        &table_name,
    )
    .await?;
    if let Some(metrics) = bulk_metrics.as_deref_mut() {
        metrics.table_lookup_ms += phase_start.elapsed().as_millis();
    }

    // Execute validation scripts for computed columns
    let mut tx = db_pool.begin().await.map_err(|error| {
        crate::error::internal(format!("Failed to start data transaction: {}", error))
    })?;
    let transaction_started = Instant::now();
    let pre_transaction_ms = request_started.elapsed().as_millis();
    // Quantity projections use explicit target-row and per-ledger locks. READ COMMITTED lets a
    // waiter see the balance committed by the lock holder instead of aborting its stale snapshot.
    sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .execute(&mut *tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to isolate data transaction: {}", error))
        })?;
    let account_definition_path = crate::accounting::resolve_account_definition_input(
        &mut tx,
        &profile_name,
        table_def.id,
        &mut request.data,
    )
    .await?;
    let link_writes = super::link_projections::resolve_writes(
        &mut tx,
        table_def.id,
        &request.data,
        None,
    )
    .await?;
    let link_version_writes = link_writes.versions;
    let projection_writes = link_writes.projections;
    if let Some(idempotency) = &idempotency {
        let reserved = sqlx::query(
            r#"INSERT INTO table_data_post_idempotency
               (actor_id, idempotency_key, profile_name, table_name, request_hash)
               VALUES ($1, $2, $3, $4, $5)
               ON CONFLICT (actor_id, idempotency_key) DO NOTHING"#,
        )
        .bind(idempotency.actor_id)
        .bind(idempotency.key)
        .bind(&profile_name)
        .bind(&table_name)
        .bind(&idempotency.request_hash)
        .execute(&mut *tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to reserve idempotency key: {}", error)))?
        .rows_affected()
            == 1;

        if !reserved {
            let previous =
                sqlx::query_as::<_, (String, String, Vec<u8>, Option<i64>, Option<i64>)>(
                    r#"SELECT profile_name, table_name, request_hash, inserted_id, row_revision
                   FROM table_data_post_idempotency
                   WHERE actor_id = $1 AND idempotency_key = $2"#,
                )
                .bind(idempotency.actor_id)
                .bind(idempotency.key)
                .fetch_one(&mut *tx)
                .await
                .map_err(|error| {
                    crate::error::internal(format!("Failed to read idempotent result: {}", error))
                })?;

            if previous.0 != profile_name
                || previous.1 != table_name
                || previous.2 != idempotency.request_hash
            {
                return Err(Status::failed_precondition(
                    "Idempotency key was already used for a different request",
                ));
            }

            let (Some(inserted_id), Some(row_revision)) = (previous.3, previous.4) else {
                return Err(crate::error::internal(
                    "Committed idempotency record has no stored result",
                ));
            };
            tx.rollback().await.map_err(|error| {
                crate::error::internal(format!(
                    "Failed to close idempotent retry transaction: {}",
                    error
                ))
            })?;
            return Ok(PostTableDataResponse {
                success: true,
                message: "Data inserted successfully".into(),
                inserted_id,
                row_revision,
                journal_id: None,
            });
        }
    }
    let phase_start = Instant::now();
    let scripts = sqlx::query_as::<_, ScriptValidationRecord>(
        r#"SELECT script.id, target_column.display_name AS target_column, script.script
           FROM table_scripts script
           JOIN table_definition_columns target_column
             ON target_column.table_definition_id = script.table_definitions_id
            AND target_column.physical_name = script.target_column
           WHERE script.table_definitions_id = $1"#,
    )
    .bind(table_def.id)
    .fetch_all(&mut *tx)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to fetch scripts: {}", e)))?;
    let script_fetch_ms = phase_start.elapsed().as_millis();
    if let Some(metrics) = bulk_metrics.as_deref_mut() {
        metrics.script_fetch_ms += script_fetch_ms;
    }

    let mut quantity_effects_by_script = Vec::new();
    let mut script_execution_ms = 0;
    let mut script_context_ms = 0;
    let mut script_engine_ms = 0;
    for script_record in scripts {
        let script_id = script_record.id;
        let target_column = script_record.target_column;
        let target_sql_type = column_types.get(&target_column).ok_or_else(|| {
            crate::error::internal(format!(
                "Script target column '{}' has no SQL type",
                target_column
            ))
        })?;
        let target_mapping = money_mappings.get(target_column.as_str()).ok_or_else(|| {
            crate::error::internal(format!(
                "Script target column '{}' has no column mapping",
                target_column
            ))
        })?;

        // All script target columns are required for INSERT operations
        let user_value = string_data_for_scripts.get(&target_column).ok_or_else(|| {
            Status::invalid_argument(format!(
                "Script target column '{}' is required",
                target_column
            ))
        })?;

        // Execute script to calculate expected value
        let phase_start = Instant::now();
        let script_context = crate::steel::snapshot::prepare_script_context(
            &mut tx,
            script_record.id,
            &storage_schema_name,
            &table_name,
            None,
            &string_data_for_scripts,
            &HashMap::new(),
        )
        .await?;
        let context_elapsed_ms = phase_start.elapsed().as_millis();
        script_context_ms += context_elapsed_ms;
        let script_engine_started = Instant::now();
        let script_result = if let Some(engine_caches) = script_engine_caches.as_deref_mut() {
            execution::execute_script_with_engine_cache(
                engine_caches,
                script_record.script,
                "STRINGS",
                script_context,
            )
            .await
        } else {
            execution::execute_script_with_reused_engine(
                script_record.script,
                "STRINGS",
                script_context,
            )
            .await
        }
        .map_err(|e| {
            Status::invalid_argument(format!(
                "Script execution failed for '{}': {}",
                target_column, e
            ))
        })?;
        let elapsed_ms = phase_start.elapsed().as_millis();
        script_engine_ms += script_engine_started.elapsed().as_millis();
        script_execution_ms += elapsed_ms;
        if let Some(metrics) = bulk_metrics.as_deref_mut() {
            metrics.script_exec_ms += elapsed_ms;
        }

        let (mut script_output, quantity_effects) =
            script_result.into_strings_and_quantity_effects();
        quantity_effects_by_script.push((script_id, quantity_effects));

        let expected_value = script_output
            .pop()
            .ok_or_else(|| crate::error::internal("Script returned no values"))?;

        if !values_match(
            user_value,
            &expected_value,
            target_sql_type,
            target_mapping,
            ComparedValueSource::Request,
        )? {
            return Err(computed_value_mismatch_status(format!(
                "Validation failed for column '{}': Script calculated '{}', but user provided '{}'",
                target_column, expected_value, user_value
            )));
        }
    }

    // Build parameterized INSERT query with type-safe parameter binding
    let mut params = PgArguments::default();
    let mut columns_list = Vec::new();
    let mut placeholders = Vec::new();
    let mut param_idx = 1;

    for (col, proto_value) in request.data {
        let sql_column_name = if system_columns_set.contains(col.as_str()) {
            col.as_str()
        } else {
            display_to_physical
                .get(&col)
                .map(|name| name.as_str())
                .ok_or_else(|| Status::invalid_argument(format!("Column not found: {}", col)))?
        };
        let sql_type = if system_columns_set.contains(col.as_str()) {
            match col.as_str() {
                "deleted" => "BOOLEAN",
                _ if col.ends_with("_id") => "BIGINT",
                _ => return Err(Status::invalid_argument("Invalid system column")),
            }
        } else {
            columns
                .iter()
                .find(|(name, _)| name == &col)
                .map(|(_, sql_type)| sql_type.as_str())
                .ok_or_else(|| Status::invalid_argument(format!("Column not found: {}", col)))?
        };

        // Handle NULL values first
        let kind = match &proto_value.kind {
            None | Some(Kind::NullValue(_)) => {
                match sql_type {
                    "BOOLEAN" => params.add(None::<bool>),
                    "TEXT" => params.add(None::<String>),
                    sql_type if is_temporal_sql_type(sql_type) => {
                        let field_type = logical_types.get(&col).ok_or_else(|| {
                            Status::invalid_argument(format!("Missing type for column {}", col))
                        })?;
                        add_null_for_sqlx(&mut params, TemporalType::parse(field_type)?)
                    }
                    "BIGINT" => params.add(None::<i64>),
                    "INTEGER" => params.add(None::<i32>),
                    s if s.starts_with("NUMERIC") => params.add(None::<Decimal>),
                    _ => {
                        return Err(Status::invalid_argument(format!(
                            "Unsupported type for null value: {}",
                            sql_type
                        )));
                    }
                }
                .map_err(|e| {
                    crate::error::internal(format!("Failed to add null parameter for {}: {}", col, e))
                })?;

                columns_list.push(format!("\"{}\"", sql_column_name));
                placeholders.push(format!("${}", param_idx));
                param_idx += 1;
                continue;
            }
            Some(k) => k,
        };

        // Handle typed values with validation
        match sql_type {
            "TEXT" => {
                if let Kind::StringValue(value) = kind {
                    params.add(value).map_err(|e| {
                        Status::invalid_argument(format!(
                            "Failed to add text parameter for {}: {}",
                            col, e
                        ))
                    })?;
                } else {
                    return Err(Status::invalid_argument(format!(
                        "Expected string for column '{}'",
                        col
                    )));
                }
            }
            "BOOLEAN" => {
                if let Kind::BoolValue(val) = kind {
                    params.add(val).map_err(|e| {
                        Status::invalid_argument(format!(
                            "Failed to add boolean parameter for {}: {}",
                            col, e
                        ))
                    })?;
                } else {
                    return Err(Status::invalid_argument(format!(
                        "Expected boolean for column '{}'",
                        col
                    )));
                }
            }
            sql_type if is_temporal_sql_type(sql_type) => {
                if let Kind::StringValue(value) = kind {
                    let field_type = logical_types.get(&col).ok_or_else(|| {
                        Status::invalid_argument(format!("Missing type for column {}", col))
                    })?;
                    let temporal_type = TemporalType::parse(field_type)?;
                    let normalized =
                        parse_for_sqlx(value, temporal_type, user_timezone).map_err(|error| {
                            Status::invalid_argument(format!(
                                "Invalid temporal value for {}: {}",
                                col,
                                error.message()
                            ))
                        })?;
                    raw_temporal_values.push((
                        sql_column_name.to_string(),
                        value.clone(),
                        temporal_type.kind().source_timezone(user_timezone),
                    ));
                    normalized.add_to(&mut params).map_err(|e| {
                        Status::invalid_argument(format!(
                            "Failed to add temporal parameter for {}: {}",
                            col, e
                        ))
                    })?;
                } else {
                    return Err(Status::invalid_argument(format!(
                        "Expected a string for temporal column '{}'",
                        col
                    )));
                }
            }
            "BIGINT" => {
                let value = match kind {
                    Kind::NumberValue(val) => {
                        if val.fract() != 0.0 {
                            return Err(Status::invalid_argument(format!(
                                "Expected integer for column '{}', but got a float",
                                col
                            )));
                        }

                        if !val.is_finite() || val.abs() > 9_007_199_254_740_991.0 {
                            return Err(Status::invalid_argument(format!(
                                "Integer value out of range for BIGINT column '{}'; use an integer string for values outside the exact NumberValue range",
                                col
                            )));
                        }

                        // Validate conversion is reversible to catch overflow, underflow, and precision loss
                        let as_i64 = *val as i64;
                        if (as_i64 as f64) != *val {
                            return Err(Status::invalid_argument(format!(
                                "Integer value out of range for BIGINT column '{}'",
                                col
                            )));
                        }
                        as_i64
                    }
                    Kind::StringValue(value) => value.parse::<i64>().map_err(|_| {
                        Status::invalid_argument(format!(
                            "Expected integer string for BIGINT column '{}'",
                            col
                        ))
                    })?,
                    _ => {
                        return Err(Status::invalid_argument(format!(
                            "Expected number or integer string for column '{}'",
                            col
                        )));
                    }
                };

                params.add(value).map_err(|e| {
                    Status::invalid_argument(format!(
                        "Failed to add bigint parameter for {}: {}",
                        col, e
                    ))
                })?;
            }
            "INTEGER" => {
                if let Kind::NumberValue(val) = kind {
                    if val.fract() != 0.0 {
                        return Err(Status::invalid_argument(format!(
                            "Expected integer for column '{}', but got a float",
                            col
                        )));
                    }

                    // Validate conversion is reversible to catch overflow, underflow, and precision loss
                    let as_i32 = *val as i32;
                    if (as_i32 as f64) != *val {
                        return Err(Status::invalid_argument(format!(
                            "Integer value out of range for INTEGER column '{}'",
                            col
                        )));
                    }

                    params.add(as_i32).map_err(|e| {
                        Status::invalid_argument(format!(
                            "Failed to add integer parameter for {}: {}",
                            col, e
                        ))
                    })?;
                } else {
                    return Err(Status::invalid_argument(format!(
                        "Expected number for column '{}'",
                        col
                    )));
                }
            }
            s if s.starts_with("NUMERIC") => {
                // Decimal values must be provided as strings for precise parsing
                let decimal_val = match kind {
                    Kind::StringValue(s) => parse_decimal_exact(s).map_err(|_| {
                        Status::invalid_argument(format!(
                            "Invalid decimal string format for column '{}': {}",
                            col, s
                        ))
                    })?,
                    // Reject other types to ensure precise decimal handling
                    _ => {
                        return Err(Status::invalid_argument(format!(
                            "Expected a string representation for decimal column '{}', but received a different type.",
                            col
                        )));
                    }
                };
                let decimal_val = if let Some(mapping) = money_mappings
                    .get(col.as_str())
                    .filter(|mapping| mapping.field_type.eq_ignore_ascii_case("money"))
                {
                    let currency = mapping.currency.as_deref().ok_or_else(|| {
                        crate::error::internal(format!("MONEY column '{}' is missing its currency", col))
                    })?;
                    let rounding = stored_rounding(&mapping.rounding)?;
                    *round_money(
                        money_from_decimal(decimal_val, currency).map_err(crate::error::internal)?,
                        rounding,
                    )
                    .amount()
                } else {
                    decimal_val
                };

                params.add(Some(decimal_val)).map_err(|e| {
                    Status::invalid_argument(format!(
                        "Failed to add decimal parameter for {}: {}",
                        col, e
                    ))
                })?;
            }
            _ => {
                return Err(Status::invalid_argument(format!(
                    "Unsupported type {}",
                    sql_type
                )));
            }
        }

        columns_list.push(format!("\"{}\"", sql_column_name));
        placeholders.push(format!("${}", param_idx));
        param_idx += 1;
    }

    for projection in projection_writes {
        params.add(projection.value).map_err(|error| {
            crate::error::internal(format!("Failed to bind projection value: {error}"))
        })?;
        columns_list.push(super::link_projections::quote(&projection.output_physical_name));
        placeholders.push(format!(
            "(${}::TEXT)::{}",
            param_idx, projection.sql_type,
        ));
        param_idx += 1;
    }

    for (version_column, version) in link_version_writes {
        params.add(version).map_err(|e| {
            crate::error::internal(format!("Failed to add link version parameter: {}", e))
        })?;
        columns_list.push(format!("\"{}\"", version_column));
        placeholders.push(format!("${}", param_idx));
        param_idx += 1;
    }

    if columns_list.is_empty() {
        return Err(Status::invalid_argument("No valid columns to insert"));
    }

    // SQL INJECTION chatgpt said its safe I didnt verify
    let sql = format!(
        "INSERT INTO {} ({}) VALUES ({}) RETURNING id",
        qualified_table,
        columns_list.join(", "),
        placeholders.join(", ")
    );

    let phase_start = Instant::now();
    let result = sqlx::query_scalar_with::<_, i64, _>(sqlx::AssertSqlSafe(sql), params)
        .fetch_one(&mut *tx)
        .await;
    let insert_ms = phase_start.elapsed().as_millis();
    if let Some(metrics) = bulk_metrics.as_deref_mut() {
        metrics.insert_ms += insert_ms;
    }

    let inserted_id = match result {
        Ok(id) => id,
        Err(e) => {
            if let Some(status) = dangling_link_status(&e, &column_mappings) {
                return Err(status);
            }
            if let Some(status) = duplicate_custom_rate_status(&e) {
                return Err(status);
            }
            if let Some(db_err) = e.as_database_error() {
                if db_err.code().as_deref() == Some("23505")
                    && db_err.constraint() == Some("account_catalog_account_unique")
                    && let Some(path) = &account_definition_path
                {
                    return Err(Status::already_exists(format!(
                        "Account path '{}' already exists",
                        path
                    )));
                }
                match db_err.code().as_deref() {
                    // Says what the caller's own value was wrong about and
                    // names no column, so its wording is safe to pass on.
                    Some("22P02" | "22003") => {
                        return Err(Status::invalid_argument(format!(
                            "Numeric field overflow or invalid format. Check precision and scale. Details: {}",
                            db_err.message()
                        )));
                    }
                    Some("42P01") => {
                        return Err(crate::error::internal(format!(
                            "Table '{}' is defined but does not physically exist in the database as {}",
                            table_name, qualified_table
                        )));
                    }
                    Some("23505")
                        if db_err
                            .constraint()
                            .is_some_and(|constraint| constraint.ends_with("_pkey")) =>
                    {
                        return Err(row_id_conflict_status(format!(
                            "The generated row ID is already occupied in table '{}'. No data was inserted.",
                            table_name
                        )));
                    }
                    _ => {}
                }
            }
            // A database error names columns physically, so it is recorded
            // under the reference returned to the caller, but never returned
            // to the caller itself.
            return Err(crate::error::internal(format!(
                "Row insert failed for table '{table_name}': {e}"
            )));
        }
    };

    let quantity_reconciliation_started = Instant::now();
    for (script_id, effects) in quantity_effects_by_script {
        crate::quantity_ledger::reconcile_script_quantity_effects(
            &mut tx,
            &profile_name,
            table_def.id,
            inserted_id,
            script_id,
            &string_data_for_scripts,
            &effects,
        )
        .await?;
    }
    let quantity_reconciliation_ms = quantity_reconciliation_started.elapsed().as_millis();

    for (physical_column, raw_value, source_timezone) in raw_temporal_values {
        sqlx::query(
            r#"INSERT INTO table_temporal_raw_values
               (table_definition_id, row_id, physical_column, raw_value, source_timezone)
               VALUES ($1, $2, $3, $4, $5)"#,
        )
        .bind(table_def.id)
        .bind(inserted_id)
        .bind(physical_column)
        .bind(raw_value)
        .bind(source_timezone)
        .execute(&mut *tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to store raw temporal value: {}", error))
        })?;
    }

    let revision_sql = format!("SELECT row_revision FROM {} WHERE id = $1", qualified_table);
    let row_revision = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(revision_sql))
        .bind(inserted_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to read inserted row revision: {}", error))
        })?;
    let journal_id = crate::accounting::post_after_insert(
        db_pool,
        &mut tx,
        schema_id,
        table_def.id,
        &table_name,
        &qualified_table,
        inserted_id,
        row_revision,
        exchange_rate_selection,
        selected_by_user_id,
    )
    .await?;
    enqueue_search_index_job(
        &mut tx,
        &profile_name,
        &table_name,
        inserted_id,
        SearchIndexOperation::Upsert,
    )
    .await
    .map_err(|error| crate::error::internal(format!("Failed to persist search indexing job: {error}")))?;
    if let Some(idempotency) = &idempotency {
        let updated = sqlx::query(
            r#"UPDATE table_data_post_idempotency
               SET inserted_id = $2, row_revision = $3
               WHERE actor_id = $4 AND idempotency_key = $1"#,
        )
        .bind(idempotency.key)
        .bind(inserted_id)
        .bind(row_revision)
        .bind(idempotency.actor_id)
        .execute(&mut *tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to store idempotent result: {}", error)))?
        .rows_affected();
        if updated != 1 {
            return Err(crate::error::internal("Failed to match reserved idempotency key"));
        }
    }
    tx.commit().await.map_err(|error| {
        crate::error::internal(format!("Failed to commit data transaction: {}", error))
    })?;
    if std::env::var_os("BENCHMARK_ORDER_LINE_TIMINGS").is_some()
        && table_name == "sales_order_lines"
    {
        warn!(
            pre_transaction_ms,
            transaction_ms = transaction_started.elapsed().as_millis(),
            script_fetch_ms,
            script_execution_ms,
            script_context_ms,
            script_engine_ms,
            insert_ms,
            quantity_reconciliation_ms,
            total_ms = request_started.elapsed().as_millis(),
            "Order-line benchmark timing"
        );
    }
    if queue_index_update {
        // Queue record for search index update
        let command = IndexCommand::AddOrUpdate(IndexCommandData {
            profile_name: profile_name.clone(),
            table_name: table_name.clone(),
            row_id: inserted_id,
        });

        let phase_start = Instant::now();
        notify_indexer(indexer_tx, command);
        if let Some(metrics) = bulk_metrics.as_deref_mut() {
            metrics.index_queue_ms += phase_start.elapsed().as_millis();
        }
    }

    Ok(PostTableDataResponse {
        success: true,
        message: "Data inserted successfully".into(),
        inserted_id,
        row_revision,
        journal_id,
    })
}

pub async fn post_table_data_bulk(
    db_pool: &PgPool,
    request: PostTableDataBulkRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
) -> Result<PostTableDataBulkResponse, Status> {
    post_table_data_bulk_for_timezone(db_pool, request, indexer_tx, "UTC", None).await
}

pub async fn post_table_data_bulk_for_timezone(
    db_pool: &PgPool,
    request: PostTableDataBulkRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
) -> Result<PostTableDataBulkResponse, Status> {
    post_table_data_bulk_with_actor_for_timezone(
        db_pool,
        request,
        indexer_tx,
        user_timezone,
        phone_country,
        None,
    )
    .await
}

pub async fn post_table_data_bulk_for_actor_timezone(
    db_pool: &PgPool,
    request: PostTableDataBulkRequest,
    actor_id: Uuid,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
) -> Result<PostTableDataBulkResponse, Status> {
    post_table_data_bulk_with_actor_for_timezone(
        db_pool,
        request,
        indexer_tx,
        user_timezone,
        phone_country,
        Some(actor_id),
    )
    .await
}

async fn post_table_data_bulk_with_actor_for_timezone(
    db_pool: &PgPool,
    request: PostTableDataBulkRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
    selected_by_user_id: Option<Uuid>,
) -> Result<PostTableDataBulkResponse, Status> {
    let row_count = request.rows.len();
    let bulk_start = Instant::now();

    if row_count == 0 {
        return Err(Status::invalid_argument(
            "Bulk insert requires at least one row",
        ));
    }

    if row_count > MAX_BULK_POST_TABLE_DATA_ROWS {
        return Err(Status::invalid_argument(format!(
            "Bulk insert supports at most {} rows per request, got {}",
            MAX_BULK_POST_TABLE_DATA_ROWS, row_count
        )));
    }

    let profile_name = request.profile_name;
    let table_name = request.table_name;
    info!(
        profile_name = %profile_name,
        table_name = %table_name,
        row_count,
        "Bulk table data insert started"
    );

    let mut responses = Vec::with_capacity(row_count);
    let mut script_engine_caches = execution::ScriptEngineCacheSet::new();
    // Link definitions and label lookups are the same for every row of one
    // request, so the rows of a chunk share them rather than each paying again.
    let mut link_display_cache = LinkDisplayCache::new();
    let mut perf_metrics = BulkPostPerformanceMetrics::default();
    let mut slowest_row_ms = 0;
    let mut slowest_row_index = 0;
    let mut inserted_ids = Vec::with_capacity(row_count);

    for (row_index, row) in request.rows.into_iter().enumerate() {
        let row_start = Instant::now();
        let row_metrics_start = perf_metrics;
        let row_request = PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: table_name.clone(),
            data: row.data,
        };

        match post_table_data_with_script_engine(
            db_pool,
            row_request,
            indexer_tx,
            Some(&mut script_engine_caches),
            Some(&mut perf_metrics),
            false,
            user_timezone,
            phone_country,
            None,
            selected_by_user_id,
            None,
            Some(&mut link_display_cache),
        )
        .await
        {
            Ok(response) => {
                let row_elapsed_ms = row_start.elapsed().as_millis();
                let row_metrics = perf_metrics.diff(row_metrics_start);
                if row_elapsed_ms > slowest_row_ms {
                    slowest_row_ms = row_elapsed_ms;
                    slowest_row_index = row_index;
                }
                if row_elapsed_ms >= BULK_POST_SLOW_ROW_LOG_MS {
                    warn!(
                        profile_name = %profile_name,
                        table_name = %table_name,
                        row_index,
                        elapsed_ms = row_elapsed_ms,
                        schema_lookup_ms = row_metrics.schema_lookup_ms,
                        table_lookup_ms = row_metrics.table_lookup_ms,
                        column_mapping_ms = row_metrics.column_mapping_ms,
                        validation_load_ms = row_metrics.validation_load_ms,
                        validation_run_ms = row_metrics.validation_run_ms,
                        script_fetch_ms = row_metrics.script_fetch_ms,
                        script_exec_ms = row_metrics.script_exec_ms,
                        insert_ms = row_metrics.insert_ms,
                        index_queue_ms = row_metrics.index_queue_ms,
                        "Bulk table data insert row was slow"
                    );
                }

                inserted_ids.push(response.inserted_id);
                responses.push(response);

                if responses.len() % BULK_POST_PROGRESS_LOG_ROWS == 0
                    || responses.len() == row_count
                {
                    let elapsed = bulk_start.elapsed();
                    let elapsed_secs = elapsed.as_secs_f64();
                    let rows_per_second = if elapsed_secs > 0.0 {
                        responses.len() as f64 / elapsed_secs
                    } else {
                        responses.len() as f64
                    };
                    info!(
                        profile_name = %profile_name,
                        table_name = %table_name,
                        inserted_rows = responses.len(),
                        total_rows = row_count,
                        elapsed_ms = elapsed.as_millis(),
                        rows_per_second,
                        slowest_row_index,
                        slowest_row_ms,
                        schema_lookup_ms = perf_metrics.schema_lookup_ms,
                        table_lookup_ms = perf_metrics.table_lookup_ms,
                        column_mapping_ms = perf_metrics.column_mapping_ms,
                        validation_load_ms = perf_metrics.validation_load_ms,
                        validation_run_ms = perf_metrics.validation_run_ms,
                        script_fetch_ms = perf_metrics.script_fetch_ms,
                        script_exec_ms = perf_metrics.script_exec_ms,
                        insert_ms = perf_metrics.insert_ms,
                        index_queue_ms = perf_metrics.index_queue_ms,
                        "Bulk table data insert progress"
                    );
                }
            }
            Err(status) => {
                queue_bulk_index_update(indexer_tx, &profile_name, &table_name, inserted_ids).await;
                warn!(
                    profile_name = %profile_name,
                    table_name = %table_name,
                    failed_row_index = row_index,
                    inserted_rows = responses.len(),
                    total_rows = row_count,
                    elapsed_ms = bulk_start.elapsed().as_millis(),
                    schema_lookup_ms = perf_metrics.schema_lookup_ms,
                    table_lookup_ms = perf_metrics.table_lookup_ms,
                    column_mapping_ms = perf_metrics.column_mapping_ms,
                    validation_load_ms = perf_metrics.validation_load_ms,
                    validation_run_ms = perf_metrics.validation_run_ms,
                    script_fetch_ms = perf_metrics.script_fetch_ms,
                    script_exec_ms = perf_metrics.script_exec_ms,
                    insert_ms = perf_metrics.insert_ms,
                    index_queue_ms = perf_metrics.index_queue_ms,
                    error = %status.message(),
                    "Bulk table data insert failed"
                );
                return Err(bulk_row_failure(status, row_index, responses.len()));
            }
        }
    }

    queue_bulk_index_update(indexer_tx, &profile_name, &table_name, inserted_ids).await;

    let total_elapsed = bulk_start.elapsed();
    let total_elapsed_secs = total_elapsed.as_secs_f64();
    let rows_per_second = if total_elapsed_secs > 0.0 {
        row_count as f64 / total_elapsed_secs
    } else {
        row_count as f64
    };
    info!(
        profile_name = %profile_name,
        table_name = %table_name,
        row_count,
        elapsed_ms = total_elapsed.as_millis(),
        rows_per_second,
        slowest_row_index,
        slowest_row_ms,
        schema_lookup_ms = perf_metrics.schema_lookup_ms,
        table_lookup_ms = perf_metrics.table_lookup_ms,
        column_mapping_ms = perf_metrics.column_mapping_ms,
        validation_load_ms = perf_metrics.validation_load_ms,
        validation_run_ms = perf_metrics.validation_run_ms,
        script_fetch_ms = perf_metrics.script_fetch_ms,
        script_exec_ms = perf_metrics.script_exec_ms,
        insert_ms = perf_metrics.insert_ms,
        index_queue_ms = perf_metrics.index_queue_ms,
        "Bulk table data insert completed"
    );

    Ok(PostTableDataBulkResponse {
        success: true,
        message: format!("{} rows inserted successfully", row_count),
        responses,
    })
}

fn bulk_row_failure(mut status: Status, row_index: usize, inserted_rows: usize) -> Status {
    if let Ok(value) = row_index.to_string().parse() {
        status.metadata_mut().insert(
            common::grpc_error::BULK_FAILED_ROW_INDEX_METADATA_KEY,
            value,
        );
    }
    if let Ok(value) = inserted_rows.to_string().parse() {
        status.metadata_mut().insert(
            common::grpc_error::BULK_INSERTED_ROWS_METADATA_KEY,
            value,
        );
    }
    status
}

async fn queue_bulk_index_update(
    indexer_tx: &mpsc::Sender<IndexCommand>,
    profile_name: &str,
    table_name: &str,
    row_ids: Vec<i64>,
) {
    if row_ids.is_empty() {
        return;
    }

    let command = IndexCommand::BulkAddOrUpdate(BulkIndexCommandData {
        profile_name: profile_name.to_string(),
        table_name: table_name.to_string(),
        row_ids,
    });
    notify_indexer(indexer_tx, command);
}

#[cfg(test)]
mod bulk_failure_tests {
    use super::*;

    #[test]
    fn bulk_failure_preserves_backend_message_and_attaches_progress() {
        let status = bulk_row_failure(Status::internal("reference: example"), 7, 7);

        assert_eq!(status.message(), "reference: example");
        assert_eq!(
            status
                .metadata()
                .get(common::grpc_error::BULK_FAILED_ROW_INDEX_METADATA_KEY)
                .and_then(|value| value.to_str().ok()),
            Some("7")
        );
        assert_eq!(
            status
                .metadata()
                .get(common::grpc_error::BULK_INSERTED_ROWS_METADATA_KEY)
                .and_then(|value| value.to_str().ok()),
            Some("7")
        );
    }
}
