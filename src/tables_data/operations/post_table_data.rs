// src/tables_data/operations/post_table_data.rs

use crate::table_definition::models::{
    is_ledger_backed, map_field_type,
};
use common::proto::komp_ac::table_definition::ColumnDefinition;
use common::proto::komp_ac::tables_data::{PostTableDataRequest, PostTableDataResponse};
use prost_types::value::Kind;
use rust_decimal::Decimal;
use sha2::{Digest, Sha256};
use sqlx::postgres::PgArguments;
use sqlx::{Arguments, PgPool, Postgres, Transaction};
use std::collections::HashMap;
use std::time::Instant;
use tonic::Status;
use uuid::Uuid;

use crate::steel::execution;
use crate::table_validation::runtime::{load_runtime_validations, validate_post_input};

use crate::catalog::shared::column_mapping::{
    CompanionColumns, dangling_link_status, load_table_column_mappings,
};
use crate::catalog::shared::system_table::{
    reject_system_table_rows_by_name, validate_user_maintained_system_table_write,
};
use crate::column_types::credit_card::validate_credit_card_values;
use crate::column_types::email_address::validate_email_address_values;
use crate::column_types::gtin::validate_gtin_values;
use crate::column_types::iban::enrich_iban_values;
use crate::column_types::money::{
    money_from_decimal, parse_decimal_exact, round_money, validate_money_input,
};
use crate::column_types::phone_number::enrich_phone_values;
use crate::column_types::temporal::{
    TemporalType, add_null_for_sqlx, is_temporal_sql_type, parse_for_sqlx,
};
use crate::search::{
    IndexCommand, IndexCommandData, SearchIndexOperation, enqueue_search_index_job, notify_indexer,
};
use tokio::sync::mpsc;
use tracing::warn;

use super::computed_value::{ComparedValueSource, values_match};
use super::link_display::LinkDisplayCache;
use super::{
    TRANSACTION_MAX_ATTEMPTS, is_retryable_transaction_failure,
    wait_before_transaction_retry,
};
use super::{computed_value_mismatch_status, row_id_conflict_status};

enum TransactionScope<'pool, 'borrow> {
    Owned(Transaction<'pool, Postgres>),
    Borrowed(&'borrow mut Transaction<'pool, Postgres>),
}

impl<'pool, 'borrow> TransactionScope<'pool, 'borrow> {
    fn as_mut(&mut self) -> &mut Transaction<'pool, Postgres> {
        match self {
            Self::Owned(transaction) => transaction,
            Self::Borrowed(transaction) => transaction,
        }
    }
}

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
    post_table_data_idempotent_with_options_for_timezone(
        db_pool,
        request,
        None,
        actor_id,
        idempotency_key,
        indexer_tx,
        user_timezone,
        phone_country,
    )
    .await
}

pub(crate) async fn post_table_data_idempotent_with_options_for_timezone(
    db_pool: &PgPool,
    request: PostTableDataRequest,
    capability_options: Option<crate::capabilities::RowOptions>,
    actor_id: Uuid,
    idempotency_key: Uuid,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
) -> Result<PostTableDataResponse, Status> {
    let request_hash = post_request_hash(&request, capability_options.as_ref())?;
    post_table_data_with_script_engine(
        db_pool,
        request,
        indexer_tx,
        None,
        true,
        user_timezone,
        phone_country,
        capability_options,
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
    capability_options: Option<&crate::capabilities::RowOptions>,
) -> Result<Vec<u8>, Status> {
    fn hash_bytes(hasher: &mut Sha256, value: &[u8]) {
        hasher.update((value.len() as u64).to_be_bytes());
        hasher.update(value);
    }

    let mut hasher = Sha256::new();
    hash_bytes(&mut hasher, request.profile_name.as_bytes());
    hash_bytes(&mut hasher, request.table_name.as_bytes());
    match capability_options {
        Some(options) => {
            hasher.update([1]);
            hash_bytes(&mut hasher, options.fingerprint());
        }
        None => hasher.update([0]),
    }

    let mut fields = request
        .data
        .iter()
        .map(|(name, value)| (common::alias::canonical_alias(name), value))
        .collect::<Vec<_>>();
    fields.sort_unstable_by(|left, right| left.0.cmp(&right.0));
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

enum IncomingRow {
    Public(HashMap<String, prost_types::Value>),
    Import {
        data: crate::catalog::shared::row_data::PhysicalRow<prost_types::Value>,
        display_columns: Vec<String>,
        account_match: common::proto::komp_ac::tables_data::ImportAccountMatch,
    },
}

async fn post_table_data_with_script_engine(
    db_pool: &PgPool,
    request: PostTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    mut script_engine_caches: Option<&mut execution::ScriptEngineCacheSet>,
    queue_index_update: bool,
    user_timezone: &str,
    phone_country: Option<&str>,
    capability_options: Option<crate::capabilities::RowOptions>,
    selected_by_user_id: Option<Uuid>,
    idempotency: Option<PostIdempotency>,
    mut link_display_cache: Option<&mut LinkDisplayCache>,
) -> Result<PostTableDataResponse, Status> {
    for attempt in 1..=TRANSACTION_MAX_ATTEMPTS {
        let result = post_table_data_attempt(
            db_pool,
            request.profile_name.clone(),
            request.table_name.clone(),
            IncomingRow::Public(request.data.clone()),
            indexer_tx,
            script_engine_caches.as_deref_mut(),
            queue_index_update,
            user_timezone,
            phone_country,
            capability_options.clone(),
            selected_by_user_id,
            idempotency.clone(),
            link_display_cache.as_deref_mut(),
            None,
            request.inventory_review.clone().unwrap_or_default(),
            serde_json::json!({"input": post_request_hash(&request, capability_options.as_ref())?}),
            None,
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
    Err(crate::error::internal(
        "Insert transaction retry loop exhausted",
    ))
}

pub(crate) async fn insert_table_data_row_in_transaction(
    db_pool: &PgPool,
    transaction: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_name: &str,
    data: crate::catalog::shared::row_data::PhysicalRow<prost_types::Value>,
    display_columns: Vec<String>,
    account_match: common::proto::komp_ac::tables_data::ImportAccountMatch,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    script_engine_caches: Option<&mut execution::ScriptEngineCacheSet>,
    user_timezone: &str,
    phone_country: Option<&str>,
    selected_by_user_id: Option<Uuid>,
    link_display_cache: Option<&mut LinkDisplayCache>,
    inventory: &mut crate::modules::inventory_valuation::DocumentBatch,
) -> Result<PostTableDataResponse, Status> {
    post_table_data_attempt(
        db_pool,
        profile_name.to_string(),
        table_name.to_string(),
        IncomingRow::Import { data, display_columns, account_match },
        indexer_tx,
        script_engine_caches,
        false,
        user_timezone,
        phone_country,
        None,
        selected_by_user_id,
        None,
        link_display_cache,
        Some(transaction),
        Default::default(),
        serde_json::Value::Null,
        Some(inventory),
    )
    .await
}

async fn post_table_data_attempt(
    db_pool: &PgPool,
    profile_name: String,
    table_name: String,
    input: IncomingRow,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    mut script_engine_caches: Option<&mut execution::ScriptEngineCacheSet>,
    queue_index_update: bool,
    user_timezone: &str,
    phone_country: Option<&str>,
    capability_options: Option<crate::capabilities::RowOptions>,
    selected_by_user_id: Option<Uuid>,
    idempotency: Option<PostIdempotency>,
    mut link_display_cache: Option<&mut LinkDisplayCache>,
    mut external_transaction: Option<&mut Transaction<'_, Postgres>>,
    review: common::proto::komp_ac::inventory_valuation::DocumentChangeReview,
    request_signature: serde_json::Value,
    inventory_batch: Option<&mut crate::modules::inventory_valuation::DocumentBatch>,
) -> Result<PostTableDataResponse, Status> {
    let request_started = Instant::now();

    // Fetch schema and table metadata
    crate::catalog::shared::table_resolution::require_data_scope(db_pool, &profile_name).await?;
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        db_pool,
        &profile_name,
        &table_name,
    )
    .await?;
    let schema_id = resolved.schema_id;
    let storage_schema_name = resolved.schema_name.clone();
    let table_name = resolved.table_name.clone();

    reject_system_table_rows_by_name(db_pool, schema_id, &table_name).await?;

    let table_def = sqlx::query_as::<_, TableDefinitionDataRecord>(
        r#"SELECT id, columns FROM table_definitions WHERE id = $1"#,
    )
    .bind(resolved.table_definition_id)
    .fetch_optional(db_pool)
    .await
    .map_err(|e| crate::error::internal(format!("Table lookup error: {}", e)))?;
    let table_def = table_def.ok_or_else(|| Status::not_found("Table not found"))?;

    let stored_columns: Vec<ColumnDefinition> =
        serde_json::from_value(table_def.columns.clone())
            .map_err(|e| crate::error::internal(format!("Column parsing error: {}", e)))?;
    let column_mappings = load_table_column_mappings(db_pool, table_def.id, &stored_columns)
        .await
        .map_err(|e| crate::error::internal(format!("Column mapping lookup error: {}", e)))?;
    let value_bindings = crate::capabilities::registry().load_value_bindings(db_pool, table_def.id).await?;
    let mut column_names = crate::catalog::shared::row_data::ColumnNames::from_mappings(&column_mappings)?;
    value_bindings.add_input_names(&mut column_names)?;
    let mut import_display_columns = None;
    let mut account_match = common::proto::komp_ac::tables_data::ImportAccountMatch::Path;
    let mut data = match input {
        IncomingRow::Import { data, display_columns, account_match: mode } => {
            account_match = mode;
            import_display_columns = Some(display_columns);
            data
        },
        IncomingRow::Public(data) => crate::catalog::shared::row_data::PhysicalRow::from_public(
            data, &column_names, &["deleted"],
        )?,
    };
    let import_assertions = if import_display_columns.is_some() {
        let transaction = external_transaction.as_deref_mut()
            .ok_or_else(|| crate::error::internal("Import requires a transaction"))?;
        Some(super::link_projections::take_import_assertions(
            transaction, table_def.id, &mut data,
        ).await?)
    } else {
        None
    };
    validate_user_maintained_system_table_write(
        &table_name,
        data.keys().map(String::as_str),
        true,
    )?;
    let stored_columns = crate::catalog::shared::row_data::physical_column_definitions(&stored_columns, &column_mappings)?;
    if let Some(column) = stored_columns
        .iter()
        .find(|column| is_ledger_backed(column) && data.contains_key(&column.name))
    {
        return Err(Status::invalid_argument(format!(
            "Quantity-ledger column '{}' is read-only",
            column_names.alias(&column.name)?
        )));
    }

    let money_mappings = column_mappings
        .iter()
        .map(|mapping| (mapping.physical_name.as_str(), mapping))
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
            let validation_type = logical_types.get(name)
                .and_then(|field_type| crate::capabilities::registry().validation_type(field_type))
                .map(str::to_string)
                .unwrap_or_else(|| sql_type.clone());
            (name.clone(), validation_type)
        })
        .collect::<HashMap<_, _>>();
    let mut raw_temporal_values: Vec<(String, String, Option<String>)> = Vec::new();
    // Which column is a phone's country, or an IBAN's BBAN, is what the table
    // recorded when the columns were created -- so a renamed companion, or a
    // renamed parent, is still found.
    let companions = CompanionColumns::from_mappings(&column_mappings);
    super::link_projections::reject_user_writes(db_pool, table_def.id, &data).await?;
    enrich_phone_values(
        &mut data,
        &logical_types,
        &companions,
        phone_country,
        true,
    )?;
    enrich_iban_values(&mut data, &logical_types, &companions)?;
    validate_credit_card_values(&mut data, &logical_types)?;
    validate_email_address_values(&mut data, &logical_types)?;
    validate_gtin_values(&mut data, &logical_types)?;
    crate::catalog::shared::option_aliases::resolve_option_alias_inputs(
        db_pool,
        table_def.id,
        &mut data,
    )
    .await?;
    validate_money_input(&data, &column_mappings)?;

    // A link is a user column, named by its alias like any other, so the only
    // system columns a request may name are these.
    let system_columns = ["deleted".to_string()];
    let source = crate::catalog::shared::table_source::load(db_pool, table_def.id).await?;
    source.validate_input(&data, &column_names)?;
    let qualified_table = source.read_sql();
    let physical_table = source.physical_relation();
    let capability_values = capability_options.as_ref().map(|options| options.values());
    let capability_table = crate::capabilities::TableContext {
        schema_id,
        profile_name: &profile_name,
        table_definition_id: table_def.id,
        table_name: &table_name,
        qualified_table: &qualified_table,
    };
    crate::capabilities::registry().row_input(
        db_pool,
        &mut crate::capabilities::RowInput {
            account_match,
            table: capability_table,
            mutation: crate::capabilities::RowMutation::Insert,
            columns: &stored_columns,
            names: &column_names,
            data: &mut data,
            options: capability_values,
        },
    ).await?;

    if let Some(mut display_columns) = import_display_columns {
        let account_binding = crate::modules::accounting::value_binding::load_account_binding(
            db_pool, table_def.id,
        ).await?;
        if let Some(binding) = account_binding {
            display_columns.retain(|name| name != binding.physical_name());
        }
        super::link_display::resolve_import_link_display_values(
            db_pool,
            table_def.id,
            &display_columns,
            &mut data,
            link_display_cache.as_deref_mut(),
        ).await?;
        if let Some(assertions) = import_assertions {
            let transaction = external_transaction.as_deref_mut()
                .ok_or_else(|| crate::error::internal("Import requires a transaction"))?;
            super::link_projections::verify_import_assertions(
                transaction, table_def.id, &data, assertions,
            ).await?;
        }
    }

    // A link may arrive as the name its target displays rows under rather than
    // as that row's id. This runs after the account binding, which resolves its
    // own kind of name for the one link that has one, and before everything
    // else -- so the validations, the scripts, the version pin and the insert
    // all work in ids alone, unaware a name was ever given.
    super::link_display::resolve_link_display_values(
        db_pool,
        table_def.id,
        &stored_columns,
        &mut data,
        link_display_cache,
    )
    .await?;

    let system_columns_set: std::collections::HashSet<_> =
        system_columns.iter().map(|s| s.as_str()).collect();

    let user_columns: Vec<&String> = columns.iter().map(|(name, _)| name).collect();
    for key in data.keys() {
        if !system_columns_set.contains(key.as_str()) && !user_columns.contains(&&key.to_string()) {
            return Err(Status::invalid_argument(format!("Invalid column: {}", key)));
        }
    }

    let validations = load_runtime_validations(db_pool, table_def.id).await?;

    let mut string_data_for_scripts = crate::catalog::shared::row_data::PhysicalRow::from_storage(HashMap::new());
    for (key, proto_value) in data.iter() {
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


    // Execute validation scripts and every resulting write in one transaction. Bulk/import
    // callers lend us their transaction; ordinary single-row posts own and commit one here.
    let owns_transaction = external_transaction.is_none();
    let mut transaction = match external_transaction {
        Some(transaction) => TransactionScope::Borrowed(transaction),
        None => TransactionScope::Owned(db_pool.begin().await.map_err(|error| {
            crate::error::internal(format!("Failed to start data transaction: {}", error))
        })?),
    };
    let transaction_started = Instant::now();
    let pre_transaction_ms = request_started.elapsed().as_millis();
    // Quantity projections use explicit target-row and per-ledger locks. READ COMMITTED lets a
    // waiter see the balance committed by the lock holder instead of aborting its stale snapshot.
    if owns_transaction {
        sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .execute(&mut **transaction.as_mut())
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to isolate data transaction: {}", error))
            })?;
    }
    let tx = transaction.as_mut();

    let capability_state = crate::capabilities::registry().prepare_write(
        &mut *tx,
        &mut crate::capabilities::RowInput {
            account_match,
            table: capability_table,
            mutation: crate::capabilities::RowMutation::Insert,
            columns: &stored_columns,
            names: &column_names,
            data: &mut data,
            options: capability_values,
        },
    ).await?;
    let link_writes =
        super::link_projections::resolve_writes(&mut *tx, table_def.id, &data, None)
            .await?;
    let link_version_writes = link_writes.versions;
    let projection_writes = link_writes.projections;
    let mut validation_data = data.clone();
    validation_data.extend(super::link_projections::validation_values(&projection_writes));
    validate_post_input(&validations, &validation_column_types, &validation_data)?;
    for projection in &projection_writes {
        string_data_for_scripts.insert(
            projection.output_physical_name.clone(),
            projection.value.clone().unwrap_or_default(),
        );
    }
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
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to reserve idempotency key: {}", error))
        })?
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
                .fetch_one(&mut **tx)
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
            // Returning drops an owned transaction (which SQLx rolls back). This path is never
            // used by an import transaction because staged rows do not carry idempotency keys.
            return Ok(PostTableDataResponse {
                success: true,
                message: "Data inserted successfully".into(),
                inserted_id,
                row_revision,
                journal_id: None,
                inventory_preview: None,
            });
        }
    }
    let phase_start = Instant::now();
    let scripts = sqlx::query_as::<_, ScriptValidationRecord>(
        r#"SELECT script.id, target_column.physical_name AS target_column, script.script
           FROM table_scripts script
           JOIN table_definition_columns target_column
             ON target_column.table_definition_id = script.table_definitions_id
            AND target_column.physical_name = script.target_column
           WHERE script.table_definitions_id = $1"#,
    )
    .bind(table_def.id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to fetch scripts: {}", e)))?;
    let script_fetch_ms = phase_start.elapsed().as_millis();

    let mut ledger_effects_by_script = Vec::new();
    let mut script_execution_ms = 0;
    let mut script_context_ms = 0;
    let mut script_engine_ms = 0;
    for script_record in scripts {
        let script_id = script_record.id;
        let target_column = script_record.target_column;
        let target_label = column_names.alias(&target_column)?;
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
            &mut *tx,
            script_record.id,
            &storage_schema_name,
            &table_name,
            None,
            &string_data_for_scripts,
            &HashMap::new(),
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
                target_label, e
            ))
        })?;
        let elapsed_ms = phase_start.elapsed().as_millis();
        script_engine_ms += script_engine_started.elapsed().as_millis();
        script_execution_ms += elapsed_ms;

        let (mut script_output, effects) = script_result.into_strings_and_ledger_effects();
        ledger_effects_by_script.push((script_id, effects));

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
                target_label, expected_value, user_value
            )));
        }
    }

    // Build parameterized INSERT query with type-safe parameter binding
    let mut params = PgArguments::default();
    let mut columns_list = Vec::new();
    let mut placeholders = Vec::new();
    let mut param_idx = 1;

    crate::capabilities::registry().row(
        &mut *tx,
        crate::capabilities::RowPhase::BeforeWrite,
        &crate::capabilities::RowContext {
            table: capability_table,
            mutation: crate::capabilities::RowMutation::Insert,
            record_id: None,
            revision: 0,
            actor_id: selected_by_user_id,
            previous: None,
            changes: Some(&data),
            options: capability_values,
        },
    ).await?;

    for (col, proto_value) in data.into_inner() {
        let column_label = if system_columns_set.contains(col.as_str()) {
            col.as_str()
        } else {
            column_names.alias(&col)?
        };
        let sql_column_name = col.as_str();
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
                .ok_or_else(|| Status::invalid_argument(format!("Column not found: {}", column_label)))?
        };

        // Handle NULL values first
        let kind = match &proto_value.kind {
            None | Some(Kind::NullValue(_)) => {
                match sql_type {
                    "BOOLEAN" => params.add(None::<bool>),
                    "TEXT" => params.add(None::<String>),
                    sql_type if is_temporal_sql_type(sql_type) => {
                        let field_type = logical_types.get(&col).ok_or_else(|| {
                            Status::invalid_argument(format!("Missing type for column {}", column_label))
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
                    crate::error::internal(format!(
                        "Failed to add null parameter for {}: {}",
                        column_label, e
                    ))
                })?;

                columns_list.push(format!("\"{}\"", sql_column_name));
                placeholders.push(source.write_parameter(sql_column_name, param_idx));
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
                            column_label, e
                        ))
                    })?;
                } else {
                    return Err(Status::invalid_argument(format!(
                        "Expected string for column '{}'",
                        column_label
                    )));
                }
            }
            "BOOLEAN" => {
                if let Kind::BoolValue(val) = kind {
                    params.add(val).map_err(|e| {
                        Status::invalid_argument(format!(
                            "Failed to add boolean parameter for {}: {}",
                            column_label, e
                        ))
                    })?;
                } else {
                    return Err(Status::invalid_argument(format!(
                        "Expected boolean for column '{}'",
                        column_label
                    )));
                }
            }
            sql_type if is_temporal_sql_type(sql_type) => {
                if let Kind::StringValue(value) = kind {
                    let field_type = logical_types.get(&col).ok_or_else(|| {
                        Status::invalid_argument(format!("Missing type for column {}", column_label))
                    })?;
                    let temporal_type = TemporalType::parse(field_type)?;
                    let normalized =
                        parse_for_sqlx(value, temporal_type, user_timezone).map_err(|error| {
                            Status::invalid_argument(format!(
                                "Invalid temporal value for {}: {}",
                                column_label,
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
                            column_label, e
                        ))
                    })?;
                } else {
                    return Err(Status::invalid_argument(format!(
                        "Expected a string for temporal column '{}'",
                        column_label
                    )));
                }
            }
            "BIGINT" => {
                let value = match kind {
                    Kind::NumberValue(val) => {
                        if val.fract() != 0.0 {
                            return Err(Status::invalid_argument(format!(
                                "Expected integer for column '{}', but got a float",
                                column_label
                            )));
                        }

                        if !val.is_finite() || val.abs() > 9_007_199_254_740_991.0 {
                            return Err(Status::invalid_argument(format!(
                                "Integer value out of range for BIGINT column '{}'; use an integer string for values outside the exact NumberValue range",
                                column_label
                            )));
                        }

                        // Validate conversion is reversible to catch overflow, underflow, and precision loss
                        let as_i64 = *val as i64;
                        if (as_i64 as f64) != *val {
                            return Err(Status::invalid_argument(format!(
                                "Integer value out of range for BIGINT column '{}'",
                                column_label
                            )));
                        }
                        as_i64
                    }
                    Kind::StringValue(value) => value.parse::<i64>().map_err(|_| {
                        Status::invalid_argument(format!(
                            "Expected integer string for BIGINT column '{}'",
                            column_label
                        ))
                    })?,
                    _ => {
                        return Err(Status::invalid_argument(format!(
                            "Expected number or integer string for column '{}'",
                            column_label
                        )));
                    }
                };

                params.add(value).map_err(|e| {
                    Status::invalid_argument(format!(
                        "Failed to add bigint parameter for {}: {}",
                        column_label, e
                    ))
                })?;
            }
            "INTEGER" => {
                if let Kind::NumberValue(val) = kind {
                    if val.fract() != 0.0 {
                        return Err(Status::invalid_argument(format!(
                            "Expected integer for column '{}', but got a float",
                            column_label
                        )));
                    }

                    // Validate conversion is reversible to catch overflow, underflow, and precision loss
                    let as_i32 = *val as i32;
                    if (as_i32 as f64) != *val {
                        return Err(Status::invalid_argument(format!(
                            "Integer value out of range for INTEGER column '{}'",
                            column_label
                        )));
                    }

                    params.add(as_i32).map_err(|e| {
                        Status::invalid_argument(format!(
                            "Failed to add integer parameter for {}: {}",
                            column_label, e
                        ))
                    })?;
                } else {
                    return Err(Status::invalid_argument(format!(
                        "Expected number for column '{}'",
                        column_label
                    )));
                }
            }
            s if s.starts_with("NUMERIC") => {
                // Decimal values must be provided as strings for precise parsing
                let decimal_val = match kind {
                    Kind::StringValue(s) => parse_decimal_exact(s).map_err(|_| {
                        Status::invalid_argument(format!(
                            "Invalid decimal string format for column '{}': {}",
                            column_label, s
                        ))
                    })?,
                    // Reject other types to ensure precise decimal handling
                    _ => {
                        return Err(Status::invalid_argument(format!(
                            "Expected a string representation for decimal column '{}', but received a different type.",
                            column_label
                        )));
                    }
                };
                let decimal_val = if let Some(mapping) = money_mappings
                    .get(col.as_str())
                    .filter(|mapping| mapping.field_type.eq_ignore_ascii_case("money"))
                {
                    let currency = mapping.currency.as_deref().ok_or_else(|| {
                        crate::error::internal(format!(
                            "MONEY column '{}' is missing its currency",
                            column_label
                        ))
                    })?;
                    let rounding = mapping.rounding;
                    *round_money(
                        money_from_decimal(decimal_val, currency)
                            .map_err(crate::error::internal)?,
                        rounding,
                    )
                    .amount()
                } else {
                    decimal_val
                };

                params.add(Some(decimal_val)).map_err(|e| {
                    Status::invalid_argument(format!(
                        "Failed to add decimal parameter for {}: {}",
                        column_label, e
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
        placeholders.push(source.write_parameter(sql_column_name, param_idx));
        param_idx += 1;
    }

    for projection in projection_writes {
        projection.add_to(&mut params)?;
        columns_list.push(super::link_projections::quote(
            &projection.output_physical_name,
        ));
        placeholders.push(source.projection_parameter(&projection.output_physical_name, param_idx, &projection.sql_type));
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

    if let Some(owner) = source.owner_column() {
        params.add(schema_id).map_err(crate::error::internal)?;
        columns_list.push(super::link_projections::quote(owner));
        placeholders.push(format!("${param_idx}"));
    }

    if columns_list.is_empty() {
        return Err(Status::invalid_argument("No valid columns to insert"));
    }

    // SQL INJECTION chatgpt said its safe I didnt verify
    let sql = format!(
        "INSERT INTO {} ({}) VALUES ({}) RETURNING id",
        physical_table,
        columns_list.join(", "),
        placeholders.join(", ")
    );

    let phase_start = Instant::now();
    let result = sqlx::query_scalar_with::<_, i64, _>(sqlx::AssertSqlSafe(sql), params)
        .fetch_one(&mut **tx)
        .await;
    let insert_ms = phase_start.elapsed().as_millis();

    let inserted_id = match result {
        Ok(id) => id,
        Err(e) => {
            if let Some(status) = dangling_link_status(&e, &column_mappings) {
                return Err(status);
            }
            if let Some(status) = crate::capabilities::registry().storage_error(&e, &capability_state) {
                return Err(status);
            }
            if let Some(db_err) = e.as_database_error() {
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
    let mut quantities = crate::quantity_ledger::Reconciliation::default();
    let mut projected_rows = Vec::new();
    for (script_id, effects) in ledger_effects_by_script {
        crate::quantity_ledger::reconcile_script_effects(
            &mut *tx,
            &profile_name,
            table_def.id,
            inserted_id,
            script_id,
            &string_data_for_scripts,
            &effects.quantity,
            &mut quantities,
        )
        .await?;
        projected_rows.extend(crate::boolean_ledger::reconcile_script_effects(
            &mut *tx,
            &profile_name,
            table_def.id,
            inserted_id,
            script_id,
            &string_data_for_scripts,
            &effects.boolean,
        )
        .await?);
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
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to store raw temporal value: {}", error))
        })?;
    }

    let revision_sql = format!("SELECT row_revision FROM {} current_source WHERE id = $1", qualified_table);
    let row_revision = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(revision_sql.clone()))
        .bind(inserted_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to read inserted row revision: {}", error))
        })?;
    let capability_output = crate::capabilities::registry().row(
        &mut *tx,
        crate::capabilities::RowPhase::AfterWrite,
        &crate::capabilities::RowContext {
            table: capability_table,
            mutation: crate::capabilities::RowMutation::Insert,
            record_id: Some(inserted_id),
            revision: row_revision,
            actor_id: selected_by_user_id,
            previous: None,
            changes: None,
            options: capability_values,
        },
    ).await?;
    let inventory_preview = if let Some(batch) = inventory_batch {
        batch.quantities.merge(quantities)?;
        batch.projected_rows.extend(projected_rows);
        batch.changes.push(crate::modules::inventory_valuation::DocumentChange {
            table: table_def.id, id: inserted_id, mutation: crate::capabilities::RowMutation::Insert, accounting_before: None,
        });
        None
    } else {
        crate::modules::inventory_valuation::review_change(
            &mut *tx, &profile_name, schema_id, table_def.id, inserted_id,
            crate::capabilities::RowMutation::Insert, selected_by_user_id, review, &request_signature, &mut quantities, None, &projected_rows,
        ).await?
    };
    if let Some(preview) = inventory_preview {
        match transaction {
            TransactionScope::Owned(tx) => tx.rollback().await.map_err(crate::error::internal)?,
            TransactionScope::Borrowed(_) => return Err(Status::failed_precondition("Borrowed row writes require their transaction coordinator")),
        }
        return Ok(PostTableDataResponse { success: false, message: "Review inventory consequences before saving".into(), inserted_id: 0, row_revision: 0, journal_id: None, inventory_preview: Some(preview) });
    }
    let row_revision = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(revision_sql))
        .bind(inserted_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    enqueue_search_index_job(
        &mut *tx,
        &profile_name,
        &table_name,
        inserted_id,
        SearchIndexOperation::Upsert,
    )
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to persist search indexing job: {error}"))
    })?;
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
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to store idempotent result: {}", error))
        })?
        .rows_affected();
        if updated != 1 {
            return Err(crate::error::internal(
                "Failed to match reserved idempotency key",
            ));
        }
    }
    if let TransactionScope::Owned(tx) = transaction {
        tx.commit().await.map_err(|error| {
            crate::error::internal(format!("Failed to commit data transaction: {}", error))
        })?;
    }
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

        notify_indexer(indexer_tx, command);
    }

    let mut response = PostTableDataResponse {
        success: true,
        message: "Data inserted successfully".into(),
        inserted_id,
        row_revision,
        journal_id: None,
        inventory_preview: None,
    };
    crate::capabilities::registry().decorate_response(
        &capability_output, &mut crate::capabilities::RowResponse::Insert(&mut response),
    );
    Ok(response)
}

#[cfg(test)]
mod capability_tests {
    use super::*;
    use crate::capabilities::RowOptionsRequest;

    #[test]
    fn idempotency_includes_domain_options_and_ignores_input_map_order() {
        let value = |text: &str| prost_types::Value { kind: Some(Kind::StringValue(text.to_string())) };
        let mut request = PostTableDataRequest {
            profile_name: "books".to_string(),
            table_name: "entries".to_string(),
            data: HashMap::from([("a".to_string(), value("1")), ("b".to_string(), value("2"))]),
            inventory_review: None,
        };
        let first = RowOptionsRequest::Accounting(crate::currency_conversion::CurrencyConversionOptions {
            module_id: "exchange_rates".into(), options_json: "{}".into(),
        }).prepare();
        let second = RowOptionsRequest::Accounting(crate::currency_conversion::CurrencyConversionOptions {
            module_id: "exchange_rates".into(), options_json: "{\"policy\":\"custom\"}".into(),
        }).prepare();
        let hash = post_request_hash(&request, Some(&first)).unwrap();
        assert_ne!(hash, post_request_hash(&request, Some(&second)).unwrap());
        assert_ne!(hash, post_request_hash(&request, None).unwrap());
        request.data = HashMap::from([("b".to_string(), value("2")), ("a".to_string(), value("1"))]);
        assert_eq!(hash, post_request_hash(&request, Some(&first.clone())).unwrap());
    }
}
