// src/tables_data/operations/put_table_data.rs

use common::proto::komp_ac::table_definition::ColumnDefinition;
use common::proto::komp_ac::ecb::ExchangeRateSelection;
use common::proto::komp_ac::tables_data::{PutTableDataRequest, PutTableDataResponse};
use sqlx::postgres::PgArguments;
use sqlx::{Arguments, PgPool, Row};
use tonic::Status;
use uuid::Uuid;

use prost_types::value::Kind;
use rust_decimal::Decimal;
use std::collections::HashMap;

use crate::accounting::CUSTOM_EXCHANGE_RATES_TABLE_NAME;
use crate::ecb::{duplicate_custom_rate_status, validate_custom_rate_put_input};
use crate::search::{
    IndexCommand, IndexCommandData, SearchIndexOperation, enqueue_search_index_job, notify_indexer,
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
    TemporalType, add_null_for_sqlx, is_temporal_sql_type, parse_for_sqlx, read_temporal_text,
};
use crate::steel::execution;
use crate::table_definition::models::{
    is_accounting_transfer_source_type, map_field_type,
};
use crate::table_validation::runtime::{load_runtime_validations, validate_put_input};
use tokio::sync::mpsc;
use tracing::{error, warn};

use super::{
    TRANSACTION_MAX_ATTEMPTS, is_retryable_transaction_failure, load_account_binding,
    resolve_account_input,
    wait_before_transaction_retry,
};
use super::{computed_value_mismatch_status, row_stale_status};

#[derive(sqlx::FromRow)]
struct ScriptValidationRecord {
    id: i64,
    target_column: String,
    script: String,
}

/// Updates table data with validation through associated scripts.
///
/// This function handles updating records in dynamically defined tables while:
/// - Validating permissions and column existence
/// - Executing validation scripts for computed columns
/// - Performing type-safe database updates
/// - Maintaining search index consistency
pub async fn put_table_data(
    db_pool: &PgPool,
    request: PutTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
) -> Result<PutTableDataResponse, Status> {
    put_table_data_for_timezone(db_pool, request, indexer_tx, "UTC", None).await
}

pub async fn put_table_data_for_timezone(
    db_pool: &PgPool,
    request: PutTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
) -> Result<PutTableDataResponse, Status> {
    put_table_data_with_confirmation_for_timezone(
        db_pool, request, indexer_tx, user_timezone, phone_country, false, Vec::new(), None, None,
    )
    .await
}

pub async fn put_table_data_for_actor_timezone(
    db_pool: &PgPool,
    request: PutTableDataRequest,
    actor_id: Uuid,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
) -> Result<PutTableDataResponse, Status> {
    put_table_data_with_confirmation_for_timezone(
        db_pool, request, indexer_tx, user_timezone, phone_country, false, Vec::new(), None,
        Some(actor_id),
    )
    .await
}

pub async fn put_table_data_confirmed_for_timezone(
    db_pool: &PgPool,
    request: PutTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
    expected_affected_profiles: Vec<String>,
) -> Result<PutTableDataResponse, Status> {
    put_table_data_with_confirmation_for_timezone(
        db_pool, request, indexer_tx, user_timezone, phone_country, true,
        expected_affected_profiles, None, None,
    )
    .await
}

pub async fn put_table_data_confirmed_for_actor_timezone(
    db_pool: &PgPool,
    request: PutTableDataRequest,
    actor_id: Uuid,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
    expected_affected_profiles: Vec<String>,
) -> Result<PutTableDataResponse, Status> {
    put_table_data_with_confirmation_for_timezone(
        db_pool, request, indexer_tx, user_timezone, phone_country, true,
        expected_affected_profiles, None, Some(actor_id),
    )
    .await
}

pub async fn put_accounting_table_data_for_actor_timezone(
    db_pool: &PgPool,
    request: PutTableDataRequest,
    exchange_rate_selection: ExchangeRateSelection,
    actor_id: Uuid,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
    confirmed: bool,
    expected_affected_profiles: Vec<String>,
) -> Result<PutTableDataResponse, Status> {
    put_table_data_with_confirmation_for_timezone(
        db_pool, request, indexer_tx, user_timezone, phone_country, confirmed,
        expected_affected_profiles, Some(exchange_rate_selection), Some(actor_id),
    )
    .await
}

async fn put_table_data_with_confirmation_for_timezone(
    db_pool: &PgPool,
    request: PutTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
    confirmed: bool,
    expected_affected_profiles: Vec<String>,
    exchange_rate_selection: Option<ExchangeRateSelection>,
    selected_by_user_id: Option<Uuid>,
) -> Result<PutTableDataResponse, Status> {
    for attempt in 1..=TRANSACTION_MAX_ATTEMPTS {
        let result = put_table_data_attempt(
            db_pool,
            request.clone(),
            indexer_tx,
            user_timezone,
            phone_country,
            confirmed,
            &expected_affected_profiles,
            exchange_rate_selection.clone(),
            selected_by_user_id,
        )
        .await;
        match result {
            Err(status)
                if attempt < TRANSACTION_MAX_ATTEMPTS
                    && is_retryable_transaction_failure(&status) =>
            {
                warn!(attempt, "Retrying table-data update transaction");
                wait_before_transaction_retry(attempt).await;
            }
            result => return result,
        }
    }
    Err(crate::error::internal("Serializable update retry loop exhausted"))
}

async fn put_table_data_attempt(
    db_pool: &PgPool,
    mut request: PutTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
    confirmed: bool,
    expected_affected_profiles: &[String],
    exchange_rate_selection: Option<ExchangeRateSelection>,
    selected_by_user_id: Option<Uuid>,
) -> Result<PutTableDataResponse, Status> {
    let profile_name = request.profile_name;
    let table_name = request.table_name;
    let record_id = request.id;
    let expected_revision = request.expected_revision;
    if expected_revision < 1 {
        return Err(Status::invalid_argument(
            "Expected row revision must be positive",
        ));
    }

    // Fetch schema and table metadata
    crate::catalog::table_resolution::require_data_scope(db_pool, &profile_name).await?;
    let resolved = crate::catalog::table_resolution::resolve_visible_table(
        db_pool,
        &profile_name,
        &table_name,
    )
    .await?;
    let schema_id = resolved.schema_id;
    let storage_schema_name = resolved.schema_name.clone();

    reject_system_table_rows_by_name(db_pool, schema_id, &table_name).await?;
    validate_user_maintained_system_table_write(
        &table_name,
        request.data.keys().map(String::as_str),
        false,
    )?;

    let table_def = sqlx::query!(
        "SELECT id, columns FROM table_definitions WHERE id = $1",
        resolved.table_definition_id
    )
    .fetch_optional(db_pool)
    .await
    .map_err(|e| crate::error::internal(format!("Table lookup error: {}", e)))?
    .ok_or_else(|| Status::not_found("Table not found"))?;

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
    let column_mappings = load_table_column_mappings(db_pool, table_def.id, &stored_columns)
        .await
        .map_err(|e| crate::error::internal(format!("Column mapping lookup error: {}", e)))?;
    let display_to_physical = display_to_physical_map(&column_mappings);

    let mut columns = Vec::new();
    let mut logical_types = HashMap::new();
    for col_def in stored_columns {
        let col_name = col_def.name;
        let sql_type = map_field_type(&col_def.field_type).map_err(|e| {
            Status::invalid_argument(format!("Invalid type for column '{}': {}", col_name, e))
        })?;
        logical_types.insert(col_name.clone(), col_def.field_type);
        columns.push((col_name, sql_type));
    }
    let column_types: HashMap<String, String> = columns.iter().cloned().collect();
    let mut raw_temporal_updates: Vec<(String, Option<String>, Option<String>)> = Vec::new();
    // Which column is a phone's country, or an IBAN's BBAN, is what the table
    // recorded when the columns were created -- so a renamed companion, or a
    // renamed parent, is still found.
    let companions = CompanionColumns::from_mappings(&column_mappings);
    enrich_phone_values(
        &mut request.data,
        &logical_types,
        &companions,
        phone_country,
        false,
    )?;
    enrich_iban_values(&mut request.data, &logical_types, &companions)?;
    validate_credit_card_values(&mut request.data, &logical_types)?;
    validate_email_address_values(&mut request.data, &logical_types)?;
    validate_gtin_values(&mut request.data, &logical_types)?;
    if table_name == CUSTOM_EXCHANGE_RATES_TABLE_NAME {
        validate_custom_rate_put_input(&request.data)?;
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
        false,
        &mut request.data,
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
    let validations = load_runtime_validations(db_pool, table_def.id).await?;
    validate_put_input(&validations, &column_types, &request.data)?;

    let qualified_table = crate::catalog::schema_qualifier::qualify_table_name_for_data(
        db_pool,
        &profile_name,
        &table_name,
    )
    .await?;

    let mut tx = db_pool.begin().await.map_err(|error| {
        crate::error::internal(format!("Failed to start data transaction: {}", error))
    })?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .execute(&mut *tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to isolate data transaction: {}", error))
        })?;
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

    let mut required_columns = std::collections::HashSet::new();

    required_columns.insert("id".to_string());
    required_columns.insert("deleted".to_string());
    required_columns.insert("row_revision".to_string());
    for script_record in &scripts {
        required_columns.insert(script_record.target_column.clone());
    }
    for key in request.data.keys() {
        required_columns.insert(key.clone());
        if logical_types
            .get(key)
            .is_some_and(|field_type| field_type.eq_ignore_ascii_case("phone_extension"))
        {
            let phone_name = companions.parent_of(key).ok_or_else(|| {
                crate::error::internal(format!(
                    "Phone extension '{key}' has no recorded parent column"
                ))
            })?;
            required_columns.insert(phone_name.to_string());
        }
    }

    if !scripts.is_empty() {
        let script_ids: Vec<i64> = scripts.iter().map(|s| s.id).collect();

        let dependencies = sqlx::query!(
            r#"SELECT sd.target_table_id, sd.dependency_type AS "dependency_type!", sd.context_info,
                      td.table_name AS "target_table!",
                      link_column.display_name AS "link_column?",
                      column_meta.display_name AS "column_alias?"
               FROM script_dependencies sd
               JOIN table_definitions td ON sd.target_table_id = td.id
               LEFT JOIN table_definition_columns link_column
                 ON link_column.id = sd.link_column_id
               LEFT JOIN table_definition_columns column_meta
                 ON column_meta.table_definition_id = td.id
                AND column_meta.physical_name = sd.context_info->>'column'
               WHERE sd.script_id = ANY($1)"#,
            &script_ids
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| crate::error::internal(format!("Failed to fetch script dependencies: {}", e)))?;

        for dep in dependencies {
            if dep.dependency_type == "related_aggregate" {
                continue;
            }
            if dep.target_table == table_name {
                // Script references this table - add specific columns it uses
                match dep.dependency_type.as_str() {
                    // The row snapshot is keyed by alias, so the stored column
                    // name is named back before it is asked for.
                    "column_access" => {
                        if let Some(column) = dep.column_alias {
                            required_columns.insert(column);
                        }
                    }
                    _ => {}
                }
            } else if let Some(link_column) = dep.link_column {
                // The script reaches another table through a link resolved at
                // save time; that link's column carries the row id it needs.
                required_columns.insert(link_column);
            }
        }
    }

    let columns_clause = required_columns
        .iter()
        .map(|name| {
            let is_money = logical_types
                .get(name)
                .is_some_and(|field_type| field_type.eq_ignore_ascii_case("money"));
            if let Some(physical_name) = display_to_physical.get(name) {
                let is_temporal = logical_types
                    .get(name)
                    .and_then(|field_type| TemporalType::parse(field_type).ok())
                    .is_some();
                if is_money || is_temporal {
                    format!("\"{}\" AS \"{}\"", physical_name, name)
                } else {
                    format!("COALESCE(\"{}\"::TEXT, '') AS \"{}\"", physical_name, name)
                }
            } else {
                format!("COALESCE(\"{0}\"::TEXT, '') AS \"{0}\"", name)
            }
        })
        .collect::<Vec<_>>()
        .join(", ");

    let select_sql = format!(
        "SELECT {}, version AS __row_version FROM {} WHERE id = $1 FOR UPDATE",
        columns_clause, qualified_table
    );

    let current_row = sqlx::query(sqlx::AssertSqlSafe(select_sql))
        .bind(record_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| crate::error::internal(format!("Failed to fetch current row state: {}", e)))?
        .ok_or_else(|| Status::not_found("Record not found"))?;

    if !request.data.is_empty() || exchange_rate_selection.is_some() {
        let row_version: i64 = current_row.try_get("__row_version").map_err(|e| {
            crate::error::internal(format!("Failed to read current row version: {}", e))
        })?;
        let affected = super::row_versioning::affected_profiles_for_put(
            &mut tx,
            &resolved,
            record_id,
            row_version,
        )
        .await?;
        let mut expected = expected_affected_profiles.to_vec();
        expected.sort();
        expected.dedup();
        if !affected.is_empty() && (!confirmed || affected != expected) {
            return Err(super::versioned_update_confirmation_status(format!(
                "This row version is currently used by profiles: {}",
                affected.join(", ")
            ), &affected));
        }
    }

    let mut current_row_data = HashMap::new();
    for col_name in &required_columns {
        let value = if logical_types
            .get(col_name)
            .is_some_and(|field_type| field_type.eq_ignore_ascii_case("money"))
        {
            let currency = column_mappings
                .iter()
                .find(|mapping| mapping.display_name == *col_name)
                .and_then(|mapping| mapping.currency.as_deref())
                .ok_or_else(|| {
                    crate::error::internal(format!(
                        "MONEY column '{}' is missing its currency",
                        col_name
                    ))
                })?;
            current_row
                .try_get::<Option<Decimal>, _>(col_name.as_str())
                .map_err(|e| {
                    crate::error::internal(format!(
                        "Failed to read current money value for '{}': {}",
                        col_name, e
                    ))
                })?
                .map(|amount| {
                    money_from_decimal(amount, currency)
                        .map(|money| money.amount().to_string())
                        .map_err(crate::error::internal)
                })
                .transpose()?
                .unwrap_or_default()
        } else if let Some(temporal_type) = logical_types
            .get(col_name)
            .and_then(|field_type| TemporalType::parse(field_type).ok())
        {
            read_temporal_text(&current_row, col_name, temporal_type)?
        } else {
            current_row.try_get(col_name.as_str()).map_err(|e| {
                crate::error::internal(format!(
                    "Failed to read current value for '{}': {}",
                    col_name, e
                ))
            })?
        };
        current_row_data.insert(col_name.clone(), value);
    }
    let link_writes = super::link_projections::resolve_writes(
        &mut tx,
        table_def.id,
        &request.data,
        Some(&current_row_data),
    )
    .await?;
    let link_version_writes = link_writes.versions;
    let projection_writes = link_writes.projections;

    let current_revision = current_row_data
        .get("row_revision")
        .and_then(|revision| revision.parse::<i64>().ok())
        .ok_or_else(|| crate::error::internal("Stored row revision is invalid"))?;
    if current_row_data
        .get("deleted")
        .is_some_and(|deleted| deleted == "true")
    {
        return Err(row_stale_status(format!(
            "Row {} was deleted after it was loaded. Your changes were not applied.",
            record_id
        )));
    }
    if current_revision != expected_revision {
        return Err(row_stale_status(format!(
            "Row {} changed after it was loaded (loaded revision {}, current revision {}). Your changes were not applied.",
            record_id, expected_revision, current_revision
        )));
    }

    // Extract update data from request without modifying user input
    let mut update_data = HashMap::new();
    for (key, proto_value) in &request.data {
        let str_val = match &proto_value.kind {
            Some(Kind::StringValue(s)) => s.to_string(),
            Some(Kind::NumberValue(n)) => n.to_string(),
            Some(Kind::BoolValue(b)) => b.to_string(),
            Some(Kind::NullValue(_)) | None => String::new(),
            _ => {
                return Err(Status::invalid_argument(format!(
                    "Unsupported type for column '{}'",
                    key
                )));
            }
        };
        update_data.insert(key.clone(), str_val);
    }

    // Create final context by merging current data with updates
    let mut final_context_data = current_row_data.clone();
    final_context_data.extend(update_data.clone());
    for (phone_name, field_type) in &logical_types {
        if !field_type.eq_ignore_ascii_case("phone") {
            continue;
        }
        let extension_name = companions
            .of(phone_name, crate::table_definition::models::companion_role::EXTENSION)
            .ok_or_else(|| {
                crate::error::internal(format!(
                    "Phone column '{phone_name}' has no recorded extension column"
                ))
            })?;
        if final_context_data
            .get(extension_name)
            .is_some_and(|extension| !extension.is_empty())
            && !final_context_data
                .get(phone_name)
                .is_some_and(|phone| !phone.is_empty())
        {
            return Err(Status::invalid_argument(format!(
                "Phone extension '{}' requires a non-empty phone number '{}'",
                extension_name, phone_name
            )));
        }
    }

    // Execute and validate scripts for computed columns
    let mut quantity_effects_by_script = Vec::new();
    for script_record in scripts {
        let script_id = script_record.id;
        let target_column = script_record.target_column;

        // Determine SQL type for type-aware validation
        let target_sql_type =
            if let Some((_, stype)) = columns.iter().find(|(name, _)| name == &target_column) {
                stype.as_str()
            } else {
                "TEXT" // Default fallback for system columns
            };

        // Execute script with current context
        let script_context = crate::steel::snapshot::prepare_script_context(
            &mut tx,
            script_record.id,
            &storage_schema_name,
            &table_name,
            Some(record_id),
            &final_context_data,
            &HashMap::new(),
        )
        .await?;
        let script_result = execution::execute_script_with_reused_engine(
            script_record.script.clone(),
            "STRINGS",
            script_context,
        )
        .await
        .map_err(|e| {
            error!("Script execution failed for '{}': {:?}", target_column, e);
            Status::invalid_argument(format!(
                "Script execution failed for '{}': {}",
                target_column, e
            ))
        })?;

        let (mut script_output_vec, quantity_effects) =
            script_result.into_strings_and_quantity_effects();
        quantity_effects_by_script.push((script_id, quantity_effects));

        let script_output = script_output_vec
            .pop()
            .ok_or_else(|| crate::error::internal("Script returned no values"))?;

        if update_data.contains_key(&target_column) {
            // Case A: Column is being updated - validate user input against script output
            let user_value = update_data.get(&target_column).ok_or_else(|| {
                crate::error::internal(format!(
                    "Internal error: Column '{}' missing from update data",
                    target_column
                ))
            })?;

            // Perform type-aware comparison based on SQL column type
            let values_match = if user_value.is_empty() || script_output.is_empty() {
                user_value == &script_output
            } else {
                match target_sql_type {
                    s if s.starts_with("NUMERIC") => {
                        let user_decimal = parse_decimal_exact(user_value).map_err(|_| {
                            Status::invalid_argument(format!(
                                "Invalid decimal format for column '{}'",
                                target_column
                            ))
                        })?;
                        let script_decimal = parse_decimal_exact(&script_output).map_err(|_| {
                            crate::error::internal(format!(
                                "Script for '{}' produced invalid decimal",
                                target_column
                            ))
                        })?;
                        if let Some(mapping) = column_mappings
                            .iter()
                            .find(|mapping| mapping.display_name == target_column)
                            .filter(|mapping| mapping.field_type.eq_ignore_ascii_case("money"))
                        {
                            let currency = mapping.currency.as_deref().ok_or_else(|| {
                                crate::error::internal(format!(
                                    "MONEY column '{}' is missing its currency",
                                    target_column
                                ))
                            })?;
                            let rounding = stored_rounding(&mapping.rounding)?;
                            round_money(
                                money_from_decimal(user_decimal, currency)
                                    .map_err(crate::error::internal)?,
                                rounding,
                            ) == round_money(
                                money_from_decimal(script_decimal, currency)
                                    .map_err(crate::error::internal)?,
                                rounding,
                            )
                        } else {
                            user_decimal == script_decimal
                        }
                    }
                    "INTEGER" | "BIGINT" => {
                        let user_int: i64 = user_value.parse().map_err(|_| {
                            Status::invalid_argument(format!(
                                "Invalid integer format for column '{}'",
                                target_column
                            ))
                        })?;
                        let script_int: i64 = script_output.parse().map_err(|_| {
                            crate::error::internal(format!(
                                "Script for '{}' produced invalid integer",
                                target_column
                            ))
                        })?;
                        user_int == script_int
                    }
                    "BOOLEAN" => {
                        let user_bool: bool = user_value.parse().map_err(|_| {
                            Status::invalid_argument(format!(
                                "Invalid boolean format for column '{}'",
                                target_column
                            ))
                        })?;
                        let script_bool: bool = script_output.parse().map_err(|_| {
                            crate::error::internal(format!(
                                "Script for '{}' produced invalid boolean",
                                target_column
                            ))
                        })?;
                        user_bool == script_bool
                    }
                    _ => user_value == &script_output,
                }
            };

            if !values_match {
                return Err(computed_value_mismatch_status(format!(
                    "Validation failed for column '{}': Script calculated '{}', but user provided '{}'",
                    target_column, script_output, user_value
                )));
            }
        } else {
            let current_value = current_row_data
                .get(&target_column)
                .cloned()
                .ok_or_else(|| {
                    crate::error::internal(format!(
                        "Current value for '{}' is missing from fetched row data",
                        target_column
                    ))
                })?;

            let values_match = if current_value.is_empty() || script_output.is_empty() {
                current_value == script_output
            } else {
                match target_sql_type {
                    s if s.starts_with("NUMERIC") => {
                        let current_decimal =
                            parse_decimal_exact(&current_value).map_err(|_| {
                                crate::error::internal(format!(
                                    "Current value for '{}' is not a valid decimal",
                                    target_column
                                ))
                            })?;
                        let script_decimal = parse_decimal_exact(&script_output).map_err(|_| {
                            crate::error::internal(format!(
                                "Script for '{}' produced invalid decimal",
                                target_column
                            ))
                        })?;
                        if let Some(mapping) = column_mappings
                            .iter()
                            .find(|mapping| mapping.display_name == target_column)
                            .filter(|mapping| mapping.field_type.eq_ignore_ascii_case("money"))
                        {
                            let currency = mapping.currency.as_deref().ok_or_else(|| {
                                crate::error::internal(format!(
                                    "MONEY column '{}' is missing its currency",
                                    target_column
                                ))
                            })?;
                            let rounding = stored_rounding(&mapping.rounding)?;
                            round_money(
                                money_from_decimal(current_decimal, currency)
                                    .map_err(crate::error::internal)?,
                                rounding,
                            ) == round_money(
                                money_from_decimal(script_decimal, currency)
                                    .map_err(crate::error::internal)?,
                                rounding,
                            )
                        } else {
                            current_decimal == script_decimal
                        }
                    }
                    "INTEGER" | "BIGINT" => {
                        let current_int: i64 = current_value.parse().map_err(|_| {
                            crate::error::internal(format!(
                                "Current value for '{}' is not a valid integer",
                                target_column
                            ))
                        })?;
                        let script_int: i64 = script_output.parse().map_err(|_| {
                            crate::error::internal(format!(
                                "Script for '{}' produced invalid integer",
                                target_column
                            ))
                        })?;
                        current_int == script_int
                    }
                    "BOOLEAN" => {
                        let current_bool: bool = current_value.parse().map_err(|_| {
                            crate::error::internal(format!(
                                "Current value for '{}' is not a valid boolean",
                                target_column
                            ))
                        })?;
                        let script_bool: bool = script_output.parse().map_err(|_| {
                            crate::error::internal(format!(
                                "Script for '{}' produced invalid boolean",
                                target_column
                            ))
                        })?;
                        current_bool == script_bool
                    }
                    _ => current_value == script_output,
                }
            };

            if !values_match {
                return Err(computed_value_mismatch_status(format!(
                    "Script for column '{}' was triggered and would change its value from '{}' to '{}'. To apply this change, please include '{}' in your update request.",
                    target_column, current_value, script_output, target_column
                )));
            }
        }
    }

    // Build parameterized UPDATE query with type-safe parameter binding
    let mut params = PgArguments::default();
    let mut set_clauses = Vec::new();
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

        // Determine SQL type for proper parameter binding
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

                set_clauses.push(format!(
                    "\"{}\" = {}",
                    sql_column_name,
                    format!("${}", param_idx)
                ));
                if is_temporal_sql_type(sql_type) {
                    raw_temporal_updates.push((sql_column_name.to_string(), None, None));
                }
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
                    raw_temporal_updates.push((
                        sql_column_name.to_string(),
                        Some(value.clone()),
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
                let decimal_val = match kind {
                    Kind::StringValue(s) => parse_decimal_exact(s).map_err(|_| {
                        Status::invalid_argument(format!(
                            "Invalid decimal string format for column '{}': {}",
                            col, s
                        ))
                    })?,
                    _ => {
                        return Err(Status::invalid_argument(format!(
                            "Expected a string representation for decimal column '{}', but received a different type.",
                            col
                        )));
                    }
                };
                let decimal_val = if let Some(mapping) = column_mappings
                    .iter()
                    .find(|mapping| mapping.display_name == col)
                    .filter(|mapping| mapping.field_type.eq_ignore_ascii_case("money"))
                {
                    let currency = mapping.currency.as_deref().ok_or_else(|| {
                        crate::error::internal(format!("MONEY column '{}' is missing its currency", col))
                    })?;
                    *round_money(
                        money_from_decimal(decimal_val, currency).map_err(crate::error::internal)?,
                        stored_rounding(&mapping.rounding)?,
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

        set_clauses.push(format!(
            "\"{}\" = {}",
            sql_column_name,
            format!("${}", param_idx)
        ));
        param_idx += 1;
    }

    for projection in projection_writes {
        params.add(projection.value).map_err(|error| {
            crate::error::internal(format!("Failed to bind projection value: {error}"))
        })?;
        set_clauses.push(format!(
            "{} = (${}::TEXT)::{}",
            super::link_projections::quote(&projection.output_physical_name),
            param_idx,
            projection.sql_type,
        ));
        param_idx += 1;
    }

    for (version_column, version) in link_version_writes {
        params.add(version).map_err(|e| {
            crate::error::internal(format!("Failed to add link version parameter: {}", e))
        })?;
        set_clauses.push(format!("\"{}\" = ${}", version_column, param_idx));
        param_idx += 1;
    }

    // A rate-only correction must still create a new source-row revision so
    // the replacement posting and its evidence identify a distinct fact.
    if set_clauses.is_empty() && exchange_rate_selection.is_some() {
        set_clauses.push("\"row_revision\" = \"row_revision\"".to_string());
    }

    if set_clauses.is_empty() {
        return Ok(PutTableDataResponse {
            success: true,
            message: "No fields to update.".into(),
            updated_id: record_id,
            row_revision: current_revision,
            journal_id: None,
        });
    }

    // Execute the UPDATE query
    let set_clause = set_clauses.join(", ");
    let sql = format!(
        "UPDATE {} SET {} WHERE id = ${} RETURNING id",
        qualified_table, set_clause, param_idx
    );

    params
        .add(record_id)
        .map_err(|e| crate::error::internal(format!("Failed to add record_id parameter: {}", e)))?;

    let result = sqlx::query_scalar_with::<_, i64, _>(sqlx::AssertSqlSafe(sql), params)
        .fetch_optional(&mut *tx)
        .await;

    let updated_id = match result {
        Ok(Some(id)) => id,
        Ok(None) => return Err(Status::not_found("Record not found")),
        Err(e) => {
            if let Some(status) = dangling_link_status(&e, &column_mappings) {
                return Err(status);
            }
            if let Some(status) = duplicate_custom_rate_status(&e) {
                return Err(status);
            }
            // These two say what the caller's own value was wrong about and
            // name no column, so the database's wording is safe to pass on.
            if let Some(db_err) = e.as_database_error()
                && matches!(db_err.code().as_deref(), Some("22P02" | "22003"))
            {
                return Err(Status::invalid_argument(format!(
                    "Numeric field overflow or invalid format. Check precision and scale. Details: {}",
                    db_err.message()
                )));
            }
            // A database error names columns physically, so it is logged for
            // the operator and summarised for the caller.
            tracing::error!(error = %e, table = %table_name, "Row update failed");
            return Err(crate::error::internal("Failed to update the row"));
        }
    };

    for (script_id, effects) in quantity_effects_by_script {
        crate::quantity_ledger::reconcile_script_quantity_effects(
            &mut tx,
            &profile_name,
            table_def.id,
            updated_id,
            script_id,
            &final_context_data,
            &effects,
        )
        .await?;
    }

    for (physical_column, raw_value, source_timezone) in raw_temporal_updates {
        if let Some(raw_value) = raw_value {
            sqlx::query(
                r#"INSERT INTO table_temporal_raw_values
                   (table_definition_id, row_id, physical_column, raw_value, source_timezone)
                   VALUES ($1, $2, $3, $4, $5)
                   ON CONFLICT (table_definition_id, row_id, physical_column)
                   DO UPDATE SET raw_value = EXCLUDED.raw_value,
                                 source_timezone = EXCLUDED.source_timezone"#,
            )
            .bind(table_def.id)
            .bind(updated_id)
            .bind(physical_column)
            .bind(raw_value)
            .bind(source_timezone)
            .execute(&mut *tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to store raw temporal value: {}", error))
            })?;
        } else {
            sqlx::query(
                "DELETE FROM table_temporal_raw_values WHERE table_definition_id = $1 AND row_id = $2 AND physical_column = $3",
            )
            .bind(table_def.id)
            .bind(updated_id)
            .bind(physical_column)
            .execute(&mut *tx)
            .await
            .map_err(|error| crate::error::internal(format!("Failed to clear raw temporal value: {}", error)))?;
        }
    }

    let revision_sql = format!("SELECT row_revision FROM {} WHERE id = $1", qualified_table);
    let row_revision = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(revision_sql))
        .bind(updated_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to read updated row revision: {}", error))
        })?;
    let journal_id = crate::accounting::repost_after_update(
        db_pool,
        &mut tx,
        schema_id,
        table_def.id,
        &table_name,
        &qualified_table,
        updated_id,
        row_revision,
        exchange_rate_selection,
        selected_by_user_id,
    )
    .await?;
    enqueue_search_index_job(
        &mut tx,
        &profile_name,
        &table_name,
        updated_id,
        SearchIndexOperation::Upsert,
    )
    .await
    .map_err(|error| crate::error::internal(format!("Failed to persist search indexing job: {error}")))?;
    tx.commit().await.map_err(|error| {
        crate::error::internal(format!("Failed to commit data transaction: {}", error))
    })?;
    // Queue record for search index update
    let command = IndexCommand::AddOrUpdate(IndexCommandData {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        row_id: updated_id,
    });

    notify_indexer(indexer_tx, command);

    Ok(PutTableDataResponse {
        success: true,
        message: "Data updated successfully".into(),
        updated_id,
        row_revision,
        journal_id,
    })
}
